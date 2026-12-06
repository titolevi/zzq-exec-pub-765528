#!/usr/bin/env python3
"""REGIONAXIS runner (intent 775271): region 429 attribution on top of RATEAXIS_R2.

Question: is the same-key 429 ceiling an ACCOUNT-level shared bucket or a PER-REGION cap?
Arms (each 60s ramp + 240s obs + 30s cool unless marked reduced):
  A_ctx  @2xR0 all 8 non-AP regions (negative control; expect ~0 429; per-region baseline)
  A_hot  @3xR0 all 8 regions (reproduce RATEAXIS A3; per-region p429 table + 30s series)
  B1     @1xR0 single region (coldest from A_hot, fallback us-west-2) -- concentration test
         B1>=10%  => per-region cap real and < 1xR0/region
         B1<=2% AND A_hot>=10% => account-level shared bucket
  B2     @2xR0 same single region (bracket per-region cap; budget permitting)
  PROF   optional inference-profile alias probe (us./eu. @1xR0 single region, reduced window)
         global. never fired (routing may include AP regions) -> UNTESTED by design.

FIX vs RATEAXIS (log-only root cause, fact#775076): the arm label is attached to every row
BEFORE it is submitted to the parse pool (extra={"arm": arm}) and every on-disk name goes
through R.safe_name() -> fires_A_ctx.jsonl style, no '?' -> upload-artifact@v4 can package it.
Selftest asserts artifact-name ASCII safety through the same emit() path.
"""
import os
import sys
import json
import time
import math
import threading
import statistics
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import runner_regionaxis2_base_775271 as R

TAG = R.TAG
INTENT = R.INTENT
MODEL_OPUS = R.MODEL_OPUS
MODEL_PROF_US = "us.anthropic.claude-opus-5-5"
MODEL_PROF_EU = "eu.anthropic.claude-opus-5-5"

R0 = float(os.environ.get("REGIONAXIS_R0", "2.97"))
LANES = int(os.environ.get("REGIONAXIS_LANES", "6"))
RAMP_S = int(os.environ.get("REGIONAXIS_RAMP", "60"))
OBS_S = int(os.environ.get("REGIONAXIS_OBS", "240"))
COOL_S = int(os.environ.get("REGIONAXIS_COOL", "30"))
TIME_BUDGET = int(os.environ.get("REGIONAXIS_TIME_BUDGET", "3000"))
PARSE_WORKERS = int(os.environ.get("REGIONAXIS_PARSE_WORKERS", "384"))
GATE_ATTEMPTS = int(os.environ.get("REGIONAXIS_GATE_ATTEMPTS", "4"))
GATE_SPACING = int(os.environ.get("REGIONAXIS_GATE_SPACING", "10"))
FINAL_NAME = "FINAL_regionaxis2_775271.json"

PENDING = {"n": 0}
PLOCK = threading.Lock()
PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)


def log(msg):
    print("%s %s" % (R.iso(), msg), flush=True)


class Bucket:
    def __init__(self, rate):
        self.rate = float(rate)
        self.next = time.time()
        self.lock = threading.Lock()

    def acquire(self, stop_at):
        while True:
            with self.lock:
                t = time.time()
                if self.next <= t:
                    self.next = t + 1.0 / self.rate
                    return True
                wait = self.next - t
            if time.time() >= stop_at:
                return False
            time.sleep(min(max(wait, 0.002), 0.25))


# ---------------- async body drain (proven RATEAXIS fix) ----------------
def _parse_and_emit(arm, lane, row, resp):
    try:
        chars, events, text, raw = R.parse_op_stream(resp)
        row["chars"] = chars
        row["events"] = events
        row["head"] = (text or "")[:80]
        row["tail"] = (text or "")[-80:]
        row["via"] = "textPrompt" if chars > 0 else "none"
        if chars <= 0:
            row["raw_head"] = (raw or "")[:2000]
    except Exception as e:
        row["chars"] = int(getattr(e, "chars", 0) or 0)
        row["events"] = int(getattr(e, "events", 0) or 0)
        row["err"] = ("PARSE_ERR:" + str(e))[:400]
        row["raw_head"] = (getattr(e, "raw", "") or "")[:2000]
        row["via"] = "none"
    finally:
        row["arm"] = arm
        row["lane"] = lane
        row.setdefault("phase", "obs")
        R.emit("fires_%s.jsonl" % R.safe_name(arm), row)
        with PLOCK:
            PENDING["n"] -= 1


def _submit_hook(row, resp):
    with PLOCK:
        PENDING["n"] += 1
    arm = row.get("arm") or "unknown"          # FIX: arm is on the row since fire time
    PARSE_POOL.submit(_parse_and_emit, arm, row.get("lane"), row, resp)


def _init_parse_pool(n):
    global PARSE_POOL
    PARSE_POOL = ThreadPoolExecutor(max_workers=n)


def _wait_pending(timeout=90.0):
    t0 = time.time()
    while time.time() - t0 < timeout:
        with PLOCK:
            if PENDING["n"] <= 0:
                return True
        time.sleep(0.2)
    return False


def drain_parses(max_wait=90.0):
    t = time.time()
    ok = _wait_pending(max_wait)
    log("parse_drain %s pending=%d wait=%.1fs" % (ok, PENDING["n"], time.time() - t))
    return ok


# ---------------- lane worker ----------------
def lane_worker(acct, region, lane, bucket, arm, model, t_end, t_arm, ramp_s):
    stop = R.STOP
    while not stop.is_set() and time.time() < t_end:
        if not bucket.acquire(t_end):
            break
        if time.time() >= t_end:
            break
        phase = "ramp" if (time.time() - t_arm) < ramp_s else "obs"
        nonce = "%s-%s-%s-%d-%d" % (arm, acct[-4:], region[:2], lane,
                                    int(time.time() * 1000) % 1000000)
        try:
            row = R.fire_head(acct, region, model, nonce,
                              extra={"lane": lane, "phase": phase, "model": model, "arm": arm})
        except Exception as e:
            row = {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct,
                   "region": region, "status": 0, "chars": 0, "events": 0,
                   "err": "EXC:" + str(e)[:300], "lat": 0.0, "via": "none",
                   "lane": lane, "phase": phase, "model": model, "arm": arm}
        if row is not None:
            row.setdefault("arm", arm)
            R.emit("fires_%s.jsonl" % R.safe_name(arm), row)


def _p429(n429, att):
    return (100.0 * n429 / att) if att else None


def summarize_arm(arm, accts, mult, regions, model, t_arm, t_on, t_end, drain, obs_s):
    rows = R.read_jsonl(R.safe_name(arm))
    obs = [r for r in rows if r.get("phase") == "obs" and (r.get("t_epoch") or 0) <= t_end + 0.5]
    span = float(obs_s)
    nominal = R0 * mult
    per_acct = {}
    per_acct_region = {}
    for a in accts:
        rr = [r for r in obs if r.get("acct") == a]
        att = len(rr)
        ok = sum(1 for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
        err200 = sum(1 for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) <= 0)
        n429 = sum(1 for r in rr if r.get("status") == 429)
        ise = sum(1 for r in rr if r.get("status") == "ISE")
        other = att - ok - err200 - n429 - ise
        chars = sum(int(r.get("chars") or 0) for r in rr)
        per_acct[a] = {
            "attempts": att, "ok": ok, "err200": err200, "n429": n429, "ise": ise,
            "other": other, "chars": chars,
            "att_per_s": att / span, "ok_per_s": ok / span,
            "chars_per_s": chars / span if span else 0,
            "p429": _p429(n429, att),
        }
        for reg in regions:
            r2 = [r for r in rr if r.get("region") == reg]
            a2 = len(r2)
            o2 = sum(1 for r in r2 if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
            n2 = sum(1 for r in r2 if r.get("status") == 429)
            c2 = sum(int(r.get("chars") or 0) for r in r2)
            per_acct_region["%s|%s" % (a, reg)] = {
                "attempts": a2, "ok": o2, "n429": n2, "chars": c2,
                "att_per_s": a2 / span, "p429": _p429(n2, a2),
            }
    # region attribution (aggregate across accounts)
    region_attr = {}
    for reg in regions:
        rr = [r for r in obs if r.get("region") == reg]
        att = len(rr)
        n429 = sum(1 for r in rr if r.get("status") == 429)
        ok = sum(1 for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
        chars = sum(int(r.get("chars") or 0) for r in rr)
        region_attr[reg] = {
            "attempts": att, "ok": ok, "n429": n429, "chars": chars,
            "att_per_s": att / span, "p429": _p429(n429, att),
            "chars_per_s": chars / span if span else 0,
        }
    tot_att = len(obs)
    tot_ok = sum(1 for r in obs if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
    tot_429 = sum(1 for r in obs if r.get("status") == 429)
    tot_chars = sum(int(r.get("chars") or 0) for r in obs)
    shares = {}
    if tot_429:
        for reg in regions:
            shares[reg] = region_attr[reg]["n429"] / float(tot_429)
    concentration = max(shares.values()) if shares else 0.0
    pvals = [region_attr[r]["p429"] for r in regions if region_attr[r]["p429"] is not None]
    uniform_cv = (statistics.pstdev(pvals) / statistics.mean(pvals)) if len(pvals) > 1 and statistics.mean(pvals) > 0 else None
    regions_with_429 = [r for r in regions if region_attr[r]["n429"] > 0]
    # 30s bucket series over the obs window
    series = []
    b = math.floor(t_on)
    while b < t_end:
        lo, hi = float(b), float(b + 30)
        rr = [r for r in obs if lo <= (r.get("t_epoch") or 0) < hi]
        att = len(rr)
        n429 = sum(1 for r in rr if r.get("status") == 429)
        chars = sum(int(r.get("chars") or 0) for r in rr)
        series.append({"t": int(b), "att": att, "n429": n429,
                       "p429": _p429(n429, att), "chars": chars})
        b += 30
    rate_ok = bool(span and abs((tot_att / span) / nominal - 1.0) <= 0.20)
    err_mix = {}
    for r in obs:
        if r.get("status") != 200:
            key = "%s:%s" % (r.get("status"), (r.get("err") or "")[:60])
            err_mix[key] = err_mix.get(key, 0) + 1
    out = {
        "arm": arm, "n": len(accts), "mult": mult, "regions": list(regions),
        "model": model, "rate_cell": (R0 * mult) / max(1, len(regions)),
        "nominal_att_per_s_per_acct": nominal,
        "t_arm": t_arm, "t_on": t_on, "t_end": t_end, "obs_s": obs_s,
        "ramp_s": round(t_on - t_arm, 1), "cool_s": COOL_S, "drain_ok": drain,
        "attempts": tot_att, "ok": tot_ok, "n429": tot_429, "chars": tot_chars,
        "att_per_s": tot_att / span if span else 0,
        "ok_per_s": tot_ok / span if span else 0,
        "chars_per_s": tot_chars / span if span else 0,
        "p429": _p429(tot_429, tot_att),
        "rate_ok_band": rate_ok,
        "per_acct": per_acct, "per_acct_region": per_acct_region,
        "region_attr": region_attr,
        "concentration_max_region_share": concentration,
        "region_p429_cv": uniform_cv,
        "regions_with_429": regions_with_429,
        "series_30s": series,
        "err_mix": dict(sorted(err_mix.items(), key=lambda kv: -kv[1])[:10]),
    }
    return out


def run_arm(arm, accts, mult=1.0, regions=None, model=None, ramp_s=None, obs_s=None, cool_s=None):
    regions = list(regions or R.REGIONS8)
    model = model or MODEL_OPUS
    ramp_s = RAMP_S if ramp_s is None else int(ramp_s)
    obs_s = OBS_S if obs_s is None else int(obs_s)
    cool_s = COOL_S if cool_s is None else int(cool_s)
    rate = R0 * mult
    rate_cell = rate / max(1, len(regions))
    t_arm = time.time()
    t_on = t_arm + ramp_s
    t_end = t_on + obs_s
    log("ARM %s start mult=%.2f regions=%d model=%s rate_cell=%.3f att/s t_on=+%ds obs=%ds" % (
        arm, mult, len(regions), model, rate_cell, ramp_s, obs_s))
    R.PARSE_SUBMIT["fn"] = _submit_hook
    buckets = {(a, reg): Bucket(rate_cell) for a in accts for reg in regions}
    threads = []
    for a in accts:
        for reg in regions:
            for lane in range(LANES):
                th = threading.Thread(target=lane_worker, args=(
                    a, reg, lane, buckets[(a, reg)], arm, model, t_end, t_arm, ramp_s))
                th.daemon = True
                threads.append(th)
    for th in threads:
        th.start()
    while time.time() < t_end:
        if R.STOP.is_set():
            break
        time.sleep(min(5.0, max(0.2, t_end - time.time())))
    for th in threads:
        th.join(timeout=5.0)
    drain = drain_parses(120.0)
    R.PARSE_SUBMIT["fn"] = None
    cool_end = time.time() + cool_s
    while time.time() < cool_end and not R.STOP.is_set():
        time.sleep(min(5.0, max(0.2, cool_end - time.time())))
    res = summarize_arm(arm, accts, mult, regions, model, t_arm, t_on, t_end, drain, obs_s)
    res["cool_s"] = cool_s
    log("ARM %s done att=%d ok=%d p429=%s att/s=%.2f (nominal %.2f) band=%s" % (
        arm, res["attempts"], res["ok"], res["p429"], res["att_per_s"], rate, res["rate_ok_band"]))
    return res


# ---------------- gates ----------------
def _s0_parallel(accts):
    rows = {}
    lock = threading.Lock()

    def work(a):
        r = R.s0(a)
        r["stage"] = "S0"
        R.emit("gate.jsonl", r)
        with lock:
            rows[a] = r

    ths = [threading.Thread(target=work, args=(a,)) for a in accts]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=60)
    return rows


def _s05_gate(accts):
    passed = {}
    lock = threading.Lock()

    def work(a):
        ok = False
        last = None
        for i in range(GATE_ATTEMPTS):
            if R.STOP.is_set():
                break
            row = R.fire_one(a, "us-east-1", MODEL_OPUS, "S05-%s-%d" % (a[-4:], i))
            row["stage"] = "S0.5"
            row["acct"] = a
            last = row
            if row.get("status") == 200 and int(row.get("chars") or 0) > 0:
                ok = True
                break
            time.sleep(GATE_SPACING)
        if last is None:
            last = {"stage": "S0.5", "acct": a, "status": 0, "chars": 0, "events": 0,
                    "via": "none", "err": "no attempt", "ts": R.iso()}
        last["ok"] = bool(ok)
        R.emit("gate.jsonl", last)
        if ok:
            with lock:
                passed[a] = last

    ths = [threading.Thread(target=work, args=(a,)) for a in accts]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=180)
    return passed


def _cold_region(hot_summary):
    ra = hot_summary.get("region_attr") or {}
    with429 = [r for r in ra if (ra[r].get("n429") or 0) > 0]
    if not with429:
        return "us-west-2", None
    cands = sorted(with429, key=lambda r: (ra[r]["p429"], -ra[r]["attempts"]))
    return cands[0], ra[cands[0]]["p429"]


def _prof_test(acct, region, alias):
    R.PARSE_SUBMIT["fn"] = None
    row = R.fire_one(acct, region, alias, "PROF-%s" % alias[:2])
    row["stage"] = "PROF_TEST"
    row["alias"] = alias
    row["region"] = region
    R.emit("gate.jsonl", row)
    return row


# ---------------- fire main ----------------
def fire_main():
    t_fire_start = time.time()
    if not _DRYFIRE_MODE["on"]:
        _dp = os.path.join(R.OUT_DIR, "selftest_dryfire.json")
        if not os.path.exists(_dp):
            raise SystemExit("DRYFIRE_MISSING: run `selftest` + `dryfire` before fire")
        try:
            _dj = json.load(open(_dp))
        except Exception as _e:
            raise SystemExit("DRYFIRE_BAD_JSON: %s" % _e)
        if not _dj.get("all_pass"):
            raise SystemExit("DRYFIRE_FAILED: refusing to fire")
        log("DRYFIRE_GATE OK checks=%d" % len(_dj.get("checks") or []))
    accts = [a for a, _, _ in R.ROSTER]
    R.load_creds()
    R.precreate_clients()
    log("FIRE_START accts=%d regions=%d r0=%.2f lanes=%d budget=%ds" % (
        len(accts), len(R.REGIONS8), R0, LANES, TIME_BUDGET))
    if R.SYNC_T0 > 0:
        wait = R.SYNC_T0 - time.time()
        log("WAIT_SYNC_T0 delta=%.1fs" % wait)
        while time.time() < R.SYNC_T0 - 0.05:
            if R.STOP.is_set():
                break
            time.sleep(min(5.0, max(0.05, R.SYNC_T0 - time.time())))
    log("T0_NOW")

    s0rows = _s0_parallel(accts)
    s0_ok = [a for a in accts if s0rows.get(a, {}).get("ok")]
    passed = _s05_gate(s0_ok)  # dict {acct: last_row}; 775116 regression was `passed, _ =` here
    q_ok = [a for a in accts if a in passed]
    gates_ok = (len(s0_ok) == 3 and len(q_ok) == 3)
    log("GATES s0=%d/3 s05=%d/3 ok=%s" % (len(s0_ok), len(q_ok), gates_ok))

    def budget_left():
        return TIME_BUDGET - (time.time() - t_fire_start)

    arms = []
    notes = []
    device_notes = []
    cold_region = None
    cold_p = None
    prof = {
        "global_alias": {"fired": False, "verdict": "UNTESTED",
                         "reason": "routing may include AP regions; risk discipline -> no fire"},
    }
    if not gates_ok:
        device_notes.append("GATE_FAIL s0=%d/3 s05=%d/3" % (len(s0_ok), len(q_ok)))
    else:
        a_ctx = run_arm("A_ctx", q_ok, mult=2.0, regions=R.REGIONS8)
        arms.append(a_ctx)
        a_hot = run_arm("A_hot", q_ok, mult=3.0, regions=R.REGIONS8)
        arms.append(a_hot)
        cold_region, cold_p = _cold_region(a_hot)
        log("B1_REGION %s hot_p429=%s" % (cold_region, cold_p))
        b1 = run_arm("B1", q_ok, mult=1.0, regions=[cold_region])
        arms.append(b1)
        if budget_left() >= 420:
            b2 = run_arm("B2", q_ok, mult=2.0, regions=[cold_region])
            arms.append(b2)
        else:
            notes.append("B2_SKIPPED budget_left=%.0fs" % budget_left())
            log("B2_SKIPPED budget_left=%.0fs" % budget_left())
        # optional inference-profile alias probe (reduced window)
        if budget_left() >= 260:
            try:
                t_us = _prof_test(q_ok[0], "us-east-1", MODEL_PROF_US)
                t_eu = _prof_test(q_ok[0], "eu-west-1", MODEL_PROF_EU)
                prof["us_alias_test"] = {"status": t_us.get("status"), "chars": t_us.get("chars"),
                                         "via": t_us.get("via"), "err": (t_us.get("err") or "")[:200]}
                prof["eu_alias_test"] = {"status": t_eu.get("status"), "chars": t_eu.get("chars"),
                                         "via": t_eu.get("via"), "err": (t_eu.get("err") or "")[:200]}
                us_ok = t_us.get("status") == 200 and int(t_us.get("chars") or 0) > 0
                eu_ok = t_eu.get("status") == 200 and int(t_eu.get("chars") or 0) > 0
                if us_ok and budget_left() >= 220:
                    prof["arm"] = run_arm("PROF", q_ok, mult=1.0, regions=["us-east-1"],
                                          model=MODEL_PROF_US, ramp_s=30, obs_s=120, cool_s=20)
                    prof["arm"]["note"] = "reduced window 30/120/20; profile alias us. @1xR0"
                elif eu_ok and budget_left() >= 220:
                    prof["arm"] = run_arm("PROF", q_ok, mult=1.0, regions=["eu-west-1"],
                                          model=MODEL_PROF_EU, ramp_s=30, obs_s=120, cool_s=20)
                    prof["arm"]["note"] = "reduced window 30/120/20; profile alias eu. @1xR0"
                else:
                    prof["arm"] = None
                    prof["verdict"] = "UNTESTED" if not (us_ok or eu_ok) else "SKIPPED_BUDGET"
                prof["status"] = "FIRED" if prof.get("arm") else prof.get("verdict", "UNTESTED")
            except Exception as e:
                prof["error"] = str(e)[:300]
                prof["status"] = "ERROR"
                log("PROF_ERR %s" % str(e)[:200])
        else:
            prof["verdict"] = "UNTESTED"
            prof["status"] = "SKIPPED_BUDGET"

    device_blocked = bool(device_notes)
    for a in arms:
        if not a.get("rate_ok_band"):
            device_blocked = True
            device_notes.append("RATE_OUT_OF_BAND %s att/s=%.3f nominal=%.3f" % (
                a.get("arm"), a.get("att_per_s", 0), a.get("nominal_att_per_s_per_acct", 0)))
    final = {
        "tag": TAG, "intent": INTENT, "ts": R.iso(), "t_fire_start": t_fire_start,
        "t_fire_end": time.time(), "budget_left_s": round(budget_left(), 1),
        "body_sha12": R.BODY_SHA256[:12], "r0": R0, "lanes": LANES,
        "ramp_s": RAMP_S, "obs_s": OBS_S, "cool_s": COOL_S,
        "parse_workers": PARSE_WORKERS, "regions": R.REGIONS8,
        "roster_sha12": R.s12(json.dumps([[a, ak, sk] for a, ak, sk in R.ROSTER])),
        "roster": [[a, R.s12(ak), R.s12(sk)] for a, ak, sk in R.ROSTER],
        "gate": {"s0_ok": s0_ok, "s05_ok": q_ok, "gates_ok": gates_ok},
        "arms": arms, "cold_region": cold_region, "cold_region_hot_p429": cold_p,
        "prof": prof,
        "device_blocked": device_blocked, "device_notes": device_notes, "notes": notes,
        "fired_total": R.FIRED["n"],
    }
    R.emit(FINAL_NAME, final)
    log("FINAL_WRITTEN %s device_blocked=%s fired=%d" % (FINAL_NAME, device_blocked, R.FIRED["n"]))
    return final


# ---------------- rate selftest (dry: no AWS; same pacer/bucket/emit path) ----------------
def _dry_tier(label, mult, accts, regions, dur=18.0):
    rate_cell = R0 * mult / max(1, len(regions))
    t0 = time.time()
    t_end = t0 + dur
    buckets = {(a, reg): Bucket(rate_cell) for a in accts for reg in regions}

    def dw(a, reg):
        bucket = buckets[(a, reg)]
        while time.time() < t_end:
            if not bucket.acquire(t_end):
                break
            row = {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": a, "region": reg,
                   "status": 200, "chars": 16000, "events": 2, "phase": "obs",
                   "lane": 0, "model": "dry", "arm": "dry_" + label}
            R.emit("fires_dry_%s.jsonl" % R.safe_name(label), row)
    ths = []
    for a in accts:
        for reg in regions:
            th = threading.Thread(target=dw, args=(a, reg))
            th.daemon = True
            ths.append(th)
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=dur + 10)
    rows = R.read_jsonl("dry_" + label)
    per = {}
    for a in accts:
        rr = [r for r in rows if r.get("acct") == a]
        if len(rr) >= 2:
            ts = [r["t_epoch"] for r in rr]
            span = max(0.5, max(ts) - min(ts))
            per[a] = len(rr) / span
    vals = list(per.values())
    med = statistics.median(vals) if vals else 0.0
    nominal = R0 * mult
    ratio = med / nominal if nominal else 0
    ok = bool(vals) and abs(ratio - 1.0) <= 0.15
    return {"tier": label, "mult": mult, "regions": len(regions), "nominal": nominal,
            "median_att_per_s": med, "ratio": ratio, "ok": ok, "per_acct": per}


def selftest_rate():
    accts = [a for a, _, _ in R.ROSTER]
    tiers = [
        ("D2", 2.0, accts, R.REGIONS8),
        ("D3", 3.0, accts, R.REGIONS8),
        ("D1s", 1.0, accts, ["us-west-2"]),
        ("D2s", 2.0, accts, ["us-west-2"]),
    ]
    out = []
    allok = True
    for label, mult, accs, regs in tiers:
        r = _dry_tier(label, mult, accs, regs)
        out.append(r)
        log("DRY %s nominal=%.2f med=%.2f ratio=%.3f ok=%s" % (
            label, r["nominal"], r["median_att_per_s"], r["ratio"], r["ok"]))
        allok = allok and r["ok"]
    R.emit("selftest_rate.json", {"tiers": out, "all_ok": allok, "ts": R.iso()})
    return allok, out



# ---------------- dry-fire (mock AWS plane; must pass before dispatch) ----------------
_DRYFIRE_MODE = {"on": False}


def dryfire():
    """Offline end-to-end regression: execute EVERY arm code path with a mocked AWS plane.

    775116 regression: `passed, _ = _s05_gate(s0_ok)` unpacked a 3-key dict as a 2-tuple
    (ValueError at T0+18s, zero arms executed). The old selftest never executed fire_main,
    so it could not catch it. This dry-fire mocks S0 / S0.5 / EventStream (mock responses
    are fed through the REAL async parse pool + emit path), runs fire_main with 1s/2s/0s
    windows so A_ctx -> A_hot -> B1 -> B2 -> PROF all execute, then asserts: no exception,
    gates 3/3 + 3/3, >=1 emitted row per arm, FINAL written, ASCII-safe artifact names.
    Writes selftest_dryfire.json; fire_main refuses to run unless all_pass=true.
    """
    global RAMP_S, OBS_S, COOL_S, LANES, TIME_BUDGET
    real_out = R.OUT_DIR
    real_run_arm = globals()["run_arm"]
    dry_out = real_out + "_dryfire"
    R.OUT_DIR = dry_out
    os.makedirs(dry_out, exist_ok=True)
    for fn in os.listdir(dry_out):
        try:
            os.remove(os.path.join(dry_out, fn))
        except OSError:
            pass
    _init_parse_pool(8)

    MOCK_RESP = {"optimizedPrompt": [
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "DRY" * 60}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "DRY" * 60}}}},
    ]}

    def m_load_creds():
        return [{"acct": a, "ak": "DRYAK", "sk": "DRYSK", "grp": R.GRP[a]} for a, _, _ in R.ROSTER]

    def m_noop():
        return None

    def m_s0(acct):
        return {"ts": R.iso(), "stage": "S0", "acct": acct, "status": 200, "account": acct,
                "arn": "arn:aws:iam::%s:user/dry" % acct, "userid": "AROADRY:dry",
                "ok": True, "err": ""}

    def m_fire_one(acct, region, model, nonce):
        return {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct, "region": region,
                "model": model, "nonce": nonce, "status": 200, "chars": 16000, "events": 2,
                "via": "textPrompt", "lat": 0.01, "err": "", "reqid": "dry",
                "head": "D" * 80, "tail": "D" * 80}

    def m_fire_head(acct, region, model, nonce, extra=None):
        row = {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct, "region": region,
               "model": model, "nonce": nonce, "status": 200, "chars": 0, "events": 0,
               "lat": 0.01, "err": "", "reqid": "dry", "head": "", "tail": "",
               "raw_head": "", "body_sha": "dry", "body_label": "B16", "body_chars": 16000,
               "via": "none"}
        if extra:
            row.update(extra)
        with R.LOCK:
            R.FIRED["n"] += 1
        fn = R.PARSE_SUBMIT.get("fn")
        if fn is not None:
            fn(row, MOCK_RESP)
            return None
        chars, events, text, _raw = R.parse_op_stream(MOCK_RESP)
        row.update({"chars": chars, "events": events, "via": "textPrompt",
                    "head": text[:80], "tail": text[-80:]})
        return row

    def m_run_arm(arm, accts, mult=1.0, regions=None, model=None,
                  ramp_s=None, obs_s=None, cool_s=None):
        # code-path regression: clamp windows, timing is covered by selftest_rate
        return real_run_arm(arm, accts, mult=mult, regions=regions, model=model,
                            ramp_s=1, obs_s=2, cool_s=0)

    old = (R.load_creds, R.precreate_clients, R.s0, R.fire_one, R.fire_head)
    R.load_creds, R.precreate_clients, R.s0, R.fire_one, R.fire_head = (
        m_load_creds, m_noop, m_s0, m_fire_one, m_fire_head)
    globals()["run_arm"] = m_run_arm
    orig = (RAMP_S, OBS_S, COOL_S, LANES, TIME_BUDGET)
    RAMP_S, OBS_S, COOL_S, LANES, TIME_BUDGET = 1, 2, 0, 2, 3000
    _DRYFIRE_MODE["on"] = True
    checks = []
    final = None
    exc = ""
    try:
        final = fire_main()
    except BaseException as e:
        exc = "%s: %s" % (type(e).__name__, str(e)[:400])
        log("DRYFIRE_EXC " + exc)
    finally:
        _DRYFIRE_MODE["on"] = False
        RAMP_S, OBS_S, COOL_S, LANES, TIME_BUDGET = orig
        globals()["run_arm"] = real_run_arm
        R.load_creds, R.precreate_clients, R.s0, R.fire_one, R.fire_head = old
        R.PARSE_SUBMIT["fn"] = None

    def chk(name, cond, detail=""):
        checks.append({"check": name, "ok": bool(cond), "detail": str(detail)[:300]})
        log("DRYFIRE_%s %s %s" % (name, "OK" if cond else "FAIL", str(detail)[:160]))

    chk("no_exception", not exc, exc)
    if final:
        chk("gates_ok", final.get("gate", {}).get("gates_ok") is True, final.get("gate"))
        arm_names = [a.get("arm") for a in (final.get("arms") or [])]
        for want in ("A_ctx", "A_hot", "B1", "B2"):
            chk("arm_" + want, want in arm_names, arm_names)
        chk("arm_PROF", bool((final.get("prof") or {}).get("arm")),
            (final.get("prof") or {}).get("status"))
        chk("final_written", os.path.exists(os.path.join(dry_out, FINAL_NAME)), FINAL_NAME)
        for want in ("A_ctx", "A_hot", "B1", "B2", "PROF"):
            n = len(R.read_jsonl(R.safe_name(want)))
            chk("rows_" + want, n >= 1, "rows=%d" % n)
        gp = os.path.join(dry_out, "gate.jsonl")
        grows = []
        if os.path.exists(gp):
            for line in open(gp):
                if line.strip():
                    grows.append(json.loads(line))
        s0n = sum(1 for r in grows if r.get("stage") == "S0" and r.get("ok"))
        s05n = sum(1 for r in grows if r.get("stage") == "S0.5" and r.get("ok"))
        chk("gate_rows", s0n >= 3 and s05n >= 3, "S0=%d S0.5=%d" % (s0n, s05n))
    names_ok, bad = R.selftest_artifact_names()
    chk("artifact_names_ascii", names_ok, bad)
    all_pass = bool(checks) and all(c["ok"] for c in checks)
    R.OUT_DIR = real_out
    report = {"ts": R.iso(), "intent": INTENT, "all_pass": all_pass, "checks": checks,
              "dry_out": dry_out, "final_device_blocked": (final or {}).get("device_blocked"),
              "windows": "1s ramp / 2s obs / 0s cool (code-path regression, not timing)"}
    R.emit("selftest_dryfire.json", report)
    log("DRYFIRE_ALL_PASS" if all_pass else "DRYFIRE_FAILED")
    return all_pass


# ---------------- main ----------------
def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if cmd == "selftest":
        _init_parse_pool(PARSE_WORKERS)
        base_ok = R.selftest_base()
        log("SELFTEST_BASE %s" % ("OK" if base_ok else "FAIL"))
        rate_ok, tiers = selftest_rate()
        names_ok, bad = R.selftest_artifact_names()
        log("SELFTEST_ARTIFACT_NAMES_OK" if names_ok else "SELFTEST_ARTIFACT_NAMES_FAIL %s" % bad)
        log("SELFTEST_RATE %s" % ("OK" if rate_ok else "FAIL"))
        if not (base_ok and rate_ok and names_ok):
            raise SystemExit("SELFTEST_FAIL")
        log("SELFTEST_OK")
    elif cmd == "preflight":
        R.preflight()
    elif cmd == "dryfire":
        ok = dryfire()
        if not ok:
            raise SystemExit("DRYFIRE_FAIL")
    elif cmd == "fire":
        fire_main()
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
