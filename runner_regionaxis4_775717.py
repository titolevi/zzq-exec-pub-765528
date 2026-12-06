#!/usr/bin/env python3
"""REGIONAXIS4 runner (intent 775717): region-set expansion + account-level total cap.

Arms
  survey   : opus-5-5 availability, one fire per (acct,region) over 10 candidate non-AP
             regions + the existing 8; classifies 200 / 400 Model-not-found / other.
  A_full4  : all common-available regions @4xR0 per account (per-cell = 4*R0/N_avail)
  A_cell074: same region set with per-cell rate pinned to 0.7425 (= 2*R0/8); skipped when
             it equals 4xR0 within 2% (N_avail == 16)
  A_full5  : if A_full4 (and A_cell074 when run) show 0x429 -> @5xR0 per account
  R2_<r>   : per-region small window at 0.7425 att/s/cell (RAMP 10 / OBS 60 / COOL 3)
  R2T_1p0  : 1-2 new regions at 1.0 att/s/cell to refine the per-region cap
  PROF     : global. inference-profile alias single-region small window (us-east-1)
Gates: S0 3/3 STS Account exact match; S0.5 3/3 OP-200 16K (chars>0 via=textPrompt no throttle).
"""
import json
import math
import os
import re
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import runner_regionaxis4_base_775717 as R

INTENT = R.INTENT
TAG = R.TAG
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_regionaxis4_775717.json"

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_GLOBAL = "global.anthropic.claude-opus-5-5"

R0 = float(os.environ.get("REGIONAXIS_R0", "2.97"))
LANES = int(os.environ.get("REGIONAXIS_LANES", "6"))
RAMP_S = int(os.environ.get("REGIONAXIS_RAMP", "60"))
OBS_S = int(os.environ.get("REGIONAXIS_OBS", "240"))
COOL_S = int(os.environ.get("REGIONAXIS_COOL", "30"))
TIME_BUDGET = int(os.environ.get("REGIONAXIS_TIME_BUDGET", "4800"))
PARSE_WORKERS = int(os.environ.get("REGIONAXIS_PARSE_WORKERS", "384"))
GATE_ATTEMPTS = int(os.environ.get("REGIONAXIS_GATE_ATTEMPTS", "4"))
GATE_SPACING = float(os.environ.get("REGIONAXIS_GATE_SPACING", "10"))
CELL_SAFE = float(os.environ.get("REGIONAXIS_CELL_SAFE", "0.7425"))
R2_RAMP = int(os.environ.get("REGIONAXIS_R2_RAMP", "10"))
R2_OBS = int(os.environ.get("REGIONAXIS_R2_OBS", "60"))
R2_COOL = int(os.environ.get("REGIONAXIS_R2_COOL", "3"))
R2T_RAMP = int(os.environ.get("REGIONAXIS_R2T_RAMP", "10"))
R2T_OBS = int(os.environ.get("REGIONAXIS_R2T_OBS", "45"))
R2T_COOL = int(os.environ.get("REGIONAXIS_R2T_COOL", "3"))
PROF_RAMP = int(os.environ.get("REGIONAXIS_PROF_RAMP", "20"))
PROF_OBS = int(os.environ.get("REGIONAXIS_PROF_OBS", "60"))
PROF_COOL = int(os.environ.get("REGIONAXIS_PROF_COOL", "10"))

EXISTING = list(R.REGIONS8)
NEW_REGIONS = ["us-west-1", "ca-west-1", "eu-north-1", "eu-south-1", "eu-south-2",
               "me-central-1", "me-south-1", "af-south-1", "il-central-1", "mx-central-1"]
SURVEY_REGIONS = EXISTING + NEW_REGIONS

_DRYFIRE_MODE = False
_T0 = [time.time()]


def budget_left():
    return TIME_BUDGET - (time.time() - _T0[0])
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
    rate_ok = bool(span and abs((tot_att / span) / max(1, len(accts)) / nominal - 1.0) <= 0.20)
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


# ---------------- arm 1: region availability survey ----------------
def survey_regions(accts):
    R.PARSE_SUBMIT["fn"] = None
    rows, lock = [], threading.Lock()

    def work(a, reg):
        row = R.fire_one(a, reg, MODEL_OPUS, "AV-%s" % reg)
        row.update({"stage": "AVAIL", "acct": a, "region": reg})
        with lock:
            rows.append(row)
        R.emit("gate.jsonl", row)

    t0 = time.time()
    for reg in SURVEY_REGIONS:
        ths = [threading.Thread(target=work, args=(a, reg)) for a in accts]
        for th in ths:
            th.start()
        for th in ths:
            th.join(timeout=30)
        time.sleep(0.15)

    avail = {a: [] for a in accts}
    detail = []
    for reg in SURVEY_REGIONS:
        per = {}
        for a in accts:
            rr = [r for r in rows if r.get("acct") == a and r.get("region") == reg]
            r = rr[0] if rr else None
            if r is None:
                per[a] = {"status": None, "chars": 0, "err": "no_row"}
                continue
            ch = int(r.get("chars") or 0)
            if r.get("status") == 200 and ch > 0:
                per[a] = {"status": 200, "chars": ch, "err": ""}
                avail[a].append(reg)
            else:
                per[a] = {"status": r.get("status"), "chars": ch,
                          "err": (r.get("err") or "")[:160]}
        detail.append({"region": reg, "new": reg in NEW_REGIONS, "per_acct": per})

    common = [reg for reg in SURVEY_REGIONS if all(reg in avail[a] for a in accts)]
    summary = {
        "stage": "SURVEY", "ts": R.iso(), "elapsed_s": round(time.time() - t0, 1),
        "regions_surveyed": SURVEY_REGIONS, "n_surveyed": len(SURVEY_REGIONS),
        "detail": detail,
        "avail_by_acct": {a: avail[a] for a in accts},
        "n_avail_by_acct": {a: len(avail[a]) for a in accts},
        "avail_common": common, "n_avail": len(common),
        "new_avail": [r for r in common if r in NEW_REGIONS],
        "new_unavail": [r for r in NEW_REGIONS if r not in common],
    }
    R.emit("survey.json", summary)
    log("SURVEY done: n_avail=%d common=%s" % (len(common), ",".join(common)))
    return summary, avail, common


# ---------------- gates ----------------
def _s0_parallel(accts):
    out, lock = {}, threading.Lock()

    def work(a):
        try:
            meta = R.s0(a)
        except Exception as e:
            meta = {"acct": a, "ok": False, "err": "%s:%s" % (type(e).__name__, str(e)[:160])}
        with lock:
            out[a] = meta
        R.emit("gate.jsonl", {"stage": "S0", "acct": a, "ok": bool(meta.get("ok")),
                              "account": meta.get("account"), "err": meta.get("err", "")})

    ths = [threading.Thread(target=work, args=(a,)) for a in accts]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=45)
    return out


def _s05_gate(accts, model=MODEL_OPUS, region="us-east-1"):
    res, lock = {}, threading.Lock()

    def work(a):
        ok, last = False, {}
        for k in range(GATE_ATTEMPTS):
            last = R.fire_one(a, region, model, "S05-%d" % k)
            txt = (last.get("err") or "") + (last.get("raw_head") or "")
            if (last.get("status") == 200 and int(last.get("chars") or 0) > 0
                    and "ThrottlingException" not in txt):
                ok = True
                break
            if GATE_SPACING and k < GATE_ATTEMPTS - 1:
                time.sleep(GATE_SPACING)
        with lock:
            res[a] = {"ok": ok, "last": last}
        R.emit("gate.jsonl", {"stage": "S0.5", "acct": a, "region": region, "ok": ok,
                              "status": last.get("status"), "chars": last.get("chars"),
                              "err": (last.get("err") or "")[:160], "reqid": last.get("reqid")})

    ths = [threading.Thread(target=work, args=(a,)) for a in accts]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=60 + GATE_ATTEMPTS * (GATE_SPACING + 10))
    return res


def slim(s):
    keys = ("arm", "n", "mult", "regions", "model", "rate_cell", "nominal_att_per_s_per_acct",
            "attempts", "ok", "n429", "chars", "att_per_s", "ok_per_s", "chars_per_s",
            "p429", "rate_ok_band", "per_acct", "region_attr", "regions_with_429",
            "region_p429_cv", "concentration_max_region_share", "series_30s", "err_mix",
            "ramp_s", "obs_s", "cool_s", "drain_ok")
    return {k: s.get(k) for k in keys}


def artifact_authenticity(auth_dir, expected_accts, t0_epoch):
    """FIX-3 (REGIONAXIS4 / #775657): artifact authenticity gate. Every row carrying
    'acct' must belong to the roster; every row carrying 'nonce' must be a real fire
    (nonce not dry/empty) with t_epoch >= T0-5s. Mock/dryfire artifacts must be REJECTED
    so they can never be judged as REGIONS_xN (the #775657 false-positive trap)."""
    reasons = []
    rows = 0
    for fn in sorted(os.listdir(auth_dir)):
        if not (fn.startswith("fires_") and fn.endswith(".jsonl")):
            continue
        p = os.path.join(auth_dir, fn)
        for line in open(p, encoding="utf-8", errors="replace"):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                reasons.append("bad_json:" + fn)
                continue
            rows += 1
            a = r.get("acct")
            if a is not None and str(a) not in expected_accts:
                reasons.append("acct_outside_roster:" + str(a))
            if "nonce" in r:
                n = str(r.get("nonce") or "")
                if (not n) or n.lower().startswith("dry"):
                    reasons.append("dry_nonce:" + fn)
                t = r.get("t_epoch")
                try:
                    t_ok = (t is not None) and (float(t) >= float(t0_epoch) - 5.0)
                except Exception:
                    t_ok = False
                if not t_ok:
                    reasons.append("stale_fire_ts:" + fn)
    if rows == 0:
        reasons.append("zero_rows")
    seen, out = set(), []
    for x in reasons:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return rows, out


def fire_main():
    global _T0
    os.makedirs(OUT_DIR, exist_ok=True)
    if R.SYNC_T0 and R.SYNC_T0 > R.now():
        while True:
            left = R.SYNC_T0 - R.now()
            if left <= 0:
                break
            print("FIRE_WAIT_T0 left=%.0f" % left, flush=True)
            time.sleep(min(300.0, max(1.0, left)))
    _T0[0] = time.time()
    R.PARSE_SUBMIT["fn"] = None
    # ---- FIX-1 (REGIONAXIS4 / #775657): production load_creds() returns list[dict]
    # ({"creds":[...]}); the old sorted(creds.keys()) crashed at T0+0.04s.
    creds = R.load_creds()
    accts = R.acct_keys(creds)
    shape_ok = (isinstance(creds, (list, dict)) and len(accts) > 0
                and len(accts) == len(R.CREDS) and set(accts) == set(R.CREDS))
    if not shape_ok:
        raise SystemExit("CREDS_SHAPE_FATAL n=%d cr=%d type=%s"
                         % (len(accts), len(R.CREDS), type(creds).__name__))
    log("CREDS_SHAPE_OK type=%s accts=%d" % (type(creds).__name__, len(accts)))
    # ---- FIX-3a (REGIONAXIS4 / #775657): never let stale dryfire mock rows ride into the
    # production artifact (the #775657 trap: dryfire wrote into the uploaded OUT_DIR).
    stale = []
    for _fn in sorted(os.listdir(OUT_DIR)):
        if _fn.startswith("fires_") or _fn.startswith("FINAL") or _fn == "survey.json":
            try:
                os.remove(os.path.join(OUT_DIR, _fn))
                stale.append(_fn)
            except OSError:
                pass
    if stale:
        log("FIRE_CLEAN_STALE n=%d" % len(stale))
    R.precreate_clients()
    notes, dev = [], []
    t_start = time.time()

    s0 = _s0_parallel(accts)
    s0_ok = {a: bool((s0.get(a) or {}).get("ok")) for a in accts}
    log("S0 %s" % json.dumps(s0_ok))

    s05, s05_ok = {}, {}
    survey = {"stage": "SKIPPED"}
    avail_regions, arms, r2, r2_skipped = [], [], [], []
    r2t, prof = None, {"verdict": "SKIPPED"}

    if all(s0_ok.values()):
        s05 = _s05_gate(accts)
        s05_ok = {a: bool((s05.get(a) or {}).get("ok")) for a in accts}
        log("S0.5 %s" % json.dumps(s05_ok))

    if all(s0_ok.values()) and all(s05_ok.values()):
        survey, _avail, avail_regions = survey_regions(accts)
        n_avail = len(avail_regions)

        if n_avail >= 1:
            if budget_left() > 430:
                arms.append(run_arm("A_full4", accts, 4.0, avail_regions))
            else:
                notes.append("A_full4 skipped: budget")

            mult_cell = CELL_SAFE * n_avail / R0
            if abs(mult_cell - 4.0) > 0.02:
                if budget_left() > 430:
                    arms.append(run_arm("A_cell074", accts, mult_cell, avail_regions))
                else:
                    notes.append("A_cell074 skipped: budget")
            else:
                notes.append("A_cell074 == A_full4 (n_avail=%d), skipped" % n_avail)

            clean_prior = all(a["p429"] == 0.0 for a in arms if a["arm"] in ("A_full4", "A_cell074"))
            if clean_prior and budget_left() > 430:
                arms.append(run_arm("A_full5", accts, 5.0, avail_regions))
            elif not clean_prior:
                notes.append("A_full5 skipped: prior full arm had 429")
            else:
                notes.append("A_full5 skipped: budget")

            for reg in avail_regions:
                if budget_left() < 520:
                    r2_skipped.append(reg)
                    continue
                r2.append(slim(run_arm("R2_" + reg, accts, CELL_SAFE / R0, [reg],
                                       ramp_s=R2_RAMP, obs_s=R2_OBS, cool_s=R2_COOL)))

            new_common = [r for r in avail_regions if r in NEW_REGIONS]
            picks = (new_common or avail_regions)[:2]
            if picks and budget_left() > 150:
                mt = len(picks) * 1.0 / R0
                r2t = slim(run_arm("R2T_1p0", accts, mt, picks,
                                   ramp_s=R2T_RAMP, obs_s=R2T_OBS, cool_s=R2T_COOL))
            else:
                notes.append("R2T skipped: budget/picks")

            if budget_left() > 100:
                test = []
                for a in accts:
                    row = R.fire_one(a, "us-east-1", MODEL_GLOBAL, "PROF-%s" % a[-4:])
                    row.update({"stage": "PROF_TEST", "acct": a, "region": "us-east-1"})
                    test.append(row)
                    R.emit("gate.jsonl", row)
                hit = [r for r in test if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
                if hit and budget_left() > 130:
                    s = run_arm("PROF", accts, 1.0, ["us-east-1"], model=MODEL_GLOBAL,
                                ramp_s=PROF_RAMP, obs_s=PROF_OBS, cool_s=PROF_COOL)
                    prof = {"verdict": "RUN", "arm": s, "test": test}
                else:
                    prof = {"verdict": "MODEL_NOT_FOUND" if test else "UNTESTED", "test": test}
            else:
                notes.append("PROF skipped: budget")

    # ---- FIX-3b (REGIONAXIS4): artifact authenticity gate on our own emitted rows ----
    auth_rows, auth_reasons = 0, []
    if not _DRYFIRE_MODE:
        auth_rows, auth_reasons = artifact_authenticity(OUT_DIR, set(accts), _T0[0])
        if auth_reasons:
            dev.append("authenticity:" + ";".join(auth_reasons[:5]))
    device_blocked = bool(dev) or not all(s0_ok.values()) or (bool(s05) and not all(s05_ok.values()))
    for a in arms:
        if a["arm"] in ("A_full4", "A_cell074") and not a["rate_ok_band"]:
            device_blocked = True
            dev.append("%s_rate_band att/s/acct=%.2f nominal=%.2f"
                       % (a["arm"], a["att_per_s"] / max(1, len(accts)), a["nominal_att_per_s_per_acct"]))
    if arms and all(a["attempts"] == 0 for a in arms):
        device_blocked = True
        dev.append("zero_attempts_in_all_full_arms")

    final = {
        "tag": TAG, "intent": INTENT, "ts": R.iso(),
        "t_start": round(t_start, 3), "elapsed_s": round(time.time() - t_start, 1),
        "budget_left_s": round(budget_left(), 1),
        "body_sha12": R.BODY_SHA256[:12], "r0": R0, "lanes": LANES,
        "ramp_s": RAMP_S, "obs_s": OBS_S, "cool_s": COOL_S, "cell_safe": CELL_SAFE,
        "model_opus": MODEL_OPUS, "model_global": MODEL_GLOBAL,
        "gates": {"S0": s0, "S0_ok": s0_ok, "S0.5_ok": s05_ok,
                  "S0.5": {a: {"ok": s05_ok.get(a), "last": (s05.get(a) or {}).get("last")}
                           for a in s05}},
        "survey": survey,
        "n_avail": len(avail_regions), "avail_regions": avail_regions,
        "arms": arms, "r2": r2, "r2_skipped": r2_skipped, "r2t": r2t, "prof": prof,
        "creds_shape_ok": shape_ok, "creds_shape_type": type(creds).__name__,
        "auth": {"rows": auth_rows, "reasons": auth_reasons[:10]},
        "device_blocked": device_blocked, "device_notes": dev, "notes": notes,
        "fired_total": R.FIRED["n"],
    }
    with open(os.path.join(OUT_DIR, FINAL_NAME), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    R.emit("FINAL_log.jsonl", {"stage": "FINAL", "device_blocked": device_blocked,
                               "n_avail": len(avail_regions), "fired_total": R.FIRED["n"],
                               "ts": R.iso()})
    log("FINAL written device_blocked=%s n_avail=%d fired=%d"
        % (device_blocked, len(avail_regions), R.FIRED["n"]))
    return final


def selftest_rate():
    checks = []
    for mult in (1.0, 2.0, 4.0, 5.0):
        b = Bucket(R0 * mult)
        b.take_initial = True
        b.acquire(time.time() + 3.0)
        t0 = time.time()
        n = 0
        while time.time() - t0 < 3.0:
            if not b.acquire(time.time() + 30.0):
                break
            n += 1
        span = time.time() - t0
        rate = n / span
        nominal = R0 * mult
        ratio = rate / nominal
        ok = 0.85 <= ratio <= 1.15
        checks.append(ok)
        print("SELFTEST_RATE mult=%.1f got=%.3f nominal=%.3f ratio=%.3f %s"
              % (mult, rate, nominal, ratio, "OK" if ok else "FAIL"))
    return all(checks)


def selftest_names_extra():
    bad = []
    for nm in ["A_full4", "A_cell074", "A_full5", "R2T_1p0", "R2_me-central-1", "survey"]:
        fn = "fires_%s.jsonl" % R.safe_name(nm)
        if not R.SAFE_NAME_RE.match(fn):
            bad.append((nm, fn))
    for nm, fn in bad:
        print("SELFTEST_NAMES bad=%s -> %s" % (nm, fn))
    return not bad


def dryfire():
    """FIX-2 (REGIONAXIS4 / #775657): dryfire must exercise the REAL production
    load_creds() path (list[dict] shape from a temporary fake secret file), never a
    monkey-patched dict. Plus legacy dict backward-compat regression, old-bug repro,
    and the FIX-3 authenticity-gate regression (mock rows must be rejected)."""
    global SURVEY_REGIONS, _DRYFIRE_MODE, RAMP_S, OBS_S, COOL_S, OUT_DIR
    global R2_RAMP, R2_OBS, R2_COOL, R2T_RAMP, R2T_OBS, R2T_COOL
    global PROF_RAMP, PROF_OBS, PROF_COOL, GATE_SPACING
    _DRYFIRE_MODE = True
    SURVEY_REGIONS = EXISTING[:2] + NEW_REGIONS[:2]
    RAMP_S, OBS_S, COOL_S = 1, 6, 0
    R2_RAMP, R2_OBS, R2_COOL = 1, 6, 0
    R2T_RAMP, R2T_OBS, R2T_COOL = 1, 6, 0
    PROF_RAMP, PROF_OBS, PROF_COOL = 1, 6, 0
    GATE_SPACING = 0
    fake_accts = ["111111111111", "222222222222", "333333333333"]
    fake_rows = [{"acct": a, "ak": "AKIA" + "X" * 16, "sk": "Y" * 40, "grp": "Q"}
                 for a in fake_accts]
    checks = []

    # dryfire output goes to a SEPARATE dir so it can never ride into the uploaded artifact
    dry_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "out_dry_regionaxis4_775717")
    if os.path.isdir(dry_dir):
        for _fn in os.listdir(dry_dir):
            try:
                os.remove(os.path.join(dry_dir, _fn))
            except OSError:
                pass
    os.makedirs(dry_dir, exist_ok=True)
    prod_dir = OUT_DIR
    old_sync_t0 = R.SYNC_T0
    R.SYNC_T0 = 0
    OUT_DIR = dry_dir
    R.OUT_DIR = dry_dir

    def _write_fake_secret(tag, payload):
        p = os.path.join(dry_dir, "fake_secret_%s.json" % tag)
        with open(p, "w", encoding="utf-8") as f:
            json.dump(payload, f)
        os.chmod(p, 0o600)
        return p

    def _read(p):
        with open(p, encoding="utf-8") as f:
            return f.read()

    old_env = os.environ.get(R.SECRET_ENV)
    old_creds = dict(R.CREDS)
    shape_checks = []
    try:
        # A) PRODUCTION shape: {"creds":[{acct,ak,sk,grp},...]} through the REAL load_creds()
        pA = _write_fake_secret("list", {"creds": fake_rows})
        os.environ[R.SECRET_ENV] = _read(pA)
        R.CREDS.clear()
        cA = R.load_creds()
        aA = R.acct_keys(cA)
        okA = (isinstance(cA, list) and aA == sorted(fake_accts)
               and set(R.CREDS) == set(fake_accts))
        # negative regression: the OLD buggy path creds.keys() must raise on list[dict]
        old_bug = False
        try:
            cA.keys()
        except AttributeError:
            old_bug = True
        # B) LEGACY dict shape {acct: {...}} must still pass (backward compat)
        pB = _write_fake_secret("dict", {a: {"ak": "AKIA" + "X" * 16, "sk": "Y" * 40, "grp": "Q"}
                                         for a in fake_accts})
        os.environ[R.SECRET_ENV] = _read(pB)
        R.CREDS.clear()
        cB = R.load_creds()
        aB = R.acct_keys(cB)
        aB2 = R.acct_keys({a: {} for a in fake_accts})  # direct dict shape
        okB = (aB == sorted(fake_accts) and aB2 == sorted(fake_accts)
               and set(R.CREDS) == set(fake_accts))
        shape_checks = [("shapeA_prod_list", okA, True, okA),
                        ("shapeA_old_bug_repro", old_bug, True, old_bug),
                        ("shapeB_legacy_dict", okB, True, okB)]
    finally:
        if old_env is None:
            os.environ.pop(R.SECRET_ENV, None)
        else:
            os.environ[R.SECRET_ENV] = old_env
        R.CREDS.clear()
        R.CREDS.update(old_creds)

    # FIX-3 regression: mock(dry-nonce) row rejected, real-shaped row accepted,
    # out-of-roster acct rejected.
    auth_dir = os.path.join(dry_dir, "auth_regress")
    os.makedirs(auth_dir, exist_ok=True)
    t0_fake = time.time() - 60

    def _auth_probe(row):
        with open(os.path.join(auth_dir, "fires_X.jsonl"), "w") as f:
            f.write(json.dumps(row) + "\n")
        return artifact_authenticity(auth_dir, set(fake_accts), t0_fake)

    _r1, reason1 = _auth_probe({"acct": "111111111111", "nonce": "dry", "t_epoch": t0_fake + 10})
    _r2, reason2 = _auth_probe({"acct": "111111111111", "nonce": "A_full4-1111-us-east-1-1",
                                "t_epoch": t0_fake + 10})
    _r3, reason3 = _auth_probe({"acct": "999999999999", "nonce": "X-1", "t_epoch": t0_fake + 10})
    auth_ok = bool(reason1) and not reason2 and bool(reason3)

    # --- run the real fire_main with the REAL load_creds(), list[dict] secret file ---
    pMain = _write_fake_secret("main", {"creds": fake_rows})
    os.environ[R.SECRET_ENV] = _read(pMain)
    R.CREDS.clear()

    def m_precreate():
        return None

    def m_s0(a, timeout=40):
        return {"acct": a, "status": 200, "ok": True, "account": a, "match": True,
                "note": "dryfire"}

    def m_fire_one(acct, region, model, tag, max_tokens=None, body=None, timeout=45):
        if model == MODEL_GLOBAL:
            return {"status": 400, "body": "model not found", "chars": 0,
                    "t_epoch": time.time()}
        if region == NEW_REGIONS[1]:
            return {"status": 400, "body": "model not found", "chars": 0,
                    "t_epoch": time.time()}
        return {"status": 200, "body": "x" * 40, "chars": 16000,
                "t_epoch": time.time(), "text": "x" * 40}

    def m_fire_head(region, model, tag, timeout=45):
        return {"status": 200, "body": ""}

    def m_mk_client(acct, region):
        return None

    old = (R.precreate_clients, R.s0, R.fire_one, R.fire_head, R.mk_client)
    R.precreate_clients, R.s0, R.fire_one, R.fire_head, R.mk_client = (
        m_precreate, m_s0, m_fire_one, m_fire_head, m_mk_client)
    try:
        final = fire_main()
    finally:
        R.precreate_clients, R.s0, R.fire_one, R.fire_head, R.mk_client = old
        if old_env is None:
            os.environ.pop(R.SECRET_ENV, None)
        else:
            os.environ[R.SECRET_ENV] = old_env
        R.CREDS.clear()
        R.CREDS.update(old_creds)
        R.SYNC_T0 = old_sync_t0
        R.OUT_DIR = prod_dir

    checks.append(("dry_n_avail", final.get("n_avail"), 3, final.get("n_avail") == 3))
    checks.append(("dry_avail_set", final.get("avail_regions"),
                   EXISTING[:2] + [NEW_REGIONS[0]],
                   (final.get("avail_regions") or []) == EXISTING[:2] + [NEW_REGIONS[0]]))
    names_arms = [a["arm"] for a in final["arms"]]
    checks.append(("dry_arms_full4_074_full5",
                   names_arms, ["A_full4", "A_cell074", "A_full5"],
                   all(x in names_arms for x in ["A_full4", "A_cell074", "A_full5"])))
    checks.append(("dry_r2_regions", len(final.get("r2") or {}), 3,
                   len(final.get("r2") or {}) == 3))
    checks.append(("dry_r2t", bool(final.get("r2t")), True, bool(final.get("r2t"))))
    checks.append(("dry_prof", (final.get("prof") or {}).get("verdict"), "MODEL_NOT_FOUND",
                   (final.get("prof") or {}).get("verdict") == "MODEL_NOT_FOUND"))
    checks.append(("dry_not_blocked", final.get("device_blocked"), False,
                   final.get("device_blocked") is False))
    checks.append(("dry_creds_shape_prod_list", final.get("creds_shape_ok"), True,
                   final.get("creds_shape_ok") is True))
    checks.append(("dry_creds_shape_type", final.get("creds_shape_type"), "list",
                   final.get("creds_shape_type") == "list"))
    checks.extend(shape_checks)
    checks.append(("dry_auth_gate_regression", auth_ok, True, auth_ok))

    names = sorted(os.listdir(dry_dir))
    names_ok = all(re.match(r"^[A-Za-z0-9._-]+$", n) for n in names)
    checks.append(("dry_names_ascii", names, True, names_ok))

    ok_all = 0
    for label, got, want, ok in checks:
        got_s = json.dumps(got)[:90]
        print("DRY %-28s got=%-32s want=%-20s %s" % (label, got_s, json.dumps(want)[:20],
                                                     "PASS" if ok else "FAIL"))
        ok_all += 1 if ok else 0
    # cleanup dry dir (must never be uploaded)
    import shutil as _sh
    _sh.rmtree(dry_dir, ignore_errors=True)
    OUT_DIR = prod_dir
    if ok_all == len(checks):
        print("DRYFIRE_ALL_PASS checks=%d files=%d" % (len(checks), len(names)))
    else:
        print("DRYFIRE_FAIL %d/%d" % (ok_all, len(checks)))
        raise SystemExit(1)


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(OUT_DIR, exist_ok=True)
    if cmd == "wait":
        R.wait_phase()
    elif cmd == "preflight":
        R.preflight()
    elif cmd == "selftest":
        ok = R.selftest_base()
        print("SELFTEST_BASE OK" if ok else "SELFTEST_BASE FAIL")
        ok_rate = selftest_rate()
        print("SELFTEST_RATE OK" if ok_rate else "SELFTEST_RATE FAIL")
        ok_names = selftest_names_extra()
        print("SELFTEST_ARTIFACT_NAMES_OK" if ok_names else "SELFTEST_ARTIFACT_NAMES_FAIL")
        if not (ok and ok_rate and ok_names):
            raise SystemExit(1)
        print("RUNNER_SELFTEST_OK")
    elif cmd == "dryfire":
        ok = dryfire()
        if not ok:
            raise SystemExit(1)
    elif cmd == "fire":
        fire_main()
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
