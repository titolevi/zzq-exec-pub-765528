#!/usr/bin/env python3
"""RATEAXIS runner (intent 774790): per-account rate ladder 1x/2x/3x/4x R0 @ N=3.

Fix vs PRODRECIPE (fact#774765): lane threads only wait for response HEADERS; the 16K
EventStream body is drained+parsed by a dedicated parser pool, so the per-cell bucket
keeps nominal pace even when 3 region paths stall ~20s on body reads (measured defect:
bursts at exact nominal interval then ~20s all-lane stalls, per-cell rate collapses to
~1xR0 for every tier -> RATE_LADDER_ALL_OUT_OF_BAND, a pure device artifact).

Arms: A1=1x, A2=2x, A3=3x, A4=4x R0 @ N=3 (Q3); optional B @ N=6, mult capped at 2x so
sum attempts (6*2.97*2=35.6/s) stays under the known single-runner ~41.5 att/s cap.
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
import runner_rateaxis_base_774790 as R

TAG = R.TAG
INTENT = R.INTENT
MODEL_OPUS = R.MODEL_OPUS
MODEL_FABLE = "anthropic.claude-fable-5-2"

R0 = float(os.environ.get("RATEAXIS_R0", "2.97"))
LANES = int(os.environ.get("RATEAXIS_LANES", "6"))
RAMP_S = int(os.environ.get("RATEAXIS_RAMP", "60"))
OBS_S = int(os.environ.get("RATEAXIS_OBS", "240"))
COOL_S = int(os.environ.get("RATEAXIS_COOL", "30"))
TIME_BUDGET = int(os.environ.get("RATEAXIS_TIME_BUDGET", "4000"))
PARSE_WORKERS = int(os.environ.get("RATEAXIS_PARSE_WORKERS", "384"))
GATE_ATTEMPTS = int(os.environ.get("RATEAXIS_GATE_ATTEMPTS", "4"))
GATE_SPACING = int(os.environ.get("RATEAXIS_GATE_SPACING", "10"))
FINAL_NAME = "FINAL_rateaxis_774790.json"

# measured body-read stall regions in PRODRECIPE R2/R3/R4 (fact#774765 re-analysis)
BAD_REGIONS = {"ca-central-1", "eu-central-1", "eu-west-1"}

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


# ---------------- async body drain ----------------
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
        R.emit("fires_%s.jsonl" % arm, row)
        with PLOCK:
            PENDING["n"] -= 1


def _submit_hook(row, resp):
    with PLOCK:
        PENDING["n"] += 1
    PARSE_POOL.submit(_parse_and_emit, row.get("arm", "?"), row.get("lane", 0), row, resp)


def drain_parses(label, max_wait=75.0):
    t0 = time.time()
    while time.time() - t0 < max_wait:
        with PLOCK:
            n = PENDING["n"]
        if n <= 0:
            return {"drained": True, "wait_s": round(time.time() - t0, 1), "pending": 0}
        time.sleep(1.0)
    with PLOCK:
        n = PENDING["n"]
    log("DRAIN %s partial pending=%d waited=%.0fs" % (label, n, time.time() - t0))
    return {"drained": False, "wait_s": round(time.time() - t0, 1), "pending": n}


# ---------------- gates ----------------
def s0_check(acct):
    row = R.s0(acct)
    R.emit("gate.jsonl", row)
    return row


def s0_parallel(accts):
    out = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(s0_check, a): a for a in accts}
        for f in as_completed_list(futs):
            a = futs[f]
            try:
                out[a] = f.result()
            except Exception as e:
                out[a] = {"ts": R.iso(), "stage": "S0", "acct": a, "status": 0,
                          "err": "EXC:" + str(e)[:300], "ok": False}
    return out


def as_completed_list(futs):
    from concurrent.futures import as_completed
    return as_completed(futs)


def gate_ok(row):
    return (row.get("status") == 200 and (row.get("chars") or 0) > 0
            and not (row.get("err") or "").startswith(("ERR_EVENT", "PARSE_ERR", "err_event"))
            and "Throttling" not in (row.get("err") or ""))


def s05_one(c):
    acct = c["acct"]
    rows = []
    for att in range(1, GATE_ATTEMPTS + 1):
        try:
            row = R.fire_head(acct, "us-east-1", MODEL_OPUS, "GATE-%s-%d" % (acct[-4:], att))
        except Exception as e:
            row = {"ts": R.iso(), "acct": acct, "region": "us-east-1", "status": 0,
                   "chars": 0, "events": 0, "err": "EXC:" + str(e)[:300],
                   "lat": 0.0, "via": "none", "t_epoch": time.time()}
        if row is None:  # PARSE_SUBMIT hook must be off for gates
            row = {"ts": R.iso(), "acct": acct, "region": "us-east-1", "status": 0,
                   "chars": 0, "events": 0, "err": "EXC:hook_on_during_gate",
                   "lat": 0.0, "via": "none", "t_epoch": time.time()}
        row["stage"] = "S0.5"
        row["attempt"] = att
        row["via"] = "textPrompt" if ((row.get("chars") or 0) > 0 and not
                                      (row.get("err") or "").startswith(
                                          ("ERR_EVENT", "PARSE_ERR", "err_event"))) else "none"
        R.emit("gate.jsonl", row)
        rows.append(row)
        log("S0.5 %s att=%d status=%s chars=%d events=%d via=%s err=%s" %
            (acct, att, row["status"], row.get("chars", 0), row.get("events", 0),
             row["via"], (row.get("err") or "")[:120]))
        if gate_ok(row):
            return acct, row, rows
        if att < GATE_ATTEMPTS:
            time.sleep(GATE_SPACING)
    return acct, None, rows


def s05_gate(creds):
    passed = {}
    allrows = []
    if not creds:
        return passed, allrows
    with ThreadPoolExecutor(max_workers=min(24, len(creds))) as ex:
        futs = [ex.submit(s05_one, c) for c in creds]
        for f in as_completed_list(futs):
            acct, row, rows = f.result()
            allrows.extend(rows)
            if row is not None:
                passed[acct] = row
    return passed, allrows


# ---------------- arms ----------------
def lane_worker(acct, region, lane, bucket, arm, model, t_end, t_arm, ramp_s):
    while not R.STOP.is_set() and time.time() < t_end:
        if not bucket.acquire(t_end):
            break
        phase = "ramp" if (time.time() - t_arm) < ramp_s else "obs"
        nonce = "%s-%s-%s-%d-%d" % (arm, acct[-4:], region[:2], lane,
                                    int(time.time() * 1000) % 1000000)
        try:
            row = R.fire_head(acct, region, model, nonce,
                              extra={"lane": lane, "phase": phase, "model": model})
        except Exception as e:
            row = {"ts": R.iso(), "acct": acct, "region": region, "status": 0,
                   "chars": 0, "events": 0, "err": "EXC:" + str(e)[:300],
                   "lat": 0.0, "t_epoch": time.time(), "via": "none"}
        if row is not None:  # sync path (hook off) -- not used in arms
            row["arm"] = arm
            row["lane"] = lane
            row["phase"] = phase
            row["model"] = model
            R.emit("fires_%s.jsonl" % arm, row)


def summarize_arm(arm, accts, mult, model, t_on, t_end, drain, obs_s):
    rows = R.read_jsonl(arm)
    obs = [r for r in rows if r.get("phase") == "obs" and (r.get("t_epoch") or 0) <= t_end + 0.5]
    span = float(obs_s)
    per = {}
    for a in accts:
        rr = [r for r in obs if r.get("acct") == a]
        att = len(rr)
        ok = sum(1 for r in rr if r.get("status") == 200 and (r.get("chars") or 0) > 0)
        err200 = sum(1 for r in rr if r.get("status") == 200 and (r.get("chars") or 0) == 0)
        th429 = sum(1 for r in rr if r.get("status") == 429)
        ise = sum(1 for r in rr if isinstance(r.get("status"), int) and r["status"] >= 500)
        other = att - ok - err200 - th429 - ise
        chars = sum((r.get("chars") or 0) for r in rr if r.get("status") == 200)
        per[a] = {
            "attempts": att, "ok200": ok, "err200_chars0": err200, "n429": th429,
            "ise5xx": ise, "other": other, "chars": chars,
            "attempts_per_s": round(att / span, 4) if span > 0 else 0,
            "ok_per_s": round(ok / span, 4) if span > 0 else 0,
            "chars_per_s": round(chars / span, 1) if span > 0 else 0,
            "p429": round(th429 / att, 4) if att else 0,
            "pise": round(ise / att, 4) if att else 0,
            "err_mix": sorted({(r.get("err") or "")[:80] for r in rr if r.get("err")})[:5],
        }
    per_ar = {}
    for a in accts:
        for reg in R.REGIONS8:
            rr = [r for r in obs if r.get("acct") == a and r.get("region") == reg]
            att = len(rr)
            if not att:
                continue
            ok = sum(1 for r in rr if r.get("status") == 200 and (r.get("chars") or 0) > 0)
            th429 = sum(1 for r in rr if r.get("status") == 429)
            ise = sum(1 for r in rr if isinstance(r.get("status"), int) and r["status"] >= 500)
            chars = sum((r.get("chars") or 0) for r in rr if r.get("status") == 200)
            per_ar["%s|%s" % (a, reg)] = {
                "attempts": att, "ok": ok, "n429": th429, "ise": ise, "chars": chars,
                "att_per_s": round(att / span, 3) if span > 0 else 0,
                "chars_per_s": round(chars / span, 1) if span > 0 else 0,
                "p429": round(th429 / att, 4) if att else 0}
    att_all = sum(v["attempts"] for v in per.values())
    ok_all = sum(v["ok200"] for v in per.values())
    th_all = sum(v["n429"] for v in per.values())
    ise_all = sum(v["ise5xx"] for v in per.values())
    chars_all = sum(v["chars"] for v in per.values())
    med_att_ps = statistics.median([v["attempts_per_s"] for v in per.values()]) if per else 0
    med_ok_ps = statistics.median([v["ok_per_s"] for v in per.values()]) if per else 0
    nominal = R0 * mult
    return {
        "arm": arm, "n": len(accts), "accts": list(accts), "model": model or MODEL_OPUS,
        "mult": mult, "lanes": LANES, "rate_cell": round(nominal / len(R.REGIONS8), 6),
        "nominal_attempts_per_s_per_acct": round(nominal, 3),
        "span_s": round(span, 1), "drain": drain,
        "fired_rows": len(rows), "obs_rows": len(obs),
        "attempts": att_all, "ok200": ok_all, "n429": th_all, "ise5xx": ise_all,
        "chars": chars_all,
        "attempts_per_s": round(att_all / span, 2) if span > 0 else 0,
        "attempts_per_s_per_acct": round(med_att_ps, 3),
        "ok_per_s": round(ok_all / span, 3) if span > 0 else 0,
        "ok_per_s_per_acct": round(med_ok_ps, 3),
        "chars_per_s": round(chars_all / span, 1) if span > 0 else 0,
        "chars_per_s_per_acct": round((chars_all / len(accts)) / span, 1) if (span > 0 and accts) else 0,
        "chars_per_fire": round(chars_all / ok_all, 1) if ok_all else 0,
        "p429": round(th_all / att_all, 4) if att_all else 0,
        "pise": round(ise_all / att_all, 4) if att_all else 0,
        "per_acct": per, "per_acct_region": per_ar,
        "rate_ok_band": bool(0.8 * nominal <= med_att_ps <= 1.2 * nominal) if per else False,
    }


def run_arm(arm, accts, mult=1.0, model=None, ramp_s=None, obs_s=None, cool_s=None):
    ramp_s = RAMP_S if ramp_s is None else ramp_s
    obs_s = OBS_S if obs_s is None else obs_s
    cool_s = COOL_S if cool_s is None else cool_s
    if not accts:
        return {"arm": arm, "n": 0, "error": "no_accounts"}
    rate_cell = (R0 * mult) / len(R.REGIONS8)
    t_arm = time.time()
    t_on = t_arm + ramp_s
    t_end = t_on + obs_s
    buckets = {}
    for a in accts:
        for reg in R.REGIONS8:
            buckets[(a, reg)] = Bucket(rate_cell)
    # async body path ON
    R.PARSE_SUBMIT["fn"] = _submit_hook
    threads = []
    for a in accts:
        for reg in R.REGIONS8:
            for lane in range(LANES):
                th = threading.Thread(target=lane_worker, daemon=True,
                                      args=(a, reg, lane, buckets[(a, reg)], arm, model,
                                            t_end, t_arm, ramp_s))
                th.start()
                threads.append(th)
    log("ARM %s START n=%d mult=%.2f model=%s lanes=%d rate_cell=%.5f nominal_per_acct=%.3f t_end=%s" %
        (arm, len(accts), mult, model or MODEL_OPUS, LANES, rate_cell, R0 * mult, R.iso(t_end)))
    while time.time() < t_end + cool_s and not R.STOP.is_set():
        time.sleep(2.0)
    for th in threads:
        th.join(timeout=25)
    R.PARSE_SUBMIT["fn"] = None
    drain = drain_parses(arm)
    log("ARM %s DONE fired_total=%d drain=%s" % (arm, R.FIRED["n"], json.dumps(drain)))
    return summarize_arm(arm, accts, mult, model, t_on, t_end, drain, obs_s)


# ---------------- selftest: pacer dry run (no AWS) ----------------
def _dry_tier(k, accts, dur=20.0):
    rate_cell = (R0 * k) / len(R.REGIONS8)
    t0 = time.time()
    t_end = t0 + dur
    buckets = {(a, reg): Bucket(rate_cell) for a in accts for reg in R.REGIONS8}
    ts = []
    lk = threading.Lock()
    pend = {"n": 0, "max": 0, "lock": threading.Lock()}

    def fake_body(reg):
        try:
            time.sleep(19.0 if reg in BAD_REGIONS else 0.4)
        finally:
            with pend["lock"]:
                pend["n"] -= 1

    def worker(a, reg, lane, bk):
        while time.time() < t_end:
            if not bk.acquire(t_end):
                break
            t = time.time()
            with lk:
                ts.append((a, t))
            time.sleep(0.30)  # simulated headers-only latency
            with pend["lock"]:
                pend["n"] += 1
                if pend["n"] > pend["max"]:
                    pend["max"] = pend["n"]
            th = threading.Thread(target=fake_body, args=(reg,), daemon=True)
            th.start()

    threads = []
    for a in accts:
        for reg in R.REGIONS8:
            for lane in range(LANES):
                th = threading.Thread(target=worker, daemon=True,
                                      args=(a, reg, lane, buckets[(a, reg)]))
                th.start()
                threads.append(th)
    for th in threads:
        th.join(timeout=10)
    per = {}
    for a in accts:
        v = sorted(t for x, t in ts if x == a)
        if len(v) >= 2:
            per[a] = len(v) / (v[-1] - v[0])
    med = statistics.median(per.values()) if per else 0
    nominal = R0 * k
    ratio = med / nominal if nominal else 0
    return {"k": k, "nominal_att_s_acct": round(nominal, 3),
            "measured_att_s_acct": round(med, 3), "ratio": round(ratio, 3),
            "max_pending_bodies": pend["max"], "fires": len(ts),
            "ok_15pct": bool(0.85 <= ratio <= 1.15)}


def selftest_rate():
    accts = [a for a, _, _ in R.ROSTER if R.GRP.get(a) == "Q"][:3]
    out = []
    for k in (1.0, 2.0, 3.0, 4.0):
        r = _dry_tier(k, accts)
        out.append(r)
        log("SELFTEST_RATE k=%.0f nominal=%.2f measured=%.2f ratio=%.3f pending_max=%d ok=%s" %
            (k, r["nominal_att_s_acct"], r["measured_att_s_acct"], r["ratio"],
             r["max_pending_bodies"], r["ok_15pct"]))
    return out


# ---------------- fire main ----------------
def fire_main():
    t_fire_start = time.time()
    R.load_creds()
    R.precreate_clients()
    for _ in range(4):
        left = R.SYNC_T0 - R.now()
        log("WAIT left=%.0f" % left)
        if left <= 5:
            break
        time.sleep(min(535.0, left))
    log("FIRE START tag=%s intent=%d body_sha=%s r0=%.2f lanes=%d" %
        (TAG, INTENT, R.BODY_SHA256[:12], R0, LANES))
    accts = [a for a, _, _ in R.ROSTER]
    s0rows = s0_parallel(accts)
    s0_ok = [a for a in accts if s0rows.get(a, {}).get("ok")]
    log("S0 ok=%d/%d" % (len(s0_ok), len(accts)))
    passed, gate_rows = s05_gate([{"acct": a} for a in s0_ok])
    log("S0.5 pass=%d/%d rows=%d" % (len(passed), len(s0_ok), len(gate_rows)))
    active = [a for a in accts if a in passed]
    q_all = [a for a, _, _ in R.ROSTER if R.GRP.get(a) == "Q"]
    q_ok = [a for a in q_all if a in passed]
    fp_ok = [a for a in active if a not in q_all]
    device_notes = []
    subs = []
    if len(q_ok) < 3:
        device_notes.append("Q3_PARTIAL:%d/3" % len(q_ok))
        for a in fp_ok:
            if len(q_ok) >= 3:
                break
            q_ok.append(a)
            fp_ok.remove(a)
            subs.append(a)
        if len(q_ok) < 3:
            device_notes.append("ACTIVE_LT3:%d" % len(q_ok))
    if subs:
        device_notes.append("Q3_SUBSTITUTED:" + ",".join(subs))

    arms = []
    skip_notes = []
    plan = [("A1", 1.0), ("A2", 2.0), ("A3", 3.0), ("A4", 4.0)]

    def budget_left():
        return TIME_BUDGET - (time.time() - t_fire_start)

    for arm, mult in plan:
        # A1-A4 are the experiment itself: never skip them (budget applies to B only)
        res = run_arm(arm, q_ok, mult=mult, model=MODEL_OPUS)
        arms.append(res)
        log("ARM %s SUMMARY att/acct=%.3f nominal=%.3f rate_ok=%s p429=%.2f%% chars/s=%.1f" %
            (arm, res.get("attempts_per_s_per_acct", 0), res.get("nominal_attempts_per_s_per_acct", 0),
             res.get("rate_ok_band"), 100.0 * res.get("p429", 0), res.get("chars_per_s", 0)))

    # optional B arm: N=6 linearity check at min(best_mult,2.0) so sum <= runner cap
    best_mult = 1.0
    for a in arms:
        if a.get("rate_ok_band") and a.get("p429", 1) <= 0.02:
            best_mult = max(best_mult, a.get("mult", 1.0))
    b_accts = q_ok + [a for a in fp_ok][:3]
    if budget_left() >= 450 and len(b_accts) >= 6:
        b_mult = min(best_mult, 2.0)
        res = run_arm("B", b_accts, mult=b_mult, model=MODEL_OPUS,
                      ramp_s=30, obs_s=150, cool_s=30)
        res["note"] = "linearity check at mult=min(best,2.0) to stay under single-runner cap"
        arms.append(res)
        log("ARM B SUMMARY att/acct=%.3f nominal=%.3f rate_ok=%s p429=%.2f%%" %
            (res.get("attempts_per_s_per_acct", 0), res.get("nominal_attempts_per_s_per_acct", 0),
             res.get("rate_ok_band"), 100.0 * res.get("p429", 0)))
    else:
        skip_notes.append("B:SKIP budget=%d active=%d" % (budget_left(), len(b_accts)))

    device_blocked = False
    rate_flags = {a.get("arm"): bool(a.get("rate_ok_band")) for a in arms}
    for nm, ok in rate_flags.items():
        if not ok:
            if nm == "B":
                device_notes.append("B_BAND_OFF(linearity arm, not device gate):%.2f" %
                                    next((a.get("attempts_per_s_per_acct", 0) for a in arms
                                          if a.get("arm") == "B"), 0))
                continue
            device_blocked = True
            device_notes.append("RATE_BAND_FAIL:" + str(nm))
    if any(a.get("error") for a in arms):
        device_blocked = True
        device_notes.append("ARM_ERROR")
    gates_ok = len(passed) >= 3 and not any(x.startswith(("Q3_PARTIAL", "ACTIVE_LT3")) for x in device_notes)

    final = {
        "tag": TAG, "intent": INTENT, "ts": R.iso(), "elapsed_s": round(time.time() - t_fire_start, 1),
        "body_sha": R.BODY_SHA256[:12], "r0": R0, "lanes": LANES,
        "ramp_s": RAMP_S, "obs_s": OBS_S, "cool_s": COOL_S,
        "parse_workers": PARSE_WORKERS, "bad_regions": sorted(BAD_REGIONS),
        "gate": {
            "s0_ok": len(s0_ok), "s0_total": len(accts),
            "s05_pass": len(passed), "s05_rows": len(gate_rows),
            "q_ok": q_ok, "fp_ok_n": len(fp_ok), "substitutions": subs,
            "s0_detail": {a: {"ok": s0rows.get(a, {}).get("ok"),
                              "arn": s0rows.get(a, {}).get("arn", "")[:120]} for a in accts},
        },
        "runs": arms, "skips": skip_notes, "device_notes": device_notes,
        "device_blocked": device_blocked, "gates_ok": gates_ok,
        "fired_total": R.FIRED["n"], "pending_left": PENDING["n"],
    }
    R.emit(FINAL_NAME, final)
    log("FINAL %s device_blocked=%s notes=%s" % (FINAL_NAME, device_blocked, device_notes))


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "fire"
    if cmd == "preflight":
        R.preflight()
    elif cmd == "selftest":
        R.selftest_base()
        res = selftest_rate()
        bad = [r for r in res if not r["ok_15pct"]]
        R.emit("selftest_rate.json", {"results": res, "ok": not bad})
        if bad:
            print("SELFTEST_RATE_FAIL " + json.dumps(bad), flush=True)
            sys.exit(7)
        print("SELFTEST_RATE_OK " + json.dumps(res), flush=True)
    elif cmd == "fire":
        fire_main()
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
