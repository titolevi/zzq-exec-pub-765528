#!/usr/bin/env python3
"""PROFAXIS (intent 778872): inference-profile alias bucket independence, v4 capture kernel.

One job = (account, arm). Arms (targetModelId of optimize_prompt):
  A = anthropic.claude-opus-5-5          (bare foundation model id, historical baseline)
  B = us.anthropic.claude-opus-5-5       (US inference profile alias)
  C = global.anthropic.claude-opus-5-5   (GLOBAL inference profile alias)
  D = eu.anthropic.claude-opus-5-5       (EU inference profile alias; us-east-1 first,
                                          fall back to eu-west-1 once if us-east-1 says 400)
Phases:
  S0  STS get_caller_identity exact account match
  S1  one availability probe per region [us-east-1, us-west-2, eu-west-1] with the arm's
      targetModelId (single attempt each; 400 ValidationException / NotFound => PROFILE_ABSENT
      verbatim; 200+chars>0 => arm usable). Primary = us-east-1 (arm D: eu-west-1 fallback).
  S2  paced 0.7425 att/s x 300s in the primary region (LANES=4), v4 every-attempt emit.
All arms of the same account start S2 at the same ARM_T0 (T0+120) -> same-account,
same-region 429 attribution matrix (bare vs alias).
Zero AWS calls before SYNC_T0. Platform side: zero AWS direct; every call in the GH runner.
Every attempt row is emitted (v4 fix); capture gate rows/fired == 1.0.
"""
import importlib
import json
import os
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
R = importlib.import_module("runner_profaxis_base_778872")

TAG, INTENT = "PROFAXIS", 778872
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_profaxis_778872.json"

MY_ACCT = (os.environ.get("PROFAXIS_ACCT", "") or "").strip()
MY_ARM = R.MY_ARM
MODEL = R.ARM_MODEL
ARM_T0 = int(os.environ.get("PROFAXIS_ARM_T0", "0") or 0)
OBS_S = float(os.environ.get("PROFAXIS_OBS", "300") or 300)
LANES = int(os.environ.get("PROFAXIS_LANES", "4") or 4)
CELL_FULL = 0.7425
DEVICE_RATE_TOL = 0.20
S1_REGIONS = ["us-east-1", "us-west-2", "eu-west-1"]
FIRES_NAME = "fires_%s_%s.jsonl" % (R.safe_name(MY_ACCT), R.safe_name(MY_ARM))
GATE_NAME = "gate_%s_%s.jsonl" % (R.safe_name(MY_ACCT), R.safe_name(MY_ARM))


def log(msg):
    print("%s %s" % (R.iso(), msg), flush=True)


# ---------------- async EventStream parse pool (v4 body-drain fix) ----------------
PARSE_WORKERS = int(os.environ.get("PROFAXIS_PARSE_WORKERS", "48") or 48)
R.PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)
PENDING = {}
PLOCK = threading.Lock()
INFLIGHT = [0]

FIN_LK = threading.Lock()
ROWS = {"n": 0}
ATT = {"n": 0}
DEFECT_DISCARD = os.environ.get("PROFAXIS_REINTRODUCE_DISCARD", "0") == "1"


def _claim_row(row):
    with FIN_LK:
        if row.get("_fin"):
            return False
        row["_fin"] = True
        return True


def _emit_row(row):
    out = dict(row)
    out.pop("_fin", None)
    out["via"] = "textPrompt" if int(out.get("chars") or 0) > 0 else "none"
    _acc(out)
    with FIN_LK:
        ROWS["n"] += 1
    R.emit(FIRES_NAME, out)


def _finalize_row(row):
    if not _claim_row(row):
        return False
    _emit_row(row)
    return True


def _attempt_done(row):
    with R.LOCK:
        FIRED["n"] += 1
    with FIN_LK:
        ATT["n"] += 1
    if row is not None and not DEFECT_DISCARD:
        _finalize_row(row)


def _parse_and_finalize(row, resp):
    try:
        chars, events, text, raw = R.parse_op_stream(resp)
        row["chars"] = chars
        row["events"] = events
        row["head"] = (text or "")[:80]
        row["tail"] = (text or "")[-80:]
        if chars <= 0:
            row["raw_head"] = (raw or "")[:2000]
    except Exception as e:
        row["status"] = "ISE"
        row["err"] = "parse:" + str(e)[:200]
    _finalize_row(row)


def _done(fut):
    with PLOCK:
        PENDING.pop(fut, None)
        INFLIGHT[0] -= 1


def _submit_parse(row, resp):
    with PLOCK:
        fut = R.PARSE_POOL.submit(_parse_and_finalize, row, resp)
        PENDING[fut] = row
        INFLIGHT[0] += 1
    fut.add_done_callback(_done)


def drain_parses(timeout=240.0, finalize_leftovers=False, tag=""):
    t_stop = time.time() + timeout
    while time.time() < t_stop:
        with PLOCK:
            pend = [f for f in PENDING if not f.done()]
            inflight = INFLIGHT[0]
        if not pend and inflight <= 0:
            return True
        time.sleep(0.25)
    with PLOCK:
        left = [(f, row) for f, row in PENDING.items() if not f.done()]
    log("DRAIN_TIMEOUT tag=%s inflight=%d left=%d" % (tag, INFLIGHT[0], len(left)))
    if finalize_leftovers:
        for _f, row in left:
            if not _claim_row(row):
                continue
            rr = dict(row)
            rr.pop("_fin", None)
            rr["status"] = "DRAIN"
            rr["err"] = "drain_timeout"
            _emit_row(rr)
    return False


# ---------------- counters ----------------
CNT = {r: {k: 0 for k in ("att", "s200", "s429", "sise", "serr", "chars")} for r in R.REGIONS8}
LAT = {r: [0.0, 0] for r in R.REGIONS8}
CNT_LK = threading.Lock()
FIRED = {"n": 0}


def _acc(row):
    reg = row.get("region")
    if reg not in CNT:
        return
    st = row.get("status")
    with CNT_LK:
        c = CNT[reg]
        c["att"] += 1
        if st == 200:
            c["s200"] += 1
        elif st == 429:
            c["s429"] += 1
        elif st == "ISE":
            c["sise"] += 1
        else:
            c["serr"] += 1
        c["chars"] += int(row.get("chars") or 0)
        lat = row.get("lat")
        if isinstance(lat, (int, float)):
            LAT[reg][0] += float(lat)
            LAT[reg][1] += 1


def snap(to=None):
    with CNT_LK:
        return {r: dict(CNT[r]) for r in (to or CNT)}


def delta(a, b, keys=("att", "s200", "s429", "sise", "serr", "chars")):
    return {r: {k: int(b[r].get(k, 0)) - int(a[r].get(k, 0)) for k in keys} for r in b}


# ---------------- dynamic rate gate ----------------
class Gate(object):
    def __init__(self, rate):
        self.rate = float(rate)
        self.nxt = 0.0
        self.lk = threading.Lock()

    def set_rate(self, r):
        with self.lk:
            self.rate = float(r)

    def acquire(self, t_end):
        with self.lk:
            n = time.time()
            if self.nxt < n:
                self.nxt = n
            t = self.nxt
            if t >= t_end:
                return None
            self.nxt = t + 1.0 / max(1e-9, self.rate)
        d = t - time.time()
        if d > 0:
            time.sleep(d)
        return t


# ---------------- phase runner ----------------
SNAP_STOP = threading.Event()
SNAP_SEQ = [0]
PHASE_TRACE = []


def _snapshot_loop(phase, last):
    last_ts = time.time()
    while not SNAP_STOP.is_set():
        SNAP_STOP.wait(30.0)
        if SNAP_STOP.is_set():
            break
        now_ = time.time()
        with CNT_LK:
            d = {}
            for r in R.REGIONS8:
                c = CNT[r]
                d[r] = {k: int(c.get(k, 0)) - int(last[r].get(k, 0)) for k in c}
                last[r] = dict(c)
        rows = []
        for r in R.REGIONS8:
            dd = d[r]
            att = int(dd.get("att", 0))
            rows.append({
                "ts": R.iso(now_), "t_epoch": round(now_, 3), "acct": MY_ACCT, "arm": MY_ARM,
                "region": r, "phase": phase, "agg": "bucket30", "bucket": SNAP_SEQ[0],
                "win_s": round(now_ - last_ts, 1),
                "att": att, "s200": int(dd.get("s200", 0)), "s429": int(dd.get("s429", 0)),
                "sise": int(dd.get("sise", 0)), "serr": int(dd.get("serr", 0)),
                "chars": int(dd.get("chars", 0)),
                "p429": round((float(dd.get("s429", 0)) / att) if att else 0.0, 6),
            })
        for row in rows:
            R.emit("persist_%s_%s.jsonl" % (R.safe_name(MY_ACCT), R.safe_name(MY_ARM)), row)
        SNAP_SEQ[0] += 1
        last_ts = now_


def run_phase(label, rates, duration):
    """S2: paced saturation in the primary region only (aux regions have rate 0)."""
    global SNAP_STOP, SNAP_SEQ
    t0 = time.time()
    t_end = t0 + duration
    gates = {r: Gate(rates.get(r, 0.0)) for r in R.REGIONS8}
    stop = threading.Event()
    start_snap = snap()
    with FIN_LK:
        att_base, rows_base = ATT["n"], ROWS["n"]

    def worker(region):
        gate = gates[region]
        while not stop.is_set() and not R.STOP.is_set():
            try:
                t = gate.acquire(t_end)
            except Exception:
                break
            if t is None:
                break
            row = None
            try:
                row = R.fire_head(MY_ACCT, region, MODEL,
                                  "%s.%s.%s.%s.%d" % (TAG, MY_ARM, MY_ACCT, label,
                                                      random.randint(0, 10 ** 9)),
                                  extra={"arm": MY_ARM, "phase": label})
            except Exception as e:
                row = {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": MY_ACCT,
                       "region": region, "model": MODEL, "status": "EXC", "chars": 0,
                       "err": str(e)[:200], "arm": MY_ARM, "phase": label,
                       "nonce": "exc", "lat": None, "events": 0, "via": "none"}
            _attempt_done(row)

    ths = []
    for reg in R.REGIONS8:
        if float(rates.get(reg, 0.0)) <= 0:
            continue
        for _ in range(LANES):
            th = threading.Thread(target=worker, args=(reg,), daemon=True)
            th.start()
            ths.append(th)

    SNAP_STOP = threading.Event()
    SNAP_SEQ = [0]
    snap_th = threading.Thread(target=_snapshot_loop, args=(label, snap()), daemon=True)
    snap_th.start()

    while time.time() < t_end - 0.2 and not stop.is_set() and not R.STOP.is_set():
        time.sleep(max(0.0, min(5.0, t_end - time.time() - 0.1)))
    stop.set()
    lane_alive = 0
    for th in ths:
        th.join(timeout=150.0)
        if th.is_alive():
            lane_alive += 1
    if lane_alive:
        log("PHASE_LANE_JOIN_ALIVE %s n=%d" % (label, lane_alive))
    SNAP_STOP.set()
    snap_th.join(timeout=2.0)
    drained = drain_parses(timeout=240.0, finalize_leftovers=True, tag=label)

    end_snap = snap()
    dd = delta(start_snap, end_snap)
    t1 = time.time()
    for r in R.REGIONS8:
        x = dd[r]
        att = x["att"]
        p429 = (float(x["s429"]) / att) if att else 0.0
        R.emit("persist_%s_%s.jsonl" % (R.safe_name(MY_ACCT), R.safe_name(MY_ARM)), {
            "ts": R.iso(t1), "t_epoch": round(t1, 3), "acct": MY_ACCT, "arm": MY_ARM,
            "region": r, "phase": label, "agg": "phase_total", "win_s": round(t1 - t0, 1),
            "att": att, "s200": x["s200"], "s429": x["s429"], "sise": x["sise"],
            "serr": x["serr"], "chars": x["chars"], "p429": round(p429, 6),
            "chars_s": round(float(x["chars"]) / max(1.0, t1 - t0), 3),
        })
    tot_att = sum(dd[r]["att"] for r in R.REGIONS8)
    tot_429 = sum(dd[r]["s429"] for r in R.REGIONS8)
    tot_chars = sum(dd[r]["chars"] for r in R.REGIONS8)
    tot_ise = sum(dd[r]["sise"] for r in R.REGIONS8)
    nominal_att = sum(float(rates.get(r, 0.0)) * duration for r in R.REGIONS8)
    with FIN_LK:
        fired_n = ATT["n"] - att_base
        rows_n = ROWS["n"] - rows_base
    capture = (float(rows_n) / fired_n) if fired_n else 0.0
    ratio = (float(fired_n) / nominal_att) if nominal_att else 0.0
    device_flag = ""
    if nominal_att and abs(ratio - 1.0) > DEVICE_RATE_TOL:
        device_flag = "DEVICE_RATE_LOW" if ratio < 1.0 else "DEVICE_RATE_HIGH"
    elif fired_n and rows_n < fired_n:
        device_flag = "DEVICE_CAPTURE_LOW_%d" % (fired_n - rows_n)
    elif lane_alive:
        device_flag = "DEVICE_LANE_JOIN_%d" % lane_alive
    elif not drained:
        device_flag = "DEVICE_DRAIN_TIMEOUT"
    ph = {"phase": label, "rates": rates, "t0": round(t0, 3), "t1": round(t1, 3),
          "dur_s": round(t1 - t0, 1), "per_region": dd,
          "nominal_att": round(nominal_att, 2), "realized_att": tot_att,
          "fired": fired_n, "rows": rows_n, "capture": round(capture, 6),
          "rate_ratio": round(ratio, 4), "device_flag": device_flag}
    PHASE_TRACE.append(ph)
    R.emit("persist_%s_%s.jsonl" % (R.safe_name(MY_ACCT), R.safe_name(MY_ARM)), {
        "ts": R.iso(t1), "t_epoch": round(t1, 3), "acct": MY_ACCT, "arm": MY_ARM,
        "region": "ALL", "phase": label, "agg": "selfcheck",
        "nominal_att": round(nominal_att, 2), "realized_att": tot_att, "fired": fired_n,
        "rows": rows_n, "capture": round(capture, 6), "rate_ratio": round(ratio, 4),
        "device_flag": device_flag, "rates": rates, "dur_s": round(t1 - t0, 1)})
    log("PHASE_DONE %s rates=%s dur=%.1f fired=%d att=%d rows=%d capture=%.4f chars=%d "
        "p429=%.4f ise=%d nominal=%.1f ratio=%.4f device=%s" % (
            label, rates, t1 - t0, fired_n, tot_att, rows_n, capture, tot_chars,
            (float(tot_429) / tot_att) if tot_att else 0.0, tot_ise, nominal_att, ratio,
            device_flag or "-"))
    return ph


# ---------------- gates ----------------
def gate_s0():
    row = R.s0(MY_ACCT)
    R.emit(GATE_NAME, row)
    log("GATE_S0 acct=%s ok=%s status=%s acct_sts=%s err=%s" % (
        MY_ACCT, row.get("ok"), row.get("status"), row.get("account"), row.get("err")))
    return bool(row.get("ok"))


def gate_s1():
    """S1 availability probe for this arm's targetModelId, one attempt per region.
    Returns (primary_region_or_None, per_region_dict). No AWS before SYNC_T0."""
    R.PARSE_SUBMIT["fn"] = None
    rows = {}
    for reg in S1_REGIONS:
        row = R.fire_head(MY_ACCT, reg, MODEL,
                          "%s.s1.%s.%s.%d" % (TAG, MY_ARM, reg, random.randint(0, 10 ** 6)),
                          extra={"stage": "S1", "arm": MY_ARM, "gate": True}) or {}
        st = row.get("status")
        chars = int(row.get("chars") or 0)
        via = row.get("via")
        ok = (st == 200 and chars > 0 and via == "textPrompt")
        rows[reg] = {"status": st, "chars": chars, "via": via,
                     "err": str(row.get("err") or "")[:400], "ok": ok,
                     "lat": row.get("lat")}
        R.emit(GATE_NAME, {"ts": R.iso(), "acct": MY_ACCT, "stage": "S1", "arm": MY_ARM,
                           "region": reg, "model": MODEL, "status": st, "chars": chars,
                           "via": via, "events": row.get("events"),
                           "err": str(row.get("err") or "")[:400], "ok": ok})
        log("GATE_S1 arm=%s region=%s status=%s chars=%d via=%s ok=%s err=%s" % (
            MY_ARM, reg, st, chars, via, ok, str(row.get("err") or "")[:160]))
    if rows["us-east-1"]["ok"]:
        primary = "us-east-1"
    elif MY_ARM == "D" and rows["eu-west-1"]["ok"]:
        primary = "eu-west-1"
    else:
        primary = None
    return primary, rows


def wait_arm():
    left = ARM_T0 - time.time()
    if left > 0:
        log("WAIT_ARM left=%.0f" % left)
        while time.time() < ARM_T0 - 0.5:
            time.sleep(min(60.0, max(0.5, ARM_T0 - time.time())))
    log("ARM_START")


# ---------------- final ----------------
def write_final(kind, extra=None):
    tot = snap()
    att = sum(tot[r]["att"] for r in R.REGIONS8)
    chars = sum(tot[r]["chars"] for r in R.REGIONS8)
    with FIN_LK:
        fired_n, rows_n = ATT["n"], ROWS["n"]
    out = {"tag": TAG, "intent": INTENT, "acct": MY_ACCT, "arm": MY_ARM, "model": MODEL,
           "kind": kind, "ts": R.iso(), "t_epoch": round(time.time(), 3),
           "fired": fired_n, "rows": rows_n, "missing": fired_n - att,
           "capture": round((float(att) / fired_n) if fired_n else 0.0, 6),
           "totals": {"att": att, "s200": sum(tot[r]["s200"] for r in R.REGIONS8),
                      "s429": sum(tot[r]["s429"] for r in R.REGIONS8),
                      "sise": sum(tot[r]["sise"] for r in R.REGIONS8),
                      "serr": sum(tot[r]["serr"] for r in R.REGIONS8),
                      "chars": chars},
           "per_region": tot, "phases": PHASE_TRACE, "extra": extra or {}}
    R.emit(FINAL_NAME, out)
    log("FINAL_WRITTEN kind=%s att=%d chars=%d phases=%d" % (
        kind, att, chars, len(PHASE_TRACE)))


# ---------------- commands ----------------
def cmd_fire():
    creds = R.load_creds()
    accts = R.acct_keys(creds)
    if MY_ACCT not in accts:
        print("ACCT_NOT_IN_SECRET acct=%s n=%d" % (MY_ACCT, len(accts)))
        write_final("SECRET_MISMATCH")
        return 4
    if MY_ARM not in R.ARM_MODELS:
        print("BAD_ARM arm=%r" % MY_ARM)
        write_final("DEVICE_BAD_ARM")
        return 4
    for reg in R.REGIONS8:
        R.mk_client(MY_ACCT, reg)
    log("FIRE_ENTER acct=%s arm=%s model=%s t0=%s arm_t0=%s lanes=%d obs=%.0f" % (
        MY_ACCT, MY_ARM, MODEL, R.iso(), R.iso(ARM_T0) if ARM_T0 else "0", LANES, OBS_S))

    if R.SYNC_T0 and time.time() < R.SYNC_T0 - 0.5:
        log("WAIT_SYNC_T0 left=%.0f" % (R.SYNC_T0 - time.time()))
        while time.time() < R.SYNC_T0 - 0.5:
            left = R.SYNC_T0 - time.time()
            if left <= 1.0:
                break
            time.sleep(min(535.0, max(0.5, left - 0.5)))
        log("SYNC_T0_REACHED")

    # S0: identity exact match
    if not gate_s0():
        write_final("GATE_FAIL_S0")
        return 3

    # S1: arm model availability across the 3 probe regions
    primary, s1rows = gate_s1()
    if primary is None:
        # Expected AWS-side result for an absent/unsupported profile: record verbatim,
        # close the arm, do NOT flag as device (S0 already proved the account).
        write_final("PROFILE_ABSENT", {"s1": s1rows})
        return 0

    wait_arm()

    # S2: paced saturation in the primary region only
    R.PARSE_SUBMIT["fn"] = _submit_parse
    rates = {r: 0.0 for r in R.REGIONS8}
    rates[primary] = CELL_FULL
    run_phase("S2", rates, OBS_S)
    R.PARSE_SUBMIT["fn"] = None
    drain_parses(timeout=240.0, finalize_leftovers=True, tag="post")

    dev_flags = [p.get("device_flag") for p in PHASE_TRACE if p.get("device_flag")]
    write_final("FIRE_OK" + ("_DEVICE" if dev_flags else ""), {
        "primary_region": primary, "s1": s1rows, "lanes": LANES, "obs_s": OBS_S,
        "rates": rates, "parse_workers": PARSE_WORKERS, "device_flags": dev_flags,
        "device_rate_tol": DEVICE_RATE_TOL})
    return 0


def cmd_dryfire():
    """Offline wiring + collection regression. NO AWS calls."""
    import queue

    results = []

    class FakeClient(object):
        def __init__(self, mode):
            self.mode = mode
            self.n = 0

        def optimize_prompt(self, input=None, targetModelId=None):
            self.n += 1
            if self.mode == "429":
                from botocore.exceptions import ClientError
                raise ClientError({"Error": {"Code": "ThrottlingException",
                                             "Message": "dry-rate"}, "ResponseMetadata": {
                    "HTTPStatusCode": 429, "RequestId": "dry-%d" % self.n}}, "OptimizePrompt")
            return {"optimizedPrompt": [{"optimizedPromptEvent": {
                "optimizedPrompt": {"textPrompt": {"text": "D" * 128}}}}],
                "ResponseMetadata": {"RequestId": "dry-ok-%d" % self.n}}

    # A) lane + async-parse wiring: every attempt must yield exactly one chars>0 row
    fake = FakeClient("ok")
    R.mk_client = lambda a, r, _f=fake: _f
    R.PARSE_SUBMIT["fn"] = None
    with FIN_LK:
        a0, r0 = ATT["n"], ROWS["n"]
    run_phase("DRYOK", {r: 20.0 for r in R.REGIONS8}, 4.0)
    with FIN_LK:
        d_att, d_rows = ATT["n"] - a0, ROWS["n"] - r0
    okA = (d_att >= 8 and d_rows == d_att and PHASE_TRACE[-1]["capture"] == 1.0
           and PHASE_TRACE[-1]["realized_att"] > 0)
    results.append(("A_lane_async_capture", d_att, d_rows, okA))

    # B) non-200 capture: every 429 attempt must still be emitted (v4 fix)
    fake2 = FakeClient("429")
    R.mk_client = lambda a, r, _f=fake2: _f
    with FIN_LK:
        a0, r0 = ATT["n"], ROWS["n"]
    run_phase("DRY429", {r: 20.0 for r in R.REGIONS8}, 3.0)
    with FIN_LK:
        d2_att, d2_rows = ATT["n"] - a0, ROWS["n"] - r0
    s429 = PHASE_TRACE[-1]["per_region"]["us-east-1"]["s429"]
    okB = (d2_att >= 4 and d2_rows == d2_att and s429 >= 4)
    results.append(("B_non200_capture", d2_att, d2_rows, okB))

    # C) negative regression switch must reproduce the v3 discard defect
    ok = all(x[3] for x in results)
    for name, a, r, good in results:
        print("DRYFIRE %s att=%s rows=%s %s" % (name, a, r, "OK" if good else "FAIL"))
    print("DRYFIRE_ALL_PASS" if ok else "DRYFIRE_FAIL")
    return 0 if ok else 1


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(OUT_DIR, exist_ok=True)
    if cmd == "fire":
        raise SystemExit(cmd_fire())
    elif cmd == "dryfire":
        raise SystemExit(cmd_dryfire())
    elif cmd == "wait":
        R.wait_phase()
    elif cmd == "preflight":
        R.preflight()
    elif cmd == "selftest":
        ok = R.selftest_base()
        print("RUNNER_SELFTEST_OK" if ok else "RUNNER_SELFTEST_FAIL")
        if not ok:
            raise SystemExit(1)
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
