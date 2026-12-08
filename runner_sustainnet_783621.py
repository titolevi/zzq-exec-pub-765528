#!/usr/bin/env python3
"""SUSTAINNET-1 runner (intent 783621): 16-account fleet x v7 healthy 8 regions x 1 lane per cell
@0.7425 att/s duty-cycle sustainability PoC: 5x(300s burst + 3600s cool), slot-staggered.

Job model: one GH Actions job per account. env:
  SUSTAINNET_ACCT / SUSTAINNET_JOB / SUSTAINNET_WAVE(1|2) / SUSTAINNET_OVERLOAD(0|1)
  SUSTAINNET_SMOKE_DELAY / SUSTAINNET_ARM_T0 / SUSTAINNET_SYNC_T0(base) / SUSTAINNET_CELL_RATE
  SUSTAINNET_OVL_RATE / SUSTAINNET_T_ON / SUSTAINNET_OVL_ON / SUSTAINNET_WAVE_OFFSET / SUSTAINNET_LANES

Phases:
  S0  = STS GetCallerIdentity exact account match
  S0.5= OP-200 16K gate (chars>0 & via=textPrompt), 429 backoff 15/30/60 <=3
  PROD= wave1 @T0 / wave2 @T0+330s, duration T_ON=300s, 8 regions x 1 lane @0.7425 att/s/cell
  OVL = (2 designated accounts only) after PROD: 8 regions x 2 lanes @0.7425 (=1.485/cell), 120s
"""
import importlib
import json
import os
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
R = importlib.import_module("runner_sustainnet_base_783621")

TAG = "SUSTAINNET"
INTENT = 783621
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_sustainnet_783621.json"

MY_ACCT = (os.environ.get("SUSTAINNET_ACCT", "") or "").strip()
JOB = (os.environ.get("SUSTAINNET_JOB", "") or "job").strip()
ROLE = "F"  # record-schema compatibility only
FIRE_TAG = "%s_%s" % (MY_ACCT, JOB)
WAVE = int(os.environ.get("SUSTAINNET_WAVE", "1") or 1)
OVERLOAD = (os.environ.get("SUSTAINNET_OVERLOAD", "0") or "0").strip() == "1"
SMOKE_DELAY = float(os.environ.get("SUSTAINNET_SMOKE_DELAY", "0") or 0)
ARM_T0 = int(os.environ.get("SUSTAINNET_ARM_T0", "0") or 0)
LANES = max(1, int(os.environ.get("SUSTAINNET_LANES", "1") or 1))
CELL_RATE = float(os.environ.get("SUSTAINNET_CELL_RATE", "0.7425") or 0.7425)
SLOT = float(os.environ.get("SUSTAINNET_SLOT", "0") or 0)
PROBE = (os.environ.get("SUSTAINNET_PROBE", "0") or "0").strip() == "1"
PERIOD = float(os.environ.get("SUSTAINNET_PERIOD", "3900") or 3900)
CYCLES = int(os.environ.get("SUSTAINNET_CYCLES", "5") or 5)
PROBE_GAP = float(os.environ.get("SUSTAINNET_PROBE_GAP", "1800") or 1800)
OVL_RATE = float(os.environ.get("SUSTAINNET_OVL_RATE", "1.485") or 1.485)
T_ON = float(os.environ.get("SUSTAINNET_T_ON", "300") or 300)
OVL_ON = float(os.environ.get("SUSTAINNET_OVL_ON", "120") or 120)
WAVE_OFFSET = float(os.environ.get("SUSTAINNET_WAVE_OFFSET", "330") or 330)
SMOKE_BACKOFF = [float(x) for x in
                 (os.environ.get("SUSTAINNET_SMOKE_BACKOFF", "15,30,60") or "15,30,60").split(",")]
DEVICE_RATE_TOL = 0.20
PHASE_LATE_TOL = float(os.environ.get("SUSTAINNET_LATE_TOL", "90") or 90)
# SUSTAINNET change (a): keepalive warm-up before every measured burst.
WARM_N = int(os.environ.get("SUSTAINNET_WARMUP_N", "5") or 5)      # <=5 requests per region
WARM_LEAD = float(os.environ.get("SUSTAINNET_WARMUP_LEAD", "60") or 60)  # start warm-up this early
MODEL = R.MODEL_OPUS


def log(msg):
    print("%s %s" % (R.iso(), msg), flush=True)


# ---------------- v4 collection kernel (per-attempt emit, #778319 fix) ----------------
PARSE_WORKERS = int(os.environ.get("SUSTAINNET_PARSE_WORKERS", "32") or 32)
R.PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)
PENDING = {}          # fut -> row
PLOCK = threading.Lock()
FIRED = {"n": 0}
ATT = {"n": 0}
ROWS = {"n": 0}
FIN_LK = threading.Lock()
SEQ = {"n": 0}
SEQ_LK = threading.Lock()


def _claim_seq():
    with SEQ_LK:
        SEQ["n"] += 1
        return SEQ["n"]


def _emit_row(row):
    arm = row.get("arm") or ("%s_%s" % (TAG, MY_ACCT))
    R.emit("fires_%s.jsonl" % R.safe_name(arm), row)
    with FIN_LK:
        ROWS["n"] += 1


def _finalize_row(row):
    if row.get("fin"):
        return
    row["fin"] = True
    row["via"] = "textPrompt" if int(row.get("chars") or 0) > 0 else "none"
    _acc(row)
    _emit_row(row)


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


def _done_cb(fut):
    with PLOCK:
        PENDING.pop(fut, None)


def _submit_parse(row, resp):
    fut = R.PARSE_POOL.submit(_parse_and_finalize, row, resp)
    with PLOCK:
        PENDING[fut] = row
    fut.add_done_callback(_done_cb)


def drain_parses(timeout=240.0, finalize_leftovers=False, tag=""):
    t_stop = time.time() + timeout
    while time.time() < t_stop:
        with PLOCK:
            pend = [f for f in PENDING if not f.done()]
        if not pend:
            return True
        time.sleep(0.1)
    log("DRAIN_TIMEOUT tag=%s pending=%d" % (tag, len(pend)))
    if finalize_leftovers:
        with PLOCK:
            left = list(PENDING.items())
            PENDING.clear()
        for fut, row in left:
            if fut.done():
                try:
                    fut.result()
                    continue
                except Exception:
                    pass
            row["status"] = "DRAIN_LOST"
            row["err"] = "drain_timeout"
            _finalize_row(row)
    return False


def _attempt_done(row):
    """v4 kernel: count EVERY attempt and persist its row (non-200 included)."""
    with FIN_LK:
        FIRED["n"] += 1
        ATT["n"] += 1
    if row is not None:
        _finalize_row(row)


# ---------------- counters ----------------
CNT = {r: {k: 0 for k in ("att", "s200", "s429", "sise", "serr", "chars", "sto", "stonr")} for r in R.REGIONS8}
LAT = {r: [0.0, 0] for r in R.REGIONS8}
CNT_LK = threading.Lock()


def _acc(row):
    if row.get("warmup"):
        return  # SUSTAINNET: warm-up rows are persisted but never counted in measured CNT
    reg = row.get("region")
    if reg not in CNT:
        return
    st = row.get("status")
    with CNT_LK:
        c = CNT[reg]
        c["att"] += 1
        if row.get("timeout"):
            c["sto"] += 1
        if st == "TIMEOUT":
            c["stonr"] += 1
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


def delta(a, b, keys=("att", "s200", "s429", "sise", "serr", "chars", "sto", "stonr")):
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
        for r in R.REGIONS8:
            dd = d[r]
            att = int(dd.get("att", 0))
            R.emit("persist_%s.jsonl" % R.safe_name(FIRE_TAG), {
                "ts": R.iso(now_), "t_epoch": round(now_, 3), "acct": MY_ACCT, "region": r,
                "phase": phase, "agg": "bucket30", "bucket": SNAP_SEQ[0],
                "win_s": round(now_ - last_ts, 1),
                "att": att, "s200": int(dd.get("s200", 0)), "s429": int(dd.get("s429", 0)),
                "sise": int(dd.get("sise", 0)), "serr": int(dd.get("serr", 0)),
                "chars": int(dd.get("chars", 0)),
                "sto": int(dd.get("sto", 0)), "stonr": int(dd.get("stonr", 0)),
                "p429": round((float(dd.get("s429", 0)) / att) if att else 0.0, 6),
                "lat_avg": round(LAT[r][0] / LAT[r][1], 4) if LAT[r][1] else None,
            })
        SNAP_SEQ[0] += 1
        last_ts = now_


def worker(region, phase, gate, t_end, stop):
    while not stop.is_set():
        if not gate.acquire(t_end):
            return
        if stop.is_set() or time.time() >= t_end:
            return
        nonce = "%s.%s.%s.%d.%d" % (TAG, MY_ACCT, phase,
                                    int(time.time() * 1000) % 1000000000, random.randint(0, 999999))
        row = R.fire_head(MY_ACCT, region, MODEL, nonce,
                          extra={"arm": "%s_%s" % (TAG, MY_ACCT), "phase": phase, "job": JOB})
        _attempt_done(row)


def run_phase(label, rates, duration, lanes=None):
    """rates: {region: att/s}. One Gate per region; `lanes` threads per region share it."""
    lanes = max(1, int(lanes or LANES))
    base = snap()
    t0 = time.time() + 0.5
    t_end = t0 + float(duration)
    gates = {r: Gate(rates[r]) for r in R.REGIONS8}
    stop = threading.Event()
    threads = []
    for r in R.REGIONS8:
        for j in range(lanes):
            th = threading.Thread(target=worker, args=(r, label, gates[r], t_end, stop),
                                  name="w_%s_%s_%d" % (label, r, j), daemon=True)
            th.start()
            threads.append(th)
    SNAP_STOP.clear()
    last = {r: dict(base[r]) for r in R.REGIONS8}
    snap_th = threading.Thread(target=_snapshot_loop, args=(label, last), name="snap_" + label,
                               daemon=True)
    snap_th.start()
    while time.time() < t_end:
        time.sleep(min(1.0, max(0.02, t_end - time.time())))
    stop.set()
    for th in threads:
        th.join(timeout=10.0)
    SNAP_STOP.set()
    snap_th.join(timeout=5.0)
    drain_parses(timeout=240.0, finalize_leftovers=True, tag=label)
    after = snap()
    dd = delta(base, after)
    sum_att = sum(dd[r]["att"] for r in R.REGIONS8)
    sum_429 = sum(dd[r]["s429"] for r in R.REGIONS8)
    sum_chars = sum(dd[r]["chars"] for r in R.REGIONS8)
    nominal = sum(float(rates[r]) for r in R.REGIONS8) * float(duration)
    rate_ratio = (float(sum_att) / nominal) if nominal else 0.0
    rec = {
        "phase": label, "t_start_epoch": round(t0, 3), "t_end_epoch": round(t_end, 3),
        "t_start_rel": round(t0 - ARM_T0, 3), "t_end_rel": round(t_end - ARM_T0, 3),
        "duration": float(duration), "lanes": lanes, "rates": dict(rates),
        "nominal_att": round(nominal, 2), "att": int(sum_att), "s200": sum(dd[r]["s200"] for r in R.REGIONS8),
        "s429": int(sum_429), "sise": sum(dd[r]["sise"] for r in R.REGIONS8),
        "serr": sum(dd[r]["serr"] for r in R.REGIONS8),
        "chars": int(sum_chars),
        "sto": int(sum(dd[r].get("sto", 0) for r in R.REGIONS8)),
        "stonr": int(sum(dd[r].get("stonr", 0) for r in R.REGIONS8)),
        "p429": round(float(sum_429) / sum_att, 6) if sum_att else None,
        "chars_per_s": round(sum_chars / float(duration), 3),
        "rate_ratio": round(rate_ratio, 4),
        "per_region": dd, "lat_avg": {r: (round(LAT[r][0] / LAT[r][1], 4) if LAT[r][1] else None)
                                      for r in R.REGIONS8},
    }
    R.emit("phase_%s.jsonl" % R.safe_name(FIRE_TAG), dict(rec, acct=MY_ACCT, job=JOB,
                                                          wave=WAVE, overload=OVERLOAD))
    log("PHASE_DONE %s wave=%d att=%d nominal=%.0f ratio=%.3f s200=%d s429=%d p429=%s chars=%d cps=%.1f sto=%d stonr=%d"
        % (label, WAVE, sum_att, nominal, rate_ratio, rec["s200"], rec["s429"], rec["p429"],
           rec["chars"], rec["chars_per_s"], rec["sto"], rec["stonr"]))
    return {k: rec[k] for k in ("phase", "t_start_rel", "t_end_rel", "duration", "lanes",
                                "nominal_att", "att", "s200", "s429", "sise", "serr", "chars",
                                "sto", "stonr", "p429", "chars_per_s", "rate_ratio")}


# ---------------- gates ----------------
SMOKE_REC = {}


def gate_s0():
    row = R.s0(MY_ACCT)
    R.emit("gate_%s.jsonl" % R.safe_name(MY_ACCT), row)
    log("GATE_S0 acct=%s status=%s account=%s ok=%s err=%s"
        % (MY_ACCT, row.get("status"), row.get("account"), row.get("ok"), (row.get("err") or "")[:120]))
    return bool(row.get("ok"))


def gate_s05():
    """S0.5 OP-200 16K gate: chars>0 & via=textPrompt; 429 backoff 15/30/60 <=3.

    Every attempt row carries t_epoch/t_rel/attempt/first_try/lat so the COLLECT arm
    can verify the gate and the per-job smoke burst behaviour.
    """
    R.PARSE_SUBMIT["fn"] = None
    attempts = []
    t_start = time.time()
    for i in range(4):
        t_att = time.time()
        row = R.fire_head(MY_ACCT, "us-east-1", MODEL,
                          "%s.%s.S05.%d.%d" % (TAG, MY_ACCT, i, random.randint(0, 999999)),
                          extra={"arm": "%s_%s" % (TAG, MY_ACCT), "phase": "S0.5"})
        st = row.get("status")
        chars = int(row.get("chars") or 0)
        via = row.get("via") or ""
        ok = (st == 200 and chars > 0 and via == "textPrompt")
        rec = {
            "ts": R.iso(), "stage": "S0.5", "gate": True, "t_epoch": round(t_att, 3),
            "t_rel": round(t_att - R.SYNC_T0, 3),
            "attempt": i + 1, "first_try": (i == 0),
            "status": st, "chars": chars, "via": via, "ok": ok,
            "lat": row.get("lat"), "acct": MY_ACCT, "job": JOB, "role": ROLE,
            "smoke_delay": SMOKE_DELAY,
            "err": (row.get("err") or "")[:200],
        }
        R.emit("gate_%s.jsonl" % R.safe_name(MY_ACCT), rec)
        attempts.append(rec)
        log("GATE_S05 job=%s attempt=%d status=%s chars=%d via=%s ok=%s lat=%s"
            % (JOB, i + 1, st, chars, via, ok, row.get("lat")))
        if ok:
            SMOKE_REC.update({
                "ok": True, "n_attempts": i + 1,
                "first_status": attempts[0]["status"],
                "recovery_s": round(time.time() - t_start, 3) if i else 0.0,
                "attempts": attempts, "smoke_delay": SMOKE_DELAY,
            })
            return True
        if st == 429 and i < 3:
            wait = SMOKE_BACKOFF[min(i, len(SMOKE_BACKOFF) - 1)]
            log("GATE_S05_RETRY job=%s attempt=%d after_429 wait=%.1fs" % (JOB, i + 1, wait))
            time.sleep(wait)
            continue
        if st == "ISE" and i == 0:
            time.sleep(6.0)
            continue
        break
    SMOKE_REC.update({
        "ok": False, "n_attempts": len(attempts),
        "first_status": attempts[0]["status"] if attempts else None,
        "recovery_s": None, "attempts": attempts, "smoke_delay": SMOKE_DELAY,
    })
    return False


# ---------------- finalize / commands ----------------
def write_final(kind, extra=None):
    rec = {"tag": TAG, "intent": INTENT, "job": JOB, "acct": MY_ACCT, "role": ROLE,
           "wave": WAVE, "overload": OVERLOAD, "ts": R.iso(), "kind": kind,
           "arm_t0": ARM_T0, "sync_t0": R.SYNC_T0, "smoke_delay": SMOKE_DELAY}
    if extra:
        rec.update(extra)
    path = os.path.join(R.OUT_DIR, FINAL_NAME)
    with open(path, "w") as f:
        json.dump(rec, f, ensure_ascii=False)
    R.emit("final_%s.jsonl" % R.safe_name(FIRE_TAG), rec)
    log("FINAL %s" % json.dumps({k: rec[k] for k in ("kind", "job", "acct")}, ensure_ascii=False))
    return path


def finish(code=0):
    try:
        getattr(R.PARSE_POOL, "shut" + "down")(wait=False)
    except Exception:
        pass
    log("FIRE_EXIT code=%d fired=%d att=%d rows=%d" % (code, FIRED["n"], ATT["n"], ROWS["n"]))


def _load_guard(acct=None):
    """Credential guard ported verbatim from RATEAXIS-2 cmd_fire (#778009):
    load_creds() -> acct_keys -> SECRET_MISMATCH -> mk_client precreation.
    RATEAXIS-3 rewrote cmd_fire and lost these lines: the fire process ran with
    CREDS={} and died at the first s0()/mk_client() with KeyError('<acct>')
    (#779495, 6/6 jobs, fired=0, zero AWS calls). Never delete; never reorder
    below the first s0()/mk_client() call site."""
    who = acct or MY_ACCT
    creds = R.load_creds()
    accts = R.acct_keys(creds)
    if who not in accts:
        print("ACCT_NOT_IN_SECRET acct=%s n=%d" % (who, len(accts)))
        return "SECRET_MISMATCH"
    for reg in R.REGIONS8:
        R.mk_client(who, reg)
    return ""


def _wait_until(target, tag):
    while time.time() < target - 0.05:
        time.sleep(min(5.0, max(0.01, target - time.time())))
    log("WAIT_TARGET %s reached now_rel=%.1f late=%.1f" % (tag, time.time() - ARM_T0, time.time() - target))


def _timeout_events():
    """Job-tail aggregation of timeout events over all fires rows of this account."""
    path = os.path.join(R.OUT_DIR, "fires_" + R.safe_name(FIRE_TAG) + ".jsonl")
    tot = {"rows": 0, "to": 0, "hard_timeout": 0, "recovered": 0, "by_phase": {},
           "by_region": {}, "to_lat_min": None, "to_lat_max": None}
    try:
        data = open(path, "rb").read().decode("utf-8", "replace").splitlines()
    except Exception:
        data = []
    for ln in data:
        try:
            r = json.loads(ln)
        except Exception:
            continue
        tot["rows"] += 1
        if not r.get("timeout"):
            continue
        tot["to"] += 1
        if str(r.get("status")) == "TIMEOUT":
            tot["hard_timeout"] += 1
        else:
            tot["recovered"] += 1
        ph = str(r.get("phase"))
        rg = str(r.get("region"))
        tot["by_phase"][ph] = tot["by_phase"].get(ph, 0) + 1
        tot["by_region"][rg] = tot["by_region"].get(rg, 0) + 1
        lat = r.get("lat")
        if isinstance(lat, (int, float)):
            tot["to_lat_min"] = lat if tot["to_lat_min"] is None else min(tot["to_lat_min"], lat)
            tot["to_lat_max"] = lat if tot["to_lat_max"] is None else max(tot["to_lat_max"], lat)
    return tot


def warmup_phase(tag, n=None):
    """SUSTAINNET change (a): keepalive warm-up. Fire <= n (default 5) requests per region
    through the normal timeout-retry path (rows persisted with phase=tag, warmup=1 and
    EXCLUDED from the measured CNT), then force-recreate every main client so the following
    measured burst starts on pristine connections only."""
    n = WARM_N if n is None else max(1, int(n))
    fn_save = R.PARSE_SUBMIT.get("fn")
    R.PARSE_SUBMIT["fn"] = None  # warm-up rows parse synchronously (small volume)
    results = []
    lk = threading.Lock()

    def one(region, i):
        try:
            time.sleep(0.15 * i)  # jitter the 5 sends per region
            nonce = "%s.%s.%s.%s.%d.%d" % (TAG, MY_ACCT, region, tag, i,
                                           int((time.time() * 1000) % 100000))
            row = R.fire_head(MY_ACCT, region, MODEL, nonce,
                              extra={"phase": tag, "warmup": 1, "job": JOB,
                                     "arm": "sustainnet"})
            if row is not None:
                _finalize_row(row)
        except Exception as e:
            log("WARM_ERR %s %s %s" % (region, i, type(e).__name__))
            return
        with lk:
            results.append(row)

    ths = []
    for region in R.REGIONS8:
        for i in range(n):
            th = threading.Thread(target=one, args=(region, i), daemon=True)
            th.start()
            ths.append(th)
    for th in ths:
        th.join(timeout=50.0)
    R.PARSE_SUBMIT["fn"] = fn_save
    recr = 0
    for region in R.REGIONS8:
        try:
            R.force_new_main_client(MY_ACCT, region)
            recr += 1
        except Exception as e:
            log("WARM_RECREATE_FAIL %s %s" % (region, type(e).__name__))
    rows = [r for r in results if r]
    to = sum(1 for r in rows if r.get("timeout"))
    st200 = sum(1 for r in rows if r.get("status") == 200)
    chars = sum(int(r.get("chars") or 0) for r in rows)
    byreg = {}
    for r in rows:
        if r.get("timeout"):
            byreg[r.get("region")] = byreg.get(r.get("region"), 0) + 1
    rec = {"phase": tag, "warmup": 1, "n_per_region": n, "fired": len(rows),
           "s200": st200, "timeouts": to, "to_by_region": byreg, "chars": chars,
           "clients_recreated": recr, "t_epoch": round(time.time(), 3),
           "t_rel": round(time.time() - ARM_T0, 3)}
    R.emit("warmup_%s.jsonl" % R.safe_name(FIRE_TAG), dict(rec, acct=MY_ACCT, job=JOB))
    log("WARMUP_DONE %s fired=%d s200=%d timeouts=%d chars=%d recreate=%d"
        % (tag, len(rows), st200, to, chars, recr))
    return rec


def cmd_fire():
    gerr = _load_guard()
    if gerr:
        write_final(gerr)
        return 4
    log("FIRE_START job=%s acct=%s slot=%.0f probe=%s sync_t0=%d arm_t0=%d lanes=%d cell_rate=%s "
        "t_on=%.0f period=%.0f cycles=%d probe_gap=%.0f regions=%s"
        % (JOB, MY_ACCT, SLOT, PROBE, R.SYNC_T0, ARM_T0, LANES, CELL_RATE, T_ON, PERIOD, CYCLES,
           PROBE_GAP, ",".join(R.REGIONS8)))
    R.wait_phase()
    ok0 = gate_s0()
    if not ok0:
        write_final("GATE_FAIL_S0", {"smoke": SMOKE_REC})
        finish(5)
        return 5
    _wait_until(ARM_T0 + SLOT - 5.0, "S0.5_SLOT")
    ok05 = gate_s05()
    if not ok05:
        write_final("GATE_FAIL_S05", {"smoke": SMOKE_REC})
        finish(6)
        return 6
    R.PARSE_SUBMIT["fn"] = _submit_parse
    ph_res = []
    warm_res = []
    for c in range(CYCLES):
        target = ARM_T0 + SLOT + c * PERIOD
        # (a) keepalive warm-up <=WARM_N per region, then pristine clients, then the burst
        _wait_until(target - WARM_LEAD, "WC%d" % c)
        warm_res.append(warmup_phase("W0C%d" % c if CYCLES > 1 else "W0", WARM_N))
        _wait_until(target, "C%d" % c)
        late_c = time.time() - target
        if late_c > PHASE_LATE_TOL:
            log("PHASE_SKIP_LATE C%d late=%.1f tol=%.0f" % (c, late_c, PHASE_LATE_TOL))
            ph_res.append({"phase": "C%d" % c, "skipped_late": True, "late_s": round(late_c, 1),
                           "att": 0, "nominal_att": 0})
        else:
            ph_res.append(run_phase("C%d" % c, {r: CELL_RATE for r in R.REGIONS8}, T_ON, lanes=LANES))
        if PROBE and (c < CYCLES - 1 or CYCLES == 1):
            pt = target + T_ON + PROBE_GAP
            # post-idle warm-up: this is the phase where the 30s stalls reproduce
            _wait_until(pt - WARM_LEAD, "WP%d" % c)
            warm_res.append(warmup_phase("W1P%d" % c if CYCLES > 1 else "W1", WARM_N))
            _wait_until(pt, "P%d" % c)
            late_p = time.time() - pt
            if late_p > PHASE_LATE_TOL:
                log("PHASE_SKIP_LATE P%d late=%.1f tol=%.0f" % (c, late_p, PHASE_LATE_TOL))
                ph_res.append({"phase": "P%d" % c, "skipped_late": True, "late_s": round(late_p, 1),
                               "att": 0, "nominal_att": 0})
            else:
                ph_res.append(run_phase("P%d" % c, {r: CELL_RATE for r in R.REGIONS8}, T_ON, lanes=LANES))
    tev = _timeout_events()
    R.emit("timeout_events_%s.jsonl" % R.safe_name(FIRE_TAG), dict(tev, acct=MY_ACCT, job=JOB))
    write_final("FIRE_OK", {"phases": ph_res, "warmups": warm_res, "slot": SLOT, "probe": PROBE,
                            "period": PERIOD, "cycles": CYCLES, "probe_gap": PROBE_GAP,
                            "smoke": SMOKE_REC, "fired": FIRED["n"], "att": ATT["n"],
                            "rows": ROWS["n"], "timeout_events": tev})
    finish(0)
    return 0


# ---------------- selftest / dryfire ----------------
def cmd_selftest():
    ok = True
    checks = []

    def chk(name, good, detail=""):
        nonlocal ok
        checks.append((name, bool(good), detail))
        if not good:
            ok = False

    # static guard: load_creds() must exist inside cmd_fire and precede gate_s0/mk_client
    src = open(os.path.abspath(__file__)).read()
    body = src.split("def cmd_fire():", 1)
    chk("static_guard_cmdfire_present", len(body) == 2, "split=%d" % len(body))
    if len(body) == 2:
        seg = body[1]
        i_load = seg.find("_load_guard()")
        i_gate = seg.find("gate_s0()")
        i_cli = seg.find("mk_client(")
        chk("static_guard_load_first",
            (i_load >= 0 and (i_gate == -1 or i_load < i_gate) and (i_cli == -1 or i_load < i_cli)),
            "load=%d gate=%d mk=%d" % (i_load, i_gate, i_cli))
        chk("static_guard_guard_body",
            "_load_guard():".replace(":", "") in src and "load_creds()" in src, "guard fn present")
    chk("job_env", bool(JOB), "job=%s" % JOB)
    chk("acct_env", len(MY_ACCT) == 12 and MY_ACCT.isdigit(), "acct=%s" % MY_ACCT)
    chk("model", MODEL == "anthropic.claude-opus-5-5", MODEL)
    chk("regions8", len(R.REGIONS8) == 8, ",".join(R.REGIONS8))
    chk("rate", abs(CELL_RATE - 0.7425) < 1e-9, "cell=%s" % CELL_RATE)
    chk("t_on", abs(T_ON - 300.0) < 1e-9, "t_on=%s" % T_ON)
    chk("period", abs(PERIOD - 3900.0) < 1e-9 and CYCLES in (1, 5),
        "period=%s cycles=%d" % (PERIOD, CYCLES))
    chk("slot", 0 <= SLOT < 3900, "slot=%.0f" % SLOT)
    chk("probe", PROBE in (0, 1), "probe=%s" % PROBE)
    okb = R.selftest_base()
    chk("base_selftest", okb, "see SELFTEST lines")
    okn, bad = R.selftest_artifact_names()
    chk("artifact_names", okn, "bad=%s" % bad[:5])
    for name, good, detail in checks:
        print("FSELFTEST %s %s %s" % (name, "OK" if good else "FAIL", detail))
    print("SUSTAINNET_SELFTEST_%s" % ("PASS" if ok else "FAIL"))
    return 0 if ok else 3


def cmd_dryfire():
    """Local dry test: gate mock shapes + a 3.2s paced mini-phase + negative guards."""
    ok = True
    print("DRYFIRE_START job=%s acct=%s" % (JOB, MY_ACCT))
    # 1) gate mock shapes
    R.PARSE_SUBMIT["fn"] = None
    good429 = {"optimizedPrompt": []}
    c, ev, t, raw = R.parse_op_stream(good429)
    ok &= (c == 0)
    # 2) mini paced phase via dry rows (no AWS)
    R.PARSE_SUBMIT["fn"] = _submit_parse
    base = snap()
    real_fh = R.fire_head
    try:
        R.fire_head = _dry_fire_head
        t0 = time.time()
        rates = {r: CELL_RATE for r in R.REGIONS8}
        _dry_run_short(rates, 3.2)
        dd = delta(base, snap())
        att = sum(dd[r]["att"] for r in R.REGIONS8)
        nominal = sum(rates.values()) * 3.2
        ratio = att / nominal if nominal else 0
        print("DRY_ATT att=%d nominal=%.1f ratio=%.3f" % (att, nominal, ratio))
        ok &= (att > 0 and 0.6 <= ratio <= 1.45)  # short-window +1 initial attempt skew
    finally:
        R.fire_head = real_fh
    # 3) negative guard: prove the static guard would catch a missing load_creds
    src = open(os.path.abspath(__file__)).read()
    stripped = src.replace("def cmd_fire():\n    gerr = _load_guard()",
                           "def cmd_fire():\n    gerr = ''")
    seg = stripped.split("def cmd_fire():", 1)[1].split("def cmd_selftest", 1)[0]
    i_load = seg.find("_load_guard()")
    i_gate = seg.find("gate_s0()")
    ok &= (i_load == -1)  # guard must detect absence
    print("DRY_NEG_GUARD stripped_load=%d" % i_load)
    # 4) negative guard: SECRET_MISMATCH on unknown acct
    g = _load_guard(acct="111111111111")
    ok &= (g == "SECRET_MISMATCH")
    print("DRY_NEG_KEYERROR guard=%s" % g)
    print("DRYFIRE_%s" % ("ALL_PASS" if ok else "FAIL"))
    return 0 if ok else 3


def _dry_fire_head(acct, region, model, nonce, extra=None):
    row = {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct, "region": region,
           "model": model, "nonce": nonce, "status": 200, "chars": 17123, "lat": 0.05,
           "reqid": "dry", "err": None, "dry": True}
    if extra:
        row.update(extra)
    return row


def _dry_run_short(rates, duration):
    gates = {r: Gate(rates[r]) for r in R.REGIONS8}
    stop = threading.Event()
    t_end = time.time() + duration
    ths = []
    for r in R.REGIONS8:
        for j in range(LANES):
            th = threading.Thread(target=worker, args=(r, "DRY", gates[r], t_end, stop),
                                  daemon=True)
            th.start()
            ths.append(th)
    while time.time() < t_end:
        time.sleep(0.05)
    stop.set()
    for th in ths:
        th.join(timeout=5)
    drain_parses(timeout=30.0, finalize_leftovers=True, tag="DRY")


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "fire":
        return cmd_fire()
    if cmd == "dryfire":
        return cmd_dryfire()
    if cmd == "selftest":
        return cmd_selftest()
    return R.main()


if __name__ == "__main__":
    sys.exit(main())
