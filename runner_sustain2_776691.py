#!/usr/bin/env python3
"""SUSTAIN runner (intent 776691) - time structure of the RUNNERCAP2 transient envelope.

One runner / one job / sequential phases inside ONE fire step:
  G  : S0 STS exact match x3 + S0.5 OP-200 16K gate x3
  M1 : 3 accts x 8 non-AP regions x 0.7425 att/s/cell = 17.82 att/s, 900s (30 x 30s buckets)
  M2 : half rate 0.37125 att/s/cell = 8.91 att/s, 300s (10 buckets)
  R  : 300s absolute silence, then 60s refill probe at 0.7425/cell (2 buckets)

Artifact rows are 30s-bucket aggregates per (arm, acct, region) - no per-fire rows (<=2000 lines).
"""
import json, math, os, sys, threading, time
from concurrent.futures import ThreadPoolExecutor

import runner_runnercap2_base_776281 as R

R.SECRET_ENV = "SUSTAIN2_KEYS"

TAG = "SUSTAIN"
INTENT = 776691
MODEL = R.MODEL_OPUS
ACCTS = ["862351449519", "654654426398", "980413424150"]
DRY1, DRY2, DRY3 = "111111111111", "222222222222", "333333333333"
REGIONS = list(R.REGIONS8)
CELL_FULL = 0.7425
CELL_HALF = 0.37125
M1_S = 900.0
M2_S = 300.0
R_SILENT_S = 300.0
R_PROBE_S = 60.0
LANES = 6
BUCKET_S = 30.0
GATE_ATTEMPTS = 4
GATE_SPACING = 10
PARSE_WORKERS = 256
BODY_SHA12 = "8119a90a"
M1_START_OFF = 120.0

ALOCK = threading.Lock()
AGG = {}
ARM_TOT = {}
CELL_TOT = {}
SERIES = {}
FLUSHED = set()
FLUSH_STOP = threading.Event()
PENDING = {"n": 0}
PLOCK = threading.Lock()
PLCOND = threading.Condition(PLOCK)
PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)


def read_any(name):
    p = os.path.join(R.OUT_DIR, name if name.endswith(".jsonl") or name.endswith(".json") else name + ".jsonl")
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p, encoding="utf-8", errors="replace"):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def log(msg):
    print("[%s] %s" % (R.iso(), msg), flush=True)


def _blank():
    return {"att": 0, "ok": 0, "n429": 0, "chars": 0, "lat_sum": 0.0,
            "s200": 0, "s200z": 0, "s429": 0, "s403": 0, "s400": 0, "s404": 0,
            "s5xx": 0, "s_exc": 0, "other": 0, "err_samples": {}}


def _cls(row):
    st = row.get("status")
    if isinstance(st, int):
        if st == 200:
            return "ok" if int(row.get("chars") or 0) > 0 else "s200z"
        return {429: "s429", 403: "s403", 400: "s400", 404: "s404"}.get(st,
               "s5xx" if 500 <= st < 600 else "other")
    return "s_exc"


def _bump(d, cls, chars, lat, err):
    d["att"] += 1
    d["lat_sum"] += lat
    if cls == "ok":
        d["ok"] += 1
        d["chars"] += chars
        d["s200"] += 1
    elif cls == "s200z":
        d["s200z"] += 1
    else:
        d[cls] = d.get(cls, 0) + 1
        if err and len(d["err_samples"]) < 3:
            k = str(err)[:140]
            d["err_samples"][k] = d["err_samples"].get(k, 0) + 1


def record_fire(row):
    arm = str(row.get("arm") or "?")
    acct = str(row.get("acct") or "?")
    region = str(row.get("region") or "?")
    bt = float(row.get("bucket_t") or 0.0)
    lat = float(row.get("lat") or 0.0)
    cls = _cls(row)
    chars = int(row.get("chars") or 0)
    err = row.get("err") or ""
    with ALOCK:
        for d in (AGG.setdefault((arm, acct, region, bt), _blank()),
                  ARM_TOT.setdefault(arm, _blank()),
                  CELL_TOT.setdefault((arm, acct, region), _blank())):
            _bump(d, cls, chars, lat, err)
        se = SERIES.setdefault((arm, bt), {"bucket_t": bt, "att": 0, "ok": 0, "n429": 0, "chars": 0})
        se["att"] += 1
        if cls == "ok":
            se["ok"] += 1
            se["chars"] += chars
        elif cls == "s429":
            se["n429"] += 1


def _flush_closed(now_ts, force=False):
    out = []
    with ALOCK:
        for k in list(AGG.keys()):
            if k in FLUSHED:
                continue
            bt = k[3]
            if force or (bt + BUCKET_S + 45.0) <= now_ts:
                out.append((k, AGG.pop(k)))
                FLUSHED.add(k)
    for k, b in out:
        arm, acct, region, bt = k
        mix = {kk: b[kk] for kk in ("s200", "s200z", "s429", "s403", "s400", "s404",
                                     "s5xx", "s_exc", "other") if b.get(kk)}
        R.emit("persist_%s.jsonl" % R.safe_name(arm), {
            "arm": arm, "acct": acct, "region": region, "bucket_t": bt,
            "t_iso": R.iso(bt), "attempts": b["att"], "ok": b["ok"], "n429": b["n429"],
            "chars": b["chars"],
            "lat_avg": round(b["lat_sum"] / b["att"], 4) if b["att"] else None,
            "status_mix": mix, "err_samples": b["err_samples"]})
    return len(out)


def _flusher():
    while not FLUSH_STOP.wait(5.0):
        try:
            n = _flush_closed(time.time())
            if n:
                log("FLUSH n=%d" % n)
        except Exception as e:
            log("FLUSH_ERR %s" % str(e)[:160])


def _finalize_row(row, fut):
    try:
        chars, events, text, raw = fut.result()
        row["chars"] = chars
        row["events"] = events
        row["head"] = (text or "")[:80]
        row["tail"] = (text or "")[-80:]
        row["via"] = "textPrompt" if chars > 0 else "none"
        if chars <= 0:
            row["raw_head"] = (raw or "")[:2000]
    except Exception as e:
        row["chars"] = 0
        row["events"] = 0
        row["via"] = "none"
        row["err"] = (row.get("err") or "") + "|PARSE_ERR:" + str(e)[:160]
    try:
        record_fire(row)
    finally:
        with PLCOND:
            PENDING["n"] -= 1
            PLCOND.notify_all()


def _submit_hook(row, resp):
    with PLCOND:
        PENDING["n"] += 1
    fut = PARSE_POOL.submit(R.parse_op_stream, resp)
    fut.add_done_callback(lambda f: _finalize_row(row, f))
    return None


def drain_parses(deadline):
    with PLCOND:
        while PENDING["n"] > 0 and time.time() < deadline:
            PLCOND.wait(timeout=max(0.5, min(5.0, deadline - time.time())))
        left = PENDING["n"]
    log("DRAIN parses_left=%d" % left)
    return left == 0


class Bucket(object):
    def __init__(self, rate, t_start=None):
        self.rate = float(rate)
        self.next = float(t_start) if t_start is not None else time.time()
        self.lock = threading.Lock()

    def acquire(self, t_end):
        with self.lock:
            t = max(self.next, time.time())
            if t >= t_end:
                return False
            self.next = t + 1.0 / max(1e-6, self.rate)
        d = t - time.time()
        if d > 0:
            time.sleep(d)
        return True


def _ceil_bucket(t):
    return math.ceil(t / BUCKET_S) * BUCKET_S


def _bucket_of(t, t_start):
    idx = max(0, int((t - t_start) // BUCKET_S))
    return t_start + idx * BUCKET_S


def lane_worker(arm, acct, region, bucket, t_end, t_start, model):
    n = 0
    while not R.STOP.is_set():
        if time.time() >= t_end:
            break
        if not bucket.acquire(t_end):
            break
        if R.STOP.is_set():
            break
        bt = _bucket_of(time.time(), t_start)
        nonce = "SUS-%s-%s-%s-%d" % (arm, acct[-4:], region.split("-")[0], n)
        n += 1
        row = R.fire_head(acct, region, model, nonce,
                          extra={"arm": arm, "bucket_t": bt, "nonce": nonce})
        if row is not None:
            row["bucket_t"] = bt
            record_fire(row)
    return n


def run_phase(arm, cell_rate, duration_s, t_start, model=MODEL, bucket_s=BUCKET_S):
    t_end = t_start + duration_s
    log("PHASE_START %s rate=%.5f/cell dur=%.0f start=%s end=%s" % (
        arm, cell_rate, duration_s, R.iso(t_start), R.iso(t_end)))
    R.STOP.clear()
    R.PARSE_SUBMIT["fn"] = _submit_hook
    buckets, threads = {}, []
    for a in ACCTS:
        for reg in REGIONS:
            buckets[(a, reg)] = Bucket(cell_rate, t_start)
    for (a, reg), b in buckets.items():
        for _ in range(LANES):
            th = threading.Thread(target=lane_worker,
                                  args=(arm, a, reg, b, t_end, t_start, model), daemon=True)
            threads.append(th)
            th.start()
    left = t_end - time.time()
    while left > 0:
        time.sleep(min(5.0, left))
        left = t_end - time.time()
    R.STOP.set()
    for th in threads:
        th.join(timeout=30)
    drain_parses(time.time() + 150.0)
    _flush_closed(time.time(), force=True)
    R.STOP.clear()
    log("PHASE_DONE %s" % arm)
    return t_start, t_end


def summarize(arm, t_start, t_end, cell_rate):
    with ALOCK:
        tot = dict(ARM_TOT.get(arm) or _blank())
        cells = {("%s|%s" % (a, r)): dict(v) for (aa, a, r), v in CELL_TOT.items() if aa == arm}
        series = sorted([dict(v) for (aa, bt), v in SERIES.items() if aa == arm],
                        key=lambda x: x["bucket_t"])
    dur = max(1e-9, t_end - t_start)
    att = tot["att"]
    nominal = cell_rate * len(REGIONS) * len(ACCTS) * dur
    out = {
        "arm": arm, "t_start": t_start, "t_start_iso": R.iso(t_start),
        "t_end": t_end, "t_end_iso": R.iso(t_end), "duration_s": dur,
        "cell_rate": cell_rate, "attempts": att, "ok": tot["ok"], "n429": tot["n429"],
        "chars": tot["chars"], "chars_per_s": round(tot["chars"] / dur, 2),
        "att_per_s": round(att / dur, 4), "p429": (100.0 * tot["n429"] / att) if att else None,
        "nominal_attempts": round(nominal, 1),
        "rate_ratio_vs_nominal": (att / nominal) if nominal else None,
        "status_mix": {kk: tot[kk] for kk in ("s200", "s200z", "s429", "s403", "s400",
                                             "s404", "s5xx", "s_exc", "other") if tot.get(kk)},
        "err_samples": tot["err_samples"],
        "cells": {k: {"attempts": v["att"], "ok": v["ok"], "n429": v["n429"],
                      "chars": v["chars"], "chars_per_s": round(v["chars"] / dur, 2),
                      "p429": (100.0 * v["n429"] / v["att"]) if v["att"] else None}
                  for k, v in sorted(cells.items())},
        "buckets": series,
    }
    R.emit("arm_%s.json" % R.safe_name(arm), out)
    log("SUM %s att=%d ok=%d n429=%d p429=%s chars/s=%.1f ratio=%.3f buckets=%d" % (
        arm, att, tot["ok"], tot["n429"],
        ("%.2f" % out["p429"]) if out["p429"] is not None else "NA",
        out["chars_per_s"], out["rate_ratio_vs_nominal"] or 0, len(series)))
    return out


def s0_all():
    rows, lock = [], threading.Lock()

    def one(a):
        r = R.s0(a)
        with lock:
            rows.append(r)

    ths = [threading.Thread(target=one, args=(a,), daemon=True) for a in ACCTS]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=90)
    for r in rows:
        R.emit("gate_s0.jsonl", r)
    ok = len(rows) == 3 and all(r.get("ok") and str(r.get("account")) == str(r.get("acct")) for r in rows)
    log("GATE_S0 ok=%s n=%d" % (ok, len(rows)))
    return ok, rows


def s05_gate(model=MODEL, region="us-east-1"):
    res, lock = {}, threading.Lock()

    def work(a):
        ok, last = False, {}
        for k in range(GATE_ATTEMPTS):
            last = R.fire_one(a, region, model, "SUS-S05-%s-%d" % (a[-4:], k))
            txt = (last.get("err") or "") + (last.get("raw_head") or "")
            good = (last.get("status") == 200 and int(last.get("chars") or 0) > 0
                    and "ThrottlingException" not in txt)
            last["via"] = "textPrompt" if good else "none"
            if good:
                ok = True
                break
            if GATE_SPACING and k < GATE_ATTEMPTS - 1:
                time.sleep(GATE_SPACING)
        with lock:
            res[a] = {"ok": ok, "last": last}
        R.emit("gate.jsonl", {"stage": "S0.5", "acct": a, "region": region, "ok": ok,
                              "status": last.get("status"), "chars": last.get("chars"),
                              "via": last.get("via"), "body_sha12": BODY_SHA12,
                              "err": (last.get("err") or "")[:160]})

    ths = [threading.Thread(target=work, args=(a,), daemon=True) for a in ACCTS]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=60 + GATE_ATTEMPTS * (GATE_SPACING + 10))
    ok = len(res) == 3 and all(v["ok"] for v in res.values())
    log("GATE_S0.5 ok=%s res=%s" % (ok, json.dumps({k: v["ok"] for k, v in res.items()})))
    return ok, res


def auth_check(t0):
    reasons, rows = [], 0
    for arm in ("M1", "M2", "R"):
        for r in read_any("persist_%s.jsonl" % R.safe_name(arm)):
            rows += 1
            if str(r.get("acct")) not in ACCTS:
                reasons.append("acct_outside_roster:" + str(r.get("acct")))
            try:
                if float(r.get("bucket_t") or 0) < float(t0) - 5.0:
                    reasons.append("stale_bucket:" + arm)
            except Exception:
                reasons.append("bad_bucket_ts:" + arm)
            if int(r.get("attempts") or 0) <= 0:
                reasons.append("empty_bucket:" + arm)
    if rows == 0:
        reasons.append("zero_rows")
    return rows, sorted(set(reasons))


def fire_main():
    # FIX (SUSTAIN-2 / fact#776628): the fire process MUST load the sealed creds before
    # precreate_clients(). In run 47726613588 fire_main only called precreate_clients(),
    # so CREDS stayed empty -> no clients -> S0 died 3/3 with KeyError('<acct>') and the
    # run made zero real AWS calls. Preflight (separate process) loaded fine, which is why
    # the sealed payload itself was correct.
    creds = R.load_creds()
    log("FIRE_CREDS_LOADED n=%d accts=%s" % (len(creds), ",".join(sorted(R.CREDS.keys()))))
    if sorted(R.CREDS.keys()) != sorted(ACCTS):
        raise SystemExit("FIRE_CREDS_MISMATCH got=%s want=%s" % (
            sorted(R.CREDS.keys()), sorted(ACCTS)))
    R.precreate_clients()
    log("FIRE_CLIENTS_PRECREATED n=%d" % len(R.CLIENTS))
    t0 = float(R.SYNC_T0 or 0.0)
    if t0 <= 0:
        t0 = time.time()
    log("FIRE t0=%s now=%s" % (R.iso(t0), R.iso()))
    while time.time() < t0 - 0.5:
        time.sleep(min(5.0, max(0.05, t0 - time.time())))
    log("FIRE_T0_REACHED now=%s" % R.iso())
    flusher = threading.Thread(target=_flusher, daemon=True)
    flusher.start()

    ok0, rows0 = s0_all()
    ok05, res05 = s05_gate()
    gates = {"s0_ok": bool(ok0), "s05_ok": bool(ok05),
             "s0": [{"acct": r.get("acct"), "account": r.get("account"), "ok": r.get("ok"),
                     "status": r.get("status"), "err": (r.get("err") or "")[:160]}
                    for r in rows0],
             "s05": {a: {"ok": v["ok"], "status": v["last"].get("status"),
                         "chars": v["last"].get("chars"), "via": v["last"].get("via"),
                         "err": (v["last"].get("err") or "")[:160]}
                     for a, v in res05.items()}}
    if not (ok0 and ok05):
        fin = {"tag": TAG, "intent": INTENT, "phase": "GATE_FAIL", "t0_epoch": t0,
               "t0_iso": R.iso(t0), "gates": gates,
               "device": {"ok": False, "reasons": ["GATE_FAIL"]}}
        R.emit("FINAL_sustain_%d.json" % INTENT, fin)
        log("GATE_FAIL_ABORT")
        return 0

    t_m1 = _ceil_bucket(max(t0 + M1_START_OFF, time.time() + 3.0))
    m1 = run_phase("M1", CELL_FULL, M1_S, t_m1)
    t_m2 = _ceil_bucket(time.time() + 3.0)
    m2 = run_phase("M2", CELL_HALF, M2_S, t_m2)
    t_rp = _ceil_bucket(m2[1] + R_SILENT_S)
    log("SILENCE start=%s end=%s" % (R.iso(m2[1]), R.iso(t_rp)))
    while time.time() < t_rp - 0.5:
        time.sleep(min(10.0, max(0.05, t_rp - time.time())))
    rr = run_phase("R", CELL_FULL, R_PROBE_S, t_rp)
    FLUSH_STOP.set()

    s1 = summarize("M1", m1[0], m1[1], CELL_FULL)
    s2 = summarize("M2", m2[0], m2[1], CELL_HALF)
    sr = summarize("R", rr[0], rr[1], CELL_FULL)

    dev = []
    for arm, s in (("M1", s1), ("M2", s2)):
        ratio = s["rate_ratio_vs_nominal"] or 0.0
        if abs(ratio - 1.0) > 0.20:
            dev.append("RATE_MISS_%s_%.3f" % (arm, ratio))
    if s1["ok"] == 0:
        dev.append("ZERO_OK_M1")
    rows, auth = auth_check(t0)
    if auth:
        dev.extend(auth)
    fin = {
        "tag": TAG, "intent": INTENT, "t0_epoch": t0, "t0_iso": R.iso(t0),
        "gates": gates,
        "windows": {"M1": {"start": m1[0], "end": m1[1]},
                    "M2": {"start": m2[0], "end": m2[1]},
                    "R_silent": {"start": m2[1], "end": rr[0]},
                    "R_probe": {"start": rr[0], "end": rr[1]}},
        "arm_M1": s1, "arm_M2": s2, "arm_R": sr,
        "device": {"ok": len(dev) == 0, "reasons": dev},
        "auth": {"rows": rows, "reasons": auth},
        "meta": {"cell_full": CELL_FULL, "cell_half": CELL_HALF, "lanes": LANES,
                 "regions": REGIONS, "accts": ACCTS, "model": MODEL,
                 "body_sha12": BODY_SHA12, "bucket_s": BUCKET_S,
                 "m1_s": M1_S, "m2_s": M2_S, "r_silent_s": R_SILENT_S, "r_probe_s": R_PROBE_S},
    }
    R.emit("FINAL_sustain_%d.json" % INTENT, fin)
    log("FINAL_EMITTED device_ok=%s reasons=%s" % (fin["device"]["ok"], dev))
    return 0


class _MockOptimizeClient(object):
    def optimize_prompt(self, **kw):
        return {"ResponseMetadata": {"RequestId": "dry-req-%d" % (int(time.time() * 1000) % 1000000)},
                "optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {
                    "textPrompt": {"text": "Z" * 64}}}}]}


MOCK_RESP = {"optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {
    "textPrompt": {"text": "Z" * 16000}}}}]}


def _regress_submit_hook(reg_dir):
    R.OUT_DIR = reg_dir
    R.mk_client = lambda acct, region: _MockOptimizeClient()

    def legacy_submit_hook(resp):
        return None
    try:
        legacy_submit_hook({}, {"x": 1})
        raise SystemExit("REGRESSION_A_FAIL: legacy 1-arg hook accepted 2 args")
    except TypeError as e:
        msg = str(e)
    if "positional argument" not in msg:
        raise SystemExit("REGRESSION_A_FAIL: unexpected TypeError: " + msg)
    print("A_BUGGY_REPRO: " + msg, flush=True)
    R.PARSE_SUBMIT["fn"] = legacy_submit_hook
    rowA = R.fire_head("111111111111", "us-east-1", MODEL, "SUS-REGR-1",
                       extra={"arm": "REGR", "bucket_t": 0})
    errA = str((rowA or {}).get("err") or "")
    if not rowA or rowA.get("status") != "EXC" or "positional argument" not in errA:
        raise SystemExit("REGRESSION_A2_FAIL: " + json.dumps(rowA or {})[:300])
    print("A2_FIRE_HEAD_BUGGY_PATH: status=EXC err=" + errA[:180], flush=True)
    R.PARSE_SUBMIT["fn"] = _submit_hook
    rowB = R.fire_head("111111111111", "us-east-1", MODEL, "SUS-REGR-2",
                       extra={"arm": "REGR", "bucket_t": 0})
    if rowB is not None:
        raise SystemExit("REGRESSION_B_FAIL: fixed hook must return None (async)")
    ok = drain_parses(time.time() + 30)
    tot = ARM_TOT.get("REGR") or {}
    good = int(tot.get("ok") or 0) >= 1 and int(tot.get("chars") or 0) == 64
    if not (ok and good):
        raise SystemExit("REGRESSION_B_FAIL drain=%s tot=%s" % (ok, json.dumps(tot)[:300]))
    print("B_FIXED_OK: chars=%d ok=%d (2-arg hook through real fire_head)" % (
        int(tot.get("chars") or 0), int(tot.get("ok") or 0)), flush=True)
    return {"buggy": msg, "fixed": {"chars": int(tot.get("chars") or 0)}}


def dryfire():
    global BUCKET_S
    if os.environ.get("RUNNERCAP2_DRYFIRE", "") != "1":
        print("DRYFIRE_SKIP")
        return 0
    R.SYNC_T0 = 0
    # FIX (SUSTAIN-2): dryfire now walks the REAL sealed loading path. No hand-set
    # R.CREDS, no stubbed precreate_clients / s0 — the fake payload is injected through
    # the same env var shape the wf provides and consumed by the real R.load_creds().
    fake_payload = {"creds": [{"acct": x, "ak": "AK" + ("A" * 18), "sk": "s" * 40, "grp": "Q"}
                              for x in (DRY1, DRY2, DRY3)]}
    os.environ[R.SECRET_ENV] = json.dumps(fake_payload)
    got = R.load_creds()  # real loader: env -> CREDS
    if sorted(R.CREDS.keys()) != sorted((DRY1, DRY2, DRY3)) or len(got) != 3:
        raise SystemExit("DRYFIRE_FAIL load_creds got=%s" % sorted(R.CREDS.keys()))
    print("D_LOAD_CREDS_REAL_OK accts=%s" % ",".join(sorted(R.CREDS.keys())), flush=True)
    try:
        R.precreate_clients()  # real precreate: 3 dry accts x 8 regions local boto3 clients
    except Exception as e:
        raise SystemExit("DRYFIRE_FAIL precreate_clients: %s" % str(e)[:200])
    if len(R.CLIENTS) < 24:
        raise SystemExit("DRYFIRE_FAIL clients=%d < 24" % len(R.CLIENTS))
    print("D_PRECREATE_CLIENTS_OK n=%d" % len(R.CLIENTS), flush=True)
    # Negative regression C: reproduce the old bug faithfully — skip load_creds (CREDS
    # empty), run the legacy fire_main prefix precreate_clients() then s0(). Must raise
    # KeyError('<acct>') inside s0's try BEFORE any network I/O. fact#776628.
    saved = dict(R.CREDS)
    R.CREDS.clear()
    R.precreate_clients()  # legacy fire_main did only this -> 0 clients
    rowC = R.s0(ACCTS[0])
    R.CREDS.update(saved)
    errC = str(rowC.get("err") or "")
    if rowC.get("ok") or errC != "'%s'" % ACCTS[0]:
        raise SystemExit("REGRESSION_C_FAIL: expected KeyError repr %r, got ok=%s err=%r" % (
            "'%s'" % ACCTS[0], rowC.get("ok"), errC[:200]))
    print("C_MISSING_LOAD_CREDS_REPRO: s0 ok=False err=%r (KeyError from empty CREDS)"
          % errC[:80], flush=True)
    reg_dir = os.path.join(R.OUT_DIR, "dry", "reg")
    os.makedirs(reg_dir, exist_ok=True)
    base_out = R.OUT_DIR
    reg = _regress_submit_hook(reg_dir)
    R.OUT_DIR = base_out

    def _mock_fire_head(acct, region, model, nonce, extra=None):
        row = {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct,
               "region": region, "status": 200, "chars": 0, "events": 0, "err": "",
               "lat": 0.01, "model": model, "nonce": nonce}
        row.update(extra or {})
        _submit_hook(row, MOCK_RESP)
        return None

    R.fire_head = _mock_fire_head
    old_bs = BUCKET_S
    BUCKET_S = 2.0
    try:
        n_att = {}
        for arm, rate, dur in (("DRY_M1", 1.0, 6.0), ("DRY_M2", 0.5, 4.0), ("DRY_R", 1.0, 2.0)):
            ts = _ceil_bucket(time.time() + 1.0)
            a, b = run_phase(arm, rate, dur, ts, bucket_s=BUCKET_S)
            s = summarize(arm, a, b, rate)
            n_att[arm] = s["attempts"]
        # assertions
        checks = []
        nom1 = 1.0 * 24 * 6.0
        checks.append(("dry_m1_attempts", n_att["DRY_M1"],
                       "%.0f+-30%%" % nom1, abs(n_att["DRY_M1"] / nom1 - 1.0) <= 0.30))
        t1 = ARM_TOT["DRY_M1"]
        checks.append(("dry_m1_ok", int(t1["ok"]), ">0", int(t1["ok"]) > 0))
        checks.append(("dry_m1_chars", int(t1["chars"]), ">0", int(t1["chars"]) > 0))
        rows1 = read_any("persist_DRY_M1.jsonl")
        satt = sum(int(r.get("attempts") or 0) for r in rows1)
        checks.append(("dry_m1_persist_rows", len(rows1), ">0", len(rows1) > 0))
        checks.append(("dry_m1_persist_sum", satt, str(n_att["DRY_M1"]), satt == n_att["DRY_M1"]))
        t2 = ARM_TOT["DRY_M2"]
        checks.append(("dry_m2_p429_zero", int(t2["n429"]), "0", int(t2["n429"]) == 0))
        checks.append(("dry_r_attempts", n_att["DRY_R"], ">0", n_att["DRY_R"] > 0))
        allok = all(c[3] for c in checks)
        for name, got, exp, good in checks:
            print("DRYFIRE %s got=%s exp=%s %s" % (name, got, exp, "OK" if good else "FAIL"))
        if not allok:
            raise SystemExit("DRYFIRE_FAIL")
    finally:
        BUCKET_S = old_bs
    print("DRYFIRE_ALL_PASS reg_buggy=%s reg_fixed_chars=%d att=%s" % (
        reg["buggy"][:40], reg["fixed"]["chars"], json.dumps(n_att)), flush=True)
    return 0


def selftest():
    ok = R.selftest_base()
    extra = []
    extra.append(("accts_n", len(ACCTS), 3, len(ACCTS) == 3))
    bad_tails = ("PN6P", "P9NY", "YUSR", "344832826821")
    extra.append(("no_honeypot", [a for a in ACCTS if a in bad_tails], "[]",
                  not any(a in bad_tails for a in ACCTS)))
    extra.append(("roster_match", [r[0] for r in R.ROSTER], ACCTS,
                  [r[0] for r in R.ROSTER] == ACCTS))
    extra.append(("body_sha_8119a90a", BODY_SHA12, "8119a90a", BODY_SHA12 == "8119a90a"))
    extra.append(("phase_plan", "%s/%s/%s/%s" % (M1_S, M2_S, R_SILENT_S, R_PROBE_S),
                  "900.0/300.0/300.0/60.0",
                  (M1_S, M2_S, R_SILENT_S, R_PROBE_S) == (900.0, 300.0, 300.0, 60.0)))
    extra.append(("rates", "%.5f/%.5f" % (CELL_FULL, CELL_HALF), "0.74250/0.37125",
                  (CELL_FULL, CELL_HALF) == (0.7425, 0.37125)))
    extra.append(("ceil_bucket", _ceil_bucket(100.0), 120.0, _ceil_bucket(100.0) == 120.0))
    extra.append(("cls_429", _cls({"status": 429}), "s429", _cls({"status": 429}) == "s429"))
    extra.append(("cls_ok", _cls({"status": 200, "chars": 5}), "ok",
                  _cls({"status": 200, "chars": 5}) == "ok"))
    extra.append(("cls_200z", _cls({"status": 200, "chars": 0}), "s200z",
                  _cls({"status": 200, "chars": 0}) == "s200z"))
    for name, got, exp, good in extra:
        print("SELFTESTX %s got=%s exp=%s %s" % (name, got, exp, "OK" if good else "FAIL"))
    ok = ok and all(x[3] for x in extra)
    print("RUNNER_SELFTEST_OK" if ok else "RUNNER_SELFTEST_FAIL")
    return 0 if ok else 1


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "wait"
    os.makedirs(R.OUT_DIR, exist_ok=True)
    if cmd == "wait":
        return R.wait_phase() or 0
    if cmd == "preflight":
        R.preflight()
        return 0
    if cmd == "selftest":
        return selftest()
    if cmd == "dryfire":
        return dryfire()
    if cmd == "fire":
        return fire_main()
    raise SystemExit("unknown command " + cmd)


if __name__ == "__main__":
    sys.exit(main() or 0)
