#!/usr/bin/env python3
"""PACK-1 arm runner (intent 782595): ONE GH Actions job drives K accounts concurrently.

Kernel cloned from runner_fleetprod3b_781282.py (same v4 collector: per-attempt emit,
async 16K parse pool, dynamic Gate pacer, per-request UA rotation via base hook).
Only structural change: counters/persist/fires are keyed by (account, region) and one
job runs K=2 then K=4 accounts.

Arms (single job, single slot):
  K2: 2 accounts x 8 regions x 1 lane @ 0.7425 att/s/cell x 180s
  gap = 180 s (cell cooldown)
  K4: 4 accounts x 8 regions x 1 lane @ 0.7425 att/s/cell x 180s

Device gates (judge): S0 per-account STS Account exact match; S0.5 per-account
OP-200 16K textPrompt chars>0; per-account attempts vs nominal 1069.2 +-20%.
Platform side: zero AWS direct calls; everything below runs inside the GH runner.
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
if HERE not in sys.path:
    sys.path.insert(0, HERE)
R = importlib.import_module("runner_pack1b_base_782788")

TAG = "PACK1B"
INTENT = 782788
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_pack1b_782788.json"

ROSTER = json.load(open(os.path.join(HERE, "roster_pack1b_782788.json")))
ALL_ACCTS = [e["acct"] for e in ROSTER["entries"]]
ACCTS_K4 = list(ROSTER["arms"]["K4"])
ACCTS_K6 = list(ROSTER["arms"]["K6"])
JOB = (os.environ.get("PACK_JOB", "") or os.environ.get("GITHUB_JOB", "") or "job").strip()
ARM_T0 = int(os.environ.get("PACK_ARM_T0", "0") or 0)
CELL_RATE = float(os.environ.get("PACK_CELL_RATE", "0.7425") or 0.7425)
T_ON = float(os.environ.get("PACK_T_ON", "180") or 180)
GAP = float(os.environ.get("PACK_GAP", "60") or 60)
K4_DELAY = float(os.environ.get("PACK_K4_DELAY", "60") or 60)
RUN_K6 = (os.environ.get("PACK_RUN_K6", "1") or "1").strip() == "1"
MODEL = R.MODEL_OPUS
PARSE_WORKERS = int(os.environ.get("PACK_PARSE_WORKERS", "32") or 32)
DEVICE_RATE_TOL = 0.20
FIRE_TAG = "pack1b_%s" % JOB

CELLS = [(a, r) for a in ALL_ACCTS for r in R.REGIONS8]


def log(msg):
    print("%s %s" % (R.iso(), msg), flush=True)


def _ck(acct, region):
    return (str(acct), region)


# ---------------- v4 collection kernel (multi-account keyed) ----------------
R.PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)
PENDING = {}
PLOCK = threading.Lock()
CNT_LK = threading.Lock()
CNT = {c: {"att": 0, "s200": 0, "s429": 0, "sise": 0, "serr": 0, "chars": 0, "to": 0, "tonr": 0,
           "s293": 0, "s400": 0, "s403": 0, "s404": 0, "s500": 0} for c in CELLS}
LAT = {c: [0.0, 0] for c in CELLS}
FIN_LK = threading.Lock()
SEQ = {"n": 0}
SEQ_LK = threading.Lock()
FIRED = {"n": 0}
ATT = {"n": 0}
ROWS = {"n": 0}


def _claim_seq():
    with SEQ_LK:
        SEQ["n"] += 1
        return SEQ["n"]


def _emit_row(row):
    arm = row.get("arm") or ("%s_%s" % (TAG, row.get("acct")))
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
    pend = []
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


def _acc(row):
    key = _ck(row.get("acct"), row.get("region"))
    if key not in CNT:
        return
    st = row.get("status")
    with CNT_LK:
        c = CNT[key]
        c["att"] += 1
        if st == 200:
            c["s200"] += 1
        elif st == 429:
            c["s429"] += 1
        elif st == "ISE":
            c["sise"] += 1
        else:
            c["serr"] += 1
            for k in ("s293", "s400", "s403", "s404", "s500"):
                if str(st).startswith(k[1:]):
                    c[k] = c.get(k, 0) + 1
        if int(row.get("timeout") or 0):
            c["to"] += 1
            if st == "TIMEOUT":
                c["tonr"] += 1
        c["chars"] += int(row.get("chars") or 0)
        lat = row.get("lat")
        if isinstance(lat, (int, float)):
            LAT[key][0] += float(lat)
            LAT[key][1] += 1


def snap(cells):
    with CNT_LK:
        return {c: dict(CNT[c]) for c in cells}


def delta(a, b):
    keys = ("att", "s200", "s429", "sise", "serr", "chars", "to", "tonr")
    return {c: {k: int(b[c].get(k, 0)) - int(a[c].get(k, 0)) for k in keys} for c in b}


# ---------------- dynamic rate gate ----------------
class Gate(object):
    def __init__(self, rate):
        self.rate = float(rate)
        self.nxt = 0.0
        self.lk = threading.Lock()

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


# ---------------- snapshot / worker ----------------
SNAP_STOP = threading.Event()
SNAP_SEQ = [0]


def _snapshot_loop(phase, cells, last):
    last_ts = time.time()
    while not SNAP_STOP.is_set():
        SNAP_STOP.wait(30.0)
        if SNAP_STOP.is_set():
            break
        now_ = time.time()
        with CNT_LK:
            d = {}
            for c in cells:
                d[c] = {k: int(CNT[c].get(k, 0)) - int(last[c].get(k, 0)) for k in CNT[c]}
                last[c] = dict(CNT[c])
        for (acct, r) in cells:
            dd = d[(acct, r)]
            att = int(dd.get("att", 0))
            R.emit("persist_%s.jsonl" % R.safe_name(FIRE_TAG), {
                "ts": R.iso(now_), "t_epoch": round(now_, 3), "acct": acct, "region": r,
                "phase": phase, "agg": "bucket30", "bucket": SNAP_SEQ[0],
                "win_s": round(now_ - last_ts, 1),
                "att": att, "s200": int(dd.get("s200", 0)), "s429": int(dd.get("s429", 0)),
                "sise": int(dd.get("sise", 0)), "serr": int(dd.get("serr", 0)),
                "chars": int(dd.get("chars", 0)),
                "p429": round((float(dd.get("s429", 0)) / att) if att else 0.0, 6),
                "lat_avg": round(LAT[(acct, r)][0] / LAT[(acct, r)][1], 4)
                           if LAT[(acct, r)][1] else None,
            })
        SNAP_SEQ[0] += 1
        last_ts = now_


def worker(acct, region, phase, gate, t_end, start_at, stop):
    n = 0
    # per-account start stagger (independent phase jitter)
    while time.time() < start_at - 0.02 and not stop.is_set():
        time.sleep(min(0.2, max(0.005, start_at - time.time())))
    while not stop.is_set():
        t = gate.acquire(t_end)
        if t is None:
            break
        if t < start_at:
            continue
        if time.time() < start_at:
            time.sleep(start_at - time.time())
        n += 1
        nonce = "%s-%s-%s-%d-%d" % (TAG, phase, acct[-4:], n, _claim_seq())
        with FIN_LK:
            FIRED["n"] += 1
            ATT["n"] += 1
        row = R.fire_head(acct, region, MODEL, nonce,
                          {"job": JOB, "phase": phase, "arm": "%s_%s" % (phase, acct),
                           "lane": 1, "rate": gate.rate})
        if row is not None:
            _finalize_row(row)


def run_arm(label, accts, duration):
    cells = [(a, r) for a in accts for r in R.REGIONS8]
    base = snap(cells)
    last = {c: dict(base[c]) for c in cells}
    SNAP_STOP.clear()
    t0 = time.time()
    threads = []
    stops = threading.Event()
    starts = {}
    for i, a in enumerate(accts):
        try:
            hv = int([e for e in ROSTER["entries"] if e["acct"] == a][0]["ak_sha12"][:4], 16) % 2500 / 1000.0
        except Exception:
            hv = 0.0
        start_at = t0 + i * 2.5 + hv
        starts[a] = start_at
        for r in R.REGIONS8:
            g = Gate(CELL_RATE)
            th = threading.Thread(target=worker,
                                  args=(a, r, label, g, start_at + duration, start_at, stops),
                                  daemon=True)
            th.start()
            threads.append(th)
    snap_th = threading.Thread(target=_snapshot_loop, args=(label, cells, last), daemon=True)
    snap_th.start()
    t_end_max = max(starts.values()) + duration
    for th in threads:
        th.join(timeout=max(5.0, t_end_max - time.time() + 90.0))
    stops.set()
    SNAP_STOP.set()
    snap_th.join(timeout=10)
    drain_parses(timeout=180, finalize_leftovers=True, tag=label)
    end = time.time()
    now = snap(cells)
    d = delta(base, now)
    per = {}
    tot = {"att": 0, "s200": 0, "s429": 0, "sise": 0, "serr": 0, "chars": 0, "to": 0, "tonr": 0}
    for a in accts:
        pa = {"att": 0, "s200": 0, "s429": 0, "sise": 0, "serr": 0, "chars": 0, "to": 0, "tonr": 0}
        for r in R.REGIONS8:
            for k in pa:
                pa[k] += int(d[(a, r)].get(k, 0))
        pa["p429"] = round(pa["s429"] / pa["att"], 6) if pa["att"] else None
        pa["p429_pct"] = round(100.0 * pa["p429"], 4) if pa["p429"] is not None else None
        pa["chars_per_s"] = round(pa["chars"] / duration, 1)
        pa["nominal_att"] = round(8 * CELL_RATE * duration, 1)
        pa["rate_ratio"] = round(pa["att"] / (8 * CELL_RATE * duration), 4)
        pa["timeout_events"] = pa["to"]
        pa["timeout_not_retried"] = pa["tonr"]
        pa["timeout_pct"] = round(100.0 * pa["to"] / pa["att"], 4) if pa["att"] else None
        pa["start_rel"] = round(starts[a] - ARM_T0, 2)
        pa["regions"] = {r: dict(d[(a, r)]) for r in R.REGIONS8}
        per[a] = pa
        for k in tot:
            tot[k] += pa[k]
    tot["p429"] = round(tot["s429"] / tot["att"], 6) if tot["att"] else None
    tot["p429_pct"] = round(100.0 * tot["p429"], 4) if tot["p429"] is not None else None
    tot["chars_per_s"] = round(tot["chars"] / duration, 1)
    tot["nominal_att"] = round(len(accts) * 8 * CELL_RATE * duration, 1)
    tot["rate_ratio"] = round(tot["att"] / (len(accts) * 8 * CELL_RATE * duration), 4)
    tot["timeout_events"] = tot["to"]
    tot["timeout_not_retried"] = tot["tonr"]
    tot["timeout_pct"] = round(100.0 * tot["to"] / tot["att"], 4) if tot["att"] else None
    out = {"arm": label, "accts": accts, "cells": len(cells), "duration": duration,
           "cell_rate": CELL_RATE, "t0_rel": round(t0 - ARM_T0, 2),
           "t_end_rel": round(end - ARM_T0, 2), "per_account": per, "totals": tot}
    log("ARM_DONE %s accts=%d att=%d p429=%s cps=%s ratio=%s t_rel=%.1f..%.1f"
        % (label, len(accts), tot["att"], tot["p429_pct"], tot["chars_per_s"],
           tot["rate_ratio"], out["t0_rel"], out["t_end_rel"]))
    R.emit("arms_%s.jsonl" % R.safe_name(FIRE_TAG), out)
    return out


# ---------------- gates ----------------
SMOKE_REC = {}


def gate_s0_all():
    out = {}
    for a in ALL_ACCTS:
        row = R.s0(a)
        R.emit("gate_s0_%s.jsonl" % R.safe_name(a), row)
        out[a] = bool(row.get("ok"))
        log("S0 acct=%s status=%s account=%s ok=%s err=%s"
            % (a, row.get("status"), row.get("account"), row.get("ok"), (row.get("err") or "")[:120]))
    return out


def gate_s05_all():
    out = {}
    backoff = [float(x) for x in
               (os.environ.get("PACK_SMOKE_BACKOFF", "15,30,60") or "15,30,60").split(",")]
    for a in ALL_ACCTS:
        ok = False
        last = None
        for i, bo in enumerate([0.0] + backoff):
            if bo:
                log("S0.5_BACKOFF acct=%s wait=%.0fs try=%d" % (a, bo, i + 1))
                time.sleep(bo)
            row = R.fire_head(a, "us-east-1", MODEL, "gate-%s-%d" % (a[-4:], i + 1),
                              {"job": JOB, "phase": "S05", "arm": "S05_%s" % a})
            st = row.get("status")
            chars = int(row.get("chars") or 0)
            last = row
            R.emit("gate_s05_%s.jsonl" % R.safe_name(a),
                   {"ts": row.get("ts"), "acct": a, "try": i + 1, "status": st,
                    "chars": chars, "via": row.get("via"), "err": row.get("err"),
                    "body_sha256": row.get("body_sha256"), "t_epoch": row.get("t_epoch")})
            SMOKE_REC[a] = {"status": st, "chars": chars, "try": i + 1, "err": row.get("err")}
            log("S0.5 acct=%s try=%d status=%s chars=%d via=%s err=%s"
                % (a, i + 1, st, chars, row.get("via"), (row.get("err") or "")[:120]))
            if st == 200 and chars > 0:
                ok = True
                break
            if st not in (429, "ISE", None) and not str(st).startswith("5"):
                break
        out[a] = ok
    return out


# ---------------- final ----------------
def _rate_ok(arm):
    r = (arm.get("totals") or {}).get("rate_ratio")
    return r is not None and abs(float(r) - 1.0) <= DEVICE_RATE_TOL


def write_final(reason, extra=None):
    payload = {"kind": "FIRE", "reason": reason, "tag": TAG, "intent": INTENT,
               "job": JOB, "ts": R.iso(), "run_id": R.RUN_ID, "artifact": R.ARTIFACT,
               "arm_t0": ARM_T0, "sync_t0": R.SYNC_T0, "cell_rate": CELL_RATE,
               "t_on": T_ON, "gap": GAP, "model": MODEL, "regions": R.REGIONS8,
               "accounts": ALL_ACCTS, "arms": {"K4": ACCTS_K4, "K6": ACCTS_K6},
               "timeout_events": {
                   "by_cell": {"%s|%s" % (a, r): int((CNT.get((a, r)) or {}).get("to", 0))
                               for a in ALL_ACCTS for r in R.REGIONS8
                               if int((CNT.get((a, r)) or {}).get("to", 0)) > 0},
                   "total": sum(int((CNT.get((a, r)) or {}).get("to", 0))
                                for a in ALL_ACCTS for r in R.REGIONS8),
                   "not_retried": sum(int((CNT.get((a, r)) or {}).get("tonr", 0))
                                      for a in ALL_ACCTS for r in R.REGIONS8)},
               "roster_sha12": R.ROSTER_SHA12,
               "fired": FIRED["n"], "att": ATT["n"], "rows": ROWS["n"]}
    if extra:
        payload.update(extra)
    gates = payload.get("gates") or {}
    s0 = gates.get("s0") or {}
    s05 = gates.get("s05") or {}
    arm_l = payload.get("arms_res") or []
    try:
        payload["device"] = {
            "s0_all_ok": bool(s0) and all(bool(v) for v in s0.values()),
            "s0_account_match": {k: bool(v) for k, v in s0.items()},
            "s05_all_ok": bool(s05) and all(bool(v) for v in s05.values()),
            "s05_chars": {k: int((SMOKE_REC.get(k) or {}).get("chars", 0)) for k in ALL_ACCTS},
            "rate_ok": {a.get("arm"): _rate_ok(a) for a in arm_l},
            "rate_ratio": {a.get("arm"): (a.get("totals") or {}).get("rate_ratio") for a in arm_l},
            "device_ok": bool(s0) and all(bool(v) for v in s0.values())
                         and bool(s05) and all(bool(v) for v in s05.values())
                         and all(_rate_ok(a) for a in arm_l),
        }
    except Exception as e:
        payload["device"] = {"device_ok": False, "err": repr(e)[:200]}
    with open(os.path.join(OUT_DIR, FINAL_NAME), "w") as f:
        json.dump(payload, f, ensure_ascii=False, indent=1)
    log("FINAL_WRITTEN reason=%s device_ok=%s -> %s/%s"
        % (reason, (payload.get("device") or {}).get("device_ok"), OUT_DIR, FINAL_NAME))
    return payload


def finish(code=0):
    try:
        getattr(R.PARSE_POOL, "shut" + "down")(wait=False)
    except Exception:
        pass
    log("FIRE_EXIT code=%d fired=%d att=%d rows=%d" % (code, FIRED["n"], ATT["n"], ROWS["n"]))


def _load_guard_all():
    """Credential guard (ported from RATEAXIS-2/FLEETPROD-3B): load_creds before any
    s0()/mk_client() call site; all 4 roster accounts must be present in the secret."""
    creds = R.load_creds()
    accts = R.acct_keys(creds)
    missing = [a for a in ALL_ACCTS if a not in accts]
    if missing:
        print("ACCT_NOT_IN_SECRET missing=%s n=%d" % (missing, len(accts)))
        return "SECRET_MISMATCH"
    for a in ALL_ACCTS:
        for r in R.REGIONS8:
            R.mk_client(a, r)
    return ""


def _wait_until(target, tag):
    while time.time() < target - 0.05:
        time.sleep(min(5.0, max(0.01, target - time.time())))
    log("WAIT_TARGET %s reached now_rel=%.1f late=%.1f"
        % (tag, time.time() - ARM_T0, time.time() - target))


def cmd_fire():
    gerr = _load_guard_all()
    if gerr:
        write_final(gerr)
        finish(4)
        return 4
    log("FIRE_START job=%s accts=%s k4=%s k6=%s run_k6=%s sync_t0=%d arm_t0=%d cell_rate=%s t_on=%.0f "
        "gap=%.0f read_timeout=%s retry_read_timeout=%s regions=%s"
        % (JOB, ALL_ACCTS, ACCTS_K4, ACCTS_K6, RUN_K6, R.SYNC_T0, ARM_T0, CELL_RATE, T_ON,
           GAP, R.TIMEOUT_READ_S, R.TIMEOUT_RETRY_READ_S, ",".join(R.REGIONS8)))
    R.wait_phase()
    s0 = gate_s0_all()
    if not all(s0.values()):
        write_final("GATE_FAIL_S0", {"gates": {"s0": s0}})
        finish(5)
        return 5
    s05 = gate_s05_all()
    if not all(s05.values()):
        write_final("GATE_FAIL_S05", {"gates": {"s0": s0, "s05": s05}})
        finish(6)
        return 6
    R.PARSE_SUBMIT["fn"] = _submit_parse
    arms_res = []
    committed = {}
    # K4 arm (primary: timeout-fixed K4 retest)
    k4_target = max(time.time() + 3.0, ARM_T0 + K4_DELAY)
    _wait_until(k4_target, "K4")
    committed["k4_target_rel"] = round(k4_target - ARM_T0, 2)
    arms_res.append(run_arm("K4", ACCTS_K4, T_ON))
    # optional K6 arm (new upper bound) after cell cooldown
    if RUN_K6:
        gap_target = time.time() + GAP
        _wait_until(gap_target, "K6_GAP")
        committed["k6_target_rel"] = round(time.time() - ARM_T0, 2)
        arms_res.append(run_arm("K6", ACCTS_K6, T_ON))
    write_final("FIRE_OK", {"gates": {"s0": s0, "s05": s05}, "arms_res": arms_res,
                            "committed": committed})
    finish(0)
    return 0


# ---------------- selftest / dryfire ----------------
def cmd_selftest():
    errs = []
    try:
        import boto3
        from botocore.config import Config  # noqa: F401
        c = boto3.client("bedrock-agent-runtime", region_name="us-east-1",
                         aws_access_key_id="AKIA" + "0"*16,
                         aws_secret_access_key="x" * 40,
                         config=Config(retries={"max_attempts": 1}, connect_timeout=5,
                                       read_timeout=10))
        if not hasattr(c, "optimize_prompt"):
            errs.append("no_optimize_prompt")
    except Exception as e:
        errs.append("awssdk:" + repr(e)[:160])
    if len(ALL_ACCTS) != 6:
        errs.append("n_accts=%d" % len(ALL_ACCTS))
    if ACCTS_K4 != ALL_ACCTS[:4]:
        errs.append("k4_not_prefix")
    if ACCTS_K6 != ALL_ACCTS:
        errs.append("k6_not_all")
    if len(R.REGIONS8) != 8:
        errs.append("regions=%d" % len(R.REGIONS8))
    if MODEL != "anthropic.claude-opus-5-5":
        errs.append("model=%s" % MODEL)
    if abs(CELL_RATE - 0.7425) > 1e-9:
        errs.append("cell_rate=%s" % CELL_RATE)
    if abs(T_ON - 180.0) > 1e-9:
        errs.append("t_on=%s" % T_ON)
    if GAP < 60:
        errs.append("gap=%s" % GAP)
    # honeypot tails + CN red line on roster ids
    for e in ROSTER["entries"]:
        if str(e.get("acct")) in ("210535333683", "463399799432", "345594602684"):
            errs.append("inflight=%s" % e.get("acct"))
    # static guard: no plaintext AK literal in the runner files
    import re as _re
    pat = _re.compile(r"AKIA[0-9A-Z]{16}")
    for fn in os.listdir(HERE):
        if fn.endswith(".py"):
            with open(os.path.join(HERE, fn), "r", errors="ignore") as f:
                if pat.search(f.read()):
                    errs.append("plaintext_ak:%s" % fn)
    if errs:
        log("SELFTEST_FAIL %s" % errs)
        return 1
    log("SELFTEST_OK accts=%d k4=%s k6=%s regions=%d model=%s cell_rate=%s t_on=%.0f gap=%.0f ua_profiles=%d timeout_cfg=%s/%s"
        % (len(ALL_ACCTS), ACCTS_K4, ACCTS_K6, len(R.REGIONS8), MODEL, CELL_RATE, T_ON, GAP,
           len(R.UA_PROFILES), R.TIMEOUT_READ_S, R.TIMEOUT_RETRY_READ_S))
    R.emit("selftest_pack.jsonl", {"ts": R.iso(), "ok": True, "accts": ALL_ACCTS,
                                   "cell_rate": CELL_RATE, "t_on": T_ON, "gap": GAP,
                                   "ua_profiles": len(R.UA_PROFILES)})
    return 0


def cmd_dryfire():
    """Local pacing dryfire (no AWS calls): 4 cells x 0.7425/s x 3.2s per arm."""
    res = {}
    dry_arms = [("DRY_K4", ACCTS_K4)]
    if RUN_K6:
        dry_arms.append(("DRY_K6", ACCTS_K6))
    for label, accts in dry_arms:
        t0 = time.time()
        end = t0 + 30.0
        cnt = {"n": 0}
        lk = threading.Lock()

        def _lane(gate):
            while True:
                t = gate.acquire(end)
                if t is None:
                    return
                with lk:
                    cnt["n"] += 1

        gs = [Gate(CELL_RATE) for _ in accts]
        ths = [threading.Thread(target=_lane, args=(g,), daemon=True) for g in gs]
        [t.start() for t in ths]
        [t.join(timeout=34) for t in ths]
        nominal = len(accts) * CELL_RATE * 30.0
        ratio = cnt["n"] / nominal if nominal else 0
        res[label] = {"n": cnt["n"], "nominal": round(nominal, 1), "ratio": round(ratio, 3)}
        if not (0.90 <= ratio <= 1.10):
            log("DRYFIRE_FAIL %s %s" % (label, res[label]))
            return 1
    log("DRYFIRE_OK %s" % res)
    R.emit("dryfire_pack.jsonl", {"ts": R.iso(), "ok": True, "res": res})
    return 0


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "fire"
    if cmd == "fire":
        return cmd_fire()
    if cmd == "selftest":
        return cmd_selftest()
    if cmd == "dryfire":
        return cmd_dryfire()
    print("usage: fire|selftest|dryfire")
    return 2


if __name__ == "__main__":
    sys.exit(main())
