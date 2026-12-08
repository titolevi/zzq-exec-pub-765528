#!/usr/bin/env python3
"""RATEGAP (intent 781501): locate the rate knee in the untested 0.9650->1.16 band
and produce a per-region r_max map (v7.1).

RATEUP-1 (fact#781467) proved 0.9650 att/s/cell clean at production width
(8 regions x 0.9650 x 300s, p429 1.16%/1.29%). KNEEFINE C arm (fact#781219) only
showed one region at 1.197 att/s x 5 lanes is throttled (p429 67.76%). The ladder
between 0.9650 and 1.16 was never measured.

Phase L (T0+120/240/360/480, 60s each, 1 lane/cell, 8 regions):
    rates 1.0100 / 1.0600 / 1.1100 / 1.1600 att/s/cell; >=60s cooldown per cell
    between points (points are 120s apart, 60s duty + 60s gap).
Phase C (T0+600, 180s, 1 lane/cell): per-region confirm at
    r_max(region) = highest L point with p429<=2% and att>=0.8*nominal (fallback
    0.9650 if even 1.01 fails). If the confirm wave at r_max(region) shows
    p429>2%, the region is downgraded to the next lower clean L point.

Pre-registered verdict (judge): per-region per-point p429 table with 429 vs ISE/other
separated and chars/s per region; all 8 regions same r_max => RATEGAP_GLOBAL_{r_max}_
{Sigma_agg}; >=6 regions r_max>=1.01 and heterogeneous => RATEGAP_PERREGION_{map}_
{Sigma_r_max}_{Sigma_agg}; all 8 regions fail at 1.01 => RATEGAP_NOGAIN_{p429@1.01}.
Weak three (ca-central-1 / eu-central-1 / eu-west-1) reported separately with
ISE / p429 / chars/s three-metric split.

Keeps the PRODCHAIN-4 v4 kernel (every attempt incl. 429/ISE/err persisted) and the
S0/S0.5 gates (STS account exact match; 16K OP-200 smoke with 429 backoff 15/30/60s).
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
R = importlib.import_module("runner_rategap_base_781501")

TAG = "RATEGAP"
INTENT = 781501
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_rategap_781501.json"

MY_ACCT = (os.environ.get("RATEGAP_ACCT", "") or "").strip()
JOB = (os.environ.get("RATEGAP_JOB", "") or "job").strip()
ROLE = JOB[:1].upper() if JOB else "K"
FIRE_TAG = JOB
SMOKE_DELAY = float(os.environ.get("RATEGAP_SMOKE_DELAY", "0") or 0)
ARM_T0 = int(os.environ.get("RATEGAP_ARM_T0", "0") or 0)
LANES = int(os.environ.get("RATEGAP_LANES", "1") or 1)
SMOKE_BACKOFF = [float(x) for x in
                 (os.environ.get("RATEGAP_SMOKE_BACKOFF", "15,30,60") or "15,30,60").split(",")]
DEVICE_RATE_TOL = 0.20
MODEL = R.MODEL_OPUS

# RATEGAP ladder (intent 781501): 4 rate points x 8 regions x 60s x 1 lane.
# Point starts at T0+120/240/360/480 -> 60s duty + 60s per-cell cooldown between points.
# Nominal L attempts/account = 8*(1.01+1.06+1.11+1.16)*60 = 2,083.2.
PHASE_L_RATES = [1.0100, 1.0600, 1.1100, 1.1600]
L_OFFSETS = [120.0, 240.0, 360.0, 480.0]
L_DUR = 60.0
C_OFFSET = 600.0
C_DUR = 180.0
FALLBACK_RATE = 0.9650
CLEAN_P429 = 0.02
CLEAN_MIN_EMIT = 0.80


def l_label(rate):
    return "L_%04d" % int(round(rate * 10000))


def build_arms():
    return [(l_label(rt), [(reg, rt) for reg in R.REGIONS8], L_DUR) for rt in PHASE_L_RATES]


def arm_offsets():
    return list(L_OFFSETS)


def _cell_clean(rec, reg):
    """Pre-registered cell cleanliness: p429<=2% and emission>=80% of nominal."""
    pr = (rec.get("per_region") or {}).get(reg) or {}
    att = int(pr.get("att") or 0)
    s429 = int(pr.get("s429") or 0)
    rate = float(pr.get("rate") or 0.0)
    dur = float(rec.get("dur") or 0.0)
    nominal = rate * dur
    if att <= 0 or nominal <= 0:
        return False, {"reason": "no_att", "att": att}
    if att < CLEAN_MIN_EMIT * nominal:
        return False, {"reason": "low_emission", "att": att, "nominal": round(nominal, 1),
                       "ratio": round(att / nominal, 4)}
    p = s429 / att
    return (p <= CLEAN_P429), {"p429": round(p, 6), "att": att, "s429": s429,
                               "nominal": round(nominal, 1),
                               "ratio": round(att / nominal, 4)}


def compute_rmax(lrecs):
    """lrecs: list of (rate, rec) ascending. Returns (rmax_map, detail_map)."""
    rmax, detail = {}, {}
    for reg in R.REGIONS8:
        best = None
        pts = {}
        for rate, rec in lrecs:
            ok, info = _cell_clean(rec, reg)
            info["clean"] = ok
            pts["%.4f" % rate] = info
            if ok:
                best = rate
        rmax[reg] = best if best is not None else FALLBACK_RATE
        detail[reg] = {"rmax_L": rmax[reg], "points": pts,
                       "source": "L" if best is not None else "fallback_0.9650"}
    return rmax, detail


def apply_confirm(rmax, ldetail, crec):
    """Confirm wave verdict: pass -> keep; fail -> downgrade to next lower clean L point."""
    final, cdetail = {}, {}
    for reg in R.REGIONS8:
        r = rmax[reg]
        ok, info = _cell_clean(crec, reg)
        if ok:
            final[reg] = r
            cdetail[reg] = {"confirm": "PASS", "rate": r, **info}
            continue
        lower = sorted(float(k) for k, v in ldetail[reg]["points"].items()
                       if v.get("clean") and float(k) < r)
        nr = lower[-1] if lower else FALLBACK_RATE
        final[reg] = nr
        cdetail[reg] = {"confirm": "DOWNGRADE", "rate_attempted": r, "rate_final": nr, **info}
    return final, cdetail


def log(msg):
    print("%s %s" % (R.iso(), msg), flush=True)


# ---------------- v4 collection kernel (per-attempt emit, #778319 fix) ----------------
PARSE_WORKERS = int(os.environ.get("RATEGAP_PARSE_WORKERS", "32") or 32)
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
CNT = {r: {k: 0 for k in ("att", "s200", "s429", "sise", "serr", "chars")} for r in R.REGIONS8}
LAT = {r: [0.0, 0] for r in R.REGIONS8}
CNT_LK = threading.Lock()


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


def run_phase(label, cells, duration, monitor=None):
    """Run one arm over cells=[(region, rate_att_s), ...]; same-region cells aggregate.

    Every attempt row is persisted by the v4 kernel (non-200 included), so p429 is
    directly observable in the artifact.
    """
    t0 = time.time()
    t_end = t0 + float(duration)
    stop = threading.Event()
    rates_by_region = {}
    for r, rt in cells:
        rates_by_region[r] = rates_by_region.get(r, 0.0) + float(rt)
    gates = [Gate(float(rt)) for _, rt in cells]
    start_snap = snap()
    with FIN_LK:
        att_base = ATT["n"]
        rows_base = ROWS["n"]
    SNAP_STOP.clear()
    snap_th = threading.Thread(target=_snapshot_loop, args=(label, {r: dict(start_snap[r]) for r in start_snap}), daemon=True)
    snap_th.start()
    ths = []
    for ci, (r, _rt) in enumerate(cells):
        for _ in range(LANES):
            t = threading.Thread(target=worker, args=(r, label, gates[ci], t_end, stop), daemon=True)
            t.start()
            ths.append(t)
    while time.time() < t_end and not stop.is_set():
        time.sleep(min(5.0, max(0.0, t_end - time.time())))
    stop.set()
    join_deadline = time.time() + 150.0
    for th in ths:
        th.join(max(0.0, join_deadline - time.time()))
        if time.time() >= join_deadline:
            log("LANE_JOIN_TIMEOUT phase=%s" % label)
            break
    SNAP_STOP.set()
    drain_parses(timeout=240.0, finalize_leftovers=True, tag=label)
    end = snap()
    per_region = {}
    tot = {k: 0 for k in ("att", "s200", "s429", "sise", "serr", "chars")}
    for r in R.REGIONS8:
        if r not in rates_by_region:
            per_region[r] = {"rate": None}
            continue
        dd = {k: int(end[r].get(k, 0)) - int(start_snap[r].get(k, 0)) for k in tot}
        dd["rate"] = float(rates_by_region[r])
        per_region[r] = dd
        for k in tot:
            tot[k] += dd[k]
    with FIN_LK:
        att_phase = ATT["n"] - att_base
        rows_phase = ROWS["n"] - rows_base
    nominal = sum(float(rt) for _, rt in cells) * float(duration)
    cap_ratio = (float(rows_phase) / att_phase) if att_phase else 0.0
    rate_ratio = (float(att_phase) / nominal) if nominal else 0.0
    rec = {
        "ts": R.iso(), "job": JOB, "acct": MY_ACCT, "role": ROLE, "phase": label,
        "dur": round(float(duration), 1), "lanes": LANES,
        "regions": sorted(set(r for r, _ in cells)),
        "cells": [[r, round(float(rt), 4)] for r, rt in cells],
        "t0_epoch": round(t0, 3), "t_start_epoch": round(t0, 3),
        "t_rel": round(t0 - ARM_T0, 2) if ARM_T0 else None,
        "att": int(att_phase), "rows": int(rows_phase), "nominal": round(nominal, 1),
        "cap_ratio": round(cap_ratio, 4), "rate_ratio": round(rate_ratio, 4),
        "s200": tot["s200"], "s429": tot["s429"], "sise": tot["sise"], "serr": tot["serr"],
        "chars": tot["chars"],
        "chars_s": round(float(tot["chars"]) / max(1e-9, float(duration)), 1),
        "p429": round(float(tot["s429"]) / att_phase, 6) if att_phase else None,
        "per_region": per_region,
        "device_rate": bool(nominal and abs(rate_ratio - 1.0) > DEVICE_RATE_TOL),
        "device_capture": bool(att_phase and cap_ratio < 0.98),
    }
    R.emit("selfcheck_%s.jsonl" % R.safe_name(FIRE_TAG), rec)
    R.emit("persist_%s.jsonl" % R.safe_name(FIRE_TAG), {
        "ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": MY_ACCT, "region": "*",
        "job": JOB, "phase": label, "agg": "phase_total",
        "win_s": round(time.time() - t0, 1),
        "att": int(att_phase), "rows": int(rows_phase),
        "s200": tot["s200"], "s429": tot["s429"], "sise": tot["sise"], "serr": tot["serr"],
        "chars": tot["chars"],
        "chars_s": round(float(tot["chars"]) / max(1e-9, float(duration)), 1),
        "p429": round(float(tot["s429"]) / att_phase, 6) if att_phase else 0.0,
        "nominal": round(nominal, 1), "rate_ratio": round(rate_ratio, 4),
        "cap_ratio": round(cap_ratio, 4), "dur": round(float(duration), 1),
    })
    log("PHASE_DONE %s att=%d rows=%d s200=%d s429=%d sise=%d serr=%d chars=%d rate_ratio=%.4f cap_ratio=%.4f"
        % (label, att_phase, rows_phase, tot["s200"], tot["s429"], tot["sise"], tot["serr"],
           tot["chars"], rate_ratio, cap_ratio))
    return rec


# ---------------- gates ----------------
SMOKE_REC = {}


def gate_s0():
    row = R.s0(MY_ACCT)
    R.emit("gate_%s.jsonl" % R.safe_name(MY_ACCT), row)
    log("GATE_S0 acct=%s status=%s account=%s ok=%s err=%s"
        % (MY_ACCT, row.get("status"), row.get("account"), row.get("ok"), (row.get("err") or "")[:120]))
    return bool(row.get("ok"))


def gate_s05():
    """Staggered S0.5 smoke at T0+SMOKE_DELAY with 429 backoff (15/30/60 <=3).

    Every attempt row carries t_epoch/t_rel/attempt/first_try/lat so the COLLECT arm
    can compute: first-try 429 rate per slot, burst concurrency k (overlap of same-account
    smoke attempts), and recovery latency after 429.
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
        # smoke pass must be REAL text: the 16K prompt returns ~17k chars; a 36-char
        # RequestId-UUID fallback (INLINEQ false-positive mode #772897) must NOT pass.
        ok = (st == 200 and chars >= 1000 and via == "textPrompt")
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
           "ts": R.iso(), "kind": kind}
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


def _load_guard():
    """Credential guard ported verbatim from RATEAXIS-2 cmd_fire (#778009):
    load_creds() -> acct_keys -> SECRET_MISMATCH -> mk_client precreation.
    RATEAXIS-3 rewrote cmd_fire and lost these lines: the fire process ran with
    CREDS={} and died at the first s0()/mk_client() with KeyError('<acct>')
    (#779495, 6/6 jobs, fired=0, zero AWS calls). Never delete; never reorder
    below the first s0()/mk_client() call site."""
    creds = R.load_creds()
    accts = R.acct_keys(creds)
    if MY_ACCT not in accts:
        print("ACCT_NOT_IN_SECRET acct=%s n=%d" % (MY_ACCT, len(accts)))
        return "SECRET_MISMATCH"
    for reg in R.REGIONS8:
        R.mk_client(MY_ACCT, reg)
    return ""


def cmd_fire():
    # GUARD FIRST (must stay the first statement; static-asserted in selftest)
    gerr = _load_guard()
    if gerr:
        write_final(gerr)
        return 4
    arms = build_arms()
    offs = arm_offsets()
    log("FIRE_START job=%s acct=%s tag=%s sync_t0=%d arm_t0=%d smoke_delay=%.0f lanes=%d arms=%d"
        % (JOB, MY_ACCT, TAG, R.SYNC_T0, ARM_T0, SMOKE_DELAY, LANES, len(arms)))
    R.wait_phase()
    ok0 = gate_s0()
    if not ok0:
        write_final("GATE_FAIL_S0", {"smoke": SMOKE_REC})
        finish(5)
        return 5
    target = R.SYNC_T0 + SMOKE_DELAY
    while time.time() < target - 0.05:
        time.sleep(min(5.0, max(0.01, target - time.time())))
    ok05 = gate_s05()
    if not ok05:
        write_final("GATE_FAIL_S05", {"smoke": SMOKE_REC})
        finish(6)
        return 6
    R.PARSE_SUBMIT["fn"] = _submit_parse
    ph_res = []
    lrecs = []
    # Late-start safe: target = max(T0-absolute offset, previous phase end + COOLDOWN).
    # This preserves the pre-registered >=60s per-cell cooldown between L points even
    # when the runner boots hours after T0 (queue backlog).
    COOLDOWN_L = 60.0
    COOLDOWN_C = 60.0
    prev_end = max(time.time(), ARM_T0 if ARM_T0 else time.time())
    for (label, cells, dur), off in zip(arms, offs):
        target = max(ARM_T0 + off, prev_end + COOLDOWN_L)
        while time.time() < target - 0.05:
            time.sleep(min(5.0, max(0.01, target - time.time())))
        log("ARM_START %s target_rel=%.0f cells=%s dur=%.0f" % (label, off, cells, dur))
        rec = run_phase(label, cells, dur)
        ph_res.append(rec)
        prev_end = time.time()
        lrecs.append((float(rec["cells"][0][1]), rec))
    # ---- Phase C: per-region r_max from Phase L, then 180s confirm wave ----
    rmax_L, ldetail = compute_rmax(lrecs)
    log("RMAX_L " + json.dumps(rmax_L, sort_keys=True))
    ccells = [(reg, rmax_L[reg]) for reg in R.REGIONS8]
    cnominal = sum(rt for _, rt in ccells) * C_DUR
    log("RMAX_CONFIRM_PLAN cells=%s dur=%.0f nominal=%.1f" % (ccells, C_DUR, cnominal))
    target = max(ARM_T0 + C_OFFSET, prev_end + COOLDOWN_C)
    while time.time() < target - 0.05:
        time.sleep(min(5.0, max(0.01, target - time.time())))
    recC = run_phase("C_CONFIRM", ccells, C_DUR)
    rmax_final, cdetail = apply_confirm(rmax_L, ldetail, recC)
    log("RMAX_FINAL " + json.dumps(rmax_final, sort_keys=True))
    write_final("FIRE_OK", {"phaseL": ph_res, "rmax_L": rmax_L, "ldetail": ldetail,
                            "confirm": recC, "rmax_final": rmax_final,
                            "cdetail": cdetail, "smoke": SMOKE_REC})
    finish(0)
    return 0


def _fake_head_factory(mode):
    state = {"n": 0}

    def _fake(acct, region, model, nonce, extra=None):
        state["n"] += 1
        arm = (extra or {}).get("arm") or ("%s_%s" % (TAG, acct))
        row = {"ts": R.iso(), "acct": acct, "region": region, "model": model,
               "nonce": nonce, "arm": arm, "phase": (extra or {}).get("phase"),
               "status": 200, "chars": 17220, "lat": 0.31, "reqid": "dry"}
        if mode == "429mix" and state["n"] % 2 == 1:
            row["status"] = 429
            row["chars"] = 0
            row["err"] = "ThrottlingException: Too many requests (dry)"
        return row

    return _fake


def cmd_selftest():
    """selftest_base + STATIC guard assertion: the runner source must call
    load_creds() inside _load_guard() and _load_guard() must be invoked before the
    first gate_s0()/mk_client() in cmd_fire (anti-regression for #779495)."""
    ok = R.selftest_base()
    st = "STATIC_GUARD_FAIL"
    ok_static = False
    try:
        src = open(os.path.abspath(__file__), encoding="utf-8").read()
        gseg = src.split("def _load_guard():", 1)[1].split("\ndef ", 1)[0]
        cseg = src.split("def cmd_fire():", 1)[1].split("\ndef ", 1)[0]
        load_at = gseg.find("creds = R.load_creds()")
        acct_at = gseg.find("accts = R.acct_keys(creds)")
        sm_at = gseg.find('return "SECRET_MISMATCH"')
        mk_at = gseg.find("R.mk_client(MY_ACCT, reg)")
        call_at = cseg.find("_load_guard()")
        s0_at = cseg.find("gate_s0()")
        c_mk_at = cseg.find("mk_client(")
        ok_static = (load_at >= 0 and acct_at > load_at and sm_at > acct_at
                     and mk_at > sm_at and call_at >= 0
                     and (s0_at < 0 or call_at < s0_at)
                     and (c_mk_at < 0 or call_at < c_mk_at))
        st = "STATIC_GUARD_PASS" if ok_static else "STATIC_GUARD_FAIL_positions"
    except Exception as e:
        st = "STATIC_GUARD_FAIL_%s" % type(e).__name__
    print(st)
    ok_tab = False
    st2 = "RATEGAP_LADDER_FAIL"
    try:
        _arms = build_arms()
        _r_sum = sum(rt for _, rt in _arms[0][1])
        _nom = sum(sum(rt for _, rt in a[1]) * a[2] for a in _arms)
        ok_tab = (len(_arms) == 4 and all(len(a[1]) == 8 for a in _arms)
                  and [round(a[1][0][1], 4) for a in _arms] == PHASE_L_RATES
                  and abs(_arms[0][2] - 60.0) < 1e-9
                  and abs(_nom - 2083.2) < 1e-6)
        st2 = "RATEGAP_LADDER_PASS" if ok_tab else "RATEGAP_LADDER_FAIL"
    except Exception as e:
        st2 = "RATEGAP_LADDER_EXC_%s" % type(e).__name__
    print(st2)
    ok_rule = False
    st3 = "RATEGAP_RMAX_RULE_FAIL"
    try:
        def _rec(rate, per):
            return {"dur": 60.0, "per_region": per}
        def _pr(att, s429):
            return {"att": att, "s429": s429, "rate": 0, "ok": att, "ise": 0, "chars": 0}
        # synthetic: region0 clean at all points; region1 clean up to 1.06; region2 fails all
        per = {}
        for reg in R.REGIONS8:
            per[reg] = {}
        lrecs = []
        for rate in PHASE_L_RATES:
            per = {}
            for reg in R.REGIONS8:
                nominal = int(rate * 60)
                if reg == R.REGIONS8[0]:
                    per[reg] = {"att": nominal, "s429": 0, "rate": rate}
                elif reg == R.REGIONS8[1]:
                    per[reg] = {"att": nominal, "s429": (0 if rate <= 1.06 else 10), "rate": rate}
                else:
                    per[reg] = {"att": nominal, "s429": 10, "rate": rate}
            lrecs.append((rate, {"dur": 60.0, "per_region": per}))
        rmax, ld = compute_rmax(lrecs)
        ok_rule = (abs(rmax[R.REGIONS8[0]] - 1.16) < 1e-9
                   and abs(rmax[R.REGIONS8[1]] - 1.06) < 1e-9
                   and abs(rmax[R.REGIONS8[2]] - FALLBACK_RATE) < 1e-9)
        # confirm downgrade: region0 at 1.16 fails confirm -> next lower clean = 1.11
        perC = {}
        for reg in R.REGIONS8:
            nomC = int(rmax[reg] * 180)
            perC[reg] = {"att": nomC, "s429": (10 if reg == R.REGIONS8[0] else 0),
                         "rate": rmax[reg]}
        fin, cd = apply_confirm(rmax, ld, {"dur": 180.0, "per_region": perC})
        ok_rule = ok_rule and abs(fin[R.REGIONS8[0]] - 1.11) < 1e-9 \
            and abs(fin[R.REGIONS8[1]] - 1.06) < 1e-9
        st3 = "RATEGAP_RMAX_RULE_PASS" if ok_rule else "RATEGAP_RMAX_RULE_FAIL"
    except Exception as e:
        st3 = "RATEGAP_RMAX_RULE_EXC_%s" % type(e).__name__
    print(st3)
    return 0 if (ok and ok_static and ok_tab and ok_rule) else 1


def cmd_dryfire():
    old_out = R.OUT_DIR
    dry = os.path.join(HERE, "dryfire_out")
    os.makedirs(dry, exist_ok=True)
    R.OUT_DIR = dry
    print("DRYFIRE_START v4-kernel + staggered-smoke regressions")
    rc = run_dry_mm()
    R.OUT_DIR = old_out
    try:
        getattr(R.PARSE_POOL, "shut" + "down")(wait=False)
    except Exception:
        pass
    if rc == 0:
        print("DRYFIRE_ALL_PASS")
    else:
        print("DRYFIRE_FAIL rc=%d" % rc)
    return rc


def run_dry_mm():
    orig = R.fire_head
    fails = []
    ddir = R.OUT_DIR

    # NEG1: a stream event carrying an AWS error key must raise OpStreamErr (not be swallowed)
    try:
        R.parse_op_stream({"optimizedPrompt": [{"ThrottlingException": {"Message": "dry"}}]})
        r1 = "NEG1_FAIL_no_raise"
    except R.OpStreamErr:
        r1 = "PASS"
    except Exception as e:
        r1 = "NEG1_%s" % type(e).__name__

    # NEG2: an empty/None stream must NOT invent chars (no false-positive text)
    try:
        c_empty = R.parse_op_stream(None)[0]
        r2 = "PASS" if c_empty == 0 else "NEG2_FAIL_chars=%d" % c_empty
    except Exception as e:
        r2 = "NEG2_%s" % type(e).__name__

    # POS0: strict nested chain -> 64 chars
    fx = {"optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "X" * 64}}}}]}
    c_fx = R.parse_op_stream(fx)[0]
    p0 = "PASS" if c_fx == 64 else "POS_CHAIN_FAIL_chars=%d" % c_fx

    # POS1: sync 200 path -> chars > 0
    R.PARSE_SUBMIT["fn"] = None
    R.fire_head = _fake_head_factory("ok")
    row = R.fire_head("111111111111", "us-east-1", MODEL, "dry.p1",
                      extra={"arm": "%s_111111111111" % TAG, "phase": "P1"})
    p1 = "PASS" if row.get("chars", 0) > 0 else "P1_FAIL_chars0"

    # P429: v4 kernel critical property -> non-200 rows observable in artifact
    R.fire_head = _fake_head_factory("429mix")
    for i in range(4):
        rw = R.fire_head("111111111111", "us-east-1", MODEL, "dry.429.%d" % i,
                         extra={"arm": "%s_111111111111" % TAG, "phase": "S0.5"})
        _attempt_done(rw)
    fire_file = os.path.join(ddir, "fires_%s.jsonl" % R.safe_name("%s_111111111111" % TAG))
    n429 = 0
    if os.path.exists(fire_file):
        with open(fire_file) as f:
            for line in f:
                try:
                    rr = json.loads(line)
                except Exception:
                    continue
                if rr.get("status") == 429:
                    n429 += 1
    p429 = "PASS" if n429 >= 2 else "P429_FAIL_n429=%d" % n429

    # PASYNC: async parser pool path finalizes a 200 row with chars > 0
    R.PARSE_SUBMIT["fn"] = _submit_parse
    orig_parse = R.parse_op_stream
    R.parse_op_stream = lambda resp: (17220, 1, "x" * 100, "raw")
    row2 = {"ts": R.iso(), "acct": "111111111111", "region": "us-east-1", "model": MODEL,
            "nonce": "dry.async.1", "arm": "%s_111111111111" % TAG, "phase": "P1",
            "status": 200, "lat": 0.2}
    _submit_parse(row2, {"fake": True})
    drain_parses(timeout=20.0, finalize_leftovers=True, tag="dry")
    pd = "PASS" if (row2.get("fin") and int(row2.get("chars") or 0) > 0) else "PASYNC_FAIL"
    R.parse_op_stream = orig_parse

    # PSMOKE: 429 x2 then 200 with scaled backoff -> ok with 3 attempts
    R.PARSE_SUBMIT["fn"] = None
    seq = {"n": 0}

    def _smoke_fake(acct, region, model, nonce, extra=None):
        seq["n"] += 1
        if seq["n"] <= 2:
            return {"ts": R.iso(), "acct": acct, "region": region, "status": 429, "chars": 0,
                    "lat": 0.1, "err": "ThrottlingException (dry)", "via": "none",
                    "arm": "%s_%s" % (TAG, acct), "phase": "S0.5"}
        return {"ts": R.iso(), "acct": acct, "region": region, "status": 200, "chars": 17220,
                "lat": 0.3, "err": "", "via": "textPrompt",
                "arm": "%s_%s" % (TAG, acct), "phase": "S0.5"}

    R.fire_head = _smoke_fake
    old_backoff = list(SMOKE_BACKOFF)
    SMOKE_BACKOFF[:] = [0.2, 0.2, 0.2]
    globals()["MY_ACCT"] = "111111111111"
    smoke_ok = gate_s05()
    SMOKE_BACKOFF[:] = old_backoff
    globals()["MY_ACCT"] = ""
    R.fire_head = orig
    psmoke = "PASS" if (smoke_ok and SMOKE_REC.get("n_attempts") == 3) else "PSMOKE_FAIL_%s_%s" % (
        smoke_ok, SMOKE_REC.get("n_attempts"))

    # NEG_GUARD: strip load_creds -> guard must emit SECRET_MISMATCH; and the raw
    # pre-fix path (CREDS empty) must raise KeyError at mk_client — both signatures
    # of the #779495 defect are caught by this negative regression.
    orig_load = R.load_creds
    R.load_creds = lambda: {"creds": []}
    g = _load_guard()
    R.load_creds = orig_load
    ng1 = "PASS" if g == "SECRET_MISMATCH" else "NEG_GUARD_FAIL_%s" % str(g)
    saved_creds = dict(R.CREDS)
    R.CREDS.clear()
    try:
        R.mk_client("111111111111", "us-east-1")
        ng2 = "NEG_GUARD_FAIL_no_raise"
    except KeyError:
        ng2 = "PASS"
    except Exception as e:
        ng2 = "NEG_GUARD_%s" % type(e).__name__
    finally:
        R.CREDS.update(saved_creds)
        R.CLIENTS.pop(("111111111111", "us-east-1"), None)

    checks = {"NEG1_error_event_raises": r1, "NEG2_empty_no_chars": r2,
              "NEG_GUARD_strip_load_creds": ng1, "NEG_KEYERROR_defect_signature": ng2,
              "POS_strict_chain_64": p0,
              "POS_sync_200_chars": p1, "POS_429_observable_rows": p429,
              "POS_async_parse_pool": pd, "POS_smoke_backoff_chain": psmoke}
    print("DRYFIRE_CHECKS " + json.dumps(checks, ensure_ascii=False))
    for k, v in checks.items():
        if not str(v).startswith("PASS"):
            fails.append("%s=%s" % (k, v))
    if fails:
        print("DRYFIRE_FAILED " + "; ".join(fails))
        return 1
    return 0


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(R.OUT_DIR, exist_ok=True)
    if cmd == "dryfire":
        raise SystemExit(cmd_dryfire())
    if cmd == "fire":
        raise SystemExit(cmd_fire())
    if cmd == "selftest":
        raise SystemExit(cmd_selftest())
    R.main()


if __name__ == "__main__":
    main()
