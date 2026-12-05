#!/usr/bin/env python3
# CELLREFILL-R3 (intent 770980): (acct,region) cell 429 duty-cycle steady-state test.
# Reuses i770599/i770890 suite; fixes the fires_fires_ double-prefix defect in read_jsonl.
# Matrix: S0 6/6 STS account match -> S0.5 16K EN opus gate ->
#         R3 main: 4 rep cells (acct#1/#4 x us-east-1/eu-west-1) x 2 rounds on=6lane*60s / off=105s
#                  + off-phase probes at +{15,30,60,90}s
#         ROT: 12 cells x 6 lanes, 3 cycles, on=60s / period=165s staggered
# Invoke only inside GH runner. No AWS direct calls from platform.
import os
import sys
import json
import time
import random
import threading
import statistics
from datetime import datetime, timezone
from collections import defaultdict

import runner_fleetcompfix_768478 as R

TAG = "CELLREFILLR3"
INTENT = 770980
SECRET_ENV = "CELLREFILLR3_KEYS"
OUT_DIR = os.environ.get("CELLREFILLR3_OUT") or "out_cellrefillr3"
R.OUT_DIR = OUT_DIR
R.SECRET_ENV = SECRET_ENV
R.CAP = 600000
os.makedirs(OUT_DIR, exist_ok=True)

MODEL = R.MODEL_OPUS            # anthropic.claude-opus-5-5
REGIONS2 = ["us-east-1", "eu-west-1"]
MAX_ACCTS = 6
BODY16_SHA12 = "8119a90a5e84"
ROSTER = (('672473097099', 256189, '0f4d26423140', '02efd3f59f05'), ('353378146685', 256129, '6b03d81bcf93', '97d4f33710be'), ('267382857713', 256125, 'd9ed0109b44a', '847ed2edcd89'), ('468502420757', 512056452, '1d6d9362bbe5', '5f0c63b7e5b2'), ('036331247725', 256178, '3fe76576e566', '0e25b2226855'), ('742926228303', 512060625, 'f0eebcb13dec', '5bf6151a9467'))
R3_LANES = 6
R3_ON_WALL = 60
R3_OFF = 105                # T_full estimate from fact 770948 (A0 pass @+90s, throttle 0%)
R3_ROUNDS = 2
PROBE_OFFSETS = [15, 30, 60, 90]
ROT_CYCLES = 3
ROT_PERIOD = 165            # on 60 + off 105
ROT_ON = 60
ROT_LANES = 6
WARMUP_STEADY = 20.0        # steady window excludes first 20s of on-phase (T_first=15s)
DECAY_DROP_MAX = 0.20       # round2/round1 ratio drop >20% => degradation signal

# LANEKNEE_KNEE_6 per-cell L6 continuous baseline (i770344/artifact_laneknee/FINAL.json stages.L6.per_cell)
REF_L6 = {
    "672473097099|us-east-1": 7584.1, "672473097099|eu-west-1": 3274.7,
    "353378146685|us-east-1": 7629.3, "353378146685|eu-west-1": 1870.9,
    "267382857713|us-east-1": 8030.0, "267382857713|eu-west-1": 2112.9,
    "468502420757|us-east-1": 7594.5, "468502420757|eu-west-1": 3211.3,
    "036331247725|us-east-1": 7791.3, "036331247725|eu-west-1": 1062.8,
    "742926228303|us-east-1": 8052.5, "742926228303|eu-west-1": 2518.1,
}

STAGES_FILE = "stages.json"


def jdump(path, obj):
    p = os.path.join(OUT_DIR, path)
    d = os.path.dirname(p)
    if d:
        os.makedirs(d, exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


def jload(path):
    p = os.path.join(OUT_DIR, path)
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def s12(x):
    import hashlib
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def stage_meta_add(name, meta):
    doc = jload(STAGES_FILE) or {}
    doc[name] = meta
    jdump(STAGES_FILE, doc)


# ---------------------------------------------------------------- gate

def gate_phase():
    gate = {"ts": R.iso(), "S0": [], "S0_5": []}
    for a, _pid, _ak, _sk in ROSTER[:MAX_ACCTS]:
        row = R.s0(a)
        gate["S0"].append(row)
        print("S0 %s ok=%s acct=%s err=%s" % (a, row.get("ok"), row.get("account"), row.get("err", "")[:80]))
    s0_ok = [a for a, _p, _k, _s in ROSTER[:MAX_ACCTS]
             if any(r["acct"] == a and r.get("ok") for r in gate["S0"])]
    gate["s0_ok"] = s0_ok
    for a in s0_ok:
        row = R.s05(a)
        ok = (row["status"] == 200 and row["chars"] > 0 and row["events"] >= 2)
        gate["S0_5"].append({"acct": a, "status": row["status"], "chars": row["chars"],
                             "events": row["events"], "ok": ok,
                             "err": (row.get("err") or "")[:200],
                             "raw_head": (row.get("raw_head") or "")[:512],
                             "reqid": row.get("reqid") or ""})
        print("S0.5 %s status=%s chars=%s events=%s ok=%s" % (a, row["status"], row["chars"], row["events"], ok))
    gate["s05_ok"] = [x["acct"] for x in gate["S0_5"] if x["ok"]]
    gate["gate_ok"] = (len(s0_ok) == len(ROSTER[:MAX_ACCTS]) and len(gate["s05_ok"]) >= 3)
    gate["ts_end"] = R.iso()
    jdump("gate.json", gate)
    return gate


# ---------------------------------------------------------------- load stages

def burst(name, cells, lanes, wall_s):
    """Simultaneous on-phase: all cells/lanes fire for wall_s seconds."""
    t_start = R.now()
    meta = {"name": name, "kind": "on", "cells": ["%s|%s" % c for c in cells],
            "lanes": lanes, "wall_s": wall_s, "t_start": round(t_start, 3), "ts": R.iso(t_start)}
    stage_meta_add(name, meta)
    threads = []

    def worker(a, reg):
        mtag = MODEL.split(".")[-1]
        while not R.STOP.is_set():
            if R.now() - t_start >= wall_s:
                break
            nonce = "%s-%s-%s-%04x" % (name, a, reg, random.randrange(65536))
            row = R.fire_one(a, reg, MODEL, nonce)
            row["stage"] = name
            row["lane"] = "%s|%s|%s" % (a, reg, mtag)
            R.emit("fires_%s.jsonl" % name, row)
            st = row["status"]
            if st == 200 and row["chars"] > 0:
                time.sleep(0.05)
            elif st == 429:
                time.sleep(random.uniform(0.5, 1.0))
            elif st == 0:
                time.sleep(random.uniform(0.8, 1.5))
            else:
                time.sleep(random.uniform(0.4, 0.8))

    for a, reg in cells:
        for _ in range(lanes):
            t = threading.Thread(target=worker, args=(a, reg), daemon=True)
            t.start()
            threads.append(t)
    for t in threads:
        t.join(timeout=wall_s + 90)
    t_end = R.now()
    meta["t_end"] = round(t_end, 3)
    meta["wall_real"] = round(t_end - t_start, 3)
    stage_meta_add(name, meta)
    print("STAGE %s done wall=%.1fs" % (name, t_end - t_start))
    return meta


def rotation(cells, lanes, on_wall, period, cycles):
    """Staggered duty-cycle rotation: cell i goes on at cycle*period + i*period/n for on_wall."""
    t_start = R.now()
    n = len(cells)
    meta = {"name": "ROT", "kind": "rotation", "cells": ["%s|%s" % c for c in cells],
            "lanes": lanes, "on_wall": on_wall, "period": period, "cycles": cycles,
            "stagger_s": round(period / n, 3), "t_start": round(t_start, 3), "ts": R.iso(t_start)}
    stage_meta_add("ROT", meta)
    threads = []

    def worker(a, reg, cycle_idx, start_ts):
        d = start_ts - R.now()
        if d > 0:
            time.sleep(d)
        end = start_ts + on_wall
        while not R.STOP.is_set():
            if R.now() >= end:
                break
            nonce = "ROT-%s-%s-c%d-%04x" % (a, reg, cycle_idx, random.randrange(65536))
            row = R.fire_one(a, reg, MODEL, nonce)
            row["stage"] = "ROT"
            row["lane"] = "%s|%s|%s" % (a, reg, MODEL.split(".")[-1])
            row["cycle"] = cycle_idx
            R.emit("fires_ROT.jsonl", row)
            st = row["status"]
            if st == 200 and row["chars"] > 0:
                time.sleep(0.05)
            elif st == 429:
                time.sleep(random.uniform(0.5, 1.0))
            elif st == 0:
                time.sleep(random.uniform(0.8, 1.5))
            else:
                time.sleep(random.uniform(0.4, 0.8))

    for cidx in range(cycles):
        for i, (a, reg) in enumerate(cells):
            start = t_start + cidx * period + i * (period / float(n))
            for _ in range(lanes):
                t = threading.Thread(target=worker, args=(a, reg, cidx, start), daemon=True)
                t.start()
                threads.append(t)
    hard = cycles * period + on_wall + 120
    for t in threads:
        t.join(timeout=max(10.0, hard - (R.now() - t_start)))
    t_end = R.now()
    meta["t_end"] = round(t_end, 3)
    meta["wall_real"] = round(t_end - t_start, 3)
    stage_meta_add("ROT", meta)
    print("STAGE ROT done wall=%.1fs" % (t_end - t_start))
    return meta


def probe_wave(prefix, rnd, offset, cells):
    name = "%s_%d" % (prefix, offset)
    t_start = R.now()
    meta = {"name": name, "kind": "probe", "round": rnd, "offset_s": offset,
            "cells": ["%s|%s" % c for c in cells], "t_start": round(t_start, 3), "ts": R.iso(t_start)}
    stage_meta_add(name, meta)
    for a, reg in cells:
        nonce = "%s-%s-%s-%04x" % (name, a, reg, random.randrange(65536))
        row = R.fire_one(a, reg, MODEL, nonce)
        row["stage"] = name
        row["lane"] = "%s|%s|probe" % (a, reg)
        row["round"] = rnd
        row["offset"] = offset
        R.emit("fires_%s.jsonl" % name, row)
    meta["t_end"] = round(R.now(), 3)
    stage_meta_add(name, meta)
    return meta


def sleep_until(ts):
    d = ts - R.now()
    if d > 0:
        time.sleep(d)


# ---------------------------------------------------------------- fire

def fire_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    R.load_creds()
    R.precreate_clients()
    print("CREDS loaded n=%d roster=%d" % (len(R.CREDS), len(ROSTER)))
    t0 = int(os.environ.get("T0_EPOCH", "0") or 0)
    waited = 0
    while True:
        nw = R.now()
        if t0 <= nw:
            break
        sl = min(t0 - nw, 1500.0)   # bounded single sleep <= 1500s, no daemon
        print("T0 gate sleeping %.0fs (until %s)" % (sl, R.iso(t0)))
        time.sleep(sl)
        waited += sl
    print("FIRE start %s (t0_wait=%.0fs)" % (R.iso(), waited))
    jdump("fire_start.json", {"ts": R.iso(), "t0": t0, "t0_iso": R.iso(t0), "t0_wait_s": round(waited, 1),
                              "roster": [a for a, _p, _k, _s in ROSTER[:MAX_ACCTS]]})

    gate = gate_phase()
    if not gate.get("gate_ok"):
        print("GATE FAIL -> abort")
        jdump("abort.json", {"reason": "gate_fail", "gate": gate})
        return

    accts = gate["s05_ok"][:MAX_ACCTS]
    cells = [(a, reg) for a in accts for reg in REGIONS2]
    jdump("cells.json", {"cells": ["%s|%s" % c for c in cells]})

    # 4 representative cells: account #1 and #4 in roster order x both regions
    a1 = accts[0]
    a4 = accts[3] if len(accts) >= 4 else accts[-1]
    reps = [(a1, REGIONS2[0]), (a1, REGIONS2[1]), (a4, REGIONS2[0]), (a4, REGIONS2[1])]
    jdump("r3_plan.json", {"reps": ["%s|%s" % c for c in reps], "acct1": a1, "acct4": a4,
                           "lanes": R3_LANES, "on_wall": R3_ON_WALL, "off": R3_OFF,
                           "rounds": R3_ROUNDS, "probe_offsets": PROBE_OFFSETS,
                           "ref_l6": REF_L6})
    print("REPS", [("|".join(c)) for c in reps])

    # --- R3 main: 2 rounds on/off with probes
    for rnd in range(1, R3_ROUNDS + 1):
        burst("R3_on_r%d" % rnd, reps, R3_LANES, R3_ON_WALL)
        t_stop = R.now()
        for off in PROBE_OFFSETS:
            sleep_until(t_stop + off)
            probe_wave("R3_probe_r%d" % rnd, rnd, off, reps)
        sleep_until(t_stop + R3_OFF)
        print("R3 round %d off window done" % rnd)

    # --- rotation: 12 cells, 3 cycles on=60/period=165 staggered
    rotation(cells, ROT_LANES, ROT_ON, ROT_PERIOD, ROT_CYCLES)
    print("FIRE done %s" % R.iso())


# ---------------------------------------------------------------- metrics

def metrics_for(name, warmup=None, cell_filter=None):
    """Per-cell metrics from fires_<name>.jsonl. steady window = [t_start+warmup, t_end]."""
    rows = R.read_jsonl("fires_%s.jsonl" % name)
    meta = (jload(STAGES_FILE) or {}).get(name) or {}
    t_start = meta.get("t_start")
    t_limit = meta.get("t_end")
    g = defaultdict(list)
    for r in rows:
        if not isinstance(r, dict):
            continue
        cell = "%s|%s" % (r.get("acct"), r.get("region"))
        if cell_filter and cell not in cell_filter:
            continue
        g[cell].append(r)
    out = {}
    for cell, v in g.items():
        ok = [r for r in v if r.get("status") == 200 and (r.get("chars") or 0) > 0]
        n = len(v)
        n429 = sum(1 for r in v if r.get("status") == 429)
        n0 = sum(1 for r in v if r.get("status") == 0)
        chars_all = sum((r.get("chars") or 0) for r in ok)
        eps = [float(r.get("t_epoch") or 0) for r in v if r.get("t_epoch")]
        ws = warmup if warmup is not None else 0.0
        wall = meta.get("wall_s")
        if t_start is not None:
            w0 = float(t_start) + ws
            if wall:
                w1 = float(t_start) + float(wall)
            else:
                w1 = float(t_limit) if t_limit else (max(eps) if eps else w0)
            w0f = float(t_start)
            w1f = float(t_start) + float(wall) if wall else w1
        else:
            w0 = (min(eps) + ws) if eps else 0.0
            w1 = max(eps) if eps else w0
            w0f, w1f = w0, w1
        ok_steady = [r for r in ok if w0 <= float(r.get("t_epoch") or 0) <= w1]
        chars_steady = sum((r.get("chars") or 0) for r in ok_steady)
        span_steady = max(0.0, w1 - w0)
        span_full = max(0.0, w1f - w0f)
        errs = []
        for r in v:
            e = (r.get("err") or "").strip()
            if e and e[:80] not in errs:
                errs.append(e[:80])
        out[cell] = {
            "n": n, "ok200": len(ok), "n429": n429, "n0": n0,
            "throttle_pct": round(100.0 * n429 / n, 2) if n else 0.0,
            "chars": chars_all,
            "chars_s_full": round(chars_all / span_full, 1) if span_full > 1 else 0.0,
            "chars_s_steady": round(chars_steady / span_steady, 1) if span_steady > 1 else 0.0,
            "span_full": round(span_full, 1), "span_steady": round(span_steady, 1),
            "err_sample": errs[:3],
            "raw_heads": [((r.get("raw_head") or "")[:700]) for r in v if (r.get("status") != 200 and r.get("raw_head"))][:2],
        }
    return out, meta, rows


def decide_duty(ratio_min, decay_drop, all_429, n_rows, gate_ok):
    """Pure verdict function (selftested)."""
    if not gate_ok:
        return "CELLREFILL_DUTY_BLOCKED", "gate_fail"
    if n_rows == 0:
        return "CELLREFILL_DUTY_BLOCKED", "R3_zero_rows_device"
    if all_429:
        return "CELLREFILL_DUTY_BLOCKED", "all_429_no_recovery"
    if ratio_min is None:
        return "CELLREFILL_DUTY_PARTIAL", "no_ratio"
    if ratio_min >= 0.8 and decay_drop <= DECAY_DROP_MAX:
        return "CELLREFILL_DUTY_OK", "steady>=0.8x_ref_and_no_decay"
    if ratio_min >= 0.5:
        return "CELLREFILL_DUTY_DEGRADED", "steady_0.5-0.8x_or_decay"
    return "CELLREFILL_DUTY_PARTIAL", "steady_lt_0.5x"


def finalize():
    gate = jload("gate.json") or {}
    plan = jload("r3_plan.json") or {}
    cells_doc = jload("cells.json") or {}
    reps = [tuple(x.split("|")) for x in plan.get("reps", [])]
    gate_ok = bool(gate.get("gate_ok"))

    on_by_round = {}
    n_rows = 0
    ok200_total = 0
    all_429 = False
    for rnd in range(1, R3_ROUNDS + 1):
        m, meta, rows = metrics_for("R3_on_r%d" % rnd, warmup=WARMUP_STEADY, cell_filter=set(plan.get("reps", [])))
        on_by_round[rnd] = m
        prim = [r for r in rows if not r.get("retry_n")]
        n_rows += len(prim)
        ok200_total += sum(1 for r in prim if r.get("status") == 200 and (r.get("chars") or 0) > 0)
    if n_rows > 0 and ok200_total == 0:
        all_429 = True

    # per-rep per-round ratio vs REF_L6
    rows_tbl = []
    ratios = []
    decay_drops = []
    rounds_ratio = defaultdict(dict)
    for rnd in range(1, R3_ROUNDS + 1):
        m = on_by_round[rnd]
        for a, reg in reps:
            cell = "%s|%s" % (a, reg)
            x = m.get(cell) or {}
            ref = REF_L6.get(cell)
            steady = x.get("chars_s_steady") or 0.0
            ratio = round(steady / ref, 3) if ref else None
            if ratio is not None:
                ratios.append(ratio)
                rounds_ratio[cell][rnd] = ratio
            rows_tbl.append({"round": rnd, "cell": cell, "ref_l6": ref,
                             "chars_s_full": x.get("chars_s_full"), "chars_s_steady": steady,
                             "ratio_steady": ratio, "n": x.get("n"), "ok200": x.get("ok200"),
                             "throttle_pct": x.get("throttle_pct"), "err_sample": x.get("err_sample")})
    for cell, rr in rounds_ratio.items():
        if 1 in rr and 2 in rr and rr[1] > 0:
            decay_drops.append(round(max(0.0, (rr[1] - rr[2]) / rr[1]), 3))
    ratio_min = min(ratios) if ratios else None
    decay_drop = max(decay_drops) if decay_drops else 0.0

    # recovery curves from probes
    curves = []
    for rnd in range(1, R3_ROUNDS + 1):
        for off in PROBE_OFFSETS:
            m, meta, _rows = metrics_for("R3_probe_r%d_%d" % (rnd, off))
            for a, reg in reps:
                cell = "%s|%s" % (a, reg)
                x = m.get(cell) or {}
                curves.append({"round": rnd, "offset_s": off, "cell": cell,
                               "status": (x.get("ok200") and 200) or (x.get("n429") and 429) or 0,
                               "ok200": x.get("ok200"), "n429": x.get("n429"),
                               "chars": x.get("chars"), "chars_s_steady": x.get("chars_s_steady")})

    # rotation aggregate
    rot_m, rot_meta, rot_rows = metrics_for("ROT", warmup=0.0)
    rot_span = 0.0
    rot_chars = 0
    rot_n = 0
    rot_n429 = 0
    rot_ok = 0
    for cell, x in rot_m.items():
        rot_chars += x.get("chars") or 0
        rot_n += x.get("n") or 0
        rot_n429 += x.get("n429") or 0
        rot_ok += x.get("ok200") or 0
    if rot_meta.get("t_start") and rot_meta.get("t_end"):
        rot_span = float(rot_meta["t_end"]) - float(rot_meta["t_start"])
    rot_agg = {
        "span_s": round(rot_span, 1), "n": rot_n, "ok200": rot_ok, "n429": rot_n429,
        "throttle_pct": round(100.0 * rot_n429 / rot_n, 2) if rot_n else None,
        "chars": rot_chars,
        "agg_chars_s": round(rot_chars / rot_span, 1) if rot_span > 1 else None,
        "per_cell": {c: {k: x.get(k) for k in ("n", "ok200", "n429", "throttle_pct", "chars", "chars_s_steady")}
                     for c, x in sorted(rot_m.items())},
        "cycles": ROT_CYCLES, "period": ROT_PERIOD, "on": ROT_ON, "lanes": ROT_LANES,
        "note": "staggered 12-cell rotation: cell i on at cycle*165 + i*13.75s for 60s",
    }

    duty = R3_ON_WALL / float(R3_ON_WALL + R3_OFF)
    steady_vals = [r["chars_s_steady"] for r in rows_tbl if r.get("chars_s_steady") is not None]
    mean_steady = round(statistics.mean(steady_vals), 1) if steady_vals else None
    daily_per_cell = round(mean_steady * duty * 86400.0, 0) if mean_steady else None
    daily_total_12 = round(daily_per_cell * 12, 0) if daily_per_cell else None

    verdict, why = decide_duty(ratio_min, decay_drop, all_429, n_rows, gate_ok)

    # raw event heads for device-vs-AWS discrimination (first 2KB total)
    raw_head = ""
    for rnd in range(1, R3_ROUNDS + 1):
        _m, _meta, rows = metrics_for("R3_on_r%d" % rnd)
        for r in rows:
            if r.get("status") != 200 and r.get("raw_head"):
                raw_head += ("[r%d] %s\n" % (rnd, r["raw_head"]))[:1100]
                break
        if len(raw_head) > 1900:
            break
    if not raw_head and gate.get("S0_5"):
        for x in gate["S0_5"]:
            if not x.get("ok"):
                raw_head = (x.get("raw_head") or "")[:1900]
                break

    final = {
        "tag": TAG, "intent": INTENT, "ts": R.iso(), "verdict": verdict, "verdict_reason": why,
        "gate": {k: gate.get(k) for k in ("gate_ok", "s0_ok", "s05_ok")},
        "gate_rows": {"S0": [{k: r.get(k) for k in ("acct", "status", "account", "ok", "err")} for r in gate.get("S0", [])],
                      "S0_5": gate.get("S0_5", [])},
        "r3_plan": plan,
        "r3_rows": rows_tbl,
        "r3_summary": {"n_rows": n_rows, "ok200_total": ok200_total, "all_429": all_429,
                       "ratio_min": ratio_min, "ratios": ratios, "decay_drops": decay_drops,
                       "decay_drop_max": decay_drop, "decay_drop_max_allowed": DECAY_DROP_MAX},
        "recovery_curves": curves,
        "duty": {"on_s": R3_ON_WALL, "off_s": R3_OFF, "duty": round(duty, 4),
                 "mean_steady_chars_s": mean_steady, "daily_per_cell_chars": daily_per_cell,
                 "daily_total_12cell_chars": daily_total_12,
                 "formula": "duty=on/(on+off); daily=duty*steady_chars_s*86400"},
        "rotation": rot_agg,
        "ref_l6": REF_L6,
        "raw_head_2k": raw_head[:2000],
    }
    jdump("FINAL.json", final)
    print("FINAL verdict=%s reason=%s ratio_min=%s decay=%s" % (verdict, why, ratio_min, decay_drop))
    print("steady_mean=%s daily_per_cell=%s rot_agg_chars_s=%s rot_429=%s"
          % (mean_steady, daily_per_cell, rot_agg["agg_chars_s"], rot_agg["throttle_pct"]))
    return final


# ---------------------------------------------------------------- preflight/selftest

def preflight():
    R.load_creds()
    n = len(R.CREDS)
    accts = set(R.CREDS)
    want = set(a for a, _p, _k, _s in ROSTER)
    print("PREFLIGHT creds=%d roster=%d match=%s" % (n, len(want), accts == want))
    if accts != want:
        raise SystemExit("credential roster mismatch")


def selftest():
    R.selftest()
    checks = []

    def ck(name, cond):
        checks.append((name, bool(cond)))

    import hashlib
    ck("BODY16_SHA12", hashlib.sha256(R.BODY.encode()).hexdigest()[:12] == BODY16_SHA12)
    ck("REF_L6_N", len(REF_L6) == 12)
    ck("REGIONS2", REGIONS2 == ["us-east-1", "eu-west-1"])
    ck("DUTY_VALUE", abs((R3_ON_WALL / float(R3_ON_WALL + R3_OFF)) - 0.363636) < 1e-4)
    ck("ROT_OFF_MATCHES", ROT_PERIOD - ROT_ON == R3_OFF)

    # read_jsonl stage-name normalization + old-prefix negative regression (CELLREFILL fires_fires_ defect)
    R.emit("fires_SELFTEST_NORM.jsonl", {"cell": "selftest", "status": 200, "chars": 1})
    a = len(R.read_jsonl("SELFTEST_NORM"))
    b = len(R.read_jsonl("fires_SELFTEST_NORM.jsonl"))
    c = len(R.read_jsonl("fires_SELFTEST_NORM"))
    bad_path = os.path.exists(os.path.join(OUT_DIR, "fires_fires_SELFTEST_NORM.jsonl"))
    miss = R.read_jsonl("SELFTEST_MISSING_ZZZ")
    ck("READJSONL_NORM", a == 1 and b == 1 and c == 1)
    ck("OLD_PREFIX_NEG_REGRESSION", (bad_path is False) and len(miss) == 0)
    try:
        os.remove(os.path.join(OUT_DIR, "fires_SELFTEST_NORM.jsonl"))
    except OSError:
        pass

    # verdict pure-function boundary tests
    ck("VERDICT_OK", decide_duty(0.90, 0.05, False, 100, True)[0] == "CELLREFILL_DUTY_OK")
    ck("VERDICT_OK_BOUNDARY", decide_duty(0.80, 0.20, False, 100, True)[0] == "CELLREFILL_DUTY_OK")
    ck("VERDICT_DEGRADED", decide_duty(0.60, 0.05, False, 100, True)[0] == "CELLREFILL_DUTY_DEGRADED")
    ck("VERDICT_DECAY", decide_duty(0.90, 0.25, False, 100, True)[0] == "CELLREFILL_DUTY_DEGRADED")
    ck("VERDICT_PARTIAL", decide_duty(0.40, 0.0, False, 100, True)[0] == "CELLREFILL_DUTY_PARTIAL")
    ck("VERDICT_ALL429", decide_duty(None, 0.0, True, 100, True)[0] == "CELLREFILL_DUTY_BLOCKED")
    ck("VERDICT_ZERO_ROWS", decide_duty(None, 0.0, False, 0, True)[0] == "CELLREFILL_DUTY_BLOCKED")
    ck("VERDICT_GATE", decide_duty(None, 0.0, False, 100, False)[0] == "CELLREFILL_DUTY_BLOCKED")

    bad = [n for n, ok in checks if not ok]
    print("CELLREFILLR3_CHECKS", " ".join("%s=%s" % (n, int(ok)) for n, ok in checks))
    if bad:
        print("CELLREFILLR3_SELFTEST_FAIL", bad)
        raise SystemExit(1)
    print("CELLREFILLR3_SELFTEST_OK")


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if cmd == "preflight":
        preflight()
    elif cmd == "selftest":
        selftest()
    elif cmd == "fire":
        fire_phase()
    elif cmd == "sum":
        finalize()
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
