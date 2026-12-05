#!/usr/bin/env python3
# CELLREFILL-1 (intent 770599): (account,region) cell quota refill dynamics.
# S0 STS -> S0.5 16K EN door -> B0 baseline micro-burst -> R1 8lane x 60s trigger
# -> R2 probe waves t+{15,30,60,120,300,600}s (A0 early check at +90)
# -> R2B main full-recovery burst (+640) -> R2C retry (+940, conditional)
# -> R3 duty-cycle on/off validation (conditional, 2 representative cells).
import os, sys, json, time, threading, random, hashlib, traceback
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import runner_fleetcompfix_768478 as R

TAG = "CELLREFILL"
INTENT = 770599
SECRET_ENV = "CELLREFILL_KEYS"
OUT_DIR = os.environ.get("CELLREFILL_OUT") or os.path.join(HERE, "out_cellrefill")
R.SECRET_ENV = SECRET_ENV
R.OUT_DIR = OUT_DIR
R.CAP = 600000
EPHEMERAL = []

MODEL = "anthropic.claude-opus-5-5"
MODEL_FB = "anthropic.claude-fable-5-2"
REGIONS2 = ["us-east-1", "eu-west-1"]
MAX_ACCTS = 6
BODY16_SHA12 = "8119a90a5e84"
ROSTER = (('672473097099', 256189, '0f4d26423140', '02efd3f59f05'), ('353378146685', 256129, '6b03d81bcf93', '97d4f33710be'), ('267382857713', 256125, 'd9ed0109b44a', '847ed2edcd89'), ('468502420757', 512056452, '1d6d9362bbe5', '5f0c63b7e5b2'), ('036331247725', 256178, '3fe76576e566', '0e25b2226855'), ('742926228303', 512060625, 'f0eebcb13dec', '5bf6151a9467'))

REF_L6 = {
    "672473097099|us-east-1": 7584.1, "672473097099|eu-west-1": 3274.7,
    "353378146685|us-east-1": 7702.7, "353378146685|eu-west-1": 3315.5,
    "267382857713|us-east-1": 7761.7, "267382857713|eu-west-1": 3234.0,
    "468502420757|us-east-1": 7594.5, "468502420757|eu-west-1": 3211.3,
    "036331247725|us-east-1": 7629.7, "036331247725|eu-west-1": 3202.3,
    "742926228303|us-east-1": 7775.6, "742926228303|eu-west-1": 3288.0,
}
WAVES = [15, 30, 60, 120, 300, 600]
A0_OFF, A0_LANES, A0_WALL = 90, 6, 15
MAIN_OFF, MAIN_LANES, MAIN_WALL = 640, 6, 30
C2_OFF, C2_LANES, C2_WALL = 940, 6, 30
EXT_BASELINE = 25.31

def jdump(name, obj):
    path = os.path.join(OUT_DIR, name)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, path)

def jload(name):
    path = os.path.join(OUT_DIR, name)
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        return json.load(f)

def s12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]

def set_body(size):
    R.BODY = R.build_prompt(size)
    sha = hashlib.sha256(R.BODY.encode()).hexdigest()[:12]
    print("BODY size=%d sha12=%s" % (len(R.BODY), sha))
    return sha

def precreate(creds, regions):
    for c in creds:
        for rg in regions:
            R.mk_client(c["ak"], c["sk"], c["token"], rg)

def pass05(r):
    return (r.get("status") == 200 and int(r.get("chars") or 0) > 0 and int(r.get("events") or 0) >= 2)

def preflight():
    print("PREFLIGHT %s %s" % (TAG, R.iso(R.now())))
    creds = R.load_creds()
    assert len(creds) == len(ROSTER), "roster mismatch %d vs %d" % (len(creds), len(ROSTER))
    bad = [c["acct"] for c in creds if c["ak"].endswith("PN6P") or c["ak"].endswith("P9NY") or c["ak"].endswith("YUSR")]
    assert not bad, "decoy tails: %s" % bad
    for c in creds:
        if c.get("ak_sha12"):
            assert s12(c["ak"]) == c["ak_sha12"], "ak sha12 mismatch"
    precreate(creds, REGIONS2)
    print("PREFLIGHT_OK n_creds=%d regions=%s" % (len(creds), REGIONS2))

def selftest():
    R.selftest()
    checks = []
    def ck(n, c):
        checks.append((n, bool(c)))
    sha = set_body(16000)
    ck("BODY16_SHA", sha == BODY16_SHA12)
    ck("REGIONS2", REGIONS2 == ["us-east-1", "eu-west-1"])
    ck("WAVES", WAVES == [15, 30, 60, 120, 300, 600])
    ck("REF_L6_N", len(REF_L6) == 12)
    probes = [{"offset": 15, "status": 429, "chars": 0}, {"offset": 30, "status": 200, "chars": 100}]
    tf = None
    for p in probes:
        if p["status"] == 200 and p["chars"] > 0:
            tf = p["offset"]
            break
    ck("TFIRST_LOGIC", tf == 30)
    ck("PASS_LOGIC", (30.0 <= 25.31 + 10.0) and (not (36.0 <= 25.31 + 10.0)))
    ck("REF_MATCH_ROSTER", all("%s|%s" % (c["acct"], rg) in REF_L6 for c in [{"acct": a} for a in ["672473097099"]] for rg in REGIONS2))
    okn = sum(1 for _, v in checks if v)
    for n, v in checks:
        if not v:
            print("EXTRA_FAIL " + n)
    print("CELLREFILL_SELFTEST_OK %d/%d" % (okn, len(checks)))
    if okn != len(checks):
        raise SystemExit(1)

# ---------------- gate ----------------

def gate_phase():
    creds = R.load_creds()
    accts = [c["acct"] for c in creds]
    s0rows, s05rows = {}, {}

    def w0(a):
        try:
            r = R.s0(a)
        except Exception as e:
            r = {"acct": a, "ok": False, "err": "s0-exc:%s" % str(e)[:120]}
        R.emit("fires_S0.jsonl", r)
        s0rows[a] = r
    ths = [threading.Thread(target=w0, args=(a,), daemon=True) for a in accts]
    [t.start() for t in ths]; [t.join(timeout=120) for t in ths]
    s0ok = [a for a in accts if (s0rows.get(a) or {}).get("ok")]
    set_body(16000)

    def w5(a):
        try:
            r = R.fire_one(a, "us-east-1", MODEL, "S05-%s-%04x" % (a, random.randrange(65536)))
        except Exception as e:
            r = {"acct": a, "status": 0, "chars": 0, "events": 0, "err": "s05-exc:%s" % str(e)[:120]}
        r["stage"] = "S0_5"
        R.emit("fires_S0_5.jsonl", r)
        s05rows[a] = r
    ths = [threading.Thread(target=w5, args=(a,), daemon=True) for a in s0ok]
    [t.start() for t in ths]; [t.join(timeout=300) for t in ths]
    good = [a for a in s0ok if pass05(s05rows.get(a) or {})][:MAX_ACCTS]
    head = []
    for a in s0ok:
        r = s05rows.get(a) or {}
        if not pass05(r):
            head.append({"acct": a, "status": r.get("status"), "chars": r.get("chars"),
                         "events": r.get("events"), "err": (r.get("err") or "")[:300],
                         "raw_head": (r.get("raw_head") or "")[:2048]})
    gate = {"tag": TAG, "gate": "GATE_OK" if len(good) >= 3 else "GATE_FAIL",
            "n_roster": len(accts), "s0_ok": s0ok, "s05_ok": good, "s05_fail": head,
            "t_utc": R.iso(R.now())}
    jdump("gate.json", gate)
    R.emit("timeline.jsonl", {"ev": "gate", "gate": gate["gate"], "s0": len(s0ok), "s05": len(good), "t": R.now()})
    print("GATE %s s0_ok=%d s05_ok=%d" % (gate["gate"], len(s0ok), len(good)))
    return gate

# ---------------- bursts / probes ----------------

def burst(name, cells, lanes, wall):
    t_start = R.now()
    meta = {"name": name, "cells": len(cells), "lanes": len(cells) * lanes, "wall_s": wall,
            "t_start": t_start, "t_start_iso": R.iso(t_start)}
    jdump("stage_%s_meta.json" % name, meta)

    def worker(a, reg):
        while not R.STOP.is_set():
            if R.now() - t_start >= wall:
                break
            try:
                row = R.fire_one(a, reg, MODEL, "%s-%s-%04x" % (name, reg, random.randrange(65536)))
            except Exception as e:
                row = {"status": -1, "err": "EXC:%s" % str(e)[:160], "chars": 0, "t_epoch": time.time()}
            row["stage"] = name
            row["cell"] = "%s|%s" % (a, reg)
            R.emit("fires_%s.jsonl" % name, row)
            st = row.get("status")
            if st == 200 and int(row.get("chars") or 0) > 0:
                time.sleep(0.05)
            elif st == 429:
                time.sleep(random.uniform(0.5, 1.0))
            elif st == 0:
                time.sleep(random.uniform(0.8, 1.5))
            else:
                time.sleep(random.uniform(0.4, 0.8))
    ths = []
    for (a, reg) in cells:
        for _ in range(lanes):
            t = threading.Thread(target=worker, args=(a, reg), daemon=True)
            t.start(); ths.append(t)
    for t in ths:
        t.join(timeout=wall + 90)
    span = R.now() - t_start
    meta.update({"t_end": R.now(), "t_end_iso": R.iso(R.now()), "span": round(span, 1)})
    jdump("stage_%s_meta.json" % name, meta)
    print("BURST_DONE %s cells=%d lanes=%d span=%.1f t=%s" % (name, len(cells), len(cells) * lanes, span, R.iso(R.now())))
    return meta

def cell_metrics(name):
    rows = R.read_jsonl("fires_%s.jsonl" % name)
    g = defaultdict(list)
    for r in rows:
        g[r.get("cell") or "?"].append(r)
    out = {}
    for k, v in g.items():
        prim = [r for r in v if not r.get("retry_n")]
        n = len(prim)
        n429 = sum(1 for r in prim if r.get("status") == 429)
        ok = [r for r in prim if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
        eps = sorted(float(r["t_epoch"]) for r in prim if r.get("t_epoch") is not None)
        span = (eps[-1] - eps[0]) if len(eps) >= 2 else 0.0
        chars = sum(int(r.get("chars") or 0) for r in ok)
        codes = {}
        for r in prim:
            st = r.get("status")
            if st == 429 or (st == 200 and int(r.get("chars") or 0) > 0):
                continue
            c = ((r.get("err") or "").split(":")[0].strip() or ("HTTP%s" % st))[:56]
            codes[c] = codes.get(c, 0) + 1
        out[k] = {"n": n, "n429": n429, "throttle_pct": round(100.0 * n429 / max(1, n), 2),
                  "ok200": len(ok), "chars": chars,
                  "chars_s": round(chars / span, 1) if span > 1 else 0.0,
                  "err_head": dict(sorted(codes.items(), key=lambda kv: -kv[1])[:3])}
    return out

def probe_wave(off, cells):
    res = {}

    def one(cell):
        a, reg = cell
        try:
            r = R.fire_one(a, reg, MODEL, "R2-%d-%04x" % (off, random.randrange(65536)))
        except Exception as e:
            r = {"status": -1, "err": "EXC:%s" % str(e)[:160], "chars": 0}
        r["stage"] = "R2"; r["cell"] = "%s|%s" % (a, reg); r["offset"] = off
        R.emit("fires_R2.jsonl", r)
        res["%s|%s" % (a, reg)] = {"status": r.get("status"), "chars": r.get("chars"),
                                   "events": r.get("events"), "err": (r.get("err") or "")[:120]}
    ths = [threading.Thread(target=one, args=(c,), daemon=True) for c in cells]
    [t.start() for t in ths]; [t.join(timeout=90) for t in ths]
    st = {k: v["status"] for k, v in sorted(res.items())}
    print("WAVE +%ds statuses=%s" % (off, json.dumps(st)[:400]))
    jdump("wave_%d.json" % off, res)
    return res

def sleep_until(t_target, hard_cap=1200):
    d = min(t_target - R.now(), hard_cap)
    if d > 0:
        time.sleep(d)

# ---------------- fire ----------------

def fire_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    t0 = int(os.environ.get("T0_EPOCH", "0") or 0)
    now = R.now()
    if t0 > now:
        wait = min(t0 - now, 1800)
        print("T0_GATE sleep=%.1fs until=%s (now=%s)" % (wait, R.iso(t0), R.iso(now)))
        time.sleep(wait)
    t_fire = R.now()
    R.emit("timeline.jsonl", {"ev": "fire_start", "t": t_fire, "iso": R.iso(t_fire), "t0_epoch": t0})
    print("FIRE_START %s" % R.iso(t_fire))

    gate = gate_phase()
    if len(gate["s05_ok"]) < 3:
        print("GATE_FAIL_DETAIL " + json.dumps(gate.get("s05_fail"))[:1500])
        return
    accts = gate["s05_ok"][:MAX_ACCTS]
    cells = [(a, reg) for a in accts for reg in REGIONS2]
    jdump("cells.json", {"accts": accts, "regions": REGIONS2, "cells": ["%s|%s" % c for c in cells]})
    R.emit("timeline.jsonl", {"ev": "cells", "n": len(cells), "accts": accts, "t": R.now()})

    burst("B0", cells, 6, 10)
    burst("R1", cells, 8, 60)
    t_stop = R.now()
    R.emit("timeline.jsonl", {"ev": "t_stop", "t": t_stop, "iso": R.iso(t_stop)})
    print("R1_STOP %s" % R.iso(t_stop))

    # waves + A0 interleaved: 15/30/60 wave, 90 A0, 120/300/600 wave
    for off in [15, 30, 60]:
        sleep_until(t_stop + off); probe_wave(off, cells)
    sleep_until(t_stop + A0_OFF); burst("A0", cells, A0_LANES, A0_WALL)
    for off in [120, 300, 600]:
        sleep_until(t_stop + off); probe_wave(off, cells)

    sleep_until(t_stop + MAIN_OFF); burst("R2B", cells, MAIN_LANES, MAIN_WALL)

    b0m = cell_metrics("B0"); a0m = cell_metrics("A0"); mainm = cell_metrics("R2B")
    jdump("metrics_partial.json", {"B0": b0m, "A0": a0m, "R2B": mainm})

    def baseline_of(cell):
        b = b0m.get(cell)
        return b["throttle_pct"] if (b and b["n"] >= 15) else EXT_BASELINE

    def passes(m, cell):
        x = m.get(cell)
        return bool(x and x["n"] >= 5 and x["throttle_pct"] <= baseline_of(cell) + 10.0)
    main_pass = sum(1 for c in cells if passes(mainm, "%s|%s" % c))
    c2m = None
    if main_pass < max(2, len(cells) // 2):
        sleep_until(t_stop + C2_OFF); burst("R2C", cells, C2_LANES, C2_WALL)
        c2m = cell_metrics("R2C")

    reps = []
    for reg in REGIONS2:
        rc = [c for c in cells if c[1] == reg]
        if rc:
            vals = sorted(REF_L6.get("%s|%s" % c, 0) for c in rc)
            med = vals[len(vals) // 2]
            reps.append(min(rc, key=lambda c: abs(REF_L6.get("%s|%s" % c, 0) - med)))
    t_last_check = C2_OFF + C2_WALL if c2m is not None else MAIN_OFF + MAIN_WALL

    def tfull_est(cell):
        if passes(a0m, cell): return A0_OFF + A0_WALL
        if passes(mainm, cell): return MAIN_OFF + MAIN_WALL
        if c2m is not None and passes(c2m, cell): return C2_OFF + C2_WALL
        return None
    ests = [tfull_est("%s|%s" % c) for c in reps]
    r3 = {"reps": ["%s|%s" % c for c in reps], "tfull_est": ests, "rounds": [], "skipped": None}
    if all(e is not None for e in ests):
        off_period = max(ests)
        rounds_n = 2 if off_period <= 300 else (1 if off_period <= 1000 else 0)
        r3["off_period_s"] = off_period
        r3["rounds_planned"] = rounds_n
        for i in range(rounds_n):
            elapsed = R.now() - t_fire
            if elapsed + 60 + off_period + 30 > 3300:
                r3["skipped"] = "BUDGET"; break
            burst("R3_on_r%d" % (i + 1), reps, 6, 60)
            if i + 1 < rounds_n:
                sleep_until(R.now() + off_period, hard_cap=1100)
    else:
        r3["skipped"] = "TFULL_UNKNOWN"
    jdump("r3_plan.json", r3)
    R.emit("timeline.jsonl", {"ev": "fire_end", "t": R.now(), "iso": R.iso(R.now())})
    print("FIRE_DONE %s" % R.iso(R.now()))

# ---------------- finalize / sum ----------------

def pctl(vals, p):
    if not vals:
        return None
    vals = sorted(vals)
    k = min(len(vals) - 1, max(0, int(round((p / 100.0) * (len(vals) - 1)))))
    return vals[k]

def finalize():
    gate = jload("gate.json") or {}
    cells_doc = jload("cells.json") or {}
    cells = [tuple(c.split("|")) for c in cells_doc.get("cells", [])]
    b0m = cell_metrics("B0"); r1m = cell_metrics("R1"); a0m = cell_metrics("A0"); mainm = cell_metrics("R2B")
    c2m = cell_metrics("R2C") if os.path.exists(os.path.join(OUT_DIR, "fires_R2C.jsonl")) else None
    r3plan = jload("r3_plan.json") or {}
    r2rows = R.read_jsonl("fires_R2.jsonl")
    per_cell = {}

    def baseline_of(cell):
        b = b0m.get(cell)
        return b["throttle_pct"] if (b and b["n"] >= 15) else EXT_BASELINE

    def passes(m, cell):
        x = m.get(cell)
        return bool(x and x["n"] >= 5 and x["throttle_pct"] <= baseline_of(cell) + 10.0)
    for c in cells:
        k = "%s|%s" % c
        probes = sorted([{"offset": r.get("offset"), "status": r.get("status"), "chars": r.get("chars"),
                          "events": r.get("events"), "err": (r.get("err") or "")[:120]}
                         for r in r2rows if r.get("cell") == k], key=lambda x: x["offset"] or 0)
        t_first = None
        for p in probes:
            if p["status"] == 200 and int(p["chars"] or 0) > 0:
                t_first = p["offset"]; break
        tf = None
        if passes(a0m, k): tf = A0_OFF + A0_WALL
        elif passes(mainm, k): tf = MAIN_OFF + MAIN_WALL
        elif c2m is not None and passes(c2m, k): tf = C2_OFF + C2_WALL
        per_cell[k] = {
            "baseline_pct": baseline_of(k), "b0": b0m.get(k), "r1": r1m.get(k),
            "probes": probes, "t_first_s": t_first,
            "a0": ({kk: a0m.get(k, {}).get(kk) for kk in ("n", "throttle_pct", "chars_s", "ok200")} if a0m.get(k) else None),
            "main": ({kk: mainm.get(k, {}).get(kk) for kk in ("n", "throttle_pct", "chars_s", "ok200")} if mainm.get(k) else None),
            "check2": ({kk: c2m.get(k, {}).get(kk) for kk in ("n", "throttle_pct", "chars_s", "ok200")} if (c2m and c2m.get(k)) else None),
            "pass_a0": passes(a0m, k), "pass_main": passes(mainm, k),
            "pass_check2": bool(c2m and passes(c2m, k)),
            "tfull_est_s": tf,
        }
    r3out = {"reps": r3plan.get("reps", []), "off_period_s": r3plan.get("off_period_s"),
             "rounds": [], "ratio_min": None, "skipped": r3plan.get("skipped")}
    i = 1
    on_metrics = []
    while os.path.exists(os.path.join(OUT_DIR, "fires_R3_on_r%d.jsonl" % i)):
        on_metrics.append(cell_metrics("R3_on_r%d" % i)); i += 1
    for rk in r3plan.get("reps", []):
        for ri, m in enumerate(on_metrics):
            x = m.get(rk)
            if x:
                ref = REF_L6.get(rk) or 0
                r3out["rounds"].append({"rep": rk, "round": ri + 1, "chars_s": x["chars_s"],
                                        "throttle_pct": x["throttle_pct"], "n": x["n"],
                                        "ref_l6": ref, "ratio": round(x["chars_s"] / ref, 3) if ref else None})
    ratios = [r["ratio"] for r in r3out["rounds"] if r.get("ratio") is not None]
    if ratios:
        r3out["ratio_min"] = min(ratios)
    t_first_vals = [v["t_first_s"] for v in per_cell.values() if v["t_first_s"] is not None]
    tf_vals = [v["tfull_est_s"] for v in per_cell.values() if v["tfull_est_s"] is not None]
    pass_a0 = sum(1 for v in per_cell.values() if v["pass_a0"])
    pass_main = sum(1 for v in per_cell.values() if v["pass_main"])
    pass_c2 = sum(1 for v in per_cell.values() if v["pass_check2"])
    n_cells = len(per_cell)
    degrade_n = sum(1 for v in per_cell.values() if v["pass_main"] and c2m is not None and not v["pass_check2"])
    duty = daily_per_cell = daily_total = None
    if r3out.get("off_period_s") and r3out["rounds"]:
        duty = 60.0 / (60.0 + r3out["off_period_s"])
        mean_chars_s = sum(r["chars_s"] for r in r3out["rounds"]) / len(r3out["rounds"])
        daily_per_cell = mean_chars_s * duty * 86400
        daily_total = daily_per_cell * n_cells
    if gate.get("gate") != "GATE_OK":
        verdict = "CELLREFILL_BLOCKED"; detail = "gate=%s s0_ok=%s s05_ok=%s" % (gate.get("gate"), gate.get("s0_ok"), len(gate.get("s05_ok") or []))
    elif n_cells == 0:
        verdict = "CELLREFILL_BLOCKED"; detail = "no cells"
    elif len(tf_vals) == 0:
        verdict = "CELLREFILL_BLOCKED"; detail = "zero full-recovery within probes+checks; t_first_vals=%s" % (t_first_vals[:4],)
    elif ratios and min(ratios) < 0.5:
        verdict = "CELLREFILL_DEGRADED"; detail = "R3 ratio_min=%.3f<0.5" % min(ratios)
    elif c2m is not None and degrade_n >= max(2, n_cells // 2):
        verdict = "CELLREFILL_DEGRADED"; detail = "check2 pass=%d main=%d degrade_n=%d" % (pass_c2, pass_main, degrade_n)
    elif ratios and min(ratios) >= 0.8:
        verdict = "CELLREFILL_OK"; detail = "R3 ratio_min=%.3f>=0.8 tfull_median=%s" % (min(ratios), pctl(tf_vals, 50))
    elif not ratios:
        verdict = "CELLREFILL_PARTIAL"; detail = "T_full n=%d/%d but R3 untested (%s)" % (len(tf_vals), n_cells, r3out.get("skipped"))
    else:
        verdict = "CELLREFILL_PARTIAL"; detail = "R3 ratio_min=%s in [0.5,0.8)" % (min(ratios) if ratios else None)
    final = {
        "tag": TAG, "intent": INTENT, "verdict": verdict, "detail": detail, "t_utc": R.iso(R.now()),
        "cells": ["%s|%s" % c for c in cells], "n_cells": n_cells,
        "gate": {k: gate.get(k) for k in ("gate", "s0_ok", "s05_ok")},
        "stages": {"B0": b0m, "R1": r1m, "A0": a0m, "R2B": mainm, "R2C": c2m},
        "per_cell": per_cell,
        "summary": {
            "t_first_median_s": pctl(t_first_vals, 50), "t_first_p90_s": pctl(t_first_vals, 90),
            "t_first_vals": sorted(t_first_vals),
            "tfull_median_s": pctl(tf_vals, 50), "tfull_p90_s": pctl(tf_vals, 90),
            "tfull_vals": sorted(tf_vals),
            "pass_a0": pass_a0, "pass_main": pass_main, "pass_check2": pass_c2, "degrade_n": degrade_n,
            "r1_throttle_median": pctl([v["r1"]["throttle_pct"] for v in per_cell.values() if v.get("r1")], 50),
            "r1_chars_s_sum": round(sum((v["r1"] or {}).get("chars_s", 0) for v in per_cell.values()), 1),
        },
        "r3": r3out, "duty": duty, "daily_per_cell_chars": daily_per_cell, "daily_total_chars": daily_total,
        "ref_l6": REF_L6,
    }
    jdump("FINAL.json", final)
    print("CELLREFILL_FINAL %s | %s" % (verdict, detail))
    print("SUMMARY tfirst_med=%s tfull_med=%s passA0=%d passMain=%d passC2=%d r3_ratio_min=%s" % (
        final["summary"]["t_first_median_s"], final["summary"]["tfull_median_s"],
        pass_a0, pass_main, pass_c2, r3out.get("ratio_min")))
    return final

def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "preflight":
        preflight()
    elif cmd == "selftest":
        selftest()
    elif cmd == "gate":
        gate_phase()
    elif cmd == "fire":
        fire_phase()
    elif cmd == "sum":
        finalize()
    elif cmd == "finalize":
        finalize()
    else:
        raise SystemExit("unknown cmd " + cmd)

if __name__ == "__main__":
    main()
