#!/usr/bin/env python3
"""PRODFLEET-1 judge helper (handoff to COLLECT arm). Pure local, zero AWS.
Reads fetched out_prodfleet_J1 / out_prodfleet_J2 dirs, recomputes recipe v3.3
metrics with the CORRECT steady window [t_main+300, t_main+DURATION] and emits
RESULTS.json.  Note: runner FINAL_<JOB>.json 'steady_excl_first_300s' is computed
with an approximation (min(t)-300) and must NOT be used as the steady value.

usage: judge_prodfleet_771298.py <fetch_dir> [--t-main-j1 EPOCH] [--t-main-j2 EPOCH]
Default t_main: J1=2026-12-06T02:08:00Z (1796522880), J2=+30s (1796522910).
"""
import json
import os
import sys
import collections

DURATION = 3720
WARMUP = 300
BASE = 526729.1
DUTY = 60.0 / 165.0
PROJ_QUEUE = BASE * DUTY
PROJ_BOTH = PROJ_QUEUE * 2
TOKENS_PER_CHAR = 0.25          # conservative 4 chars/token
USD_PER_1K_TOK = 0.03

T_MAIN = {"J1": 1796522880, "J2": 1796522910}


def read_rows(d, stage, job):
    p = os.path.join(d, "out_prodfleet_%s" % job, "fires_%s.jsonl" % stage)
    if not os.path.exists(p):
        p = os.path.join(d, "fires_%s.jsonl" % stage)
    rows = []
    if os.path.exists(p):
        with open(p) as f:
            for line in f:
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    return rows


def window_metrics(rows, a, b):
    sel = [r for r in rows if a <= float(r.get("t_epoch") or 0) <= b]
    n = len(sel)
    ok = [r for r in sel if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    n429 = sum(1 for r in sel if r.get("status") == 429)
    chars = sum(int(r.get("chars") or 0) for r in ok)
    throttle = sum(1 for r in sel if "Throttling" in (r.get("err") or "")
                   or "TooManyRequests" in (r.get("err") or ""))
    errs = collections.Counter((r.get("err") or "")[:110] for r in sel
                               if r.get("status") not in (200, 429)).most_common(10)
    return {"n": n, "ok200": len(ok), "n429": n429, "rate429": round(100.0 * n429 / max(1, n), 2),
            "throttle_pct": round(100.0 * throttle / max(1, n), 2),
            "chars": chars, "chars_s": round(chars / float(b - a), 1),
            "chars_req": round(chars / max(1, len(ok)), 1), "err_top": errs}


def group(rows, keyfn, a, b):
    g = collections.defaultdict(list)
    for r in rows:
        g[keyfn(r)].append(r)
    return {k: window_metrics(v, a, b) for k, v in g.items()}


def on_steady(rows, core=20):
    g = collections.defaultdict(lambda: collections.defaultdict(int))
    for r in rows:
        try:
            on0 = float(r["on_start"]); on1 = float(r["on_end"])
            t = float(r["t_epoch"]); c = int(r["cycle"])
        except Exception:
            continue
        if not (on0 + core <= t <= on1):
            continue
        cell = (r.get("lane") or "").rsplit("|", 1)[0]
        if r.get("status") == 200:
            g[cell][c] += int(r.get("chars") or 0)
    out = {}
    win = 60.0 - core
    for cell, cyc in g.items():
        vals = sorted(v / win for v in cyc.values())
        out[cell] = {"cycles": len(vals),
                     "median_on_steady_chars_s": round(vals[len(vals) // 2], 1) if vals else 0.0,
                     "min": round(vals[0], 1) if vals else 0.0,
                     "max": round(vals[-1], 1) if vals else 0.0}
    return out


def bins(rows, t0, b0, width=300):
    out = []
    for r in rows:
        t = float(r.get("t_epoch") or 0)
        if not (t0 <= t <= t0 + DURATION):
            continue
        k = int((t - t0) // width)
        while len(out) <= k:
            out.append({"bin": len(out), "n": 0, "ok200": 0, "n429": 0, "chars": 0})
        o = out[k]
        o["n"] += 1
        if r.get("status") == 200 and int(r.get("chars") or 0) > 0:
            o["ok200"] += 1
            o["chars"] += int(r.get("chars") or 0)
        if r.get("status") == 429:
            o["n429"] += 1
    for o in out:
        o["chars_s"] = round(o["chars"] / width, 1)
        o["rate429"] = round(100.0 * o["n429"] / max(1, o["n"]), 2)
    return out


def main():
    d = sys.argv[1]
    t_main = dict(T_MAIN)
    args = sys.argv[2:]
    i = 0
    while i < len(args):
        if args[i] == "--t-main-j1":
            t_main["J1"] = int(args[i + 1]); i += 2
        elif args[i] == "--t-main-j2":
            t_main["J2"] = int(args[i + 1]); i += 2
        else:
            i += 1
    res = {"tag": "PRODFLEET", "intent": 771298, "fire_intent": 771515, "judged_at": __import__("time").strftime(
               "%Y-%m-%dT%H:%M:%SZ", __import__("time").gmtime()), "input_dir": d,
           "recipe": {"on_s": 60, "off_default": 105, "off_eu_west": 165, "lanes": 6,
                      "regions": 8, "duration_s": DURATION, "warmup_excl_s": WARMUP,
                      "duty_nominal": round(DUTY, 4), "queue_stagger_s": 30},
           "projection_chars_s": {"per_queue": round(PROJ_QUEUE, 1), "both": round(PROJ_BOTH, 1)},
           "jobs": {}, "sustained_total_chars_s": 0.0}
    total = 0.0
    for job in ("J1", "J2"):
        rows = read_rows(d, "PROD", job)
        gate0 = read_rows(d, "S0", job)
        gate05 = read_rows(d, "S0_5", job)
        tm = t_main[job]
        w = window_metrics(rows, tm + WARMUP, tm + DURATION)
        acct = group(rows, lambda r: r.get("acct") or "?", tm + WARMUP, tm + DURATION)
        reg = group(rows, lambda r: r.get("region") or "?", tm + WARMUP, tm + DURATION)
        vals = sorted(v["chars_s"] for v in acct.values() if v["n"] > 0)
        fair = round(vals[-1] / max(1e-9, vals[0]), 3) if vals else None
        res["jobs"][job] = {
            "t_main_epoch": tm, "t_main_iso": __import__("time").strftime("%Y-%m-%dT%H:%M:%SZ", __import__("time").gmtime(tm)),
            "gate": {"s0_ok": sum(1 for r in gate0 if r.get("ok")),
                     "s0_total": len(gate0),
                     "s05_ok": sum(1 for r in gate05 if r.get("status") == 200
                                   and int(r.get("chars") or 0) > 0 and int(r.get("events") or 0) >= 2),
                     "s05_total": len(gate05)},
            "steady": w, "per_acct": acct, "per_region": reg,
            "fairness_max_over_min": fair,
            "on_steady_median_of_cells": (lambda x: round(
                sorted(v["median_on_steady_chars_s"] for v in x.values())[len(x) // 2], 1) if x else 0.0)(on_steady(rows)),
            "bins_5min": bins(rows, tm, tm),
        }
        total += w["chars_s"]
    res["sustained_total_chars_s"] = round(total, 1)
    ratio = total / PROJ_BOTH if PROJ_BOTH else 0.0
    res["ratio_vs_projection"] = round(ratio, 4)
    if ratio >= 0.8:
        verdict = "PRODFLEET_V33_OK"
    elif ratio >= 0.5:
        verdict = "PRODFLEET_V33_DEGRADED"
    else:
        verdict = "PRODFLEET_V33_BLOCKED_OR_PARTIAL"
    days = total * 86400.0
    toks = days * TOKENS_PER_CHAR
    res["daily"] = {"chars_day": round(days, 0), "tokens_day_est": round(toks, 0),
                    "usd_day_est": round(toks / 1000.0 * USD_PER_1K_TOK, 2)}
    res["verdict"] = verdict
    res["note"] = ("BLOCKED(device) if gate rows missing/0 in either job or total==0; "
                   "us-east vs eu-west per-region ratios reported in per_region.")
    with open(os.path.join(d, "RESULTS_prodfleet_771298.json"), "w") as f:
        json.dump(res, f, indent=1)
    print(json.dumps({"sustained_total_chars_s": res["sustained_total_chars_s"],
                      "ratio": res["ratio_vs_projection"], "verdict": verdict,
                      "chars_day": res["daily"]["chars_day"], "usd_day": res["daily"]["usd_day_est"]}))


if __name__ == "__main__":
    main()
