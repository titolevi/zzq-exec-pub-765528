#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""STAGGER intent 770343: multi-runner shard retest with STAGGERED S0.5 gates.

B2-STAGGER-2.  Fixes the single device defect of SHARD_PARTIAL (fact#770069):
in run 47553945442 all four jobs fired their S0.5 OptimizePrompt gate in the same
second on the same 9 accounts (~4 concurrent/acct/s) -> per-account rate bucket
throttled jobs B/C/D to death at T0 while A passed clean.

New mechanism (single-point fix, not a retry):
  * each job aligns to SYNC_T0, then to its OWN gate slot SYNC_T0 + GATE_LEAD_S
    (A=0s, B=90s, C=180s, D=270s) -> gates no longer overlap any other job;
  * after gate+probe every job single-sleeps to the ABSOLUTE T_MAIN =
    SYNC_T0 + MAIN_LEAD_S (default 360s) and fires its MAIN stage simultaneously;
  * workflow has NO wait chain: deploy-and-fire; runner sleeps internally.

Matrix (same 8 accts x 4 regions x opus-5-5 16K EN, body sha 8119a90a):
  A: 8 x 4 x 2 = 64 lanes   (replicate ~59.9K chars/s SHARD-A baseline)
  B: exact mirror of A on runner2 (A+B/A ~2x => runner cap lifted; ~1x => account cap)
  C: 8 x 4 x 4 = 128 lanes  (single-runner lane ceiling)
  D: 4 x 4 x 2 = 32 lanes   (per-lane / per-account decomposition)

Every job writes its own JSON: FINAL.json (job_id/runner/accounts/lanes/per-lane
429%/chars_per_s/fairness/gate_lead), job_gate.json, live_regions.jsonl,
fires_*.jsonl, stage_meta.jsonl.
"""
import json
import os
import random
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import runner_fleetcompfix_768478 as R  # noqa: E402

TAG = "STAGGER"
INTENT = 770343
SECRET_ENV = "STAGGER_KEYS"
JOB = (os.environ.get("STAGGER_JOB") or "A").strip().upper()
OUT_DIR = os.environ.get("STAGGER_OUT") or ("out_stagger_" + JOB)
RUNNER_NAME = os.environ.get("RUNNER_NAME") or ""
GH_RUN_ID = os.environ.get("GITHUB_RUN_ID") or ""
SYNC_T0 = int(os.environ.get("SYNC_T0") or 0)
MAIN_LEAD_S = int(os.environ.get("STAGGER_MAIN_LEAD") or 360)
WALL_MAIN = 180
MAX_ACCTS = 8
GATE_SLOT_TS = [0]

# staggered S0.5 gate slots (seconds after SYNC_T0); the single-point fix
GATE_LEAD_S = {"A": 0, "B": 90, "C": 180, "D": 270}
_env_gl = os.environ.get("STAGGER_GATE_LEAD")
if _env_gl is not None and _env_gl.strip() != "":
    GATE_LEAD_S[JOB] = int(_env_gl)

JOB_PROFILES = {
    "A": {"n_accts": 8, "lanes_per_region": 2,
          "desc": "replicate FLEETCOMPFIX S2 baseline (8 accts x4 regions x2 lanes =64)"},
    "B": {"n_accts": 8, "lanes_per_region": 2,
          "desc": "exact mirror of A on runner2 (same accts, same main moment)"},
    "C": {"n_accts": 8, "lanes_per_region": 4,
          "desc": "single-runner lane ceiling probe (8 accts x4 regions x4 lanes =128)"},
    "D": {"n_accts": 4, "lanes_per_region": 2,
          "desc": "half-account half-lane control (4 accts x4 regions x2 lanes =32)"},
}
if JOB not in JOB_PROFILES:
    raise SystemExit("STAGGER_JOB must be A/B/C/D, got %r" % JOB)
PROFILE = JOB_PROFILES[JOB]

# patch shared module globals (emit/read_jsonl/load_creds resolve at call time)
R.SECRET_ENV = SECRET_ENV
R.OUT_DIR = OUT_DIR


def lanes_planned():
    return PROFILE["n_accts"] * len(R.REGIONS4) * PROFILE["lanes_per_region"]


def _run_threads(items, fn, timeout_s):
    ths = []
    for it in items:
        t = threading.Thread(target=fn, args=(it,), daemon=True)
        t.start()
        ths.append(t)
    for t in ths:
        t.join(timeout=timeout_s)


def _pass05(row):
    try:
        return (int(row.get("status") or 0) == 200 and int(row.get("chars") or 0) > 0
                and int(row.get("events") or 0) >= 2)
    except Exception:
        return False


def gate_job():
    """S0 (all 9, parallel) + S0.5 opus 16K gate (parallel, 1 soft retry w/ backoff).

    Called only at this job's own staggered slot (SYNC_T0 + GATE_LEAD_S), so no
    other job is firing its gate in the same window.
    """
    order = [a for a, _, _ in R.ROSTER]
    gate_start = R.now()
    s0rows = {}

    def s0w(a):
        try:
            row = R.s0(a)
        except Exception as e:
            row = {"ts": R.iso(), "stage": "S0", "acct": a, "status": 0,
                   "err": ("exc:" + str(e))[:180], "ok": False}
        try:
            json.dump(row, open(os.path.join(OUT_DIR, "tmp_s0_%s.json" % a), "w"))
        except Exception:
            pass

    _run_threads(order, s0w, 60)
    for a in order:
        p = os.path.join(OUT_DIR, "tmp_s0_%s.json" % a)
        if os.path.exists(p):
            try:
                s0rows[a] = json.load(open(p))
            except Exception:
                s0rows[a] = {"acct": a, "status": 0, "ok": False, "err": "s0_json_err"}
        else:
            s0rows[a] = {"ts": R.iso(), "stage": "S0", "acct": a, "status": 0,
                         "ok": False, "err": "s0_timeout"}
        R.emit("gate.jsonl", s0rows[a])

    s0ok = [a for a in order if s0rows[a].get("ok")]
    s05rows = {}

    def s05w(a):
        try:
            row = R.s05(a)
        except Exception as e:
            row = {"ts": R.iso(), "stage": "S0_5", "acct": a, "status": 0, "chars": 0,
                   "events": 0, "err": ("exc:" + str(e))[:180]}
        try:
            json.dump(row, open(os.path.join(OUT_DIR, "tmp_s05_%s.json" % a), "w"))
        except Exception:
            pass

    _run_threads(s0ok, s05w, 80)
    for a in s0ok:
        p = os.path.join(OUT_DIR, "tmp_s05_%s.json" % a)
        if os.path.exists(p):
            try:
                s05rows[a] = json.load(open(p))
            except Exception:
                s05rows[a] = {"acct": a, "status": 0, "chars": 0, "events": 0, "err": "s05_json_err"}
        else:
            s05rows[a] = {"ts": R.iso(), "stage": "S0_5", "acct": a, "status": 0,
                          "chars": 0, "events": 0, "err": "s05_timeout"}

    # one soft retry (status 0/429/5xx only) -- hard 400s are AWS negatives, no retry
    retry = [a for a in s0ok if not _pass05(s05rows[a])
             and int(s05rows[a].get("status") or 0) in (0, 429, 500, 502, 503, 504)]
    # only retry inside this job's own slot window (keep slots non-overlapping)
    if retry and R.now() > GATE_SLOT_TS[0] + 78:
        print("GATE_RETRY_SKIP job=%s past_slot_by=%.1f" % (JOB, R.now() - GATE_SLOT_TS[0]))
        retry = []
    if retry:
        backoff = random.uniform(2.0, 5.0)
        print("GATE_RETRY_BACKOFF job=%s n=%d sleep=%.1f" % (JOB, len(retry), backoff))
        time.sleep(backoff)
        for a in retry:
            R.emit("gate.jsonl", {"ts": R.iso(), "stage": "S0_5_retry", "acct": a,
                                  "from_status": s05rows[a].get("status")})

        def s05w2(a):
            try:
                row = R.s05(a)
            except Exception as e:
                row = {"acct": a, "status": 0, "chars": 0, "events": 0,
                       "err": ("exc:" + str(e))[:180]}
            row["retry_n"] = 1
            try:
                json.dump(row, open(os.path.join(OUT_DIR, "tmp_s052_%s.json" % a), "w"))
            except Exception:
                pass

        _run_threads(retry, s05w2, 80)
        for a in retry:
            p = os.path.join(OUT_DIR, "tmp_s052_%s.json" % a)
            if os.path.exists(p):
                try:
                    r2 = json.load(open(p))
                except Exception:
                    r2 = {"status": 0, "chars": 0, "events": 0, "err": "s05r_json_err"}
                if _pass05(r2):
                    s05rows[a] = r2
                else:
                    s05rows[a] = dict(s05rows[a], retry_status=r2.get("status"),
                                      retry_chars=r2.get("chars"), retry_err=(r2.get("err") or "")[:160])

    passed = [a for a in order if s0rows[a].get("ok") and _pass05(s05rows.get(a) or {})]
    okaccts = passed[:MAX_ACCTS]
    gate = {"job": JOB, "ts": R.iso(), "order": order, "passed_all": passed, "ok": okaccts,
            "n_ok": len(okaccts), "need": PROFILE["n_accts"],
            "gate_lead_s": GATE_LEAD_S[JOB], "slot_ts": GATE_SLOT_TS[0],
            "slot_iso": R.iso(GATE_SLOT_TS[0]) if GATE_SLOT_TS[0] else "",
            "gate_start_ts": round(gate_start, 3), "gate_end_ts": round(R.now(), 3),
            "gate_span_s": round(R.now() - gate_start, 1), "accts": {}}
    for a in order:
        s0r = s0rows.get(a) or {}
        sm = s05rows.get(a) or {}
        gate["accts"][a] = {
            "s0": {"status": s0r.get("status"), "ok": s0r.get("ok"),
                   "account": s0r.get("account"), "err": (s0r.get("err") or "")[:160]},
            "s05": {"status": sm.get("status"), "chars": sm.get("chars"),
                    "events": sm.get("events"), "reqid": sm.get("reqid") or "",
                    "err": (sm.get("err") or "")[:160],
                    "raw_head": (sm.get("raw_head") or "")[:800]},
            "passed": a in passed}
    json.dump(gate, open(os.path.join(OUT_DIR, "job_gate.json"), "w"), indent=1)
    print("GATE_DONE job=%s s0_ok=%d s05_pass=%d ok=%d/%d pass_list=%s"
          % (JOB, len(s0ok), len(passed), len(okaccts), PROFILE["n_accts"], ",".join(okaccts)))
    return okaccts, gate


def probe_job(accts):
    """Per-account 1 fire x 4 regions (parallel across accounts). alive = 200&&chars>0 or 429."""
    live = {a: [] for a in accts}
    lk = threading.Lock()

    def w(a):
        for reg in R.REGIONS4:
            try:
                row = R.fire_one(a, reg, R.MODEL_OPUS,
                                 "PROBE-%s-%s-%04x" % (a, reg, random.randrange(65536)))
            except Exception as e:
                row = {"ts": R.iso(), "acct": a, "region": reg, "status": 0, "chars": 0,
                       "events": 0, "err": ("exc:" + str(e))[:180], "lat": 0}
            row["stage"] = "PROBE"
            row["lane"] = "probe|%s|%s" % (a, reg)
            row["model_tag"] = "opus"
            R.emit("fires_PROBE.jsonl", row)
            alive = ((int(row.get("status") or 0) == 200 and int(row.get("chars") or 0) > 0)
                     or int(row.get("status") or 0) == 429)
            with lk:
                if alive:
                    live[a].append(reg)
            time.sleep(0.3)

    _run_threads(accts, w, 300)
    for a in accts:
        R.emit("live_regions.jsonl", {"ts": R.iso(), "acct": a, "live": live[a],
                                      "dead": [r for r in R.REGIONS4 if r not in live[a]]})
        if len(live[a]) != len(R.REGIONS4):
            print("PROBE_DEGRADED acct=%s live=%s" % (a, live[a]))
    print("PROBE_DONE job=%s live_map=%s" % (JOB, json.dumps({a: len(v) for a, v in live.items()})))
    return live


def build_main_plan(okaccts, live):
    """lanes_per_acct = lanes_per_region * 4 spread evenly over that account's live regions."""
    per_acct = PROFILE["lanes_per_region"] * len(R.REGIONS4)
    plan = []
    for a in okaccts:
        regs = [r for r in R.REGIONS4 if r in (live.get(a) or [])]
        if not regs:
            continue
        for i in range(per_acct):
            plan.append((a, regs[i % len(regs)], R.MODEL_OPUS, i))
    return plan


def lane_worker_main(stage, acct, region, model, lane_i, wall_s, stagger_s):
    if stagger_s:
        time.sleep(random.uniform(0, stagger_s))
    mtag = model.split(".")[-1]
    while not R.STOP.is_set():
        if R.now() - stage["t_start"] >= wall_s:
            break
        nonce = "MAIN-%s-%s-L%d-%04x" % (acct, region, lane_i, random.randrange(65536))
        row = R.fire_one(acct, region, model, nonce)
        row["stage"] = "MAIN"
        row["lane"] = "%s|%s|%s|L%02d" % (acct, region, mtag, lane_i)
        R.emit("fires_MAIN.jsonl", row)
        st = row["status"]
        if st == 200 and row["chars"] > 0:
            time.sleep(0.05)
        elif st == 429:
            time.sleep(random.uniform(0.5, 1.0))
        elif st == 0:
            time.sleep(random.uniform(0.8, 1.5))
        else:
            time.sleep(random.uniform(0.4, 0.8))


def run_main(plan, wall_s):
    stage = {"name": "MAIN", "t_start": R.now(), "lanes": len(plan), "wall_s": wall_s}
    ths = []
    for i, (acct, reg, model, lane_i) in enumerate(plan):
        t = threading.Thread(target=lane_worker_main,
                             args=(stage, acct, reg, model, lane_i, wall_s,
                                   min(3.0, wall_s * 0.02)),
                             name="MAIN-%d" % i, daemon=True)
        t.start()
        ths.append(t)
    for t in ths:
        t.join(timeout=wall_s + 90)
    stage["t_end"] = R.now()
    stage["span"] = round(stage["t_end"] - stage["t_start"], 1)
    R.emit("stage_meta.jsonl", {k: stage[k] for k in
                                ("name", "lanes", "wall_s", "t_start", "t_end", "span")})
    print("STAGE_DONE MAIN job=%s lanes=%d span=%.1f" % (JOB, len(plan), stage["span"]))
    return stage


def _aligned_sleep(target, tag):
    t0 = R.now()
    while True:
        left = target - R.now()
        if left <= 2:
            break
        time.sleep(min(left, 600))
    print("%s target=%s now=%s slept=%.1f" % (tag, R.iso(target), R.iso(), R.now() - t0))


def fire_phase():
    print("FIRE_ENTER job=%s runner=%s now=%s sync_t0=%s(%s)"
          % (JOB, RUNNER_NAME, R.iso(), SYNC_T0, R.iso(SYNC_T0) if SYNC_T0 else "?"))
    if SYNC_T0 <= 0:
        raise SystemExit("SYNC_T0 missing")
    if R.now() > SYNC_T0 + 300:
        print("FIRE_LATE now=%s past_t0_by=%.0f" % (R.iso(), R.now() - SYNC_T0))
    _aligned_sleep(SYNC_T0, "FIRE_ALIGN")
    R.load_creds()
    R.precreate_clients()
    GATE_SLOT_TS[0] = SYNC_T0 + GATE_LEAD_S[JOB]
    _aligned_sleep(GATE_SLOT_TS[0], "GATE_ALIGN")
    okaccts, gate = gate_job()
    need = PROFILE["n_accts"]
    if len(okaccts) < need:
        print("GATE_DEGRADED job=%s ok=%d need=%d" % (JOB, len(okaccts), need))
    if not okaccts:
        write_final_blocked("no_account_passed_gate", gate)
        return
    live = probe_job(okaccts)
    plan = build_main_plan(okaccts, live)
    if not plan:
        write_final_blocked("no_live_region", gate)
        return
    print("MAIN_PLAN job=%s lanes=%d accts=%s" % (JOB, len(plan), ",".join(okaccts)))
    main_t0 = SYNC_T0 + MAIN_LEAD_S
    _aligned_sleep(main_t0, "MAIN_ALIGN")
    run_main(plan, WALL_MAIN)
    job_sum_phase()


def _read_gate():
    p = os.path.join(OUT_DIR, "job_gate.json")
    if os.path.exists(p):
        try:
            return json.load(open(p))
        except Exception:
            return {}
    return {}


def _read_live():
    out = {}
    p = os.path.join(OUT_DIR, "live_regions.jsonl")
    if os.path.exists(p):
        for line in open(p, encoding="utf-8", errors="replace"):
            line = line.strip()
            if not line:
                continue
            try:
                o = json.loads(line)
            except Exception:
                continue
            out[o.get("acct")] = o.get("live") or []
    return out


def job_sum_phase():
    rows = R.read_jsonl("MAIN")
    gate = _read_gate()
    live = _read_live()
    meta = {"tag": TAG, "intent": INTENT, "job": JOB,
            "job_id": ("%s-%s" % (GH_RUN_ID, JOB)) if GH_RUN_ID else ("local-" + JOB),
            "runner": RUNNER_NAME, "ts": R.iso(), "sync_t0": SYNC_T0,
            "main_lead_s": MAIN_LEAD_S, "gate_lead_s": GATE_LEAD_S[JOB],
            "gate_slot_iso": R.iso(SYNC_T0 + GATE_LEAD_S[JOB])}
    if not rows:
        out = dict(meta, verdict_core="BLOCKED", reason="no_MAIN_fires",
                   gate=gate, live_regions=live, fired_total=R.FIRED["n"])
        json.dump(out, open(os.path.join(OUT_DIR, "FINAL.json"), "w"), indent=1)
        print("SUM_BLOCKED job=%s no MAIN rows" % JOB)
        return out
    overall = R.infer_metrics(rows)
    per_acct = R.group_metrics(rows, lambda r: r.get("acct") or "?")
    per_region = R.group_metrics(rows, lambda r: r.get("region") or "?")
    lanes = {}
    for r in rows:
        lanes.setdefault(r.get("lane") or "?", []).append(r)
    lane_stats = {}
    for ln, rs in lanes.items():
        m = R.infer_metrics(rs)
        lane_stats[ln] = {"n": m["n"], "ok200": m["ok200"], "n429": m["n429"],
                          "rate429": m["rate429"], "chars": m["chars"],
                          "chars_s": m["chars_s"]}
    r429 = sorted(v["rate429"] for v in lane_stats.values())
    cs = sorted(v["chars_s"] for v in lane_stats.values())
    acct_cs = {a: m["chars_s"] for a, m in per_acct.items() if m["chars_s"] > 0}

    def med(v):
        return v[len(v) // 2] if v else None

    fairness = {"median_acct_chars_s": med(sorted(acct_cs.values())),
                "min_acct_chars_s": min(acct_cs.values()) if acct_cs else None,
                "max_acct_chars_s": max(acct_cs.values()) if acct_cs else None,
                "max_over_min": (round(max(acct_cs.values()) / min(acct_cs.values()), 3)
                                 if acct_cs and min(acct_cs.values()) > 0 else None)}
    final = dict(meta,
                 params={"n_accts_target": PROFILE["n_accts"],
                         "lanes_per_region": PROFILE["lanes_per_region"],
                         "lanes_planned": lanes_planned(),
                         "lanes_with_data": len(lane_stats),
                         "wall_s": WALL_MAIN, "regions": R.REGIONS4,
                         "model": R.MODEL_OPUS, "body_size": R.BODY_SIZE,
                         "body_sha256": R.BODY_SHA256, "desc": PROFILE["desc"]},
                 n_ok=len(gate.get("ok") or []), ok_accts=gate.get("ok") or [],
                 gate=gate, live_regions=live,
                 main={"overall": overall, "per_acct": per_acct, "per_region": per_region},
                 lanes={"count": len(lane_stats),
                        "rate429_median": med(r429),
                        "rate429_max": max(r429) if r429 else None,
                        "chars_s_median": med(cs),
                        "chars_s_min": min(cs) if cs else None,
                        "chars_s_max": max(cs) if cs else None,
                        "per_lane": lane_stats},
                 fairness=fairness, fired_total=R.FIRED["n"])
    json.dump(final, open(os.path.join(OUT_DIR, "FINAL.json"), "w"), indent=1)
    print("SUM_DONE job=%s lanes=%d n=%d chars_s=%s rate429=%.2f p50=%.3f fairness=%s"
          % (JOB, len(lane_stats), overall["n"], overall["chars_s"],
             overall["rate429"], overall["p50_lat"], json.dumps(fairness)))
    return final


def write_final_blocked(reason, gate=None):
    out = {"tag": TAG, "intent": INTENT, "job": JOB,
           "job_id": ("%s-%s" % (GH_RUN_ID, JOB)) if GH_RUN_ID else ("local-" + JOB),
           "runner": RUNNER_NAME, "ts": R.iso(), "sync_t0": SYNC_T0,
           "verdict_core": "BLOCKED", "reason": reason,
           "gate": gate or _read_gate(), "fired_total": R.FIRED["n"]}
    json.dump(out, open(os.path.join(OUT_DIR, "FINAL.json"), "w"), indent=1)
    print("FINAL_BLOCKED job=%s reason=%s" % (JOB, reason))


def selftest():
    R.selftest()  # base: parser D1 regression + metrics checks
    checks = []

    def ck(n, v):
        checks.append((n, bool(v)))

    ck("PROFILES", set(JOB_PROFILES) == {"A", "B", "C", "D"} and JOB in JOB_PROFILES)
    ck("LANES_A", JOB_PROFILES["A"]["n_accts"] * 4 * JOB_PROFILES["A"]["lanes_per_region"] == 64)
    ck("LANES_B", JOB_PROFILES["B"]["n_accts"] * 4 * JOB_PROFILES["B"]["lanes_per_region"] == 64)
    ck("LANES_C", JOB_PROFILES["C"]["n_accts"] * 4 * JOB_PROFILES["C"]["lanes_per_region"] == 128)
    ck("LANES_D", JOB_PROFILES["D"]["n_accts"] * 4 * JOB_PROFILES["D"]["lanes_per_region"] == 32)
    accts4 = ["a1", "a2", "a3", "a4"]
    per_acct = PROFILE["lanes_per_region"] * len(R.REGIONS4)
    exp = len(accts4) * per_acct
    live_all = {a: list(R.REGIONS4) for a in accts4}
    pA = build_main_plan(accts4, live_all)
    ck("PLAN_DIST", len(pA) == exp and len(set((a, r) for a, r, _, _ in pA)) == 16)
    ck("PLAN_LANES_UNIQ", len(set((a, r, i) for a, r, _, i in pA)) == exp)
    live_deg = {a: [R.REGIONS4[0]] for a in accts4}
    pB = build_main_plan(accts4, live_deg)
    ck("PLAN_DEGRADED", len(pB) == exp and all(r == R.REGIONS4[0] for _, r, _, _ in pB))
    ck("PASS05", _pass05({"status": 200, "chars": 10, "events": 2})
       and not _pass05({"status": 200, "chars": 0, "events": 2})
       and not _pass05({"status": 200, "chars": 10, "events": 1})
       and not _pass05({"status": 429, "chars": 10, "events": 2}))
    ck("SECRET_ENV", R.SECRET_ENV == SECRET_ENV == "STAGGER_KEYS")
    ck("GATE_LEAD", GATE_LEAD_S == {"A": 0, "B": 90, "C": 180, "D": 270}
       and all(GATE_LEAD_S[k] >= 90 for k in ("B", "C", "D")))
    ck("LEAD", 300 <= MAIN_LEAD_S <= 900 and WALL_MAIN == 180)
    passed = sum(1 for _, v in checks if v)
    for n, v in checks:
        if not v:
            print("STAGGER_SELFTEST_FAIL " + n)
    print("STAGGER_SELFTEST_OK %d/%d job=%s lanes_planned=%d"
          % (passed, len(checks), JOB, lanes_planned()))
    if passed != len(checks):
        raise SystemExit(1)


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    os.makedirs(OUT_DIR, exist_ok=True)
    print("STAGGER runner cmd=%s job=%s out=%s now=%s" % (cmd, JOB, OUT_DIR, R.iso()))
    if cmd == "selftest":
        selftest()
    elif cmd == "preflight":
        R.preflight()
        print("STAGGER_PREFLIGHT_OK job=%s profile=%s lanes_planned=%d"
              % (JOB, json.dumps(PROFILE), lanes_planned()))
    elif cmd == "wait":
        R.wait_phase()
    elif cmd == "fire":
        fire_phase()
    elif cmd == "sum":
        job_sum_phase()
    elif cmd == "status":
        print("job=%s sync_t0=%s main_lead=%s out=%s" % (JOB, SYNC_T0, MAIN_LEAD_S, OUT_DIR))
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
