#!/usr/bin/env python3
"""PRODRECIPE leaf runner (intent 774588): N-axis ceiling (S21) + rate ladder (R2/R3/R4 @N=9)
+ optional fable-5-2 mix probe. Device fixes vs FLEETSCALE (fact#774501):
  (a) S0.5 gate PARALLEL over all S0-passed accounts, each up to 4 attempts spaced 10s;
      a single account failing only drops that account (no abort); control group = Q3 all pass.
  (b) arm order S21 first, then rate ladder; pre-registered SKIP only allowed for the last
      (FAB, optional) arm and recorded UNTESTED (never BLOCKED).
TIME_BUDGET=2400s internal design budget (wf fire step 150min).
"""
import json
import os
import sys
import time
import threading
import random
import statistics
from concurrent.futures import ThreadPoolExecutor, as_completed
import runner_prorecipe_base_774588 as R

TAG = R.TAG
INTENT = R.INTENT
OUT = R.OUT_DIR
MODEL_OPUS = R.MODEL_OPUS
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS8 = R.REGIONS8
R0 = float(os.environ.get("PRODRECIPE_R0") or 2.97)
LANES = int(os.environ.get("PRODRECIPE_LANES") or 6)
RAMP_S = float(os.environ.get("PRODRECIPE_RAMP") or 60)
OBS_S = float(os.environ.get("PRODRECIPE_OBS") or 300)
COOL_S = float(os.environ.get("PRODRECIPE_COOL") or 45)
RAMP_L = float(os.environ.get("PRODRECIPE_LADDER_RAMP") or 60)
OBS_L = float(os.environ.get("PRODRECIPE_LADDER_OBS") or 240)
COOL_L = float(os.environ.get("PRODRECIPE_LADDER_COOL") or 30)
TIME_BUDGET = float(os.environ.get("PRODRECIPE_TIME_BUDGET") or 2400)
GATE_ATTEMPTS = int(os.environ.get("PRODRECIPE_GATE_ATTEMPTS") or 4)
GATE_SPACING = float(os.environ.get("PRODRECIPE_GATE_SPACING") or 10)
GATE_BODY = "B16"


def log(msg):
    print("[%s] %s" % (R.iso(), msg), flush=True)


def sha12(s):
    return R.s12(s)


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
            time.sleep(min(max(wait, 0.005), 0.25))


def fire_b(acct, nonce, arm, lane=0, region="us-east-1", phase="", model=None):
    """One OP fire against the explicit region (no D-RGN hardcode)."""
    row = R.fire_one(acct, region, model or MODEL_OPUS, nonce)
    row["arm"] = arm
    row["lane"] = lane
    row["phase"] = phase
    row["body_label"] = GATE_BODY
    row["body_chars"] = len(R.BODY)
    return row


def gate_ok(row):
    err = row.get("err") or ""
    return (row.get("status") == 200 and (row.get("chars") or 0) > 0
            and row.get("via") == "textPrompt" and "Throttling" not in err)


def s0_check(acct):
    row = R.s0(acct)
    R.emit("gate.jsonl", row)
    return row


def s0_parallel(accts):
    out = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(s0_check, a): a for a in accts}
        for f in as_completed(futs):
            a = futs[f]
            try:
                out[a] = f.result()
            except Exception as e:
                out[a] = {"ts": R.iso(), "stage": "S0", "acct": a, "status": 0,
                          "err": "EXC:" + str(e)[:300], "ok": False}
    return out


def s05_one(c):
    acct = c["acct"]
    rows = []
    for att in range(1, GATE_ATTEMPTS + 1):
        try:
            row = fire_b(acct, "GATE-%s-%d" % (acct[-4:], att), arm="S0.5", lane=0,
                         region="us-east-1", phase="gate")
        except Exception as e:
            row = {"ts": R.iso(), "acct": acct, "region": "us-east-1", "status": 0,
                   "chars": 0, "events": 0, "err": "EXC:" + str(e)[:300],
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
    """Parallel S0.5 gate: all accounts fire concurrently; per-acct retry up to 4x10s."""
    passed = {}
    allrows = []
    if not creds:
        return passed, allrows
    with ThreadPoolExecutor(max_workers=min(24, len(creds))) as ex:
        futs = [ex.submit(s05_one, c) for c in creds]
        for f in as_completed(futs):
            acct, row, rows = f.result()
            allrows.extend(rows)
            if row is not None:
                passed[acct] = row
    return passed, allrows


def lane_worker(acct, region, lane, bucket, arm, t_end, t_arm_start, ramp_s, model):
    while not R.STOP.is_set() and time.time() < t_end:
        if not bucket.acquire(t_end):
            break
        phase = "ramp" if (time.time() - t_arm_start) < ramp_s else "obs"
        nonce = "%s-%s-%s-%d-%d" % (arm, acct[-4:], region[:2], lane,
                                    int(time.time() * 1000) % 1000000)
        try:
            row = fire_b(acct, nonce, arm, lane=lane, region=region, phase=phase, model=model)
        except Exception as e:
            row = {"ts": R.iso(), "acct": acct, "region": region, "status": 0,
                   "chars": 0, "events": 0, "err": "EXC:" + str(e)[:300],
                   "lat": 0.0, "t_epoch": time.time(), "arm": arm, "lane": lane,
                   "phase": phase, "model": model}
        R.emit("fires_%s.jsonl" % arm, row)


def summarize_arm(arm, accts, mult, model, t_on, t_end):
    rows = R.read_jsonl(arm)
    obs = [r for r in rows if r.get("phase") == "obs" and (r.get("t_epoch") or 0) <= t_end]
    span = 0.0
    if obs:
        ts = [r["t_epoch"] for r in obs]
        span = max(ts) - min(ts)
    per = {}
    for a in accts:
        rr = [r for r in obs if r.get("acct") == a]
        att = len(rr)
        ok = sum(1 for r in rr if r.get("status") == 200 and (r.get("chars") or 0) > 0)
        err200 = sum(1 for r in rr if r.get("status") == 200 and (r.get("chars") or 0) == 0)
        th429 = sum(1 for r in rr if r.get("status") == 429)
        ise = sum(1 for r in rr if (r.get("status") or 0) >= 500)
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
        for reg in REGIONS8:
            rr = [r for r in obs if r.get("acct") == a and r.get("region") == reg]
            att = len(rr)
            if not att:
                continue
            ok = sum(1 for r in rr if r.get("status") == 200 and (r.get("chars") or 0) > 0)
            th429 = sum(1 for r in rr if r.get("status") == 429)
            ise = sum(1 for r in rr if (r.get("status") or 0) >= 500)
            chars = sum((r.get("chars") or 0) for r in rr if r.get("status") == 200)
            per_ar["%s|%s" % (a, reg)] = {
                "attempts": att, "ok": ok, "n429": th429, "ise": ise,
                "chars": chars, "chars_per_s": round(chars / span, 1) if span > 0 else 0,
                "p429": round(th429 / att, 4) if att else 0}
    att_all = sum(v["attempts"] for v in per.values())
    ok_all = sum(v["ok200"] for v in per.values())
    th_all = sum(v["n429"] for v in per.values())
    ise_all = sum(v["ise5xx"] for v in per.values())
    chars_all = sum(v["chars"] for v in per.values())
    med_att_ps = statistics.median([v["attempts_per_s"] for v in per.values()]) if per else 0
    med_ok_ps = statistics.median([v["ok_per_s"] for v in per.values()]) if per else 0
    nominal = R0 * mult
    out = {
        "arm": arm, "n": len(accts), "accts": list(accts), "model": model or MODEL_OPUS,
        "mult": mult, "lanes": LANES, "rate_cell": round(nominal / len(REGIONS8), 6),
        "nominal_attempts_per_s_per_acct": round(nominal, 3),
        "span_s": round(span, 1),
        "fired_rows": len(rows), "obs_rows": len(obs),
        "attempts": att_all, "ok200": ok_all, "n429": th_all, "ise5xx": ise_all, "chars": chars_all,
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
    return out


def run_arm(arm, accts, mult=1.0, model=None, ramp_s=None, obs_s=None, cool_s=None):
    ramp_s = RAMP_S if ramp_s is None else ramp_s
    obs_s = OBS_S if obs_s is None else obs_s
    cool_s = COOL_S if cool_s is None else cool_s
    if not accts:
        return {"arm": arm, "n": 0, "error": "no_accounts"}
    rate_cell = (R0 * mult) / len(REGIONS8)
    t_arm = time.time()
    t_on = t_arm + ramp_s
    t_end = t_on + obs_s
    buckets = {}
    for a in accts:
        for reg in REGIONS8:
            buckets[(a, reg)] = Bucket(rate_cell)
    threads = []
    for a in accts:
        for reg in REGIONS8:
            for lane in range(LANES):
                th = threading.Thread(target=lane_worker, daemon=True,
                                      args=(a, reg, lane, buckets[(a, reg)], arm, t_end,
                                            t_arm, ramp_s, model))
                th.start()
                threads.append(th)
    log("ARM %s START n=%d mult=%.2f model=%s lanes=%d rate_cell=%.5f nominal_per_acct=%.3f t_end=%s" %
        (arm, len(accts), mult, model or MODEL_OPUS, LANES, rate_cell, R0 * mult, R.iso(t_end)))
    while time.time() < t_end + cool_s and not R.STOP.is_set():
        time.sleep(2.0)
    for th in threads:
        th.join(timeout=25)
    log("ARM %s DONE fired_total=%d" % (arm, R.FIRED["n"]))
    return summarize_arm(arm, accts, mult, model, t_on, t_end)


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
    log("FIRE START tag=%s intent=%d body_sha=%s r0=%.2f" %
        (TAG, INTENT, R.BODY_SHA256[:12], R0))
    accts = [a for a, _, _ in R.ROSTER]
    s0rows = s0_parallel(accts)
    s0_ok = [a for a in accts if s0rows.get(a, {}).get("ok")]
    log("S0 ok=%d/%d" % (len(s0_ok), len(accts)))
    passed, gate_rows = s05_gate([{"acct": a} for a in s0_ok])
    log("S0.5 pass=%d/%d rows=%d" % (len(passed), len(s0_ok), len(gate_rows)))
    active = [a for a in accts if a in passed]
    q_all = [a for a, _, _ in R.ROSTER[:3]]
    q_ok = [a for a in q_all if a in passed]
    fp_ok = [a for a in active if a not in q_all]
    device_notes = []
    if len(q_ok) < 3:
        device_notes.append("CONTROL_GROUP_FAIL:%d/3" % len(q_ok))
    if len(active) < 3:
        device_notes.append("ACTIVE_LT3:%d" % len(active))
    n9 = q_ok + fp_ok[:6]
    arms = []
    skip_notes = []

    def left_budget():
        return TIME_BUDGET - (time.time() - t_fire_start)

    plan = [("S21", active, 1.0, MODEL_OPUS, RAMP_S, OBS_S, COOL_S),
            ("R2", n9, 2.0, MODEL_OPUS, RAMP_L, OBS_L, COOL_L),
            ("R3", n9, 3.0, MODEL_OPUS, RAMP_L, OBS_L, COOL_L),
            ("R4", n9, 4.0, MODEL_OPUS, RAMP_L, OBS_L, COOL_L)]
    if len(active) >= 1:
        for arm, cohort, mult, model, rp, ob, cl in plan:
            if len(cohort) < 1:
                arms.append({"arm": arm, "error": "no_cohort"})
                device_notes.append("NO_COHORT:" + arm)
                continue
            need = rp + ob + cl + 15
            if left_budget() < need:
                device_notes.append("TIME_BUDGET_SKIP:" + arm)
                arms.append({"arm": arm, "error": "TIME_BUDGET_SKIP_REQUIRED",
                             "n": len(cohort)})
                break
            arms.append(run_arm(arm, cohort, mult=mult, model=model,
                                ramp_s=rp, obs_s=ob, cool_s=cl))
    # optional FAB (fable-5-2 @ best rate tier, 3 Q accounts) -- reference only
    best_mult = None
    for a in arms:
        if isinstance(a, dict) and a.get("arm", "").startswith("R") \
                and (a.get("p429") if a.get("p429") is not None else 1) <= 0.02 \
                and a.get("rate_ok_band"):
            best_mult = max(best_mult or 0.0, a.get("mult") or 0.0)
    if best_mult is None:
        r2 = next((a for a in arms if isinstance(a, dict) and a.get("arm") == "R2"), None)
        best_mult = (r2.get("mult") if r2 else 1.0) or 1.0
    fab_need = RAMP_L + OBS_L + COOL_L + 20
    if q_ok and left_budget() >= fab_need:
        arms.append(run_arm("FAB", q_ok[:3], mult=best_mult, model=MODEL_FABLE,
                            ramp_s=RAMP_L, obs_s=OBS_L, cool_s=COOL_L))
        fab_status = "RUN"
    else:
        fab_status = "UNTESTED"
        skip_notes.append("FAB_UNTESTED:left=%.0f_need=%.0f" % (left_budget(), fab_need))
    final = {
        "tag": TAG, "intent": INTENT, "ts": R.iso(),
        "t0": R.iso(R.SYNC_T0) if R.SYNC_T0 else None,
        "model_opus": MODEL_OPUS, "model_fable": MODEL_FABLE,
        "body_sha256": R.BODY_SHA256, "body_chars": len(R.BODY),
        "r0": R0, "lanes": LANES, "regions": REGIONS8,
        "time_budget": TIME_BUDGET, "elapsed_s": round(time.time() - t_fire_start, 1),
        "roster": [[a, ak12, sk12] for a, ak12, sk12 in R.ROSTER],
        "roster_sha12": R.s12(json.dumps([[a, ak12, sk12] for a, ak12, sk12 in R.ROSTER])),
        "s0": [dict(s0rows.get(a) or {}, acct=a) for a in accts],
        "s0_ok": s0_ok, "s05_pass": sorted(passed.keys()), "s05_rows": len(gate_rows),
        "active": active, "q_ok": q_ok, "fp_ok": fp_ok, "n9": n9,
        "arms": arms, "fab_status": fab_status, "best_mult_for_fab": best_mult,
        "device_notes": device_notes, "skip_notes": skip_notes,
        "fired_total": R.FIRED["n"], "cap": R.CAP,
    }
    path = os.path.join(OUT, "FINAL_prorecipe_774588.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False)
    log("FINAL WRITTEN %s device_notes=%s" % (path, device_notes))


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(OUT, exist_ok=True)
    if cmd == "wait":
        R.wait_phase()
    elif cmd == "preflight":
        R.preflight()
    elif cmd == "selftest":
        ok = R.selftest_base()
        print("RUNNER_SELFTEST_OK" if ok else "RUNNER_SELFTEST_FAIL")
        if not ok:
            raise SystemExit(1)
    elif cmd == "fire":
        fire_main()
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
