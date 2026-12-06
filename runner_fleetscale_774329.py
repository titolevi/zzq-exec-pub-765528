#!/usr/bin/env python3
"""FLEETSCALE runner (intent 774329) -- execution point: GitHub Actions runner ONLY.
Question: is the 429 wall "self-induced concurrency / shared-side capacity" or "per-account
persistent decay"? And what is the repeatable fleet scale N* / daily-capacity premise?
Design: Q3 (silent re-baseline of the MAXTHRU cohort after >=45min quiet), S9 (Q3+6 FLEETPROD),
S21 (Q3+18 FLEETPROD). Fixed bucket 1.0xR0=2.97 attempts/s/acct, 8 non-AP regions x 6 lanes/region,
16K EN body sha12 8119a90a, 60s ramp + 300s obs + 45s cool per arm. Every fire logged per row.
Platform side: zero AWS direct, zero relay; all invoke here.
"""
import json, os, sys, time, random, threading, statistics
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_fleetscale_base_774329 as R

OUT = os.environ.get("FLEETSCALE_OUT") or os.path.join(HERE, "out_fleetscale_774329")
os.makedirs(OUT, exist_ok=True)
R.OUT_DIR = OUT
R.SECRET_ENV = "FLEETSCALE_KEYS"
R.CAP = int(os.environ.get("FLEETSCALE_CAP", "400000") or 400000)

MODEL = "anthropic.claude-opus-5-5"
REGIONS8 = R.REGIONS8
R0 = float(os.environ.get("FLEETSCALE_R0", "2.97") or 2.97)
RAMP_S = float(os.environ.get("FLEETSCALE_RAMP", "60") or 60)
OBS_S = float(os.environ.get("FLEETSCALE_OBS", "300") or 300)
COOL_S = float(os.environ.get("FLEETSCALE_COOL", "45") or 45)
LANES = int(os.environ.get("FLEETSCALE_LANES", "6") or 6)
TIME_BUDGET = float(os.environ.get("FLEETSCALE_TIME_BUDGET", "2400") or 2400)
GATE_BODY = "B16"

_t_start_main = time.time()


def log(msg):
    print("[fleetscale %s] %s" % (time.strftime("%H:%M:%SZ", time.gmtime()), msg), flush=True)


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


def fire_b(acct, nonce, arm, lane=0, region="us-east-1", phase=""):
    """One OP fire against the explicit region (no D-RGN hardcode)."""
    row = R.fire_one(acct, region, MODEL, nonce)
    row["arm"] = arm
    row["lane"] = lane
    row["phase"] = phase
    row["body_label"] = GATE_BODY
    row["body_chars"] = len(R.BODY)
    return row


def gate_ok(row):
    return row.get("status") == 200 and row.get("chars", 0) > 0 and row.get("via") == "textPrompt"


def s0_check(acct):
    row = R.s0(acct)
    R.emit("gate.jsonl", row)
    return row


def s05_gate(creds):
    passed = {}
    rows = []
    for i, c in enumerate(creds):
        target = time.time() + 2.2 * i + random.uniform(0.0, 0.6)
        while time.time() < target:
            time.sleep(0.05)
        acct = c["acct"]
        for att in range(1, 4):
            row = fire_b(acct, "GATE-%s-%d" % (acct[-4:], att), arm="S0.5", lane=0,
                         region="us-east-1", phase="gate")
            row["stage"] = "S0.5"
            row["attempt"] = att
            row["via"] = "textPrompt" if (row["chars"] > 0 and not (row.get("err") or "").startswith(
                ("ERR_EVENT", "PARSE_ERR", "err_event"))) else "none"
            R.emit("gate.jsonl", row)
            rows.append(row)
            log("S0.5 %s att=%d status=%s chars=%d events=%d via=%s err=%s" %
                (acct, att, row["status"], row["chars"], row["events"], row["via"], row["err"][:120]))
            if gate_ok(row):
                passed[acct] = row
                break
            if row["status"] == 429:
                time.sleep(3.0 + 2.0 * att + random.random())
                continue
            # non-429 failure: brief retry window then next attempt
            time.sleep(1.5)
    return passed, rows


def lane_worker(acct, region, lane, bucket, arm, t_end, t_arm_start):
    while not R.STOP.is_set() and time.time() < t_end:
        if not bucket.acquire(t_end):
            break
        phase = "ramp" if (time.time() - t_arm_start) < RAMP_S else "obs"
        nonce = "%s-%s-%s-%d-%d" % (arm, acct[-4:], region[:2], lane, int(time.time() * 1000) % 1000000)
        row = fire_b(acct, nonce, arm, lane=lane, region=region, phase=phase)
        R.emit("fires_%s.jsonl" % arm, row)


def run_arm(arm, accts, mult=1.0, lanes=LANES, ramp_s=None, obs_s=None, cool_s=None):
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
            for lane in range(lanes):
                th = threading.Thread(target=lane_worker, daemon=True,
                                      args=(a, reg, lane, buckets[(a, reg)], arm, t_end, t_arm))
                th.start()
                threads.append(th)
    log("ARM %s START n=%d mult=%.2f lanes=%d rate_cell=%.5f nominal_per_acct=%.3f t_end=%s" %
        (arm, len(accts), mult, lanes, rate_cell, R0 * mult, R.iso(t_end)))
    while time.time() < t_end + cool_s and not R.STOP.is_set():
        time.sleep(2.0)
    for th in threads:
        th.join(timeout=25)
    log("ARM %s DONE fired_total=%d" % (arm, R.FIRED["n"]))
    return summarize_arm(arm, accts, rate_cell, t_on, t_end)


def summarize_arm(arm, accts, rate_cell, t_on, t_end):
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
    # per acct x region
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
    out = {
        "arm": arm, "n": len(accts), "accts": list(accts),
        "mult": round(rate_cell * len(REGIONS8) / R0, 3), "lanes": LANES,
        "nominal_attempts_per_s_per_acct": round(R0 * (rate_cell * len(REGIONS8) / R0), 3),
        "rate_cell": round(rate_cell, 6),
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
        "rate_ok_band": bool(0.8 * R0 <= med_att_ps <= 1.2 * R0) if per else False,
    }
    return out


def main():
    log("MAIN START now=%s t0=%s budget=%.0f" % (R.iso(), R.iso(R.SYNC_T0), TIME_BUDGET))
    t0 = int(os.environ.get("FLEETSCALE_SYNC_T0", "0") or 0)
    while True:
        left = t0 - time.time()
        if left <= 0:
            break
        log("WAIT left=%.0f" % left)
        time.sleep(min(left, 540))
    log("T0_REACHED now=%s" % R.iso())
    if not R.selftest_base():
        print("SELFTEST_FAIL")
        raise SystemExit(1)
    R.load_creds()
    R.precreate_clients()
    all_accts = [c["acct"] for c in json.loads(os.environ[R.SECRET_ENV])["creds"]]

    # ---- S0: STS account identity, all 21 ----
    s0_rows = []
    s0_ok = []
    for a in all_accts:
        r = s0_check(a)
        s0_rows.append(r)
        if r.get("ok"):
            s0_ok.append(a)
        log("S0 %s status=%s ok=%s account=%s err=%s" %
            (a, r.get("status"), r.get("ok"), r.get("account"), (r.get("err") or "")[:100]))
    log("S0 done passed=%d/%d" % (len(s0_ok), len(all_accts)))

    # ---- S0.5: OP-200 16K gate on S0-passed accounts ----
    gate_creds = [c for c in json.loads(os.environ[R.SECRET_ENV])["creds"] if c["acct"] in s0_ok]
    passed, gate_rows = s05_gate(gate_creds)
    active = [a for a in all_accts if a in passed]
    log("S0.5 done passed=%d/%d" % (len(active), len(all_accts)))

    q = [a for a in active if R.GRP[a] == "Q"]
    fp = [a for a in active if R.GRP[a] == "FP"]
    arms_spec = [
        ("Q3", q),
        ("S9", q + fp[:6]),
        ("S21", q + fp),
    ]
    arms_out = []
    for idx, (arm, accts) in enumerate(arms_spec):
        if not accts:
            arms_out.append({"arm": arm, "n": 0, "error": "no_active_accounts"})
            continue
        if time.time() - _t_start_main > TIME_BUDGET - 500:
            arms_out.append({"arm": arm, "n": len(accts), "error": "TIME_BUDGET_SKIP"})
            log("ARM %s SKIPPED (time budget)" % arm)
            continue
        out = run_arm(arm, accts, mult=1.0, lanes=LANES)
        arms_out.append(out)
        log("ARM %s SUMMARY n=%d ok/s/acct=%.3f chars/s/acct=%.1f p429=%.4f att/s/acct=%.3f span=%.0f" %
            (arm, out.get("n", 0), out.get("ok_per_s_per_acct", 0), out.get("chars_per_s_per_acct", 0),
             out.get("p429", 0), out.get("attempts_per_s_per_acct", 0), out.get("span_s", 0)))

    final = {
        "tag": "FLEETSCALE", "intent": 774329, "ts": R.iso(), "t0_epoch": R.SYNC_T0, "t0_iso": R.iso(R.SYNC_T0),
        "model": MODEL, "regions": REGIONS8, "body_sha": sha12(R.BODY), "body_chars": len(R.BODY),
        "r0": R0, "ramp_s": RAMP_S, "obs_s": OBS_S, "cool_s": COOL_S, "lanes": LANES,
        "s0": s0_rows, "s05": gate_rows, "s0_passed": len(s0_ok), "s05_passed": len(active),
        "active_accts": active, "q": q, "fp": fp,
        "arms": arms_out, "fired_total": R.FIRED["n"],
    }
    with open(os.path.join(OUT, "FINAL_fleetscale_774329.json"), "w") as f:
        json.dump(final, f, indent=1)
    print("FINAL_WRITTEN fired_total=%d arms=%s" % (R.FIRED["n"], [(a.get("arm"), a.get("n")) for a in arms_out]))


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "fire":
        main()
    else:
        # preflight/selftest/wait delegate to base
        R.main()
