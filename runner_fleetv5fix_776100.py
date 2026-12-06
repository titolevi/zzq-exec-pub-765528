#!/usr/bin/env python3
"""FLEETV5 runner (intent 775878): high-tier multi-runner linearity + same-account amplification.

Roles / phases (all jobs share one absolute T0; arms start at fixed offsets):
  P1  J1       : 1 runner x 3 Q3 accounts x 8 regions x 0.7425 att/s/cell (baseline)
  P1B J2/J3/J4 : 3 runners x 1 Q3 account each, same params
  P2  J6A/J6B  : 2 runners both firing account 862351449519, 8 regions x 0.7425/cell
  P3  J5       : 1 runner x 3 Q3 accounts x 8 regions x 1.0 att/s/cell (budget permitting)
Gates: S0 STS Account exact match; S0.5 OP-200 16K (chars>0, via=textPrompt, no throttling).
"""
import json
import math
import os
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import runner_fleetv5fix_base_776100 as R

TAG = R.TAG
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_fleetv5fix_776100.json"

MODEL_OPUS = "anthropic.claude-opus-5-5"
R0 = 2.97
LANES = 6
RAMP_S = int(os.environ.get("FLEETV5_RAMP", "60"))
OBS_S = int(os.environ.get("FLEETV5_OBS", "240"))
COOL_S = int(os.environ.get("FLEETV5_COOL", "30"))
GATE_ATTEMPTS = 4
GATE_SPACING = 10
PARSE_WORKERS = 384

ROLE = os.environ.get("FLEETV5_ROLE", "").strip()
PHASE = os.environ.get("FLEETV5_PHASE", "").strip()
CELL = float(os.environ.get("FLEETV5_CELL", "0.7425") or "0.7425")
MY_ACCTS = [x.strip() for x in os.environ.get("FLEETV5_ACCTS", "").split(",") if x.strip()]
ARM_T0 = int(os.environ.get("FLEETV5_ARM_T0", "0") or 0)
OFFS = {"P1": int(os.environ.get("FLEETV5_OFF_P1", "0") or 0),
        "P1B": int(os.environ.get("FLEETV5_OFF_P1B", "420") or 420)}

Q1 = "862351449519"
Q2 = "654654426398"
Q3 = "980413424150"
ROLE_SPEC = {
    # FLEETV5-2-FIX: P1 arm-set only (4 jobs). All jobs share phase P1 => same ARM_T0
    # (simultaneous: J1 = 1 runner x 3 accounts vs J2/J3/J4 = 1 runner x 1 account each).
    "P1_J1": ("P1", [Q1, Q2, Q3], "J1"),
    "P1_J2": ("P1B", [Q1], "J2"),
    "P1_J3": ("P1B", [Q2], "J3"),
    "P1_J4": ("P1B", [Q3], "J4"),
}
_T0 = [0.0]

def log(msg):
    print("%s %s" % (R.iso(), msg), flush=True)

class Bucket:
    def __init__(self, rate):
        self.interval = 1.0 / max(1e-6, rate)
        self.next = time.time()
        self.lock = threading.Lock()

    def acquire(self, end):
        with self.lock:
            t = max(self.next, time.time())
            if t >= end:
                return False
            self.next = t + self.interval
        d = t - time.time()
        if d > 0:
            time.sleep(d)
        return True

PENDING = []
PLOCK = threading.Lock()
PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)
INFLIGHT = [0]

def _finalize_row(row, fut):
    """Done-callback of the parser pool: write parsed chars/events back into the fire row
    and emit it (lane_worker never sees the row when the async hook is installed)."""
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
        R.emit("fires_%s.jsonl" % R.safe_name(row.get("arm") or "unknown"), row)
    finally:
        with PLOCK:
            INFLIGHT[0] -= 1

def _submit_hook(row, resp):
    """FLEETV5-2-FIX: base fire_head calls fn(row, resp) with TWO positional args
    (runner_fleetv5fix_base_776100.fire_head: fn(row, resp)). The #775980 bug declared
    _submit_hook(resp) only -> TypeError on every HTTP 200 and all chars were lost.
    Fixed: accept (row, resp), parse async, fill chars into row, emit from the callback."""
    try:
        fut = PARSE_POOL.submit(R.parse_op_stream, resp)
        with PLOCK:
            PENDING.append(fut)
            INFLIGHT[0] += 1
        fut.add_done_callback(lambda f: _finalize_row(row, f))
    except Exception as e:
        row["status"] = "EXC"
        row["err"] = "PARSE_SUBMIT_FAIL:" + str(e)[:160]
        try:
            R.emit("fires_%s.jsonl" % R.safe_name(row.get("arm") or "unknown"), row)
        except Exception:
            pass

def drain_parses(t_end):
    """Wait until every submitted parse has completed AND its emit callback has returned."""
    t_stop = time.time() + 120
    while time.time() < t_stop:
        with PLOCK:
            pend = [f for f in PENDING if not f.done()]
            inflight = INFLIGHT[0]
        if not pend and inflight <= 0:
            return True
        time.sleep(0.25)
    return False

# ---------------- lane worker ----------------
def lane_worker(acct, region, lane, bucket, arm, model, t_end, t_arm, ramp_s):
    stop = R.STOP
    while not stop.is_set() and time.time() < t_end:
        if not bucket.acquire(t_end):
            break
        if time.time() >= t_end:
            break
        phase = "ramp" if (time.time() - t_arm) < ramp_s else "obs"
        nonce = "%s-%s-%s-%d-%d" % (arm, acct[-4:], region[:2], lane,
                                    int(time.time() * 1000) % 1000000)
        try:
            row = R.fire_head(acct, region, model, nonce,
                              extra={"lane": lane, "phase": phase, "model": model, "arm": arm})
        except Exception as e:
            row = {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct,
                   "region": region, "status": 0, "chars": 0, "events": 0,
                   "err": "EXC:" + str(e)[:300], "lat": 0.0, "via": "none",
                   "lane": lane, "phase": phase, "model": model, "arm": arm}
        if row is not None:
            row.setdefault("arm", arm)
            R.emit("fires_%s.jsonl" % R.safe_name(arm), row)

def _p429(n429, att):
    return (100.0 * n429 / att) if att else None

def summarize_arm(arm, accts, mult, regions, model, t_arm, t_on, t_end, drain, obs_s):
    rows = R.read_jsonl(R.safe_name(arm))
    obs = [r for r in rows if r.get("phase") == "obs" and (r.get("t_epoch") or 0) <= t_end + 0.5]
    span = float(obs_s)
    nominal = R0 * mult
    per_acct = {}
    per_acct_region = {}
    for a in accts:
        rr = [r for r in obs if r.get("acct") == a]
        att = len(rr)
        ok = sum(1 for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
        err200 = sum(1 for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) <= 0)
        n429 = sum(1 for r in rr if r.get("status") == 429)
        ise = sum(1 for r in rr if r.get("status") == "ISE")
        other = att - ok - err200 - n429 - ise
        chars = sum(int(r.get("chars") or 0) for r in rr)
        per_acct[a] = {"attempts": att, "ok": ok, "err200": err200, "n429": n429,
                       "ise": ise, "other": other, "chars": chars,
                       "att_per_s": att / span, "ok_per_s": ok / span,
                       "chars_per_s": chars / span if span else 0,
                       "p429": _p429(n429, att)}
        for reg in regions:
            r2 = [r for r in rr if r.get("region") == reg]
            a2 = len(r2)
            o2 = sum(1 for r in r2 if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
            n2 = sum(1 for r in r2 if r.get("status") == 429)
            c2 = sum(int(r.get("chars") or 0) for r in r2)
            per_acct_region["%s|%s" % (a, reg)] = {"attempts": a2, "ok": o2, "n429": n2,
                                                   "chars": c2, "att_per_s": a2 / span,
                                                   "p429": _p429(n2, a2)}
    region_attr = {}
    for reg in regions:
        rr = [r for r in obs if r.get("region") == reg]
        att = len(rr)
        n429 = sum(1 for r in rr if r.get("status") == 429)
        ok = sum(1 for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
        chars = sum(int(r.get("chars") or 0) for r in rr)
        region_attr[reg] = {"attempts": att, "ok": ok, "n429": n429, "chars": chars,
                            "att_per_s": att / span, "p429": _p429(n429, att),
                            "chars_per_s": chars / span if span else 0}
    tot_att = len(obs)
    tot_ok = sum(1 for r in obs if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
    tot_429 = sum(1 for r in obs if r.get("status") == 429)
    tot_chars = sum(int(r.get("chars") or 0) for r in obs)
    shares = {}
    if tot_429:
        for reg in regions:
            shares[reg] = region_attr[reg]["n429"] / float(tot_429)
    concentration = max(shares.values()) if shares else 0.0
    pvals = [region_attr[r]["p429"] for r in regions if region_attr[r]["p429"] is not None]
    uniform_cv = (statistics.pstdev(pvals) / statistics.mean(pvals)) if len(pvals) > 1 and statistics.mean(pvals) > 0 else None
    regions_with_429 = [r for r in regions if region_attr[r]["n429"] > 0]
    series = []
    b = math.floor(t_on)
    while b < t_end:
        lo, hi = float(b), float(b + 30)
        rr = [r for r in obs if lo <= (r.get("t_epoch") or 0) < hi]
        att = len(rr)
        n429 = sum(1 for r in rr if r.get("status") == 429)
        chars = sum(int(r.get("chars") or 0) for r in rr)
        series.append({"t": int(b), "att": att, "n429": n429,
                       "p429": _p429(n429, att), "chars": chars})
        b += 30
    rate_ok = bool(span and abs((tot_att / span) / max(1, len(accts)) / nominal - 1.0) <= 0.20)
    err_mix = {}
    for r in obs:
        if r.get("status") != 200:
            key = "%s:%s" % (r.get("status"), (r.get("err") or "")[:60])
            err_mix[key] = err_mix.get(key, 0) + 1
    return {"arm": arm, "n": len(accts), "mult": mult, "regions": list(regions),
            "model": model, "rate_cell": (R0 * mult) / max(1, len(regions)),
            "nominal_att_per_s_per_acct": nominal,
            "t_arm": t_arm, "t_on": t_on, "t_end": t_end, "obs_s": obs_s,
            "ramp_s": round(t_on - t_arm, 1), "cool_s": COOL_S, "drain_ok": drain,
            "attempts": tot_att, "ok": tot_ok, "n429": tot_429, "chars": tot_chars,
            "att_per_s": tot_att / span if span else 0,
            "ok_per_s": tot_ok / span if span else 0,
            "chars_per_s": tot_chars / span if span else 0,
            "p429": _p429(tot_429, tot_att),
            "rate_ok_band": rate_ok,
            "per_acct": per_acct, "per_acct_region": per_acct_region,
            "region_attr": region_attr,
            "concentration_max_region_share": concentration,
            "region_p429_cv": uniform_cv,
            "regions_with_429": regions_with_429,
            "series_30s": series,
            "err_mix": dict(sorted(err_mix.items(), key=lambda kv: -kv[1])[:10])}

def run_arm(arm, accts, mult=1.0, regions=None, model=None, ramp_s=None, obs_s=None, cool_s=None):
    regions = list(regions or R.REGIONS8)
    model = model or MODEL_OPUS
    ramp_s = RAMP_S if ramp_s is None else int(ramp_s)
    obs_s = OBS_S if obs_s is None else int(obs_s)
    cool_s = COOL_S if cool_s is None else int(cool_s)
    rate = R0 * mult
    rate_cell = rate / max(1, len(regions))
    t_arm = time.time()
    t_on = t_arm + ramp_s
    t_end = t_on + obs_s
    log("ARM %s start mult=%.4f regions=%d model=%s rate_cell=%.4f att/s t_on=+%ds obs=%ds" % (
        arm, mult, len(regions), model, rate_cell, ramp_s, obs_s))
    R.PARSE_SUBMIT["fn"] = _submit_hook
    buckets = {(a, reg): Bucket(rate_cell) for a in accts for reg in regions}
    threads = []
    for a in accts:
        for reg in regions:
            for lane in range(LANES):
                th = threading.Thread(target=lane_worker, args=(
                    a, reg, lane, buckets[(a, reg)], arm, model, t_end, t_arm, ramp_s))
                th.daemon = True
                threads.append(th)
    for th in threads:
        th.start()
    while time.time() < t_end:
        time.sleep(min(5.0, max(0.2, t_end - time.time())))
    R.STOP.set()
    for th in threads:
        th.join(timeout=20)
    drain = drain_parses(t_end)
    time.sleep(cool_s)
    R.STOP.clear()
    out = summarize_arm(arm, accts, mult, regions, model, t_arm, t_on, t_end, drain, obs_s)
    R.emit("arm_%s.json" % R.safe_name(arm), out)
    log("ARM %s done: att=%d ok=%d 429=%d chars=%d chars/s=%.1f p429=%s drain=%s rate_ok=%s" % (
        arm, out["attempts"], out["ok"], out["n429"], out["chars"],
        out["chars_per_s"], out["p429"], out["drain_ok"], out["rate_ok_band"]))
    return out

# ---------------- gates ----------------
def _s0_parallel(accts):
    out, lock = {}, threading.Lock()

    def work(a):
        try:
            meta = R.s0(a)
        except Exception as e:
            meta = {"acct": a, "ok": False, "err": "%s:%s" % (type(e).__name__, str(e)[:160])}
        with lock:
            out[a] = meta
        R.emit("gate.jsonl", {"stage": "S0", "acct": a, "ok": bool(meta.get("ok")),
                              "account": meta.get("account"), "err": meta.get("err", "")})

    ths = [threading.Thread(target=work, args=(a,)) for a in accts]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=45)
    return out

def _s05_gate(accts, model=MODEL_OPUS, region="us-east-1"):
    res, lock = {}, threading.Lock()

    def work(a):
        ok, last = False, {}
        for k in range(GATE_ATTEMPTS):
            last = R.fire_one(a, region, model, "S05-%d" % k)
            txt = (last.get("err") or "") + (last.get("raw_head") or "")
            via = "textPrompt" if (last.get("status") == 200 and int(last.get("chars") or 0) > 0
                                   and "ThrottlingException" not in txt) else "none"
            last["via"] = via
            if via == "textPrompt":
                ok = True
                break
            if GATE_SPACING and k < GATE_ATTEMPTS - 1:
                time.sleep(GATE_SPACING)
        with lock:
            res[a] = {"ok": ok, "last": last}
        R.emit("gate.jsonl", {"stage": "S0.5", "acct": a, "region": region, "ok": ok,
                              "status": last.get("status"), "chars": last.get("chars"),
                              "via": last.get("via"),
                              "err": (last.get("err") or "")[:160], "reqid": last.get("reqid")})

    ths = [threading.Thread(target=work, args=(a,)) for a in accts]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=60 + GATE_ATTEMPTS * (GATE_SPACING + 10))
    return res

def artifact_authenticity(auth_dir, expected_accts, t0_epoch):
    reasons = []
    rows = 0
    for fn in sorted(os.listdir(auth_dir)):
        if not (fn.startswith("fires_") and fn.endswith(".jsonl")):
            continue
        p = os.path.join(auth_dir, fn)
        for line in open(p, encoding="utf-8", errors="replace"):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                reasons.append("bad_json:" + fn)
                continue
            rows += 1
            a = r.get("acct")
            if a is not None and str(a) not in expected_accts:
                reasons.append("acct_outside_roster:" + str(a))
            if "nonce" in r:
                n = str(r.get("nonce") or "")
                if (not n) or n.lower().startswith("dry"):
                    reasons.append("dry_nonce:" + fn)
                t = r.get("t_epoch")
                try:
                    t_ok = (t is not None) and (float(t) >= float(t0_epoch) - 5.0)
                except Exception:
                    t_ok = False
                if not t_ok:
                    reasons.append("stale_fire_ts:" + fn)
    if rows == 0:
        reasons.append("zero_rows")
    seen, out = set(), []
    for x in reasons:
        if x not in seen:
            seen.add(x)
            out.append(x)
    return rows, out

def _wait_until(epoch, label):
    while True:
        left = epoch - time.time()
        if left <= 0:
            return time.time()
        print("WAIT_%s left=%.0f" % (label, left), flush=True)
        time.sleep(min(300.0, max(0.5, left)))

def fire_main():
    global _T0
    os.makedirs(OUT_DIR, exist_ok=True)
    if ROLE not in ROLE_SPEC:
        raise SystemExit("ROLE_FATAL %s" % ROLE)
    spec_phase, spec_accts, arm_name = ROLE_SPEC[ROLE]
    if PHASE and PHASE != spec_phase:
        raise SystemExit("PHASE_MISMATCH env=%s spec=%s" % (PHASE, spec_phase))
    my = sorted(MY_ACCTS or spec_accts)
    if my != sorted(spec_accts):
        raise SystemExit("ACCTS_MISMATCH env=%s spec=%s" % (",".join(my), ",".join(spec_accts)))
    if R.SYNC_T0 and R.SYNC_T0 > R.now():
        while True:
            left = R.SYNC_T0 - R.now()
            if left <= 0:
                break
            print("FIRE_WAIT_T0 left=%.0f" % left, flush=True)
            time.sleep(min(300.0, max(1.0, left)))
    _T0[0] = time.time()
    R.PARSE_SUBMIT["fn"] = None
    creds = R.load_creds()
    accts = R.acct_keys(creds)
    shape_ok = (isinstance(creds, (list, dict)) and len(accts) > 0
                and len(accts) == len(R.CREDS) and set(accts) == set(R.CREDS))
    if not shape_ok:
        raise SystemExit("CREDS_SHAPE_FATAL n=%d cr=%d type=%s"
                         % (len(accts), len(R.CREDS), type(creds).__name__))
    if not set(my) <= set(accts):
        raise SystemExit("ACCTS_NOT_IN_SECRET %s" % ",".join(my))
    log("CREDS_SHAPE_OK type=%s accts=%d role=%s phase=%s cell=%.4f"
        % (type(creds).__name__, len(accts), ROLE, spec_phase, CELL))
    # clean stale fires only for our own arm (fresh runner, but be defensive)
    for fn in list(os.listdir(OUT_DIR)):
        if fn.startswith("fires_" + R.safe_name(arm_name)) and fn.endswith(".jsonl"):
            try:
                os.remove(os.path.join(OUT_DIR, fn))
            except Exception:
                pass
    R.precreate_clients()
    s0 = _s0_parallel(my)
    s0_ok = all(bool(v.get("ok")) for v in s0.values()) and len(s0) == len(my)
    s05 = _s05_gate(my)
    s05_ok = all(bool(v.get("ok")) for v in s05.values()) and len(s05) == len(my)
    log("GATES s0=%s s05=%s" % (s0_ok, s05_ok))
    phase_epoch = (ARM_T0 + OFFS[spec_phase]) if ARM_T0 else time.time()
    t_phase = _wait_until(phase_epoch, "ARM_" + spec_phase)
    mult = CELL * len(R.REGIONS8) / R0
    arm = run_arm(arm_name, my, mult=mult, regions=R.REGIONS8)
    rows, auth_reasons = artifact_authenticity(OUT_DIR, set(my), _T0[0])
    dev = []
    if not s0_ok:
        dev.append("S0_GATE_FAIL")
    if not s05_ok:
        dev.append("S05_GATE_FAIL")
    if not arm.get("rate_ok_band"):
        dev.append("RATE_BAND")
    if auth_reasons:
        dev.append("AUTH")
    if arm.get("attempts", 0) == 0:
        dev.append("ZERO_ATTEMPTS")
    final = {"tag": TAG, "intent": R.INTENT, "role": ROLE, "phase": spec_phase,
             "arm": arm_name, "accts": my, "cell": CELL, "mult": mult,
             "regions": list(R.REGIONS8),
             "t0_epoch": _T0[0], "arm_epoch": t_phase, "arm_t0_env": ARM_T0,
             "gates": {"s0": s0, "s05": {k: {"ok": v["ok"], "status": v["last"].get("status"),
                                              "chars": v["last"].get("chars"),
                                              "via": v["last"].get("via"),
                                              "err": (v["last"].get("err") or "")[:200]}
                                         for k, v in s05.items()},
                       "s0_ok": s0_ok, "s05_ok": s05_ok},
             "arm_summary": arm,
             "authenticity": {"rows": rows, "reasons": auth_reasons},
             "device_blocked": bool(dev), "dev_reasons": dev,
             "creds_shape": type(creds).__name__,
             "ts": R.iso()}
    R.emit(FINAL_NAME, final)
    log("FINAL %s role=%s device_blocked=%s dev=%s rows=%d chars/s=%.1f p429=%s"
        % (FINAL_NAME, ROLE, final["device_blocked"], ",".join(dev), rows,
           arm.get("chars_per_s") or 0, arm.get("p429")))
    return 0

# ---------------- dryfire (mock; never calls AWS) ----------------
class _MockOptimizeClient:
    def optimize_prompt(self, input=None, targetModelId=None):
        return {"ResponseMetadata": {"RequestId": "dry-req-%d" % (int(time.time() * 1000) % 1000000)},
                "optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {
                    "textPrompt": {"text": "Z" * 64}}}}]}


def _regress_submit_hook(reg_dir):
    """FLEETV5-2 mandatory dual-state regression (local, zero AWS).
    A) legacy 1-arg hook called with 2 args -> TypeError (the #775980 root cause); same failure
       reproduced through the REAL base fire_head (row status=EXC, err=TypeError).
    B) fixed 2-arg hook through the REAL base fire_head -> parse pool -> chars=64 in emitted row."""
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
    # A2: through the real base fire_head (proves deployed call convention is fn(row, resp))
    old_fn = R.PARSE_SUBMIT.get("fn")
    R.PARSE_SUBMIT["fn"] = legacy_submit_hook
    rowA = R.fire_head("111111111111", "us-east-1", R.MODEL_OPUS, "REGR-1111-us-1-1",
                       extra={"arm": "REGR", "phase": "obs"})
    errA = str((rowA or {}).get("err") or "")
    if not rowA or rowA.get("status") != "EXC" or "positional argument" not in errA:
        raise SystemExit("REGRESSION_A2_FAIL: " + json.dumps(rowA or {})[:300])
    print("A2_FIRE_HEAD_BUGGY_PATH: status=EXC err=" + errA[:180], flush=True)
    # B: fixed hook through the real fire_head -> async parse -> chars in row
    R.PARSE_SUBMIT["fn"] = _submit_hook
    rowB = R.fire_head("111111111111", "us-east-1", R.MODEL_OPUS, "REGR-1111-us-1-2",
                       extra={"arm": "REGR", "phase": "obs"})
    if rowB is not None:
        raise SystemExit("REGRESSION_B_FAIL: fixed hook must return None (async)")
    ok = drain_parses(time.time())
    rows = R.read_jsonl("REGR")
    good = [r for r in rows if int(r.get("chars") or 0) == 64 and r.get("via") == "textPrompt"]
    if not (ok and good):
        raise SystemExit("REGRESSION_B_FAIL drain=%s rows=%d" % (ok, len(rows)))
    print("B_FIXED_OK: chars=%d events=%s via=%s (2-arg hook through real fire_head)" % (
        int(good[-1].get("chars") or 0), good[-1].get("events"), good[-1].get("via")), flush=True)
    R.PARSE_SUBMIT["fn"] = old_fn
    return {"buggy": msg, "fixed": {"chars": int(good[-1].get("chars") or 0),
                                    "events": good[-1].get("events")}}


def dryfire():
    global ROLE, PHASE, MY_ACCTS, CELL, ARM_T0, RAMP_S, OBS_S, COOL_S, OUT_DIR
    mode = os.environ.get("FLEETV5_DRYFIRE", "")
    if mode != "1":
        print("DRYFIRE_SKIP")
        return 0
    R.SYNC_T0 = 0
    base = os.path.join(OUT_DIR, "dry")
    os.makedirs(base, exist_ok=True)
    fake = "111111111111"
    f2, f3 = "222222222222", "333333333333"
    # production shape: list[dict]
    fake_creds = [{"ak": x, "sk": "s" * 40, "grp": "Q"} for x in (fake, f2, f3)]
    R.load_creds = lambda: list(fake_creds)
    R.acct_keys = lambda c: [x["ak"] if isinstance(x, dict) else x for x in c]
    R.CREDS = {x: {"sk": "s" * 40, "grp": "Q"} for x in (fake, f2, f3)}
    ROLE_SPEC.update({"P1_J1": ("P1", [fake, f2, f3], "J1"),
                      "P1_J2": ("P1", [fake], "J2"),
                      "P1_J3": ("P1", [f2], "J3"),
                      "P1_J4": ("P1", [f3], "J4")})
    R.precreate_clients = lambda: None
    R.s0 = lambda a: {"acct": a, "ok": True, "account": "111111111111"}

    def _mock_one(acct, region, model, nonce, **kw):
        return {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct,
                "region": region, "status": 200, "chars": 16000, "events": 2,
                "via": "textPrompt", "err": "", "lat": 0.01, "model": model,
                "nonce": nonce}
    R.fire_one = _mock_one
    # FLEETV5-2-FIX: do NOT stub R.fire_head. The REAL base fire_head runs (mk_client
    # mocked) so the fn(row, resp) two-arg submit path is truly exercised end-to-end.
    reg_dir = os.path.join(base, "reg")
    os.makedirs(reg_dir, exist_ok=True)
    reg = _regress_submit_hook(reg_dir)
    old = {k: os.environ.get(k) for k in
           ("FLEETV5_ROLE", "FLEETV5_PHASE", "FLEETV5_ACCTS", "FLEETV5_CELL",
            "FLEETV5_ARM_T0", "FLEETV5_OFF_P1", "FLEETV5_OFF_P1B", "FLEETV5_RAMP", "FLEETV5_OBS", "FLEETV5_COOL")}
    results = {"regression": reg}
    try:
        os.environ.update({"FLEETV5_ARM_T0": "0", "FLEETV5_OFF_P1": "0", "FLEETV5_OFF_P1B": "0",
                           "FLEETV5_RAMP": "1", "FLEETV5_OBS": "6", "FLEETV5_COOL": "0"})
        for role, accts in (("P1_J1", [fake, f2, f3]), ("P1_J2", [fake]),
                            ("P1_J3", [f2]), ("P1_J4", [f3])):
            os.environ["FLEETV5_ROLE"] = role
            os.environ["FLEETV5_PHASE"] = "P1"
            os.environ["FLEETV5_ACCTS"] = ",".join(accts)
            os.environ["FLEETV5_CELL"] = "0.7425"
            ROLE, PHASE = role, "P1"
            MY_ACCTS = list(accts)
            CELL = 0.7425
            ARM_T0 = 0
            RAMP_S, OBS_S, COOL_S = 1, 6, 0
            OUT_DIR = os.path.join(base, role)
            os.makedirs(OUT_DIR, exist_ok=True)
            R.OUT_DIR = OUT_DIR
            fire_main()
            fp = os.path.join(OUT_DIR, FINAL_NAME)
            if not os.path.exists(fp):
                raise SystemExit("DRYFIRE_NO_FINAL " + role)
            fin = json.load(open(fp))
            results[role] = {"device_blocked": fin["device_blocked"],
                             "reasons": fin["dev_reasons"],
                             "rows": fin["authenticity"]["rows"],
                             "attempts": fin["arm_summary"]["attempts"],
                             "chars_per_s": fin["arm_summary"]["chars_per_s"],
                             "ok": fin["arm_summary"]["ok"],
                             "rate_ok": fin["arm_summary"]["rate_ok_band"]}
            if fin["device_blocked"]:
                raise SystemExit("DRYFIRE_DEVICE_BLOCKED %s %s" % (role, fin["dev_reasons"]))
            if fin["arm_summary"]["ok"] <= 0 or (fin["arm_summary"]["chars_per_s"] or 0) <= 0:
                raise SystemExit("DRYFIRE_ZERO_CHARS %s (submit-hook chain broken)" % role)
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    # negative regression: a mock/dry artifact must be rejected by the authenticity gate
    neg_dir = os.path.join(base, "neg")
    os.makedirs(neg_dir, exist_ok=True)
    with open(os.path.join(neg_dir, "fires_neg.jsonl"), "w") as f:
        f.write(json.dumps({"acct": fake, "nonce": "dry-1", "t_epoch": time.time(),
                            "status": 200, "chars": 16000}) + "\n")
    rows, reasons = artifact_authenticity(neg_dir, {fake}, time.time())
    neg_ok = any(x.startswith("dry_nonce") for x in reasons)
    if not neg_ok:
        raise SystemExit("DRYFIRE_NEG_REGRESSION_FAIL %s" % reasons)
    # positive regression: a real-shaped row passes
    pos_dir = os.path.join(base, "pos")
    os.makedirs(pos_dir, exist_ok=True)
    with open(os.path.join(pos_dir, "fires_pos.jsonl"), "w") as f:
        f.write(json.dumps({"acct": fake, "nonce": "J1-1111-us-1-123", "t_epoch": time.time(),
                            "status": 200, "chars": 16000}) + "\n")
    rows2, reasons2 = artifact_authenticity(pos_dir, {fake}, time.time())
    if reasons2:
        raise SystemExit("DRYFIRE_POS_REGRESSION_FAIL %s" % reasons2)
    print("DRYFIRE_ALL_PASS " + json.dumps(results, sort_keys=True), flush=True)
    return 0

def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "wait"
    if cmd == "wait":
        R.wait_phase()
        return 0
    if cmd == "preflight":
        R.preflight()
        return 0
    if cmd == "selftest":
        ok = R.selftest_base()
        print("RUNNER_SELFTEST_OK" if ok else "RUNNER_SELFTEST_FAIL")
        return 0 if ok else 1
    if cmd == "fire":
        return fire_main()
    if cmd == "dryfire":
        return dryfire()
    raise SystemExit("unknown command " + cmd)

if __name__ == "__main__":
    sys.exit(main())
