#!/usr/bin/env python3
"""RUNNERCAP2 runner (intent 776281): single-runner stable capacity + throttle envelope drift.

Arms (one absolute T0; each arm on its own runner, strictly staggered by ARM_T0 offsets):
  S: 1 runner x 3 Q3 accounts x 8 regions x 0.7425 att/s/cell  (offset 0s)
  D: 1 runner x 2 Q3 accounts x 8 regions x 0.7425 att/s/cell  (offset 360s)
  A: 1 runner x 3 Q3 accounts, AIMD per-cell 30s windows       (offset 720s, 300s obs)
Gates per job: S0 STS Account exact match; S0.5 OP-200 16K (chars>0, via=textPrompt, no throttling).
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
import runner_runnercap2_base_776281 as R

TAG = R.TAG
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_runnercap2_776281.json"

MODEL_OPUS = "anthropic.claude-opus-5-5"
R0 = 2.97
LANES = 6
RAMP_S = int(os.environ.get("RUNNERCAP2_RAMP", "60"))
OBS_S = int(os.environ.get("RUNNERCAP2_OBS", "240"))
OBS_A_S = int(os.environ.get("RUNNERCAP2_OBS_A", "300"))
COOL_S = int(os.environ.get("RUNNERCAP2_COOL", "30"))
GATE_ATTEMPTS = 4
GATE_SPACING = 10
PARSE_WORKERS = 384

ROLE = (os.environ.get("RUNNERCAP2_ROLE", "") or "").strip()
PHASE = (os.environ.get("RUNNERCAP2_PHASE", "") or "").strip()
MY_ACCTS = [x.strip() for x in (os.environ.get("RUNNERCAP2_ACCTS", "") or "").split(",") if x.strip()]
CELL = float(os.environ.get("RUNNERCAP2_CELL", "0.7425") or "0.7425")
ARM_T0 = int(os.environ.get("RUNNERCAP2_ARM_T0", "0") or 0)
GATE_OFF = int(os.environ.get("RUNNERCAP2_GATE_OFF", "0") or 0)
OFFS = {"S": int(os.environ.get("RUNNERCAP2_OFF_S", "0") or 0),
        "D": int(os.environ.get("RUNNERCAP2_OFF_D", "360") or 360),
        "A": int(os.environ.get("RUNNERCAP2_OFF_A", "720") or 720)}
AIMD_WIN = int(os.environ.get("RUNNERCAP2_AIMD_WIN", "30") or 30)
AIMD_FLOOR = 0.37125
AIMD_CEIL = 1.5
AIMD_HI = 0.10
AIMD_LO = 0.02

Q1 = "862351449519"
Q2 = "654654426398"
Q3 = "980413424150"
DRY1, DRY2, DRY3 = "111111111111", "222222222222", "333333333333"
ROLE_SPEC = {
    "S": ("S", [Q1, Q2, Q3], "S"),
    "D": ("D", [Q1, Q2], "D"),
    "A": ("A", [Q1, Q2, Q3], "A"),
    "DRYS": ("S", [DRY1, DRY2, DRY3], "S"),
    "DRYD": ("D", [DRY1, DRY2], "D"),
    "DRYA": ("A", [DRY1, DRY2, DRY3], "A"),
}

_T0 = [0.0]

def log(msg):
    print("[%s] %s" % (R.iso(), msg), flush=True)

# ---------------- AIMD attempt log + emit wrapper ----------------
ATTEMPT_LOG = []
ALOCK = threading.Lock()
AIMD_ON = [False]
_ORIG_EMIT = R.emit


def _log_attempt(row):
    with ALOCK:
        ATTEMPT_LOG.append({
            "t": float(row.get("t_epoch") or time.time()),
            "acct": row.get("acct"),
            "region": row.get("region"),
            "status": row.get("status"),
            "chars": int(row.get("chars") or 0),
        })


def _emit_logged(path, obj):
    try:
        if AIMD_ON[0] and isinstance(obj, dict) and obj.get("arm") == "A" and obj.get("acct") is not None:
            _log_attempt(obj)
    except Exception:
        pass
    _ORIG_EMIT(path, obj)


class DynBucket(object):
    def __init__(self, rate):
        self.rate = float(rate)
        self.next = time.time()
        self.lock = threading.Lock()

    def set_rate(self, r):
        with self.lock:
            self.rate = float(r)

    def get_rate(self):
        with self.lock:
            return self.rate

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


def apply_window(stats, buckets, floor=AIMD_FLOOR, ceil=AIMD_CEIL):
    """stats: {(acct,region): (attempts, n429)} -> AIMD-adjust every cell that saw attempts."""
    new_rates = {}
    for cell, b in buckets.items():
        att, n429 = stats.get(cell, (0, 0))
        if att <= 0:
            continue
        p = float(n429) / float(att)
        r = b.get_rate()
        if p > AIMD_HI:
            r *= 0.7
        elif p <= AIMD_LO:
            r *= 1.15
        r = min(ceil, max(floor, r))
        b.set_rate(r)
        new_rates[cell] = r
    return new_rates


def _aimd_controller(t_on, t_end, win_s, buckets, windows):
    t_w = float(t_on)
    while t_w < float(t_end) - 1e-6:
        span = min(float(win_s), float(t_end) - t_w)
        left = t_w + span - time.time()
        if left > 0:
            time.sleep(left)
        with ALOCK:
            snap = [a for a in ATTEMPT_LOG if t_w <= a["t"] < t_w + span]
        stats = {}
        for a in snap:
            k = (a["acct"], a["region"])
            att, n4 = stats.get(k, (0, 0))
            stats[k] = (att + 1, n4 + (1 if a["status"] == 429 else 0))
        rates_before = {k: b.get_rate() for k, b in buckets.items()}
        new_rates = apply_window(stats, buckets)
        n429 = sum(1 for a in snap if a["status"] == 429)
        rec = {
            "t": round(t_w, 1), "t_iso": R.iso(t_w), "span": span,
            "attempts": len(snap), "n429": n429,
            "p429": (100.0 * n429 / len(snap)) if snap else None,
            "chars": sum(a["chars"] for a in snap),
            "rate_cell_mean_before": (sum(rates_before.values()) / len(rates_before)) if rates_before else None,
            "rate_cell_mean_after": (sum(b.get_rate() for b in buckets.values()) / len(buckets)) if buckets else None,
            "per_cell": {"%s|%s" % k: {"att": stats.get(k, (0, 0))[0],
                                       "n429": stats.get(k, (0, 0))[1],
                                       "rate": new_rates.get(k, buckets[k].get_rate())}
                         for k in buckets},
        }
        windows.append(rec)
        R.emit("aimd_windows.jsonl", rec)
        t_w += span

# ---------------- parse pool (proven FLEETV5-2 two-arg submit hook) ----------------
PENDING = []
PLOCK = threading.Lock()
PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)
INFLIGHT = [0]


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
        R.emit("fires_%s.jsonl" % R.safe_name(row.get("arm") or "unknown"), row)
    finally:
        with PLOCK:
            INFLIGHT[0] -= 1


def _submit_hook(row, resp):
    """TWO positional args (row, resp) exactly as base fire_head calls fn(row, resp);
    the #775980 one-arg bug is covered by the A_BUGGY_REPRO negative regression."""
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
    t_stop = time.time() + 120
    while time.time() < t_stop:
        with PLOCK:
            pend = [f for f in PENDING if not f.done()]
            inflight = INFLIGHT[0]
        if not pend and inflight <= 0:
            return True
        time.sleep(0.25)
    return False


class Bucket(object):
    def __init__(self, rate):
        self.rate = float(rate)
        self.next = time.time()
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


def run_arm_aimd(arm, accts, cell0=None, regions=None, model=None, ramp_s=None, obs_s=None, cool_s=None):
    regions = list(regions or R.REGIONS8)
    model = model or MODEL_OPUS
    ramp_s = RAMP_S if ramp_s is None else int(ramp_s)
    obs_s = OBS_A_S if obs_s is None else int(obs_s)
    cool_s = COOL_S if cool_s is None else int(cool_s)
    cell0 = float(cell0 if cell0 is not None else CELL)
    mult = cell0 * len(regions) / R0
    t_arm = time.time()
    t_on = t_arm + ramp_s
    t_end = t_on + obs_s
    log("ARM %s start AIMD cell0=%.4f regions=%d model=%s ramp=%ds obs=%ds win=%ds" % (
        arm, cell0, len(regions), model, ramp_s, obs_s, AIMD_WIN))
    R.PARSE_SUBMIT["fn"] = _submit_hook
    buckets = {(a, reg): DynBucket(cell0) for a in accts for reg in regions}
    windows = []
    with ALOCK:
        ATTEMPT_LOG.clear()
    AIMD_ON[0] = True
    R.emit = _emit_logged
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
    ctrl = threading.Thread(target=_aimd_controller, args=(t_on, t_end, AIMD_WIN, buckets, windows))
    ctrl.daemon = True
    ctrl.start()
    while time.time() < t_end:
        time.sleep(min(5.0, max(0.2, t_end - time.time())))
    R.STOP.set()
    for th in threads:
        th.join(timeout=20)
    ctrl.join(timeout=5.0)
    AIMD_ON[0] = False
    drain = drain_parses(t_end)
    time.sleep(cool_s)
    R.STOP.clear()
    R.emit = _ORIG_EMIT
    out = summarize_arm(arm, accts, mult, regions, model, t_arm, t_on, t_end, drain, obs_s)
    planned = sum((w.get("rate_cell_mean_before") or 0.0) * len(buckets) * w.get("span", 0)
                  for w in windows)
    out["aimd"] = {
        "win_s": AIMD_WIN, "cell0": cell0, "floor": AIMD_FLOOR, "ceil": AIMD_CEIL,
        "hi": AIMD_HI, "lo": AIMD_LO,
        "planned_att": planned,
        "final_rate_cell_mean": (sum(b.get_rate() for b in buckets.values()) / len(buckets)) if buckets else None,
        "windows_n": len(windows),
        "windows": windows,
    }
    out["rate_ratio_vs_nominal"] = (out["attempts"] / planned) if planned else 0.0
    out["rate_ok_band"] = bool(0.8 <= (out["rate_ratio_vs_nominal"] or 0.0) <= 1.2)
    out["nominal_att_per_s_per_acct"] = planned / max(1e-6, float(obs_s)) / max(1, len(accts))
    R.emit("arm_%s.json" % R.safe_name(arm), out)
    log("ARM %s done AIMD: att=%d ok=%d 429=%d chars=%d chars/s=%.1f p429=%s windows=%d final_cell=%.4f rate_ok=%s" % (
        arm, out["attempts"], out["ok"], out["n429"], out["chars"],
        out["chars_per_s"], out["p429"], len(windows),
        out["aimd"]["final_rate_cell_mean"] or 0.0, out["rate_ok_band"]))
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


def artifact_authenticity(auth_dir, expected_accts, t0_epoch, skip_dry=False):
    reasons = []
    rows = 0
    for fn in sorted(os.listdir(auth_dir)):
        if not (fn.startswith("fires_") and fn.endswith(".jsonl")):
            continue
        if skip_dry and fn.startswith("fires_REGR"):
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


def _wait_until(epoch, label, slack=2.0):
    while True:
        now = time.time()
        if now >= epoch - slack:
            log("WAIT_DONE %s now=%s target=%s" % (label, R.iso(now), R.iso(epoch)))
            return
        left = epoch - now
        log("WAIT %s left=%.0fs" % (label, left))
        time.sleep(min(300.0, max(1.0, left)))


# ---------------- fire ----------------
def fire_main():
    spec = ROLE_SPEC.get(ROLE)
    if not spec:
        log("FATAL unknown ROLE=%r (want S/D/A or DRYS/DRYD/DRYA)" % ROLE)
        return 2
    arm, spec_accts, spec_phase = spec
    my = MY_ACCTS or spec_accts
    log("FIRE role=%s arm=%s phase=%s accts=%d t0_epoch=%s arm_t0=%s gate_off=%s ramp=%s obs=%s obs_a=%s cool=%s"
        % (ROLE, arm, spec_phase, len(my), R.SYNC_T0, ARM_T0, GATE_OFF, RAMP_S, OBS_S, OBS_A_S, COOL_S))
    log("CREDS accts=%s" % R.acct_keys(R.load_creds()))

    while R.SYNC_T0 and time.time() < R.SYNC_T0:
        left = R.SYNC_T0 - time.time()
        log("SYNC_WAIT T0 left=%.0fs" % left)
        time.sleep(min(300.0, max(1.0, left)))
    _T0[0] = time.time()

    if GATE_OFF > 0:
        _wait_until(_T0[0] + GATE_OFF, "GATE_OFF")

    R.precreate_clients()
    s0 = _s0_parallel(my)
    s05 = _s05_gate(my)
    gate_ok = all(v.get("ok") for v in s0.values()) and all(v.get("ok") for v in s05.values())
    for a in my:
        v = s05.get(a, {}).get("last") or {}
        log("S0.5 acct=%s ok=%s status=%s chars=%s via=%s" % (
            a, s05.get(a, {}).get("ok"), v.get("status"), v.get("chars"), v.get("via")))
    log("GATES %s S0=%d/%d S0.5=%d/%d" % (
        "OK" if gate_ok else "FAIL",
        sum(1 for v in s0.values() if v.get("ok")), len(s0),
        sum(1 for v in s05.values() if v.get("ok")), len(s05)))

    epoch = (ARM_T0 + OFFS[spec_phase]) if ARM_T0 else time.time()
    log("PHASE_WAIT %s target=%s (ARM_T0+%ds)" % (spec_phase, R.iso(epoch), OFFS[spec_phase]))
    _wait_until(epoch, "ARM_" + spec_phase)

    if not gate_ok:
        rows, bad = artifact_authenticity(OUT_DIR, set(my), _T0[0], skip_dry=True)
        R.emit("FINAL_runnercap2_776281.json", {
            "tag": TAG, "intent": R.INTENT, "role": ROLE, "arm": arm, "phase": spec_phase,
            "accts": list(my), "cell": CELL,
            "status": "GATE_FAIL", "t0_epoch": _T0[0], "t0_iso": R.iso(_T0[0]),
            "arm_t0_epoch": ARM_T0, "gate_ok": gate_ok,
            "gates": {"s0": {a: {"ok": v.get("ok"), "account": v.get("account"), "err": (v.get("err") or "")[:160]}
                              for a, v in s0.items()},
                      "s05": {a: {"ok": v.get("ok"), "status": (v.get("last") or {}).get("status"),
                                  "chars": (v.get("last") or {}).get("chars"),
                                  "via": (v.get("last") or {}).get("via")}
                              for a, v in s05.items()},
                      "gate_ok": gate_ok},
            "device_blocked": True, "dev_reasons": ["GATE_FAIL"],
            "authenticity": {"rows": rows, "reasons": bad},
            "arm_summary": {"attempts": 0, "ok": 0, "chars": 0, "chars_per_s": 0},
            "auth_rows": rows, "auth_bad": bad, "fired_total": 0,
        })
        return 3

    if spec_phase == "A":
        arm_out = run_arm_aimd(arm, my, cell0=CELL)
    else:
        mult = CELL * len(R.REGIONS8) / R0
        arm_out = run_arm(arm, my, mult=mult)

    rows, bad = artifact_authenticity(OUT_DIR, set(my), _T0[0], skip_dry=True)
    dev_reasons = [x for x in bad if x in ("zero_rows",) or x.startswith("acct_outside_roster") or
                   x.startswith("dry_nonce") or x.startswith("stale_fire_ts")]
    dev_blocked = bool(dev_reasons)
    summary = {
        "tag": TAG, "intent": R.INTENT, "role": ROLE, "arm": arm, "phase": spec_phase,
        "accts": list(my), "cell": CELL,
        "status": "DONE", "t0_epoch": _T0[0], "t0_iso": R.iso(_T0[0]),
        "arm_t0_epoch": ARM_T0, "arm_offset_s": OFFS[spec_phase],
        "gate_off_s": GATE_OFF, "ramp_s": RAMP_S, "obs_s": (OBS_A_S if spec_phase == "A" else OBS_S),
        "cool_s": COOL_S, "lanes": LANES, "regions": list(R.REGIONS8), "model": MODEL_OPUS,
        "aimd_win_s": (AIMD_WIN if spec_phase == "A" else None),
        "gates": {"s0": {a: {"ok": v.get("ok"), "account": v.get("account"),
                             "err": (v.get("err") or "")[:160]} for a, v in s0.items()},
                  "s05": {a: {"ok": v.get("ok"), "status": (v.get("last") or {}).get("status"),
                              "chars": (v.get("last") or {}).get("chars"),
                              "via": (v.get("last") or {}).get("via"),
                              "reqid": (v.get("last") or {}).get("reqid")} for a, v in s05.items()},
                  "gate_ok": gate_ok},
        "device_blocked": dev_blocked, "dev_reasons": dev_reasons,
        "authenticity": {"rows": rows, "reasons": bad},
        "arm_summary": arm_out,
        "arm": arm_out,
        "auth_rows": rows, "auth_bad": bad,
        "fired_total": arm_out.get("attempts", 0),
    }
    R.emit("FINAL_runnercap2_776281.json", summary)
    log("FINAL_WRITTEN arm=%s att=%d auth_rows=%d auth_bad=%d" % (
        arm, arm_out.get("attempts", 0), rows, len(bad)))
    return 0


def wait_phase():
    if not R.SYNC_T0:
        log("WAIT no SYNC_T0")
        return 0
    while time.time() < R.SYNC_T0:
        left = R.SYNC_T0 - time.time()
        log("WAIT T0 left=%.0fs" % left)
        time.sleep(min(280.0, max(1.0, left)))
    return 0

# ---------------- dryfire (local, zero AWS; dual-state + AIMD) ----------------
class _MockOptimizeClient(object):
    def optimize_prompt(self, **kw):
        return {"ResponseMetadata": {"RequestId": "dry-req-%d" % (int(time.time() * 1000) % 1000000)},
                "optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {
                    "textPrompt": {"text": "Z" * 64}}}}]}


def _regress_submit_hook(reg_dir):
    """Mandatory dual-state regression (local, zero AWS).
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
    old_fn = R.PARSE_SUBMIT.get("fn")
    R.PARSE_SUBMIT["fn"] = legacy_submit_hook
    rowA = R.fire_head("111111111111", "us-east-1", MODEL_OPUS, "REGR-1111-us-1-1",
                       extra={"arm": "REGR", "phase": "obs"})
    errA = str((rowA or {}).get("err") or "")
    if not rowA or rowA.get("status") != "EXC" or "positional argument" not in errA:
        raise SystemExit("REGRESSION_A2_FAIL: " + json.dumps(rowA or {})[:300])
    print("A2_FIRE_HEAD_BUGGY_PATH: status=EXC err=" + errA[:180], flush=True)
    R.PARSE_SUBMIT["fn"] = _submit_hook
    rowB = R.fire_head("111111111111", "us-east-1", MODEL_OPUS, "REGR-1111-us-1-2",
                       extra={"arm": "REGR", "phase": "obs"})
    if rowB is not None:
        raise SystemExit("REGRESSION_B_FAIL: fixed hook must return None (async)")
    ok = drain_parses(time.time() + 30)
    rows = R.read_jsonl("REGR")
    good = [r for r in rows if int(r.get("chars") or 0) == 64 and r.get("via") == "textPrompt"]
    if not (ok and good):
        raise SystemExit("REGRESSION_B_FAIL drain=%s rows=%d" % (ok, len(rows)))
    print("B_FIXED_OK: chars=%d events=%s via=%s (2-arg hook through real fire_head)" % (
        int(good[-1].get("chars") or 0), good[-1].get("events"), good[-1].get("via")), flush=True)
    R.PARSE_SUBMIT["fn"] = old_fn
    return {"buggy": msg, "fixed": {"chars": int(good[-1].get("chars") or 0),
                                    "events": good[-1].get("events")}}


def _aimd_unit_test():
    """Synthetic AIMD rule test: p429>10% -> x0.7; p429<=2% -> x1.15; else hold; clamp bounds."""
    b = {("x", "r1"): DynBucket(0.7425)}
    b[("x", "r1")].set_rate(0.7425)
    apply_window({("x", "r1"): (100, 20)}, b)
    r1 = b[("x", "r1")].get_rate()
    if abs(r1 - 0.7425 * 0.7) > 1e-9:
        raise SystemExit("AIMD_UNIT_FAIL hi: %r" % r1)
    apply_window({("x", "r1"): (100, 1)}, b)
    r2 = b[("x", "r1")].get_rate()
    if abs(r2 - 0.7425 * 0.7 * 1.15) > 1e-9:
        raise SystemExit("AIMD_UNIT_FAIL lo: %r" % r2)
    apply_window({("x", "r1"): (100, 5)}, b)
    r3 = b[("x", "r1")].get_rate()
    if abs(r3 - r2) > 1e-9:
        raise SystemExit("AIMD_UNIT_FAIL hold: %r" % r3)
    b[("x", "r1")].set_rate(1.45)
    apply_window({("x", "r1"): (100, 0)}, b)
    if abs(b[("x", "r1")].get_rate() - AIMD_CEIL) > 1e-9:
        raise SystemExit("AIMD_UNIT_FAIL ceil")
    b[("x", "r1")].set_rate(0.40)
    apply_window({("x", "r1"): (100, 50)}, b)
    if abs(b[("x", "r1")].get_rate() - AIMD_FLOOR) > 1e-9:
        raise SystemExit("AIMD_UNIT_FAIL floor")
    print("AIMD_UNIT_OK hi=%.6f lo=%.6f hold=ok ceil=ok floor=ok" % (r1, r2), flush=True)
    return {"hi": r1, "lo": r2}


def dryfire():
    global ROLE, PHASE, MY_ACCTS, CELL, ARM_T0, RAMP_S, OBS_S, OBS_A_S, COOL_S, OUT_DIR
    mode = os.environ.get("RUNNERCAP2_DRYFIRE", "")
    if mode != "1":
        print("DRYFIRE_SKIP")
        return 0
    R.SYNC_T0 = 0
    base = os.path.join(OUT_DIR, "dry")
    os.makedirs(base, exist_ok=True)
    fake, f2, f3 = DRY1, DRY2, DRY3
    fake_creds = [{"ak": x, "sk": "s" * 40, "grp": "Q"} for x in (fake, f2, f3)]
    R.load_creds = lambda: list(fake_creds)
    R.acct_keys = lambda c: [x["ak"] if isinstance(x, dict) else x for x in c]
    R.CREDS = {x: {"sk": "s" * 40, "grp": "Q"} for x in (fake, f2, f3)}
    R.precreate_clients = lambda *a, **kw: None
    R.s0 = lambda a: {"acct": a, "ok": True, "account": "111111111111"}

    def _mock_one(acct, region, model, nonce, **kw):
        return {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct,
                "region": region, "status": 200, "chars": 16000, "events": 2,
                "via": "textPrompt", "err": "", "lat": 0.01, "model": model,
                "nonce": nonce}
    R.fire_one = _mock_one
    reg_dir = os.path.join(base, "reg")
    os.makedirs(reg_dir, exist_ok=True)
    reg = _regress_submit_hook(reg_dir)
    aimd_unit = _aimd_unit_test()
    old = {k: os.environ.get(k) for k in
           ("RUNNERCAP2_ROLE", "RUNNERCAP2_PHASE", "RUNNERCAP2_ACCTS", "RUNNERCAP2_CELL",
            "RUNNERCAP2_ARM_T0", "RUNNERCAP2_OFF_S", "RUNNERCAP2_OFF_D", "RUNNERCAP2_OFF_A",
            "RUNNERCAP2_RAMP", "RUNNERCAP2_OBS", "RUNNERCAP2_OBS_A", "RUNNERCAP2_COOL",
            "RUNNERCAP2_AIMD_WIN")}
    results = {"regression": reg, "aimd_unit": aimd_unit}
    try:
        os.environ.update({"RUNNERCAP2_ARM_T0": "0", "RUNNERCAP2_OFF_S": "0",
                           "RUNNERCAP2_OFF_D": "0", "RUNNERCAP2_OFF_A": "0",
                           "RUNNERCAP2_RAMP": "1", "RUNNERCAP2_OBS": "6",
                           "RUNNERCAP2_OBS_A": "9", "RUNNERCAP2_COOL": "0",
                           "RUNNERCAP2_AIMD_WIN": "3"})
        ARM_T0 = 0
        RAMP_S, OBS_S, OBS_A_S, COOL_S = 1, 6, 9, 0
        AIMD_WIN_LOCAL = 3
        globals()["AIMD_WIN"] = AIMD_WIN_LOCAL
        for role, accts in (("DRYS", [fake, f2, f3]), ("DRYD", [fake, f2]),
                            ("DRYA", [fake, f2, f3])):
            os.environ["RUNNERCAP2_ROLE"] = role
            os.environ["RUNNERCAP2_ACCTS"] = ",".join(accts)
            os.environ["RUNNERCAP2_CELL"] = "0.7425"
            ROLE = role
            PHASE = role[-1]
            MY_ACCTS = list(accts)
            CELL = 0.7425
            OUT_DIR = os.path.join(base, role)
            os.makedirs(OUT_DIR, exist_ok=True)
            R.OUT_DIR = OUT_DIR
            fire_main()
            fp = os.path.join(OUT_DIR, FINAL_NAME)
            if not os.path.exists(fp):
                raise SystemExit("DRYFIRE_NO_FINAL " + role)
            fin = json.load(open(fp))
            A = fin.get("arm_summary") or {}
            results[role] = {"status": fin.get("status"),
                             "gate_ok": (fin.get("gates") or {}).get("gate_ok"),
                             "auth_rows": (fin.get("authenticity") or {}).get("rows"),
                             "auth_bad": (fin.get("authenticity") or {}).get("reasons"),
                             "attempts": A.get("attempts"), "ok": A.get("ok"),
                             "chars_per_s": A.get("chars_per_s"),
                             "rate_ok": A.get("rate_ok_band")}
            if fin.get("device_blocked"):
                raise SystemExit("DRYFIRE_DEVICE_BLOCKED %s %s" % (role, fin.get("dev_reasons")))
            if (A.get("attempts") or 0) <= 0 or (A.get("ok") or 0) <= 0 or (A.get("chars_per_s") or 0) <= 0:
                raise SystemExit("DRYFIRE_ZERO_CHARS %s (submit-hook chain broken)" % role)
            if not (fin.get("gates") or {}).get("gate_ok"):
                raise SystemExit("DRYFIRE_GATE_FAIL %s" % role)
        # AIMD end-to-end assertions on the DRYA arm
        drya = json.load(open(os.path.join(base, "DRYA", FINAL_NAME)))
        A = drya.get("arm_summary") or {}
        w = A.get("aimd") or {}
        if (w.get("windows_n") or 0) < 3:
            raise SystemExit("AIMD_E2E_FAIL windows=%s" % w.get("windows_n"))
        if not (w.get("final_rate_cell_mean") or 0) > 0.7425:
            raise SystemExit("AIMD_E2E_FAIL final_rate=%s (all-200 windows must up-rate)" % w.get("final_rate_cell_mean"))
        if (A.get("chars") or 0) <= 0:
            raise SystemExit("AIMD_E2E_FAIL zero chars")
        print("AIMD_E2E_OK windows=%d final_cell=%.4f chars=%d" % (
            w.get("windows_n"), w.get("final_rate_cell_mean"), A.get("chars")), flush=True)
    finally:
        for k, v in old.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
    neg_dir = os.path.join(base, "neg")
    os.makedirs(neg_dir, exist_ok=True)
    with open(os.path.join(neg_dir, "fires_neg.jsonl"), "w") as f:
        f.write(json.dumps({"acct": fake, "nonce": "dry-1", "t_epoch": time.time(),
                            "status": 200, "chars": 16000}) + "\n")
    rows, reasons = artifact_authenticity(neg_dir, {fake}, time.time())
    neg_ok = any(x.startswith("dry_nonce") for x in reasons)
    if not neg_ok:
        raise SystemExit("DRYFIRE_NEG_REGRESSION_FAIL %s" % reasons)
    pos_dir = os.path.join(base, "pos")
    os.makedirs(pos_dir, exist_ok=True)
    with open(os.path.join(pos_dir, "fires_pos.jsonl"), "w") as f:
        f.write(json.dumps({"acct": fake, "nonce": "S-1111-us-1-123", "t_epoch": time.time(),
                            "status": 200, "chars": 16000}) + "\n")
    rows2, reasons2 = artifact_authenticity(pos_dir, {fake}, time.time())
    if reasons2:
        raise SystemExit("DRYFIRE_POS_REGRESSION_FAIL %s" % reasons2)
    print("DRYFIRE_ALL_PASS " + json.dumps(results, sort_keys=True)[:1800], flush=True)
    return 0


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "wait"
    if cmd == "wait":
        return wait_phase()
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
