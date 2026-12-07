#!/usr/bin/env python3
"""FRESHCAP (intent 776869): fresh-account capacity census + account fatigue vs global envelope.
Device = REGIONAGG/OPCAP2/FLEETV5FIX proven lineage (per-cell pacer + async 16K parse pool):
  ARM-F (job F) = ARM-F roster (fresh OPCENSUS OP-200 accts, 8) x 8 non-AP regions x
       0.7425 att/s/cell, LANES=10, 60s ramp + 240s obs + 30s cool -> fresh-account capacity.
  ARM-R (job R) = OPCAP2 8 accts x 5 healthy regions (us-east-1/us-west-2/eu-west-2/
       eu-west-3/sa-east-1), R1 0.37125 att/s/cell x 120s -> R2 0.7425 att/s/cell x 120s
       (per-phase) -> account-fatigue vs envelope discriminant.
  Two jobs = one matrix dispatch, disjoint account rosters, both invoke only inside GH runner.
"""
import json, math, os, statistics, sys, threading, time
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import importlib
R = importlib.import_module("runner_freshcap_base_776869")
PARSE_WORKERS = int(os.environ.get("FRESHCAP_PARSE_WORKERS", "384") or 384)
R.PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)

TAG, INTENT = "FRESHCAP", 776869
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_freshcap_776869.json"
ROLE = os.environ.get("FRESHCAP_ROLE", "")
PHASE = os.environ.get("FRESHCAP_PHASE", "")
MY_ACCTS = [x.strip() for x in (os.environ.get("FRESHCAP_ACCTS", "") or "").split(",") if x.strip()]
CELL = float(os.environ.get("FRESHCAP_CELL", "0.7425") or 0.7425)
ARM_T0 = int(os.environ.get("FRESHCAP_ARM_T0", "0") or 0)
RAMP_S = int(os.environ.get("FRESHCAP_RAMP", "60") or 60)
OBS_S = int(os.environ.get("FRESHCAP_OBS", "240") or 240)
COOL_S = int(os.environ.get("FRESHCAP_COOL", "30") or 30)
LANES = int(os.environ.get("FRESHCAP_LANES", "10") or 10)
R0 = 2.97
MODEL_OPUS, MODEL_FABLE = R.MODEL_OPUS, R.MODEL_FABLE
_T0 = [0.0]

_here = os.path.dirname(os.path.abspath(__file__))
_roster = json.load(open(os.path.join(_here, "roster_freshcap_776869.json")))
FRESH = sorted(e["acct"] for e in _roster["entries"] if e["subgrp"] == "F")
RECAP = sorted(e["acct"] for e in _roster["entries"] if e["subgrp"] == "R")
ROLE_SPEC = {
    "M_FRESH": ("F", FRESH, "F_opus"),
    "M_RECAP": ("R", RECAP, "R_phases"),
}
HEALTHY5 = ["us-east-1", "us-west-2", "eu-west-2", "eu-west-3", "sa-east-1"]
R1_CELL, R2_CELL = 0.37125, 0.7425
R_RAMP, R_OBS, R_COOL = 20, 120, 10

def log(msg):
    print("%s %s" % (R.iso(), msg), flush=True)

# ---------------- async parse pool (async body drain = latency-bound fix) ----------------
PLOCK = threading.Lock()
PENDING = []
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
        s = str(e) if str(e) else repr(e)
        row["chars"] = 0
        row["events"] = 0
        row["via"] = "none"
        row["err"] = (row.get("err") or "") + "|PARSE_ERR:" + s[:160]
        blob = s
        det = {"exc": type(e).__name__, "str": s[:1200]}
        if isinstance(e, R.OpStreamErr):
            raw = getattr(e, "raw", "") or ""
            det["raw"] = raw[:1800]
            blob = s + "\n" + raw
        else:
            try:
                resp = getattr(e, "response", None) or {}
                err = resp.get("Error") or {}
                md = resp.get("ResponseMetadata") or {}
                det["code"] = err.get("Code")
                det["message"] = (err.get("Message") or "")[:600]
                det["reqid"] = md.get("RequestId")
                det["http"] = md.get("HTTPStatusCode")
                det["resp_keys"] = sorted(resp.keys())
                blob = blob + "\n" + json.dumps(resp, default=str)[:1800]
            except Exception:
                pass
        if "internalserverexception" in blob.lower():
            found = {}
            for key in ("usage", "tokenUsage", "inputTokens", "outputTokens", "input_tokens",
                        "output_tokens", "invocationMetrics", "token_count"):
                if key.lower() in blob.lower():
                    i = blob.lower().find(key.lower())
                    found[key] = blob[max(0, i - 40):i + 160]
            det["usage_scan"] = found if found else {"found": False}
            row["ise_detail"] = det
    try:
        R.emit("fires_%s.jsonl" % R.safe_name(row.get("arm") or "unknown"), row)
    finally:
        with PLOCK:
            INFLIGHT[0] -= 1

def _submit_hook(row, resp):
    """Two-arg hook (fixed lineage): parse async in pool, fill chars into row, emit callback."""
    try:
        fut = R.PARSE_POOL.submit(R.parse_op_stream, resp)
        with PLOCK:
            PENDING.append(fut)
            INFLIGHT[0] += 1
            if len(PENDING) > 4000:
                PENDING[:] = [f for f in PENDING[-2500:] if not f.done()]
        fut.add_done_callback(lambda f: _finalize_row(row, f))
    except Exception as e:
        row["status"] = "EXC"
        row["err"] = "PARSE_SUBMIT_FAIL:" + str(e)[:160]
        try:
            R.emit("fires_%s.jsonl" % R.safe_name(row.get("arm") or "unknown"), row)
        except Exception:
            pass

def drain_parses(t_end):
    t_stop = time.time() + 150
    while time.time() < t_stop:
        with PLOCK:
            pend = [f for f in PENDING if not f.done()]
            inflight = INFLIGHT[0]
        if not pend and inflight <= 0:
            return True
        time.sleep(0.25)
    return False

# ---------------- lane worker / buckets ----------------
class Bucket:
    def __init__(self, rate):
        self.interval = 1.0 / max(1e-9, rate)
        self.next = 0.0
        self.lk = threading.Lock()
    def acquire(self, t_end):
        with self.lk:
            now = time.time()
            if self.next < now:
                self.next = now
            t = self.next
            if t >= t_end:
                return False
            self.next = t + self.interval
        if t > time.time():
            time.sleep(t - time.time())
        return True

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

def _row_is_ise(r):
    """ISE = HTTP200 + chars==0 + verbatim internalServerException (stream soft error)."""
    if r.get("status") == "ISE":
        return True
    if r.get("status") == 200 and int(r.get("chars") or 0) <= 0:
        blob = ((r.get("err") or "") + " " + (r.get("raw_head") or "")).lower()
        return "internalserverexception" in blob
    return False

def summarize_arm(arm, accts, mult, regions, model, t_arm, t_on, t_end, drain, obs_s):
    rows = R.read_jsonl(R.safe_name(arm))
    obs = [r for r in rows if r.get("phase") == "obs" and (r.get("t_epoch") or 0) <= t_end + 0.5]
    span = float(obs_s)
    nominal = R0 * mult
    def _counts(rr):
        att = len(rr)
        ok = sum(1 for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
        ise = sum(1 for r in rr if _row_is_ise(r))
        err200 = sum(1 for r in rr if r.get("status") == 200 and int(r.get("chars") or 0) <= 0)
        n429 = sum(1 for r in rr if r.get("status") == 429)
        other = att - ok - err200 - n429
        chars = sum(int(r.get("chars") or 0) for r in rr)
        return {"attempts": att, "ok": ok, "err200_all": err200, "ise": ise,
                "err200_other": err200 - ise, "n429": n429, "other": other, "chars": chars,
                "att_per_s": att / span, "ok_per_s": ok / span,
                "chars_per_s": chars / span if span else 0,
                "p429": _p429(n429, att), "ise_pct": _p429(ise, att)}
    per_acct, per_acct_region = {}, {}
    for a in accts:
        rr = [r for r in obs if r.get("acct") == a]
        per_acct[a] = _counts(rr)
        for reg in regions:
            per_acct_region["%s|%s" % (a, reg)] = _counts([r for r in rr if r.get("region") == reg])
    region_attr = {}
    for reg in regions:
        region_attr[reg] = _counts([r for r in obs if r.get("region") == reg])
    ise_rows = [r for r in obs if _row_is_ise(r)]
    seen, ise_samples = set(), []
    for r in ise_rows:
        key = (r.get("err") or "")[:160]
        if key in seen:
            continue
        seen.add(key)
        ise_samples.append({"acct": r.get("acct"), "region": r.get("region"),
                            "err": (r.get("err") or "")[:500],
                            "ise_detail": (r.get("ise_detail") or {})})
        if len(ise_samples) >= 5:
            break
    usage_scan = {}
    for r in ise_rows:
        us = (r.get("ise_detail") or {}).get("usage_scan")
        if us:
            k = json.dumps(us, ensure_ascii=False)[:300]
            usage_scan[k] = usage_scan.get(k, 0) + 1
    tot_att = len(obs)
    tot_ok = sum(1 for r in obs if r.get("status") == 200 and int(r.get("chars") or 0) > 0)
    tot_429 = sum(1 for r in obs if r.get("status") == 429)
    tot_ise = sum(1 for r in obs if _row_is_ise(r))
    tot_chars = sum(int(r.get("chars") or 0) for r in obs)
    series = []
    b = math.floor(t_on)
    while b < t_end:
        lo, hi = float(b), float(b + 30)
        rr = [r for r in obs if lo <= (r.get("t_epoch") or 0) < hi]
        att = len(rr)
        n429 = sum(1 for r in rr if r.get("status") == 429)
        ise = sum(1 for r in rr if _row_is_ise(r))
        chars = sum(int(r.get("chars") or 0) for r in rr)
        series.append({"t": int(b), "att": att, "n429": n429, "p429": _p429(n429, att),
                       "ise": ise, "ise_pct": _p429(ise, att), "chars": chars})
        b += 30
    rate_ok = bool(span and abs((tot_att / span) / max(1, len(accts)) / nominal - 1.0) <= 0.20)
    err_mix = {}
    for r in obs:
        if r.get("status") != 200 or int(r.get("chars") or 0) <= 0:
            key = "%s:%s" % (r.get("status"), (r.get("err") or "")[:70])
            err_mix[key] = err_mix.get(key, 0) + 1
    lat = [float(r.get("lat") or 0) for r in obs if r.get("lat") is not None]
    lat_sorted = sorted(lat)
    def _pct(p):
        return lat_sorted[int(p * (len(lat_sorted) - 1))] if lat_sorted else None
    return {"arm": arm, "n": len(accts), "mult": mult, "regions": list(regions),
            "model": model, "rate_cell": (R0 * mult) / max(1, len(regions)),
            "nominal_att_per_s_per_acct": nominal,
            "t_arm": t_arm, "t_on": t_on, "t_end": t_end, "obs_s": obs_s,
            "ramp_s": round(t_on - t_arm, 1), "cool_s": COOL_S, "drain_ok": drain,
            "attempts": tot_att, "ok": tot_ok, "n429": tot_429, "ise": tot_ise,
            "ise_pct": _p429(tot_ise, tot_att),
            "encode_rate_pct": _p429(tot_ise, tot_att),
            "chars": tot_chars,
            "att_per_s": tot_att / span if span else 0,
            "ok_per_s": tot_ok / span if span else 0,
            "chars_per_s": tot_chars / span if span else 0,
            "p429": _p429(tot_429, tot_att),
            "rate_ok_band": rate_ok,
            "lat_p50": _pct(0.5), "lat_p95": _pct(0.95),
            "per_acct": per_acct, "per_acct_region": per_acct_region,
            "region_attr": region_attr,
            "regions_with_429": [r2 for r2 in regions if region_attr[r2]["n429"] > 0],
            "regions_with_ise": [r2 for r2 in regions if region_attr[r2]["ise"] > 0],
            "ise_samples": ise_samples, "ise_usage_scan": usage_scan,
            "series_30s": series,
            "err_mix": dict(sorted(err_mix.items(), key=lambda kv: -kv[1])[:10])}

def run_multi(arm_specs, accts, mult=1.0, regions=None, ramp_s=None, obs_s=None, cool_s=None):
    """arm_specs: [(arm_label, model)] fired concurrently over shared acct set."""
    regions = list(regions or R.REGIONS8)
    ramp_s = RAMP_S if ramp_s is None else int(ramp_s)
    obs_s = OBS_S if obs_s is None else int(obs_s)
    cool_s = COOL_S if cool_s is None else int(cool_s)
    rate = R0 * mult
    rate_cell = rate / max(1, len(regions))
    t_arm = time.time(); t_on = t_arm + ramp_s; t_end = t_on + obs_s
    log("ARM %s start mult=%.4f regions=%d rate_cell=%.4f att/s ramp=%d obs=%d lanes=%d" % (
        ",".join(a for a, _ in arm_specs), mult, len(regions), rate_cell, ramp_s, obs_s, LANES))
    R.PARSE_SUBMIT["fn"] = _submit_hook
    models = sorted(set(m for _, m in arm_specs))
    buckets = {(a, reg, m): Bucket(rate_cell) for a in accts for reg in regions for m in models}
    threads = []
    for arm, model in arm_specs:
        for a in accts:
            for reg in regions:
                for lane in range(LANES):
                    th = threading.Thread(target=lane_worker, args=(
                        a, reg, lane, buckets[(a, reg, model)], arm, model, t_end, t_arm, ramp_s))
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
    outs = []
    for arm, model in arm_specs:
        out = summarize_arm(arm, accts, mult, regions, model, t_arm, t_on, t_end, drain, obs_s)
        R.emit("arm_%s.json" % R.safe_name(arm), out)
        log("ARM %s done: att=%d ok=%d 429=%d chars/s=%.1f p429=%s drain=%s rate_ok=%s" % (
            arm, out["attempts"], out["ok"], out["n429"], out["chars_per_s"],
            out["p429"], out["drain_ok"], out["rate_ok_band"]))
        outs.append(out)
    return outs

def run_arm(arm, accts, mult=1.0, regions=None, model=None, ramp_s=None, obs_s=None, cool_s=None):
    return run_multi([(arm, model or MODEL_OPUS)], accts, mult, regions, ramp_s, obs_s, cool_s)[0]

def run_dual(prefix, accts, mult=1.0, regions=None, ramp_s=None, obs_s=None, cool_s=None):
    return run_multi([(prefix + "_OPUS", MODEL_OPUS), (prefix + "_FABLE", MODEL_FABLE)],
                     accts, mult, regions, ramp_s, obs_s, cool_s)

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
    for th in ths: th.start()
    for th in ths: th.join(timeout=45)
    return out

def _s05_gate(accts, model=MODEL_OPUS, region="us-east-1"):
    res, lock = {}, threading.Lock()
    GATE_ATTEMPTS, GATE_SPACING = 2, 5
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
                              "via": last.get("via"), "err": (last.get("err") or "")[:160],
                              "reqid": last.get("reqid")})
    ths = [threading.Thread(target=work, args=(a,)) for a in accts]
    for th in ths: th.start()
    for th in ths: th.join(timeout=60 + GATE_ATTEMPTS * 15)
    return res

def artifact_authenticity(auth_dir, expected_accts, t0_epoch):
    reasons, rows = [], 0
    for fn in sorted(os.listdir(auth_dir)):
        if not (fn.startswith("fires_") and fn.endswith(".jsonl")):
            continue
        for line in open(os.path.join(auth_dir, fn), encoding="utf-8", errors="replace"):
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
            seen.add(x); out.append(x)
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
        raise SystemExit("CREDS_SHAPE_FATAL n=%d cr=%d type=%s" % (len(accts), len(R.CREDS), type(creds).__name__))
    if not set(my) <= set(accts):
        raise SystemExit("ACCTS_NOT_IN_SECRET %s" % ",".join(my))
    log("CREDS_SHAPE_OK type=%s accts=%d role=%s phase=%s arm=%s cell=%.4f healthy=%s" % (
        type(creds).__name__, len(accts), ROLE, spec_phase, arm_name, CELL, ",".join(HEALTHY5)))
    for fn in list(os.listdir(OUT_DIR)):
        if fn.startswith("fires_") and fn.endswith(".jsonl"):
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
    dev = []
    if not s0_ok:
        dev.append("S0_GATE_FAIL")
    if not s05_ok:
        dev.append("S05_GATE_FAIL")
    t_arm1 = _wait_until(ARM_T0 if ARM_T0 else time.time(), "ARM")
    arms = []
    if arm_name == "F_opus":
        phase_plan = {"F": {"regions": len(R.REGIONS8), "cell": CELL,
                            "ramp": RAMP_S, "obs": OBS_S, "cool": COOL_S,
                            "mult": CELL * len(R.REGIONS8) / R0, "lanes": LANES}}
        a = run_arm("F_opus", my, mult=CELL * len(R.REGIONS8) / R0,
                    regions=list(R.REGIONS8), ramp_s=RAMP_S, obs_s=OBS_S, cool_s=COOL_S)
        if not a.get("rate_ok_band"):
            dev.append("RATE_BAND_F")
        if a.get("attempts", 0) == 0:
            dev.append("ZERO_ATTEMPTS_F")
        arms.append(a)
    elif arm_name == "R_phases":
        phase_plan = {"R1": {"regions": len(HEALTHY5), "cell": R1_CELL,
                             "ramp": R_RAMP, "obs": R_OBS, "cool": R_COOL,
                             "mult": R1_CELL * len(HEALTHY5) / R0, "lanes": LANES},
                      "R2": {"regions": len(HEALTHY5), "cell": R2_CELL,
                             "ramp": R_RAMP, "obs": R_OBS, "cool": R_COOL,
                             "mult": R2_CELL * len(HEALTHY5) / R0, "lanes": LANES}}
        r1 = run_arm("R1_half", my, mult=R1_CELL * len(HEALTHY5) / R0,
                     regions=list(HEALTHY5), ramp_s=R_RAMP, obs_s=R_OBS, cool_s=R_COOL)
        r2 = run_arm("R2_full", my, mult=R2_CELL * len(HEALTHY5) / R0,
                     regions=list(HEALTHY5), ramp_s=R_RAMP, obs_s=R_OBS, cool_s=R_COOL)
        for nm, a in (("R1", r1), ("R2", r2)):
            if not a.get("rate_ok_band"):
                dev.append("RATE_BAND_" + nm)
            if a.get("attempts", 0) == 0:
                dev.append("ZERO_ATTEMPTS_" + nm)
        arms.append(r1); arms.append(r2)
    else:
        raise SystemExit("ARM_FATAL " + arm_name)
    rows, auth_reasons = artifact_authenticity(OUT_DIR, set(my), _T0[0])
    if auth_reasons:
        dev.append("AUTH")
    ise_samples = []
    for a in arms:
        for s2 in (a.get("ise_samples") or []):
            ise_samples.append(dict({"arm": a.get("arm")}, **s2))
        if len(ise_samples) >= 6:
            break
    final = {"tag": TAG, "intent": INTENT, "role": ROLE, "phase": spec_phase,
             "arm_name": arm_name, "accts": my, "cell": CELL, "lanes": LANES,
             "phase_plan": phase_plan, "healthy5": list(HEALTHY5),
             "t0_epoch": _T0[0], "arm_epoch": t_arm1, "arm_t0_env": ARM_T0,
             "gates": {"s0": s0, "s05": {k: {"ok": v["ok"], "status": v["last"].get("status"),
                                              "chars": v["last"].get("chars"),
                                              "via": v["last"].get("via"),
                                              "err": (v["last"].get("err") or "")[:200]}
                                         for k, v in s05.items()},
                       "s0_ok": s0_ok, "s05_ok": s05_ok},
             "arms": arms, "ise_samples": ise_samples,
             "authenticity": {"rows": rows, "reasons": auth_reasons},
             "device_blocked": bool(dev), "dev_reasons": dev,
             "creds_shape": type(creds).__name__, "ts": R.iso()}
    R.emit(FINAL_NAME, final)
    log("FINAL %s role=%s arm=%s device_blocked=%s dev=%s rows=%d" % (
        FINAL_NAME, ROLE, arm_name, final["device_blocked"], ",".join(dev), rows))
    for a in arms:
        log("ARM %s att=%d ok=%d 429=%d ise=%d chars/s=%.1f att/s=%.2f p429=%s ise%%=%s rate_ok=%s" % (
            a.get("arm"), a.get("attempts") or 0, a.get("ok") or 0, a.get("n429") or 0,
            a.get("ise") or 0, a.get("chars_per_s") or 0, a.get("att_per_s") or 0,
            a.get("p429"), a.get("ise_pct"), a.get("rate_ok_band")))
    return 0

# ---------------- dryfire (mock; never calls AWS) ----------------
class _MockOptimizeClient:
    def optimize_prompt(self, input=None, targetModelId=None):
        return {"ResponseMetadata": {"RequestId": "dry-req-%d" % (int(time.time() * 1000) % 1000000)},
                "optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {
                    "textPrompt": {"text": "Z" * 64}}}}]}

def _regress_submit_hook(reg_dir):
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
    rowA = R.fire_head("111111111111", "us-east-1", R.MODEL_OPUS, "REGR-1111-us-1-1",
                       extra={"arm": "REGR", "phase": "obs"})
    errA = str((rowA or {}).get("err") or "")
    if not rowA or rowA.get("status") != "EXC" or "positional argument" not in errA:
        raise SystemExit("REGRESSION_A2_FAIL: " + json.dumps(rowA or {})[:300])
    print("A2_FIRE_HEAD_BUGGY_PATH: status=EXC err=" + errA[:180], flush=True)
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
    global ROLE, PHASE, MY_ACCTS, CELL, ARM_T0, RAMP_S, OBS_S, COOL_S, OUT_DIR, R_RAMP, R_OBS, R_COOL
    if os.environ.get("FRESHCAP_DRYFIRE", "") != "1":
        print("DRYFIRE_SKIP")
        return 0
    R.SYNC_T0 = 0
    base = os.path.join(OUT_DIR, "dry")
    os.makedirs(base, exist_ok=True)
    fake = "111111111111"
    fake_creds = [{"ak": fake, "sk": "s" * 40, "grp": "T"}]
    R.load_creds = lambda: list(fake_creds)
    R.acct_keys = lambda c: [x["ak"] if isinstance(x, dict) else x for x in c]
    R.CREDS = {fake: {"sk": "s" * 40, "grp": "T"}}
    R.precreate_clients = lambda: None
    R.s0 = lambda a: {"acct": a, "ok": True, "account": "111111111111"}

    def _mock_one(acct, region, model, nonce, **kw):
        return {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct,
                "region": region, "status": 200, "chars": 16000, "events": 2,
                "via": "textPrompt", "err": "", "lat": 0.01, "model": model, "nonce": nonce}
    R.fire_one = _mock_one
    reg_dir = os.path.join(base, "reg")
    os.makedirs(reg_dir, exist_ok=True)
    reg = _regress_submit_hook(reg_dir)
    results = {"regression": reg}
    old_env = dict(os.environ)
    try:
        os.environ["FRESHCAP_ARM_T0"] = "0"
        os.environ["FRESHCAP_RAMP"] = "1"
        os.environ["FRESHCAP_OBS"] = "5"
        os.environ["FRESHCAP_COOL"] = "0"
        R.OUT_DIR = os.path.join(base, "main")
        os.makedirs(R.OUT_DIR, exist_ok=True)
        ROLE, PHASE, MY_ACCTS, CELL, ARM_T0 = "M_DRY", "F", [fake], 0.7425, 0
        RAMP_S, OBS_S, COOL_S = 1, 5, 0
        R_RAMP, R_OBS, R_COOL = 1, 3, 0
        OUT_DIR = R.OUT_DIR
        ROLE_SPEC["M_DRY"] = ("F", [fake], "F_opus")
        fire_main()
        fin = json.load(open(os.path.join(OUT_DIR, FINAL_NAME)))
        results["main"] = {"device_blocked": fin["device_blocked"], "reasons": fin["dev_reasons"],
                           "rows": fin["authenticity"]["rows"],
                           "arms": [{"arm": x["arm"], "att": x["attempts"], "ok": x["ok"],
                                     "chars/s": x["chars_per_s"], "rate_ok": x["rate_ok_band"]}
                                    for x in fin["arms"]]}
        if fin["device_blocked"]:
            raise SystemExit("DRYFIRE_DEVICE_BLOCKED %s" % fin["dev_reasons"])
        for x in fin["arms"]:
            if x["ok"] <= 0 or (x["chars_per_s"] or 0) <= 0:
                raise SystemExit("DRYFIRE_ZERO_CHARS %s" % x["arm"])
        # role R two-phase shape (mock)
        ROLE, PHASE, MY_ACCTS = "M_DRY_R", "R", [fake]
        ROLE_SPEC["M_DRY_R"] = ("R", [fake], "R_phases")
        R.OUT_DIR = os.path.join(base, "mainR"); os.makedirs(R.OUT_DIR, exist_ok=True); OUT_DIR = R.OUT_DIR
        fire_main()
        finR = json.load(open(os.path.join(OUT_DIR, FINAL_NAME)))
        results["mainR"] = {"device_blocked": finR["device_blocked"], "reasons": finR["dev_reasons"],
                            "rows": finR["authenticity"]["rows"],
                            "arms": [{"arm": x["arm"], "att": x["attempts"], "ok": x["ok"]}
                                     for x in finR["arms"]]}
        if finR["device_blocked"] or len(finR["arms"]) != 2:
            raise SystemExit("DRYFIRE_R_FAIL %s" % finR["dev_reasons"])
        for x in finR["arms"]:
            if x["ok"] <= 0:
                raise SystemExit("DRYFIRE_R_ZERO %s" % x["arm"])
    finally:
        os.environ.clear(); os.environ.update(old_env)
    neg_dir = os.path.join(base, "neg"); os.makedirs(neg_dir, exist_ok=True)
    with open(os.path.join(neg_dir, "fires_neg.jsonl"), "w") as f:
        f.write(json.dumps({"acct": fake, "nonce": "dry-1", "t_epoch": time.time(),
                            "status": 200, "chars": 16000}) + "\n")
    rows, reasons = artifact_authenticity(neg_dir, {fake}, time.time())
    if not any(x.startswith("dry_nonce") for x in reasons):
        raise SystemExit("DRYFIRE_NEG_REGRESSION_FAIL %s" % reasons)
    pos_dir = os.path.join(base, "pos"); os.makedirs(pos_dir, exist_ok=True)
    with open(os.path.join(pos_dir, "fires_pos.jsonl"), "w") as f:
        f.write(json.dumps({"acct": fake, "nonce": "M_DRY-1111-us-1-123", "t_epoch": time.time(),
                            "status": 200, "chars": 16000}) + "\n")
    rows2, reasons2 = artifact_authenticity(pos_dir, {fake}, time.time())
    if reasons2:
        raise SystemExit("DRYFIRE_POS_REGRESSION_FAIL %s" % reasons2)
    print("DRYFIRE_ALL_PASS " + json.dumps(results, sort_keys=True), flush=True)
    return 0

def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "wait"
    if cmd == "wait":
        R.wait_phase(); return 0
    if cmd == "preflight":
        R.preflight(); return 0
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
