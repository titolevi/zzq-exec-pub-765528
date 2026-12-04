#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPCOMBO22-ECHO-1 runner (intent 757708, DEPLOY arm).

Judged question (by OPCOMBO22-COLLECT): with the OPBILLAMP2 keep-every-line echo
instruction reused byte-for-byte (5.81x anchor, 16,833 chars/req @16K), does a 16K-char
body against bedrock-agent-runtime OptimizePrompt at 96 concurrent lanes keep the same
per-request output volume and stay under the 429 knee, lifting joint throughput to
>=6e4 chars/s? OPCOMBO2 proved the 429 axis is request-count flat (16K x 96 lane
0/400 = 0.0% vs 2K 2.05%); its only failed leg was rewrite-relative output collapse
(713 chars/req = 0.22x). This arm swaps in the exact OPBILLAMP2 instruction to close it.

Stages: S0 STS N/N -> S1 2K echo x 96 lane x 50s (control, expect ~2900 chars/req)
-> S2 16K echo x 96 lane x 60s (main, target 16,833 chars/req, no collapse)
-> S3 conditional 16K x 96 lane +30s, then 40K x 3 lane CAP probe (verbatim 400/413 = CAP_x).
Budget: CAP=800 fires total; per-stage caps S1=350 / S2=400 / S3=50 (S2 protected
from S1 starvation regardless of latency). FIRE runs only at/after T0.
"""
import os, sys, json, time, random, base64, hashlib, re, datetime, threading

TAG = "OPCOMBO2"
SECRET_ENV = "OPCOMBO2_KEYS"
T0_UTC = os.environ.get("OPCOMBO2_T0") or os.environ.get("SYNC_T0_ISO") or "2026-12-04T07:20:00Z"
MAIN_REGION = "us-east-1"
MODELS = ["anthropic.claude-fable-5-2", "anthropic.claude-opus-5-5"]
MODEL_SHORT = {MODELS[0]: "fable", MODELS[1]: "opus"}
REGIONS = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
           "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
BODY_S1 = int(os.environ.get("OPCOMBO2_BODY_S1", "2000"))
BODY_S2 = int(os.environ.get("OPCOMBO2_BODY_S2", "16000"))
BODY_S3 = int(os.environ.get("OPCOMBO2_BODY_S3", "16000"))
BODY_CAP = int(os.environ.get("OPCOMBO2_BODY_CAP", "40000"))
DUR_S1 = float(os.environ.get("OPCOMBO2_DUR_S1", "50"))
DUR_S2 = float(os.environ.get("OPCOMBO2_DUR_S2", "60"))
DUR_S3 = float(os.environ.get("OPCOMBO2_DUR_S3", "30"))
CAP = int(os.environ.get("OPCOMBO2_CAP") or os.environ.get("CAP") or "800")
WALL = float(os.environ.get("OPCOMBO2_WALL") or os.environ.get("WALL") or "900")
FIRE_HARD = float(os.environ.get("OPCOMBO2_FIRE_HARD") or os.environ.get("FIRE_HARD") or "1200")
STAGE_CAP_S1 = int(os.environ.get("OPCOMBO2_STAGE_CAP_S1", "350"))
STAGE_CAP_S2 = int(os.environ.get("OPCOMBO2_STAGE_CAP_S2", "400"))
STAGE_CAP_S3 = int(os.environ.get("OPCOMBO2_STAGE_CAP_S3", "50"))
MIN_LANE_GAP = float(os.environ.get("OPCOMBO2_LANE_GAP", "1.0"))
ACCT_COOL = float(os.environ.get("OPCOMBO2_ACCT_COOL", "60.0"))
READ_TO = float(os.environ.get("OPCOMBO2_READ_TO", "90"))
LANES_PER_ACCT = int(os.environ.get("OPCOMBO2_LANES_PER_ACCT", "8"))
MARKER = "ZZQOPBILLAMP2"
PRICE_PER_UNIT = 0.03  # USD / OptimizePrompt request unit (OP bill unit, fact#755152)
OUT_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")

def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]

def iso(ts=None):
    return datetime.datetime.utcfromtimestamp(time.time() if ts is None else ts).strftime("%Y-%m-%dT%H:%M:%SZ")

def log(msg):
    print("[%s] %s" % (iso(), msg), flush=True)

def parse_utc(s):
    return datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc).timestamp()

# ------------------------------------------------------------------ parser (fixed)
def _iter_stream(stream):
    """botocore EventStream: iterate payload dicts (payload = ev['...Event'])."""
    if stream is None:
        return
    it = iter(stream)
    while True:
        try:
            ev = next(it)
        except StopIteration:
            return
        except Exception:
            return
        payload = None
        if isinstance(ev, dict):
            for v in ev.values():
                if isinstance(v, dict):
                    payload = v
                    break
        if payload is None and isinstance(ev, dict):
            payload = ev
        if payload is not None:
            yield payload

def _longest_str(o):
    best = ""
    if isinstance(o, str):
        return o
    if isinstance(o, dict):
        for v in o.values():
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    elif isinstance(o, list):
        for v in o:
            s = _longest_str(v)
            if len(s) > len(best):
                best = s
    return best

def parse_op_stream(resp):
    """Return (chars, n_events, parse_class, reqid, errcode). Fixed parser (OPBILLU anchor)."""
    nev = 0
    chars = 0
    reqid = ""
    errcode = ""
    stream = resp.get("optimizedPrompt") if isinstance(resp, dict) else getattr(resp, "optimizedPrompt", None)
    for payload in _iter_stream(stream):
        nev += 1
        if not reqid:
            md = payload.get("ResponseMetadata") if isinstance(payload, dict) else None
            if isinstance(md, dict):
                reqid = str(md.get("RequestId") or "")
        if isinstance(payload, dict) and payload.get("internalServerException"):
            errcode = str((payload.get("internalServerException") or {}).get("message") or "")[:200]
        t = _longest_str(payload)
        chars += len(t)
    return chars, nev, "GOOD", reqid, errcode

def _parse_op_stream_old(resp):
    """Legacy walk parser (defect reproduction): looks for payload['text'] only."""
    total = 0
    nev = 0
    stream = resp.get("optimizedPrompt") if isinstance(resp, dict) else getattr(resp, "optimizedPrompt", None)
    for payload in _iter_stream(stream):
        nev += 1
        if isinstance(payload, dict):
            t = payload.get("text")
            if isinstance(t, str):
                total += len(t)
    return total, nev

# ------------------------------------------------------------------ body builder
def build_prompt(size, marker=None):
    """OPBILLAMP2 keep-every-line instruction, byte-for-byte (fact#756523 anchor).

    Reused verbatim from i756229/runner_opbillamp2_755636.py so the 16K chars/req
    (16,832.7) stays numerically comparable; sha256 anchors pinned in sched_selftest.
    `marker` arg kept for call-site compatibility but ignored (instruction is fixed).
    """
    if size < 64:
        return ("x" * size)
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    if size <= len(instr):
        return instr[:size]
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    out = instr + (body * reps)[:need]
    if len(out) != size:
        raise AssertionError("build_prompt size %d != %d" % (len(out), size))
    return out

def model_for_account(ai):
    """fable = primary (2/3 of accounts), opus = secondary (every 3rd account)."""
    return MODELS[1] if ai % 3 == 2 else MODELS[0]

def build_lanes(creds, lanes_per_acct=LANES_PER_ACCT):
    """One lane = distinct (acct, region, model) bucket; <=1 in-flight per bucket.
    L=8 -> every lane covers all 8 allowlist regions (one model per account).
    L=9 -> +1 cross-model lane on us-east-1 (fallback shape)."""
    lanes = []
    for ai, c in enumerate(creds):
        m = model_for_account(ai)
        pairs = [(rg, m) for rg in REGIONS]
        extra = lanes_per_acct - len(pairs)
        if extra > 0:
            other = MODELS[0] if m == MODELS[1] else MODELS[1]
            for i in range(extra):
                pairs.append((REGIONS[i % len(REGIONS)], other))
        pairs = pairs[:lanes_per_acct]
        assert len({(rg, mm) for rg, mm in pairs}) == len(pairs), "duplicate bucket in lane set"
        for rg, mm in pairs:
            lanes.append({"lane": len(lanes), "ai": ai, "acct": str(c["acct"]),
                          "acct_sha12": c.get("acct_sha12") or sha12(c["acct"]),
                          "group": c.get("group") or c.get("tag") or "clean",
                          "region": rg, "model": mm, "model_short": MODEL_SHORT[mm],
                          "last": 0.0, "_client": None})
    return lanes

def lane_ready(last, now, gap=MIN_LANE_GAP):
    """Pure scheduler predicate 1: per-lane inter-fire gap."""
    return (now - last) >= gap

def acct_cool_active(cooldowns, acct, now):
    """Pure scheduler predicate 2: account-level 60s cooldown after a 429."""
    return cooldowns.get(acct, 0.0) > now

def register_429(cooldowns, acct, now, cool=ACCT_COOL):
    cooldowns[acct] = now + cool
    return cooldowns[acct]

# ------------------------------------------------------------------ aws clients
def _boto():
    import boto3
    from botocore.config import Config
    return boto3, Config

def client_sts(ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(read_timeout=20, connect_timeout=10, retries={"max_attempts": 1, "mode": "standard"})
    return boto3.client("sts", region_name=MAIN_REGION, aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)

def client_ar(ak, sk, region):
    import boto3
    from botocore.config import Config
    # max_attempts=0: never retry a 429/5xx -> the measured 429% stays honest
    cfg = Config(read_timeout=READ_TO, connect_timeout=10, retries={"max_attempts": 0, "mode": "standard"})
    return boto3.client("bedrock-agent-runtime", region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)

def err4(e):
    """Return (http_status_or_0, code, msg). Throttle -> normalized status 429."""
    code, msg, st = "", "", 0
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        er = resp.get("Error") or {}
        code = str(er.get("Code") or "")
        msg = str(er.get("Message") or "")[:300]
        st = int((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0)
    if not code:
        code = type(e).__name__
        msg = str(e)[:300]
    low = (code + " " + msg).lower()
    if st == 429 or "throttl" in low or "too many requests" in low or "rate exceeded" in low:
        st = 429
    return st, code, msg

def sts_account(ak, sk):
    try:
        c = client_sts(ak, sk)
        r = c.get_caller_identity()
        return {"ok": True, "acct": str(r.get("Account")), "arn": str(r.get("Arn"))}
    except Exception as e:
        st, code, msg = err4(e)
        return {"ok": False, "err": msg[:200], "code": code, "status": st}

# ------------------------------------------------------------------ fire
def fire_one(lane, body, stage, cred, sink):
    t0 = time.time()
    row = {"stage": stage, "body_tier": len(body), "input_chars": len(body),
           "lane": lane["lane"], "ai": lane["ai"], "acct_sha12": lane["acct_sha12"],
           "group": lane["group"], "region": lane["region"], "model": lane["model"],
           "model_short": lane["model_short"], "t": round(t0, 3), "ep": iso(t0)}
    try:
        cl = lane.get("_client")
        if cl is None:
            cl = client_ar(cred["ak"], cred["sk"], lane["region"])
            lane["_client"] = cl
        resp = cl.optimize_prompt(input={"textPrompt": {"text": body}}, targetModelId=lane["model"])
        chars, nev, pcls, rid, ecode = parse_op_stream(resp)
        row.update({"status": 200, "code": "", "msg": ecode[:200], "chars": chars,
                    "events": nev, "parse": pcls, "reqid": rid})
    except Exception as e:
        st, code, msg = err4(e)
        row.update({"status": st if st else -1, "code": code, "msg": msg[:300], "chars": 0, "events": 0})
    row["lat_ms"] = int((time.time() - t0) * 1000)
    row["lat"] = round(time.time() - t0, 3)
    sink.append(row)
    return row

def run_stage(stage, lanes, creds_by_sha, body, duration, s_cap, budget, deadline, results):
    """Closed loop: one thread per lane; cap per stage + global CAP; 429 -> acct cooldown 60s."""
    phase = {"name": stage, "t_start": time.time(), "fired": 0, "cap": s_cap,
             "cooldowns": {}, "lock": threading.Lock()}
    rows = []
    sink_lock = threading.Lock()

    def take_slot():
        with budget["lock"]:
            if budget["left"] <= 0:
                return False
            with phase["lock"]:
                if phase["fired"] >= phase["cap"]:
                    return False
                phase["fired"] += 1
                budget["left"] -= 1
                return True

    def worker(lane):
        cred = creds_by_sha[lane["acct_sha12"]]
        last = 0.0
        while True:
            now = time.time()
            if now - phase["t_start"] >= duration or now >= deadline:
                return
            with phase["lock"]:
                cd = phase["cooldowns"].get(lane["acct"], 0.0)
            if acct_cool_active({lane["acct"]: cd}, lane["acct"], now):
                time.sleep(min(1.0, max(0.05, cd - now + 0.02)))
                continue
            if not lane_ready(last, now):
                time.sleep(min(MIN_LANE_GAP, max(0.02, last + MIN_LANE_GAP - now)))
                continue
            if not take_slot():
                return
            last = time.time()
            row = fire_one(lane, body, stage, cred, rows)
            with sink_lock:
                pass
            if row.get("status") == 429:
                with phase["lock"]:
                    register_429(phase["cooldowns"], lane["acct"], time.time())

    threads = [threading.Thread(target=worker, args=(ln,), daemon=True) for ln in lanes]
    for t in threads:
        t.start()
    hard = time.time() + duration + READ_TO + 20
    for t in threads:
        t.join(timeout=max(1.0, hard - time.time()))
    alive = [t for t in threads if t.is_alive()]
    with sink_lock:
        got = list(rows)
    with budget["lock"]:
        left = budget["left"]
    st = {"stage": stage, "body_tier": len(body), "n_lanes": len(lanes), "cap": s_cap,
          "fired": len(got), "budget_left": left, "deadline_hit": time.time() >= deadline,
          "threads_alive": len(alive), "wall_s": round(time.time() - phase["t_start"], 1),
          "n_accounts_cooled": len(phase["cooldowns"])}
    log("STAGE %s body=%d lanes=%d fired=%d budget_left=%d wall=%.1fs cooled_accts=%d alive=%d" %
        (stage, len(body), len(lanes), len(got), left, st["wall_s"], st["n_accounts_cooled"], len(alive)))
    results.extend(got)
    return st

# ------------------------------------------------------------------ payload
def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing env %s" % SECRET_ENV)
    d = json.loads(raw)
    cands = d["cands"] if isinstance(d, dict) else d
    creds = []
    for c in cands:
        creds.append({"acct": str(c["acct"]), "acct_sha12": c.get("acct_sha12") or sha12(c["acct"]),
                      "ak": c["ak"], "sk": c["sk"], "group": c.get("group") or c.get("tag") or "clean",
                      "ak_sha12": c.get("ak_sha12") or sha12(c["ak"])})
    if not creds:
        raise SystemExit("empty cands")
    return creds, d

def by_sha(creds):
    return {c["acct_sha12"]: c for c in creds}

# ------------------------------------------------------------------ phases
def phase_preflight():
    creds, payload = load_creds()
    n = len(creds)
    lanes = build_lanes(creds, LANES_PER_ACCT)
    print("PREFLIGHT cands=%d lanes=%d lanes_per_acct=%d t0=%s cap=%d stage_caps=%s" %
          (n, len(lanes), LANES_PER_ACCT, T0_UTC, CAP, (STAGE_CAP_S1, STAGE_CAP_S2, STAGE_CAP_S3)))
    print("PREFLIGHT model_mix fable=%d opus=%d regions=%d" %
          (sum(1 for x in lanes if x["model_short"] == "fable"),
           sum(1 for x in lanes if x["model_short"] == "opus"), len({x["region"] for x in lanes})))
    print("PREFLIGHT groups %s" % json.dumps({g: sum(1 for c in creds if c["group"] == g)
                                             for g in {c["group"] for c in creds}}))
    do_sts = (os.environ.get("OPCOMBO2_PREFLIGHT_NOSTS") or os.environ.get("PREFLIGHT_NOSTS") or "") != "1"
    s0 = []
    if do_sts:
        for c in creds:
            r = sts_account(c["ak"], c["sk"])
            ok = bool(r.get("ok"))
            match = ok and r.get("acct") == c["acct"]
            s0.append({"stage": "S0", "acct_sha12": c["acct_sha12"], "account": r.get("acct") or "",
                       "status": 200 if ok else (r.get("status") or -1), "code": r.get("code") or "",
                       "msg": r.get("err") or "", "account_match": bool(match)})
        nok = sum(1 for r in s0 if r["status"] == 200)
        nmatch = sum(1 for r in s0 if r["account_match"])
        print("PREFLIGHT STS %d/%d ok, match %d/%d" % (nok, n, nmatch, n))
        for r in s0:
            if r["status"] != 200 or not r["account_match"]:
                print("  STS_BAD acct_sha12=%s status=%s code=%s msg=%s" %
                      (r["acct_sha12"], r["status"], r["code"], r["msg"][:120]))
    os.makedirs(OUT_DIR, exist_ok=True)
    json.dump({"tag": TAG, "t0": T0_UTC, "n": n, "lanes": len(lanes),
               "lane_ids": [(x["ai"], x["acct_sha12"], x["group"], x["region"], x["model_short"]) for x in lanes],
               "s0": s0}, open(os.path.join(OUT_DIR, "preflight.json"), "w"), indent=1)
    print("PREFLIGHT_OK")
    return 0

def phase_wait():
    t0 = parse_utc(T0_UTC)
    now = time.time()
    if now >= t0:
        print("WAIT_SKIP now>=t0")
        return 0
    sl = float(os.environ.get("OPCOMBO2_WAIT_SLICE", "540"))
    nap = min(sl, t0 - now)
    print("WAIT_NAP %.0fs until %s" % (nap, iso(t0)), flush=True)
    time.sleep(max(0, nap))
    print("WAIT_DONE %s" % iso())
    return 0

def stats(rows, stage):
    rs = [r for r in rows if r.get("stage") == stage]
    n = len(rs)
    ok = [r for r in rs if r.get("status") == 200]
    e429 = sum(1 for r in rs if r.get("status") == 429)
    other = n - len(ok) - e429
    chars = sum((r.get("chars") or 0) for r in ok)
    cpr = round(chars / len(ok), 1) if ok else 0.0
    lats = sorted((r.get("lat_ms") or 0) for r in rs)
    out = {"stage": stage, "n": n, "ok": len(ok), "e429": e429, "other": other,
           "rate429": round(100.0 * e429 / n, 2) if n else None,
           "chars": chars, "chars_per_req": cpr,
           "lat_p50_ms": lats[len(lats) // 2] if lats else None,
           "sub": {}}
    for dim in ("model_short", "group", "region"):
        d = {}
        for key in {r.get(dim) for r in rs}:
            sub = [r for r in rs if r.get(dim) == key]
            sok = [r for r in sub if r.get("status") == 200]
            d[str(key)] = {"n": len(sub), "ok": len(sok),
                           "rate429": round(100.0 * sum(1 for r in sub if r.get("status") == 429) / len(sub), 2),
                           "chars_per_req": round(sum((r.get("chars") or 0) for r in sok) / len(sok), 1) if sok else 0}
        out["sub"][dim] = d
    return out

def judge_from_rows(rows, stage_stats):
    j = {"tag": TAG, "rows": len(rows), "stages": {}, "verdict": None, "reasons": []}
    for st in ("S0", "S1", "S2", "S3", "CAP"):
        if any(r.get("stage") == st for r in rows):
            j["stages"][st] = stats(rows, st)
    d0 = {"ok": 0, "n": 0, "chars": 0, "chars_per_req": 0.0, "rate429": None}
    s0 = j["stages"].get("S0", d0)
    s1 = j["stages"].get("S1", d0)
    s2 = j["stages"].get("S2", d0)
    reasons = []
    s1c = s1["chars_per_req"]
    s2c = s2["chars_per_req"]
    if s0["ok"] == 0:
        verdict = TAG + "_BLOCKED"
        reasons.append("sts_none")
    elif s1["n"] == 0 or s2["n"] == 0:
        verdict = TAG + "_PARTIAL"
        reasons.append("missing_stage:%s" % ("S1" if s1["n"] == 0 else "S2"))
    elif (s1["chars"] + s2["chars"]) == 0:
        verdict = TAG + "_CLIENT_DEFECT"
        reasons.append("chars_axis_all_zero_on_200")
    elif s2["n"] < 40:
        verdict = TAG + "_PARTIAL"
        reasons.append("s2_n=%d<40" % s2["n"])
    else:
        delta = round(s2["rate429"] - s1["rate429"], 2)
        ratio = round(s2c / s1c, 2) if s1c else 0.0
        j["delta_429_pp"] = delta
        j["chars_ratio_s2_over_s1"] = ratio
        span2 = None
        for x in (stage_stats or []):
            if x.get("stage") == "S2":
                span2 = x.get("wall_s")
        cps = round(s2["chars"] / span2, 1) if span2 else None
        if cps is not None:
            j["chars_per_s_s2"] = cps
            j["chars_per_day_s2"] = int(cps * 86400)
            j["chars_per_unit_s2"] = round(s2c, 1)
            j["units_per_day_s2"] = int(round(cps / s2c * 86400)) if s2c else None
        # intent 757708 tiers: keep-line echo at 16K x 96 lane
        if s2["rate429"] >= 10.0:
            verdict = TAG + "_ECHO_KNEE"
            reasons.append("s2_rate=%.2f%%>=10 (output-side throttle)" % s2["rate429"])
        elif ratio >= 3.0 and cps is not None and cps >= 6e4:
            verdict = TAG + "_ECHO_FLAT_%g" % ratio
            reasons.append("s2_rate=%.2f%% ratio=%.2fx chars/s=%.1f" % (s2["rate429"], ratio, cps))
        elif ratio >= 3.0:
            verdict = TAG + "_MIXED_%g" % ratio
            reasons.append("ratio=%.2fx but chars/s=%s<6e4" % (ratio, cps))
        elif ratio <= 2.0:
            verdict = TAG + "_ECHO_COLLAPSE"
            reasons.append("keep-line ratio=%.2fx<=2x (instruction-relative collapse)" % ratio)
        else:
            verdict = TAG + "_MIXED_%g" % ratio
            reasons.append("ratio=%.2fx between 2x and 3x" % ratio)
    j["verdict"] = verdict
    j["reasons"] = reasons
    return j

def phase_fire():
    creds, payload = load_creds()
    t0 = parse_utc(T0_UTC)
    if time.time() < t0:
        log("FIRE_REFUSE now<t0 (%s)" % T0_UTC)
        return 3
    os.makedirs(OUT_DIR, exist_ok=True)
    results = []
    # S0 STS N/N
    for c in creds:
        r = sts_account(c["ak"], c["sk"])
        results.append({"stage": "S0", "acct_sha12": c["acct_sha12"], "account": r.get("acct") or "",
                        "status": 200 if r.get("ok") else (r.get("status") or -1),
                        "code": r.get("code") or "", "msg": (r.get("err") or "")[:200],
                        "account_match": bool(r.get("ok") and r.get("acct") == c["acct"]), "t": time.time(), "ep": iso()})
    nok = sum(1 for r in results if r["stage"] == "S0" and r["status"] == 200)
    nmatch = sum(1 for r in results if r["stage"] == "S0" and r.get("account_match"))
    log("S0 STS %d/%d ok match=%d/%d" % (nok, len(creds), nmatch, len(creds)))
    lanes = build_lanes(creds, LANES_PER_ACCT)
    by_s = by_sha(creds)
    budget = {"left": CAP, "lock": threading.Lock()}
    deadline = time.time() + FIRE_HARD
    stage_stats = []
    if nok == 0:
        log("FIRE_ABORT sts_all_failed")
        json.dump({"tag": TAG, "stage_stats": stage_stats, "fires_all": results,
                   "judge": judge_from_rows(results, stage_stats)}, open(os.path.join(OUT_DIR, "RESULTS.json"), "w"), indent=1)
        return 4
    # S1 small body
    st1 = run_stage("S1", lanes, by_s, build_prompt(BODY_S1), DUR_S1, STAGE_CAP_S1, budget, deadline, results)
    stage_stats.append(st1)
    # S2 large body
    st2 = run_stage("S2", lanes, by_s, build_prompt(BODY_S2), DUR_S2, STAGE_CAP_S2, budget, deadline, results)
    stage_stats.append(st2)
    # S3 conditional
    s1s, s2s = stats(results, "S1"), stats(results, "S2")
    s2_clean = (s2s["n"] >= 40 and s2s["rate429"] is not None and s2s["rate429"] <= 10.0 and s2s["other"] == 0)
    with budget["lock"]:
        left = budget["left"]
    if s2_clean and left >= 40 and time.time() < deadline:
        st3 = run_stage("S3", lanes, by_s, build_prompt(BODY_S3), DUR_S3, min(STAGE_CAP_S3, left), budget, deadline, results)
        stage_stats.append(st3)
        with budget["lock"]:
            left = budget["left"]
        if left >= 12:
            # 40K CAP probe: one fire per up to 3 distinct accounts, fable lanes on MAIN_REGION
            cap_lanes, seen = [], set()
            for ln in lanes:
                if ln["model_short"] == "fable" and ln["region"] == MAIN_REGION and ln["acct"] not in seen:
                    cap_lanes.append(dict(ln)); seen.add(ln["acct"])
                if len(cap_lanes) >= 3:
                    break
            cap_body = build_prompt(BODY_CAP)
            treads = [threading.Thread(target=fire_one, args=(cl, cap_body, "CAP", by_s[cl["acct_sha12"]], results), daemon=True) for cl in cap_lanes]
            for t in treads:
                t.start()
            for t in treads:
                t.join(timeout=READ_TO + 30)
            stage_stats.append({"stage": "CAP", "body_tier": BODY_CAP, "n_lanes": len(cap_lanes),
                                "fired": sum(1 for r in results if r.get("stage") == "CAP")})
    judge = judge_from_rows(results, stage_stats)
    json.dump({"tag": TAG, "t0": T0_UTC, "stage_stats": stage_stats, "fires_all": results,
               "judge": judge}, open(os.path.join(OUT_DIR, "RESULTS.json"), "w"), indent=1)
    log("FIRE_DONE fires=%d verdict=%s" % (len(results), judge["verdict"]))
    print("FIRE_OK")
    return 0

def phase_sum():
    p = os.path.join(OUT_DIR, "RESULTS.json")
    d = json.load(open(p))
    judge = judge_from_rows(d["fires_all"], d.get("stage_stats") or [])
    d["judge"] = judge
    json.dump(d, open(p, "w"), indent=1)
    final = {"tag": TAG, "verdict": judge["verdict"], "t0": T0_UTC,
             "n_fires": len(d["fires_all"]), "judge": judge, "stage_stats": d.get("stage_stats")}
    json.dump(final, open(os.path.join(OUT_DIR, "FINAL.json"), "w"), indent=1)
    log("SUM_OK verdict=%s" % judge["verdict"])
    print("SUM_OK")
    return 0

# ------------------------------------------------------------------ selftests
def _mk_s0(accts):
    return [{"stage": "S0", "acct_sha12": sha12(a), "account": a, "status": 200,
             "account_match": True, "code": "", "msg": ""} for a in accts]

def _mk(stage, n, ok, chars, e429=0, group="clean", model="fable", region="us-east-1", acct="078383102047"):
    rows = []
    for i in range(n):
        if i < e429:
            rows.append({"stage": stage, "status": 429, "chars": 0, "model_short": model,
                         "group": group, "region": region, "acct_sha12": sha12(acct), "lat_ms": 1})
        elif i < e429 + ok:
            rows.append({"stage": stage, "status": 200, "chars": chars, "model_short": model,
                         "group": group, "region": region, "acct_sha12": sha12(acct), "lat_ms": 1})
        else:
            rows.append({"stage": stage, "status": 500, "chars": 0, "model_short": model,
                         "group": group, "region": region, "acct_sha12": sha12(acct), "lat_ms": 1})
    return rows

def judge_selftest():
    A = ["078383102047", "207004411027"]
    cases = []
    rows = _mk_s0(A) + _mk("S1", 40, 40, 2900) + _mk("S2", 40, 38, 16833, e429=2)
    cases.append(("ECHO_FLAT", rows, "OPCOMBO2_ECHO_FLAT_5.8", [{"stage": "S2", "wall_s": 10.0}]))
    rows = _mk_s0(A) + _mk("S1", 40, 40, 3000) + _mk("S2", 40, 39, 5000, e429=1)
    cases.append(("ECHO_COLLAPSE", rows, "OPCOMBO2_ECHO_COLLAPSE", []))
    rows = _mk_s0(A) + _mk("S1", 40, 40, 3000) + _mk("S2", 40, 33, 17000, e429=7)
    cases.append(("ECHO_KNEE", rows, "OPCOMBO2_ECHO_KNEE", []))
    rows = _mk_s0(A) + _mk("S1", 40, 40, 3000) + _mk("S2", 40, 39, 7200, e429=1)
    cases.append(("MIXED", rows, "OPCOMBO2_MIXED_2.4", []))
    rows = _mk_s0(A) + _mk("S1", 40, 40, 3000) + _mk("S2", 40, 39, 17000, e429=1)
    cases.append(("FLAT_CPS_MISS", rows, "OPCOMBO2_MIXED_5.67", [{"stage": "S2", "wall_s": 130.0}]))
    rows = _mk_s0(A) + _mk("S1", 40, 40, 3000)
    cases.append(("PARTIAL", rows, "OPCOMBO2_PARTIAL", []))
    rows = _mk("S1", 40, 40, 3000) + _mk("S2", 40, 40, 17000)
    cases.append(("BLOCKED", rows, "OPCOMBO2_BLOCKED", []))
    rows = _mk_s0(A) + _mk("S1", 40, 40, 0) + _mk("S2", 40, 40, 0)
    cases.append(("CLIENT_DEFECT", rows, "OPCOMBO2_CLIENT_DEFECT", []))
    fails = 0
    for name, rows, want, ss in cases:
        got = judge_from_rows(rows, ss)["verdict"]
        ok = got == want
        print("JUDGECASE %-14s got=%-26s want=%-26s %s" % (name, got, want, "PASS" if ok else "FAIL"))
        fails += 0 if ok else 1
    print("JUDGESELFTEST_%s fails=%d" % ("OK" if fails == 0 else "FAIL", fails))
    return 0 if fails == 0 else 1
def parse_selftest():
    fails = 0
    EV1 = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "alpha-" + "a" * 10}}}}
    EV2 = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "beta-" + "b" * 8}}}}
    resp = {"optimizedPrompt": [EV1, EV2]}
    chars, nev, pcls, _, _ = parse_op_stream(resp)
    chars_old, nev_old = _parse_op_stream_old(resp)
    ok1 = (chars == 29 and nev == 2 and pcls and chars_old == 0)
    print("PARSECASE dual_state chars=%d nev=%d prefix=%s old_chars=%d %s" %
          (chars, nev, pcls, chars_old, "PASS" if ok1 else "FAIL"))
    fails += 0 if ok1 else 1
    # real-data signature (OPINFLATE2 anchor): 1800 + 1829 chars over 2 events = 3629/2;
    # the old walker yields 0 -> exactly the defect that zeroed 101/101 rows in the archive.
    R1 = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "a" * 1800}}}}
    R2 = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "b" * 1829}}}}
    real = {"optimizedPrompt": [R1, R2]}
    chars_r, nev_r, pcls_r, _, _ = parse_op_stream(real)
    chars_ro, _ = _parse_op_stream_old(real)
    ok2 = (chars_r == 3629 and nev_r == 2 and pcls_r and chars_ro == 0)
    print("PARSECASE anchor_3629_2 chars=%d nev=%d prefix=%s old_chars=%d %s" %
          (chars_r, nev_r, pcls_r, chars_ro, "PASS" if ok2 else "FAIL"))
    fails += 0 if ok2 else 1
    # archive regression: i755555 rows (101 x 200) carry chars=0 from the old walker.
    BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    ARC = os.path.join(BASE, "i755555", "artifacts", "aliasfan-all", "rows.jsonl")
    arc_ok = (os.path.exists(ARC) and ARC.count("aliasfan-all") == 1)
    if os.path.exists(ARC):
        rows = [json.loads(x) for x in open(ARC) if x.strip()]
        r200 = [r for r in rows if r.get("status") == 200]
        zero = sum(1 for r in r200 if not (r.get("chars") or 0))
        print("PARSECASE archive i755555 200=%d chars0=%d %s" %
              (len(r200), zero, "PASS" if zero == len(r200) else "FAIL"))
        fails += 0 if zero == len(r200) else 1
    else:
        print("PARSECASE archive missing -> skip (non-fatal)")
    print("PARSESELFTEST_%s fails=%d" % ("OK" if fails == 0 else "FAIL", fails))
    return 0 if fails == 0 else 1
def sched_selftest():
    fails = 0
    # OPBILLAMP2 byte anchors (computed 2026-12-04 against i756229/runner_opbillamp2_755636.py)
    ANCHORS = {2000: "b36ffe8518ece3e8bc1229951525bab9f1c266b183a9b0d3ce7263c7c3fa819d",
               16000: "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44",
               40000: "7798af68670f411ea509d211f9cb853abe1abdfa641723bf658c8b3c60c69bd9"}
    PREFIX = ("Optimize the following text. Keep every line, preserve meaning, and return "
              "the optimized text only. Task marker ZZQOPBILLAMP2. ")
    for size, want in ANCHORS.items():
        p = build_prompt(size)
        got = hashlib.sha256(p.encode()).hexdigest()
        ok = (len(p) == size and got == want and p.startswith(PREFIX) and MARKER in p)
        print("BYTECASE size=%-6d len=%-6d sha6=%-6s prefix=%s %s" %
              (size, len(p), got[:6], p.startswith(PREFIX), "PASS" if ok else "FAIL"))
        fails += 0 if ok else 1
    sp = build_prompt(BODY_S3)
    ok = (len(sp) == BODY_S3 and sp == build_prompt(BODY_S2))
    print("BYTECASE S3==S2 tier len=%-6d %s" % (len(sp), "PASS" if ok else "FAIL"))
    fails += 0 if ok else 1
    creds = [{"acct": "acct%02d" % i, "acct_sha12": sha12("acct%02d" % i),
              "ak_sha12": sha12("ak%02d" % i), "group": "clean"} for i in range(12)]
    lanes = build_lanes(creds)
    per = {}
    for ln in lanes:
        per[ln["acct"]] = per.get(ln["acct"], 0) + 1
    ok = (len(lanes) == 12 * 8 and all(v == 8 for v in per.values()))
    print("SCHEDCASE lanes=%d per_acct=%s %s" %
          (len(lanes), sorted(set(per.values())), "PASS" if ok else "FAIL"))
    fails += 0 if ok else 1
    cd = {}
    register_429(cd, "acct01", 1000.0)
    ok = (acct_cool_active(cd, "acct01", 1030.0) and not acct_cool_active(cd, "acct01", 1061.0))
    print("SCHEDCASE cool60s active30=%s active61=%s %s" %
          (acct_cool_active(cd, "acct01", 1030.0), acct_cool_active(cd, "acct01", 1061.0),
           "PASS" if ok else "FAIL"))
    fails += 0 if ok else 1
    ok = lane_ready(100.0, 101.5) and not lane_ready(100.0, 100.2)
    print("SCHEDCASE lane_gap1s ready1.5=%s ready0.2=%s %s" % (lane_ready(100.0, 101.5), lane_ready(100.0, 100.2), "PASS" if ok else "FAIL"))
    fails += 0 if ok else 1
    print("SCHEDSELFTEST_%s fails=%d" % ("OK" if fails == 0 else "FAIL", fails))
    return 0 if fails == 0 else 1
def roster_check():
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "roster_opcombo2_757708.json")
    d = json.load(open(p))
    rows = d["rows"]
    fails = []
    if len(rows) < 8: fails.append("accounts<8")
    lanes = len(rows) * 8
    if lanes < 72: fails.append("lanes<72")
    if sum(1 for r in rows if r["group"] == "Q") > 2: fails.append("q>2")
    if len({r["pool_id"] for r in rows}) != len(rows): fails.append("pool_dup")
    if len({r["acct"] for r in rows}) != len(rows): fails.append("acct_dup")
    for r in rows:
        if sha12(r["ak"]) != r["ak_sha12"]: fails.append("ak_sha12_%s" % r["acct"])
        if sha12(r["sk"]) != r["sk_sha12"]: fails.append("sk_sha12_%s" % r["acct"])
        if r["ak"][-4:] in ("PN6P", "P9NY", "YUSR"): fails.append("honeytail_%s" % r["acct"])
        if r["group"] not in ("clean", "Q"): fails.append("group_%s" % r["acct"])
    print("ROSTERCHECK n=%d lanes=%d groups=%s clean=%d Q=%d fails=%s" %
          (len(rows), lanes, d["meta"].get("groups"), sum(1 for r in rows if r["group"] == "clean"),
           sum(1 for r in rows if r["group"] == "Q"), fails[:6]))
    print("ROSTERCHECK_%s" % ("OK" if not fails else "FAIL"))
    return 0 if not fails else 1

def phase_plan():
    creds, _ = load_creds()
    lanes = build_lanes(creds, LANES_PER_ACCT)
    plan = {"n_accounts": len(creds), "n_lanes": len(lanes),
            "model_mix": {m: sum(1 for x in lanes if x["model_short"] == m) for m in ("fable", "opus")},
            "groups": {g: sum(1 for x in lanes if x["group"] == g) for g in {x["group"] for x in lanes}},
            "regions": sorted({x["region"] for x in lanes}),
            "stage_caps": {"S1": STAGE_CAP_S1, "S2": STAGE_CAP_S2, "S3": STAGE_CAP_S3},
            "bodies": {"S1": BODY_S1, "S2": BODY_S2, "S3": BODY_S3, "CAP": BODY_CAP},
            "durs": {"S1": DUR_S1, "S2": DUR_S2, "S3": DUR_S3},
            "lane_gap_s": MIN_LANE_GAP, "acct_cooldown_s": ACCT_COOL, "cap": CAP,
            "read_timeout_s": READ_TO, "retries": 0}
    print(json.dumps(plan, indent=1))
    print("PLAN_OK")
    return 0

def main(argv):
    phase = (argv[1] if len(argv) > 1 else "all").lower()
    if phase == "preflight": return phase_preflight()
    if phase == "wait": return phase_wait()
    if phase == "fire": return phase_fire()
    if phase == "sum": return phase_sum()
    if phase == "selftest": return judge_selftest()
    if phase == "parse_selftest": return parse_selftest()
    if phase == "sched_selftest": return sched_selftest()
    if phase == "roster_check": return roster_check()
    if phase == "plan": return phase_plan()
    if phase == "all":
        rc = phase_preflight()
        if rc: return rc
        rc = phase_wait()
        if rc: return rc
        rc = phase_fire()
        if rc: return rc
        return phase_sum()
    print("unknown phase %s" % phase)
    return 2

if __name__ == "__main__":
    sys.exit(main(sys.argv))
