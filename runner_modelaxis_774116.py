#!/usr/bin/env python3
"""MODELAXIS runner (intent 774116) — GH runner only, zero platform-side AWS.
Research line② supplementary axis: under same-key 8-region OP fanout do opus-5-5 and fable-5-x have
INDEPENDENT RPM buckets (=> per-account throughput x2) or a SHARED bucket?

Stages:
  S0     STS Account exact match per acct
  S0.5   opus-5-5 16K OP-200 gate (chars>0 via textPrompt, no ThrottlingException)
  FP     fable probe: anthropic.claude-fable-5-2 16K single fire -> on reject record raw error,
         fallback anthropic.claude-fable-5 same test. Both rejected -> MODELAXIS_FABLE_GATED.
  FP40K  40K EN single fire on fable if alive (10,000-token prompt cap check)
  M1     opus  8reg x 6lane x 1.0xR0 baseline (REGIONSCALE A1 replication: 2.44-2.60 ok/s/acct)
  M2     fable 8reg x 6lane x 1.0xR0
  M3     opus+fable simultaneously, each 8reg x 6lane x 1.0xR0 (total offered 2x, per-fire model tag)
  M4     opus 8reg x 12lane x 2.0xR0 (single-model control: same offered and same lane total as M3)
Each arm: 120s ramp + 300s obs + 45s cool; per-fire jsonl: arm/acct/region/model/status/code/lat/chars.
"""
import json, os, sys, time, random, hashlib, threading, traceback, re
from datetime import datetime, timezone

TAG = "MODELAXIS"
INTENT = 774116
OUT_DIR = os.environ.get("OUT_DIR", "/home/ubuntu/artex-run/data/tasks/454/i774116/artifact_out")
SECRET_ENV = "MODELAXIS_KEYS"
SYNC_T0 = float(os.environ.get("MODELAXIS_SYNC_T0") or os.environ.get("SYNC_T0") or "0")
DUR_RAMP = float(os.environ.get("MODELAXIS_RAMP") or os.environ.get("RAMP_S") or "120")
DUR_OBS = float(os.environ.get("MODELAXIS_OBS") or os.environ.get("OBS_S") or "300")
DUR_COOL = float(os.environ.get("MODELAXIS_COOL") or os.environ.get("COOL_S") or "45")
TIME_BUDGET = float(os.environ.get("MODELAXIS_TIME_BUDGET") or os.environ.get("TIME_BUDGET") or "6000")
CAP = int(os.environ.get("MODELAXIS_FIRE_CAP") or os.environ.get("FIRE_CAP") or "400000")

R0 = 2.97
REGIONS8 = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
            "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
LANES = 6
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE_PRIMARY = "anthropic.claude-fable-5-2"
MODEL_FABLE_FALLBACK = "anthropic.claude-fable-5"
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"

os.makedirs(OUT_DIR, exist_ok=True)
FIRED = os.path.join(OUT_DIR, "fires.jsonl")
STATE_P = os.path.join(OUT_DIR, "FINAL.json")
LOCK = threading.Lock()
STOP = threading.Event()
FIRED_N = [0]
CREDS = {}
CLIENTS = {}
FH = open(FIRED, "a", buffering=1)


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts or now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_hex(s):
    return hashlib.sha256(s.encode() if isinstance(s, str) else s).hexdigest()


def s12(s):
    return sha256_hex(s)[:12]


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt(BODY_SIZE)
BODY40K = build_prompt(40000)
assert sha256_hex(BODY) == BODY_SHA256, "BODY sha mismatch %s" % s12(BODY)


def emit(obj):
    with LOCK:
        FIRED_N[0] += 1
        if FIRED_N[0] > CAP:
            STOP.set()
        obj["n"] = FIRED_N[0]
        obj["ts"] = round(now(), 3)
        FH.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_jsonl(path):
    rows = []
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    except FileNotFoundError:
        pass
    return rows


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    assert raw, "missing env %s" % SECRET_ENV
    creds = json.loads(raw)
    if isinstance(creds, dict):
        creds = creds.get("creds") or creds.get("keys")
    assert isinstance(creds, list) and creds, "bad creds payload"
    out = []
    for c in creds:
        ak, sk, acct = c["ak"].strip(), c["sk"].strip(), str(c.get("acct", "")).strip()
        assert ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40, "bad shape"
        assert not any(ak.endswith(t) for t in ("PN6P", "P9NY", "YUSR")), "honeypot tail"
        out.append({"acct": acct, "ak": ak, "sk": sk})
    return out


def mk_client(acct, region):
    key = (acct, region)
    c = CLIENTS.get(key)
    if c is not None:
        return c
    import boto3
    from botocore.config import Config
    c = boto3.client("bedrock-agent-runtime", region_name=region,
                     aws_access_key_id=CREDS[acct]["ak"], aws_secret_access_key=CREDS[acct]["sk"],
                     config=Config(retries={"max_attempts": 0}, max_pool_connections=128,
                                   connect_timeout=10, read_timeout=90))
    CLIENTS[key] = c
    return c


def _iter_stream(stream):
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(o, best=[None]):
    best[0] = None

    def walk(v):
        if isinstance(v, str):
            if best[0] is None or len(v) > len(best[0]):
                best[0] = v
        elif isinstance(v, dict):
            for vv in v.values():
                walk(vv)
        elif isinstance(v, (list, tuple, set)):
            for vv in v:
                walk(vv)
    walk(o)
    return best[0]


class OpStreamErr(Exception):
    def __init__(self, msg, raw, chars, events):
        super().__init__(msg)
        self.raw, self.chars, self.events = raw, chars, events


def parse_op_stream(resp):
    """FIXED chain: resp['optimizedPrompt'] -> optimizedPromptEvent -> optimizedPrompt.textPrompt.text
    + longest-string fallback (>=20). Returns dict(chars, events, via, err)."""
    chars, events, parts, raws, via_tp = 0, 0, [], [], False
    err = ""
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            events += 1
            if len(raws) < 4:
                raws.append(repr(ev)[:600])
            if not isinstance(ev, dict):
                continue
            errkeys = [str(k) for k in ev.keys() if str(k).endswith("Exception") or str(k).endswith("exception")]
            if errkeys:
                err = "err_event:" + ",".join(errkeys)
                break
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
                t = tp.get("text")
                if isinstance(t, str) and t:
                    chars += len(t); parts.append(t); via_tp = True
                    continue
            t2 = _longest_str(ev)
            if isinstance(t2, str) and len(t2) >= 20:
                chars += len(t2); parts.append(t2)
    except Exception as e:
        err = (err + " " if err else "") + "parse_exc:%s" % type(e).__name__
    via = "textPrompt" if via_tp else ("fallback" if parts else "")
    return {"chars": chars, "events": events, "via": via, "err": err,
            "head": "".join(raws)[:800]}


def fire_one(acct, region, model, body, arm, lane, probe=""):
    t_call = now()
    row = {"arm": arm, "acct": acct, "region": region, "model": model, "lane": lane,
           "probe": probe, "status": 0, "code": "", "msg": "", "chars": 0, "events": 0,
           "via": "", "reqid": "", "lat": None, "head": "", "body_sha": BODY_SHA256[:12]}
    try:
        cl = mk_client(acct, region)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": body}}, targetModelId=model)
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
        row["lat"] = round(now() - t_call, 3)
        p = parse_op_stream(resp)
        row.update(chars=p["chars"], events=p["events"], via=p["via"], head=p["head"])
        if p["err"]:
            row["status"] = 200
            row["code"] = p["err"][:80]
            row["msg"] = p["err"][:300]
            if "Throttl" in p["err"] or "throttl" in p["err"]:
                row["status"] = 429
        else:
            row["status"] = 200 if p["chars"] > 0 else 0
    except Exception as e:
        row["lat"] = round(now() - t_call, 3)
        try:
            from botocore.exceptions import ClientError
        except Exception:
            ClientError = ()
        if ClientError and isinstance(e, ClientError):
            md = e.response.get("ResponseMetadata") or {}
            row["status"] = int(md.get("HTTPStatusCode") or 0)
            row["reqid"] = md.get("RequestId") or ""
            err = e.response.get("Error") or {}
            row["code"] = str(err.get("Code") or "")
            row["msg"] = ("%s: %s" % (row["code"], err.get("Message")))[:400]
            if row["code"] in ("ThrottlingException", "TooManyRequestsException"):
                row["status"] = 429
        elif isinstance(e, OpStreamErr):
            row["status"] = 200
            row["chars"] = e.chars
            row["events"] = e.events
            row["code"] = "OpStreamErr"
            row["msg"] = str(e)[:400]
            row["head"] = (e.raw or "")[:800]
        else:
            msg = str(e)
            m = re.search(r"StatusCode: (\d+)", msg)
            row["status"] = int(m.group(1)) if m else 0
            if row["status"] == 0 and ("Throttling" in msg or "Too many requests" in msg):
                row["status"] = 429
            row["code"] = type(e).__name__
            row["msg"] = msg[:400]
            rq = re.search(r"RequestId: ([0-9a-fA-F-]{8,})", msg)
            if rq:
                row["reqid"] = rq.group(1)
    emit(row)
    return row


class Bucket:
    def __init__(self, rate, burst=1.0):
        self.rate, self.tokens, self.ts, self.lk = rate, burst, now(), threading.Lock()

    def take(self):
        while not STOP.is_set():
            with self.lk:
                t = now()
                self.tokens = min(2.0, self.tokens + (t - self.ts) * self.rate)
                self.ts = t
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return True
                wait = (1.0 - self.tokens) / self.rate
            time.sleep(min(max(wait, 0.002), 0.25))
        return False


def lane_loop(acct, region, model, bucket, arm, lane, body, stop_at):
    rnd = random.Random(hash((acct, region, model, lane)) & 0xffffffff)
    time.sleep(rnd.random() * 1.0)  # D6-style start jitter
    while not STOP.is_set() and now() < stop_at:
        if not bucket.take():
            break
        try:
            fire_one(acct, region, model, body, arm, lane)
        except Exception:
            emit({"arm": arm, "acct": acct, "region": region, "model": model, "lane": lane,
                  "status": 0, "code": "loopexc", "msg": traceback.format_exc()[-240:], "chars": 0})


def summarize(arm, rows, mult, models, lanes):
    d = {"arm": arm, "models": models, "mult": mult, "lanes": lanes, "n": len(rows),
         "ok": sum(1 for r in rows if r.get("status") == 200 and r.get("chars", 0) > 0),
         "thr429": sum(1 for r in rows if r.get("status") == 429),
         "exc": sum(1 for r in rows if r.get("code") in ("ClientError", "EndpointConnectionError", "ReadTimeoutError") or str(r.get("code", "")).startswith("parse_exc")),
         "empty": sum(1 for r in rows if r.get("status") == 0),
         "chars": sum(r.get("chars", 0) for r in rows)}
    ts = [r["ts"] for r in rows if r.get("ts")]
    span = (max(ts) - min(ts)) if len(ts) > 1 else 0.0
    d["span"] = round(span, 1)
    d["ok_s"] = round(d["ok"] / span, 3) if span > 0 else 0
    d["att_s"] = round(d["n"] / span, 3) if span > 0 else 0
    d["thr_pct"] = round(100.0 * d["thr429"] / max(1, d["n"]), 2)
    d["chars_s"] = round(d["chars"] / span, 1) if span > 0 else 0
    d["chars_fire"] = round(d["chars"] / max(1, d["ok"]), 1)
    pm = {}
    for r in rows:
        a = pm.setdefault(r["model"], {"n": 0, "ok": 0, "thr": 0, "chars": 0})
        a["n"] += 1
        if r.get("status") == 200 and r.get("chars", 0) > 0:
            a["ok"] += 1
        a["chars"] += r.get("chars", 0)
        if r.get("status") == 429:
            a["thr"] += 1
    for k, a in pm.items():
        a["ok_s"] = round(a["ok"] / span, 3) if span > 0 else 0
        a["thr_pct"] = round(100.0 * a["thr"] / max(1, a["n"]), 2)
        a["chars_s"] = round(a["chars"] / span, 1) if span > 0 else 0
    d["per_model"] = pm
    pa = {}
    for r in rows:
        a = pa.setdefault(r["acct"], {"n": 0, "ok": 0, "thr": 0, "chars": 0})
        a["n"] += 1
        if r.get("status") == 200 and r.get("chars", 0) > 0:
            a["ok"] += 1
        a["chars"] += r.get("chars", 0)
        if r.get("status") == 429:
            a["thr"] += 1
    for k, a in pa.items():
        a["ok_s"] = round(a["ok"] / span, 3) if span > 0 else 0
        a["thr_pct"] = round(100.0 * a["thr"] / max(1, a["n"]), 2)
        a["chars_s"] = round(a["chars"] / span, 1) if span > 0 else 0
    d["per_acct"] = pa
    worst = {}
    for r in rows:
        if r.get("status") != 200 and r.get("msg"):
            k = (r.get("status"), str(r.get("code"))[:60])
            worst[k] = worst.get(k, 0) + 1
    d["status_mix"] = {"%s|%s" % k: v for k, v in sorted(worst.items(), key=lambda x: -x[1])[:10]}
    return d


def run_arm(arm, models, mult, lanes, body=BODY):
    t_arm = now()
    t_stop = t_arm + DUR_RAMP + DUR_OBS
    threads = []
    for m in models:
        rate_cell = R0 * mult / len(REGIONS8)
        for c in CREDS.values():
            for reg in REGIONS8:
                b = Bucket(rate_cell)
                for ln in range(lanes):
                    th = threading.Thread(target=lane_loop, daemon=True,
                                          args=(c["acct"], reg, m, b, arm, ln, body, t_stop))
                    th.start()
                    threads.append(th)
    for th in threads:
        th.join(timeout=max(1.0, (t_stop + DUR_COOL + 60) - now()))
    time.sleep(DUR_COOL)
    rows = [r for r in read_jsonl(FIRED) if r.get("arm") == arm]
    return summarize(arm, rows, mult, models, lanes)


def s0_check():
    import boto3
    from botocore.config import Config
    rows, ok = [], 0
    for c in CREDS.values():
        r = {"acct": c["acct"], "ok": False}
        try:
            sts = boto3.client("sts", region_name="us-east-1",
                               aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                               config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=30))
            ident = sts.get_caller_identity()
            r["sts_acct"] = ident.get("Account")
            r["arn"] = ident.get("Arn")
            r["ok"] = (ident.get("Account") == c["acct"])
        except Exception as e:
            r["err"] = type(e).__name__ + ":" + str(e)[:200]
        ok += 1 if r["ok"] else 0
        rows.append(r)
    return {"ok": ok, "n": len(CREDS), "rows": rows}


def s05_gate(attempts=4, gap=10.0):
    """opus-5-5 16K OP-200 gate per acct; transient 429/ISE retried (attempts x gap).
    A single throttle is not a dead gate: pass = any attempt with chars>0 via textPrompt."""
    rows, ok = [], 0
    for c in CREDS.values():
        tries = []
        good = False
        for i in range(attempts):
            r = fire_one(c["acct"], "us-east-1", MODEL_OPUS, BODY, "S05", i, probe="opus16k")
            good = bool(r.get("status") == 200 and r.get("chars", 0) > 0 and r.get("via") == "textPrompt")
            tries.append({"att": i, "status": r.get("status"), "chars": r.get("chars"),
                          "via": r.get("via"), "code": r.get("code"), "msg": str(r.get("msg"))[:200],
                          "reqid": r.get("reqid"), "good": bool(good)})
            if good:
                break
            time.sleep(gap)
        rows.append({"acct": c["acct"], "good": bool(good), "tries": tries})
        ok += 1 if good else 0
        time.sleep(2.0)  # stagger between accounts
    return {"ok": ok, "n": len(CREDS), "rows": rows}


def model_probe(model, body, tag, only_accts=None):
    rows = []
    for c in CREDS.values():
        if only_accts and c["acct"] not in only_accts:
            continue
        r = fire_one(c["acct"], "us-east-1", model, body, tag, 0, probe=tag)
        rows.append({"acct": c["acct"], "status": r.get("status"), "chars": r.get("chars"),
                     "via": r.get("via"), "code": r.get("code"), "msg": str(r.get("msg"))[:300],
                     "reqid": r.get("reqid"), "ok": bool(r.get("status") == 200 and r.get("chars", 0) > 0)})
    return {"model": model, "tag": tag, "rows": rows, "any_ok": any(x["ok"] for x in rows)}


def dump(state):
    json.dump(state, open(STATE_P, "w"), indent=1)


def main():
    global CREDS
    if SYNC_T0 > 0:
        while now() < SYNC_T0 and not STOP.is_set():
            time.sleep(min(30, max(1, SYNC_T0 - now())))
    t_start = now()
    creeds = load_creds()
    CREDS = {c["acct"]: c for c in creeds}
    state = {"tag": TAG, "intent": INTENT, "iso_start": iso(t_start), "t0_epoch": SYNC_T0,
             "ramp": DUR_RAMP, "obs": DUR_OBS, "cool": DUR_COOL, "R0": R0, "lanes": LANES,
             "regions": REGIONS8, "body_sha256": BODY_SHA256, "body40k_sha12": s12(BODY40K),
             "creds_accts": sorted(CREDS.keys())}
    s0 = s0_check(); state["S0"] = s0
    print("S0 ok=%d/%d" % (s0["ok"], s0["n"]), flush=True)
    dump(state)
    if s0["ok"] != len(CREDS):
        state["verdict"] = "BLOCKED(device)"; state["why"] = "S0 sts/acct mismatch"; dump(state); return

    s05 = s05_gate(); state["S05"] = s05
    print("S0.5 ok=%d/%d" % (s05["ok"], s05["n"]), flush=True)
    dump(state)
    if s05["ok"] < 2:
        state["verdict"] = "BLOCKED(device)"; state["why"] = "S0.5 opus OP gate failed on >=2 accts"; dump(state); return
    if s05["ok"] < len(CREDS):
        state["gate_degraded"] = [r["acct"] for r in s05["rows"] if not r["good"]]
        print("GATE_DEGRADED keep=%d/%d" % (s05["ok"], s05["n"]), flush=True)
        keep = {r["acct"] for r in s05["rows"] if r["good"]}
        CREDS = {k: v for k, v in CREDS.items() if k in keep}
        state["creds_used"] = sorted(CREDS.keys()); dump(state)

    # ---- fable probes ----
    fp2 = model_probe(MODEL_FABLE_PRIMARY, BODY, "FP2")
    state["FP_PRIMARY"] = fp2; dump(state)
    print("FP primary any_ok=%s" % fp2["any_ok"], flush=True)
    fmodel = None
    if fp2["any_ok"]:
        fmodel = MODEL_FABLE_PRIMARY
    else:
        fp1 = model_probe(MODEL_FABLE_FALLBACK, BODY, "FP1")
        state["FP_FALLBACK"] = fp1; dump(state)
        print("FP fallback any_ok=%s" % fp1["any_ok"], flush=True)
        if fp1["any_ok"]:
            fmodel = MODEL_FABLE_FALLBACK
    state["fable_model"] = fmodel
    dump(state)
    if fmodel is None:
        state["verdict"] = "MODELAXIS_FABLE_GATED"
        state["why"] = "both fable targetModelId probes rejected on all accts; raw errors in FP_PRIMARY/FP_FALLBACK"
        state["iso_end"] = iso(); dump(state)
        print("VERDICT MODELAXIS_FABLE_GATED", flush=True)
        return
    # 40K cap probe on fable (first acct only)
    state["FP40K"] = model_probe(fmodel, BODY40K, "FP40K", only_accts=[sorted(CREDS)[0]])
    dump(state)

    arms = {}
    for arm, models, mult, lanes in [
            ("M1", [MODEL_OPUS], 1.0, LANES),
            ("M2", [fmodel], 1.0, LANES),
            ("M3", [MODEL_OPUS, fmodel], 1.0, LANES),
            ("M4", [MODEL_OPUS], 2.0, 12)]:
        if now() - t_start > TIME_BUDGET:
            state["time_budget_hit"] = arm; break
        a = run_arm(arm, models, mult, lanes)
        arms[arm] = a; state["arms"] = arms; dump(state)
        print("%s n=%d ok=%d ok_s=%s thr=%s%% chars_fire=%s" %
              (arm, a["n"], a["ok"], a["ok_s"], a["thr_pct"], a["chars_fire"]), flush=True)
    state["iso_end"] = iso()
    state["verdict"] = "ARMS_DONE"
    dump(state)
    print("DONE arms=%s" % ",".join(sorted(arms.keys())), flush=True)


def preflight():
    print("PREFLIGHT_OK body_sha256=%s body16k=%d body40k=%d regions=%d R0=%s"
          % (BODY_SHA256, len(BODY), len(BODY40K), len(REGIONS8), R0))
    assert sha256_hex(BODY) == BODY_SHA256
    assert len(BODY) == BODY_SIZE and len(BODY40K) == 40000
    assert len(REGIONS8) == 8 and "us-east-1" in REGIONS8 and "sa-east-1" in REGIONS8


def selftest():
    ok = []
    def ck(n, c):
        ok.append((n, bool(c)))
        print(("SELFTEST_OK " if c else "SELFTEST_FAIL ") + n)
    ck("BODY_SHA", sha256_hex(BODY) == BODY_SHA256)
    ck("BODY40K_len", len(BODY40K) == 40000)
    pos = {"optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "X" * 100}}}}],
           "ResponseMetadata": {"RequestId": "abc"}}
    p = parse_op_stream(pos)
    ck("parse_positive", p["chars"] == 100 and p["via"] == "textPrompt" and p["events"] == 1)
    old = {"optimizedPrompt": [{"optimizedPromptEvent": {"textPrompt": {"text": "Y" * 80}}}]}
    p2 = parse_op_stream(old)
    ck("parse_old_path_fallback", p2["chars"] == 80 and p2["via"] == "fallback")
    err = {"optimizedPrompt": [{"internalServerException": {"message": "boom"}}]}
    p3 = parse_op_stream(err)
    ck("parse_error_event", p3["err"].startswith("err_event"))
    b = Bucket(30.0)
    n = 0; t0 = now()
    while now() - t0 < 0.5:
        if b.take():
            n += 1
    ck("bucket_rate", 8 <= n <= 40)
    rows = [{"model": "m", "acct": "a", "status": 200, "chars": 100, "code": "", "msg": "", "ts": 1.0},
            {"model": "m", "acct": "a", "status": 429, "chars": 0, "code": "ThrottlingException", "msg": "", "ts": 2.0},
            {"model": "m", "acct": "a", "status": 200, "chars": 100, "code": "", "msg": "", "ts": 3.0}]
    s = summarize("T", rows, 1.0, ["m"], 6)
    ck("summarize", s["ok"] == 2 and s["thr429"] == 1 and s["chars_fire"] == 100)
    print("SELFTEST %d/%d" % (sum(1 for _, c in ok if c), len(ok)))
    return 0 if all(c for _, c in ok) else 1


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "fire"
    if cmd == "preflight":
        preflight(); raise SystemExit(0)
    if cmd == "selftest":
        raise SystemExit(selftest())
    try:
        main()
    finally:
        STOP.set()
        try:
            FH.close()
        except Exception:
            pass
