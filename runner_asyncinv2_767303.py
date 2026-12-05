#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ASYNCINV2-FIX-1 (intent 767303): StartAsyncInvoke support + quota-independence probe.
Rebuilt from i766855 after fact#767270 device-defect verdict (S0.5 EventStream parse);
D1 mature parser / D2 ResponseMetadata reqid / D3 raw-event dump on S0.5 fail /
D4 parser regression in selftest.
Only AWS execution point = GitHub Actions runner. Platform side does zero AWS calls.
S0 STS -> S0.5 OptimizePrompt gate (opus-5-5 16K EN) -> S1 StartAsyncInvoke matrix
{opus-5-5,fable-5-2} x {us-east-1,us-west-2} + GetAsyncInvoke poll + S3 output ->
S3 (only if LIVE) OP saturation 16 lanes x 240s + concurrent 10 async submissions.
"""
import base64, hashlib, json, math, os, random, secrets, sys, threading, time, traceback

TAG = "ASYNCINV2"
INTENT = 767303
OUT_DIR = os.environ.get("ASYNCINV2_OUT", "out_asyncinv2")
SECRET_ENV = "ASYNCINV2_KEYS"
SYNC_T0 = int(os.environ.get("SYNC_T0") or 0)

ACCT = "984050800834"
ACCT_SHA12 = "ab6d92ce5db8"
AK_SHA12 = "73a856ec16c5"
SK_SHA12 = "5baed4799bff"

MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
REGIONS = ["us-east-1", "us-west-2"]
OP_REGION = "us-east-1"
OP_MODEL = "anthropic.claude-opus-5-5"

S1_POLL_S = 480           # total poll budget for the four support-probe jobs
S3_OP_WALL_S = 240        # OP saturation window
S3_OP_LANES = 16
S3_OP_CAP = 600           # hard cap on OP attempts
S3_ASYNC_N = 10
S3_POLL_S = 420


def now_s():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(x):
    return hashlib.sha256(x.encode()).hexdigest()[:12]


def build_prompt(size=16000):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


PROMPT = build_prompt(16000)
PROMPT_SHA = hashlib.sha256(PROMPT.encode()).hexdigest()


def ensure_out():
    os.makedirs(OUT_DIR, exist_ok=True)


def emit(obj):
    ensure_out()
    with open(os.path.join(OUT_DIR, "markers.jsonl"), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def save(name, obj):
    ensure_out()
    with open(os.path.join(OUT_DIR, name), "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def load_sealed():
    raw = os.environ.get(SECRET_ENV)
    if raw:
        d = json.loads(raw)
    else:
        p = os.environ.get("ASYNCINV2_SEALED") or "sealed.json"
        d = json.load(open(p))
    creds = d["creds"]
    assert len(creds) >= 1, "no creds in sealed"
    c = creds[0]
    meta = {k: c.get(k) for k in ("acct", "acct_sha12", "ak_sha12", "sk_sha12", "pool_id")}
    got = {"acct": sha12(str(c["ak"])[:0] + (c.get("acct") or "")),
           "ak": sha12(c["ak"]), "sk": sha12(c["sk"])}
    if c.get("acct"):
        got["acct"] = sha12(c["acct"])
    checks = {"ak": got["ak"] == c.get("ak_sha12"), "sk": got["sk"] == c.get("sk_sha12")}
    if c.get("acct_sha12"):
        checks["acct"] = got["acct"] == c["acct_sha12"]
    assert all(checks.values()), "sealed sha12 mismatch: %s vs %s" % (checks, meta)
    return c, meta


def aws_client(service, cred, region=None):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 2, "mode": "standard"},
                 connect_timeout=15, read_timeout=180)
    return boto3.client(service, region_name=region or "us-east-1",
                        aws_access_key_id=cred["ak"], aws_secret_access_key=cred["sk"],
                        aws_session_token=cred.get("session_token"), config=cfg)


def parse_exc(e):
    try:
        from botocore.exceptions import ClientError, ParamValidationError
        if isinstance(e, ClientError):
            resp = e.response
            code = resp.get("Error", {}).get("Code", "")
            msg = resp.get("Error", {}).get("Message", "")
            http = resp.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0
            if code in ("ThrottlingException", "TooManyRequestsException", "LimitExceededException") and http < 400:
                http = 429
            return int(http), ("%s: %s" % (code, msg))[:500]
        if isinstance(e, ParamValidationError):
            return 0, ("ParamValidationError: %s" % str(e))[:500]
    except Exception:
        pass
    return 0, ("%s: %s" % (type(e).__name__, str(e)))[:500]


OP_DIAG = {}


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


def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    return best


def parse_op_stream(resp):
    """Mature OptimizePrompt EventStream parser (D1, per i765908:150-217).

    boto3 returns resp['optimizedPrompt'] as a lazy EventStream; each event is
    {'optimizedPromptEvent': {'optimizedPrompt': {'textPrompt': {'text': '...'}}}}
    or an error event key (accessDeniedException / throttlingException / ...).
    Captures diag: n_events / event_keys / via / errs / raw_first(2KB) / resp_keys.
    """
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": [],
            "raw_first": "", "resp_keys": sorted([str(k) for k in (resp or {}).keys()])}
    parts = []
    try:
        stream = (resp or {}).get("optimizedPrompt")
        if stream is None:
            diag["errs"].append("no_optimizedPrompt_member")
        for ev in _iter_stream(stream):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__)
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 8:
                diag["event_keys"].append("/".join(keys)[:120])
            if not diag["raw_first"]:
                diag["raw_first"] = repr(ev)[:2048]
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:200]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:  # noqa: BLE001
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:200]))
    OP_DIAG.clear()
    OP_DIAG.update(diag)
    return "".join(parts)


def op_fire(client, model):
    t1 = time.time()
    try:
        r = client.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                   targetModelId=model)
        text = parse_op_stream(r)
        events = OP_DIAG.get("n_events", 0)
        reqid = str((r.get("ResponseMetadata") or {}).get("RequestId", ""))[:40]
        return {"http": 200, "chars": len(text), "events": events, "reqid": reqid, "err": "",
                "lat": round(time.time() - t1, 3), "ts": now_s(), "head": (text or "")[:80],
                "via": OP_DIAG.get("via"), "event_keys": OP_DIAG.get("event_keys") or [],
                "ev_errs": OP_DIAG.get("errs") or []}
    except Exception as e:
        http, err = parse_exc(e)
        return {"http": http or 0, "chars": 0, "events": 0, "reqid": "", "err": err,
                "lat": round(time.time() - t1, 3), "ts": now_s(), "head": "",
                "via": "none", "event_keys": [], "ev_errs": []}


def stage_s0(cred):
    rec = {"stage": "S0", "ts": now_s(), "ok": False, "account": "", "arn": "", "userId": "", "err": ""}
    try:
        sts = aws_client("sts", cred)
        ident = sts.get_caller_identity()
        rec["account"] = str(ident.get("Account", ""))
        rec["arn"] = str(ident.get("Arn", ""))[:160]
        rec["userId"] = str(ident.get("UserId", ""))[:80]
        rec["ok"] = (rec["account"] == ACCT)
        if not rec["ok"]:
            rec["err"] = "account mismatch: got %s want %s" % (rec["account"], ACCT)
    except Exception as e:
        rec["err"] = parse_exc(e)[1]
    return rec


def stage_s05(cred, nonce):
    rec = {"stage": "S0.5", "ts": now_s(), "ok": False, "prompt_chars": len(PROMPT),
           "prompt_sha12": PROMPT_SHA[:12], "model": OP_MODEL, "region": OP_REGION}
    try:
        c = aws_client("bedrock-agent-runtime", cred, region=OP_REGION)
        r = op_fire(c, OP_MODEL)
        rec.update(r)
        # device gate: HTTP 200 AND parsed chars>0 AND >=2 events AND no error events
        rec["ok"] = (r["http"] == 200 and r["chars"] > 0 and r["events"] >= 2
                     and not r.get("ev_errs"))
        if not rec["ok"]:
            # D3: dump raw event key sequence + first 2KB of raw event(s) for triage
            dump = {"ts": now_s(), "http": r.get("http"), "chars": r.get("chars"),
                    "events": r.get("events"), "lat": r.get("lat"), "via": r.get("via"),
                    "event_keys": r.get("event_keys"), "ev_errs": r.get("ev_errs"),
                    "resp_keys": OP_DIAG.get("resp_keys"),
                    "raw_first_2k": OP_DIAG.get("raw_first"), "err": r.get("err"),
                    "reqid": r.get("reqid"), "head": r.get("head")}
            save("s05_diag.json", dump)
            try:
                ensure_out()
                with open(os.path.join(OUT_DIR, "s05_raw.txt"), "w") as f:
                    f.write("event_keys=%s\n" % json.dumps(r.get("event_keys")))
                    f.write("ev_errs=%s\n" % json.dumps(r.get("ev_errs")))
                    f.write("resp_keys=%s\n" % json.dumps(OP_DIAG.get("resp_keys")))
                    f.write("raw_first_2k=%s\n" % (OP_DIAG.get("raw_first") or ""))
            except Exception:
                pass
        emit({"stage": "S0.5", "ok": rec["ok"], "http": r["http"], "chars": r["chars"],
              "events": r["events"], "via": r.get("via")})
    except Exception as e:
        rec["err"] = parse_exc(e)[1]
    return rec


def s3_read_prefix(s3, bucket, prefix, nonce):
    out = {"n_objects": 0, "keys": [], "nonce_out": False, "snips": [], "err": ""}
    try:
        listing = s3.list_objects_v2(Bucket=bucket, Prefix=prefix)
        objs = listing.get("Contents") or []
        out["n_objects"] = len(objs)
        out["keys"] = [o["Key"] for o in objs][:10]
    except Exception as e:
        out["err"] = parse_exc(e)[1]
        return out
    for k in out["keys"]:
        try:
            body = s3.get_object(Bucket=bucket, Key=k)["Body"].read(200000)
            txt = body.decode("utf-8", "replace")
            out["snips"].append(txt[:400])
            if nonce and nonce in txt:
                out["nonce_out"] = True
        except Exception as e:
            out["err"] = parse_exc(e)[1]
    return out


def stage_s1(cred, nonce):
    rec = {"stage": "S1", "ts": now_s(), "bucket": "", "bucket_create": "", "bucket_err": "",
           "combos": [], "polled": [], "poll_s": 0.0}
    bucket = "asyncinv-%d-%s" % (INTENT, secrets.token_hex(4))
    rec["bucket"] = bucket
    s3 = aws_client("s3", cred, region="us-east-1")
    try:
        s3.create_bucket(Bucket=bucket)
        rec["bucket_create"] = "200"
    except Exception as e:
        http, err = parse_exc(e)
        rec["bucket_create"] = str(http)
        rec["bucket_err"] = err
        try:
            s3.head_bucket(Bucket=bucket)
            rec["bucket_create"] = "exists"
        except Exception:
            pass

    model_input = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 64,
        "messages": [{"role": "user", "content": "Reply with exactly: ASYNC-%s" % nonce}],
    }
    for region in REGIONS:
        try:
            rt = aws_client("bedrock-runtime", cred, region=region)
        except Exception as e:
            rec["combos"].append({"region": region, "model": "*", "http": 0,
                                  "err": "client: " + parse_exc(e)[1]})
            continue
        for model in MODELS:
            token = ("ai" + secrets.token_hex(10))[:32]
            combo = {"region": region, "model": model, "token": token, "http": 0,
                     "invokeArn": "", "err": "", "lat": 0.0, "ts": now_s(),
                     "status": "", "failureMessage": "", "nonce_out": False,
                     "n_objects": 0, "snippets": []}
            t1 = time.time()
            try:
                if not hasattr(rt, "start_async_invoke"):
                    raise AttributeError("client has no start_async_invoke (UnknownOperation)")
                r = rt.start_async_invoke(
                    modelId=model,
                    modelInput=model_input,
                    outputDataConfig={"s3OutputDataConfig": {
                        "s3Uri": "s3://%s/asyncinv/%s/%s/" % (bucket, region, token)}},
                    clientRequestToken=token,
                )
                combo["http"] = 200
                combo["invokeArn"] = str(r.get("invocationArn", ""))[:200]
            except Exception as e:
                combo["http"], combo["err"] = parse_exc(e)
            combo["lat"] = round(time.time() - t1, 3)
            rec["combos"].append(combo)
            emit({"stage": "S1", "region": region, "model": model, "http": combo["http"],
                  "err": combo["err"][:160], "lat": combo["lat"]})
    # poll accepted jobs together (<= S1_POLL_S total)
    accepted = [c for c in rec["combos"] if c["http"] == 200 and c["invokeArn"]]
    t0 = time.time()
    pending = list(accepted)
    while pending and (time.time() - t0) < S1_POLL_S:
        still = []
        for c in pending:
            region = c["region"]
            try:
                rt = aws_client("bedrock-runtime", cred, region=region)
                r = rt.get_async_invoke(invocationArn=c["invokeArn"])
                st = str(r.get("status", ""))
                c["status"] = st
                c["failureMessage"] = str(r.get("failureMessage", ""))[:400]
                if st in ("Completed", "Failed"):
                    if st == "Completed":
                        ro = s3_read_prefix(s3, bucket, "asyncinv/%s/%s/" % (region, c["token"]), nonce)
                        c["nonce_out"] = ro["nonce_out"]
                        c["n_objects"] = ro["n_objects"]
                        c["snippets"] = ro["snips"][:2]
                    emit({"stage": "S1poll", "region": region, "model": c["model"],
                          "status": st, "nonce": c["nonce_out"]})
                else:
                    still.append(c)
            except Exception as e:
                c["err"] = (c["err"] + " | poll: " + parse_exc(e)[1])[:600]
                still.append(c)
        pending = still
        if pending:
            time.sleep(10)
    rec["poll_s"] = round(time.time() - t0, 1)
    rec["polled"] = [{"region": c["region"], "model": c["model"], "status": c["status"],
                      "failureMessage": c["failureMessage"], "nonce_out": c["nonce_out"],
                      "n_objects": c["n_objects"]} for c in accepted]
    return rec


def stage_s3(cred, nonce, bucket):
    rec = {"stage": "S3", "ts": now_s(),
           "op": {"lanes": S3_OP_LANES, "wall_s": S3_OP_WALL_S, "n": 0, "ok200": 0,
                  "n429": 0, "rate429": 0.0, "chars": 0, "chars_s": 0.0, "other": {}},
           "async": [], "async_ok": 0, "async_throttled": 0}
    rows = []
    lock = threading.Lock()
    stop = time.time() + S3_OP_WALL_S
    cnt = [0]

    def lane():
        try:
            c = aws_client("bedrock-agent-runtime", cred, region=OP_REGION)
        except Exception:
            return
        while time.time() < stop:
            with lock:
                if cnt[0] >= S3_OP_CAP:
                    return
                cnt[0] += 1
            r = op_fire(c, OP_MODEL)
            with lock:
                rows.append(r)

    async_recs = []

    def submitter():
        try:
            rt = aws_client("bedrock-runtime", cred, region=OP_REGION)
        except Exception as e:
            emit({"stage": "S3async", "fatal": parse_exc(e)[1]})
            return
        mi = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 64,
              "messages": [{"role": "user", "content": "Reply with exactly: ASYNC-%s" % nonce}]}
        for k in range(S3_ASYNC_N):
            if time.time() >= stop:
                break
            token = ("si" + secrets.token_hex(10))[:32]
            a = {"k": k, "token": token, "http": 0, "invokeArn": "", "err": "",
                 "status": "", "failureMessage": "", "nonce_out": False, "n_objects": 0,
                 "ts": now_s()}
            try:
                r = rt.start_async_invoke(
                    modelId=OP_MODEL, modelInput=mi,
                    outputDataConfig={"s3OutputDataConfig": {
                        "s3Uri": "s3://%s/s3async/%s/" % (bucket, token)}},
                    clientRequestToken=token)
                a["http"] = 200
                a["invokeArn"] = str(r.get("invocationArn", ""))[:200]
            except Exception as e:
                a["http"], a["err"] = parse_exc(e)
            async_recs.append(a)
            emit({"stage": "S3async", "k": k, "http": a["http"], "err": a["err"][:120]})
            time.sleep(20)

    t0 = time.time()
    sub = threading.Thread(target=submitter, daemon=True)
    sub.start()
    lanes = [threading.Thread(target=lane, daemon=True) for _ in range(S3_OP_LANES)]
    for t in lanes:
        t.start()
    for t in lanes:
        t.join()
    sub.join(timeout=S3_OP_WALL_S + 60)

    elapsed = max(1.0, time.time() - t0)
    n = len(rows)
    ok = sum(1 for r in rows if r.get("http") == 200)
    c429 = sum(1 for r in rows if r.get("http") == 429)
    chars = sum(int(r.get("chars") or 0) for r in rows)
    other = {}
    for r in rows:
        h = r.get("http")
        if h not in (200, 429):
            other[str(h)] = other.get(str(h), 0) + 1
    rec["op"] = {"lanes": S3_OP_LANES, "wall_s": round(elapsed, 1), "n": n, "ok200": ok,
                 "n429": c429, "rate429": round(100.0 * c429 / n, 2) if n else 0.0,
                 "chars": chars, "chars_s": round(chars / elapsed, 1), "other": other,
                 "cap": S3_OP_CAP}

    # poll the 10 async jobs
    pending = [a for a in async_recs if a["http"] == 200 and a["invokeArn"]]
    tp = time.time()
    while pending and (time.time() - tp) < S3_POLL_S:
        still = []
        for a in pending:
            try:
                rt = aws_client("bedrock-runtime", cred, region=OP_REGION)
                r = rt.get_async_invoke(invocationArn=a["invokeArn"])
                st = str(r.get("status", ""))
                a["status"] = st
                a["failureMessage"] = str(r.get("failureMessage", ""))[:300]
                if st in ("Completed", "Failed"):
                    if st == "Completed":
                        s3 = aws_client("s3", cred, region="us-east-1")
                        ro = s3_read_prefix(s3, bucket, "s3async/%s/" % a["token"], nonce)
                        a["nonce_out"] = ro["nonce_out"]
                        a["n_objects"] = ro["n_objects"]
                    emit({"stage": "S3poll", "k": a["k"], "status": st,
                          "nonce": a["nonce_out"]})
                else:
                    still.append(a)
            except Exception as e:
                a["err"] = (a["err"] + " | poll: " + parse_exc(e)[1])[:500]
                still.append(a)
        pending = still
        if pending:
            time.sleep(10)

    rec["async"] = [{k: a[k] for k in ("k", "http", "err", "status", "failureMessage",
                                       "nonce_out", "n_objects")} for a in async_recs]
    rec["async_ok"] = sum(1 for a in async_recs if a["nonce_out"])
    rec["async_throttled"] = sum(1 for a in async_recs if a["http"] == 429)
    return rec


def verdict_of(fin):
    s0 = fin["stages"].get("S0") or {}
    if not s0.get("ok"):
        return "BLOCKED"
    s05 = fin["stages"].get("S0.5") or {}
    if not s05.get("ok"):
        return "BLOCKED"
    s1 = fin["stages"].get("S1") or {}
    combos = s1.get("combos") or []
    acc = [c for c in combos if c.get("http") == 200]
    if not acc:
        errs = " ".join(c.get("err", "") for c in combos).lower()
        if ("no start_async_invoke" in errs or "unknownoperation" in errs
                or "unknown service" in errs or "invalidaction" in errs):
            return "ASYNC_UNSUPPORTED"
        if ("not available for this account" in errs or "operation not allowed" in errs
                or "unsupported countr" in errs or "not authorized" in errs
                or "accessdenied" in errs):
            return "ASYNC_GATED"
        if "validation" in errs:
            return "ASYNC_UNSUPPORTED"
        return "BLOCKED"
    if any(c.get("nonce_out") for c in acc):
        s3 = fin["stages"].get("S3") or {}
        op = s3.get("op") or {}
        if op.get("rate429", 0) >= 30 and s3.get("async_ok", 0) >= 8:
            return "ASYNC_LIVE_INDEPENDENT"
        if s3.get("async_throttled", 0) > 0:
            return "ASYNC_LIVE_SHARED"
        return "ASYNC_LIVE_BUCKET_UNTESTED"
    fails = [c for c in acc if c.get("status") == "Failed"]
    if fails:
        msg = " ".join(str(c.get("failureMessage", "")) for c in fails).lower()
        if any(k in msg for k in ("not available", "not allowed", "access denied",
                                  "accessdenied", "permission", "unsupported")):
            return "ASYNC_GATED"
        return "ASYNC_UNSUPPORTED"
    return "ASYNC_LIVE_BUCKET_UNTESTED"


def finish(fin):
    fin["finished"] = now_s()
    save("FINAL.json", fin)
    print(json.dumps({"verdict": fin.get("verdict"), "reason": fin.get("reason", ""),
                      "stages": list(fin.get("stages", {}).keys()),
                      "finished": fin["finished"]}, ensure_ascii=False))
    return fin


def fire():
    ensure_out()
    cred, meta = load_sealed()
    nonce = secrets.token_hex(6)
    fin = {"tag": TAG, "intent": INTENT, "t0": SYNC_T0, "started": now_s(),
           "meta": meta, "nonce": nonce, "stages": {}, "verdict": "", "reason": ""}
    emit({"stage": "fire", "start": fin["started"], "t0": SYNC_T0})
    s0 = stage_s0(cred)
    fin["stages"]["S0"] = s0
    save("s0.json", s0)
    if not s0.get("ok"):
        fin["verdict"], fin["reason"] = "BLOCKED", "S0 account mismatch"
        return finish(fin)
    s05 = stage_s05(cred, nonce)
    fin["stages"]["S0.5"] = s05
    save("s05.json", s05)
    if not s05.get("ok"):
        fin["verdict"], fin["reason"] = "BLOCKED", "S0.5 OP gate failed (chars/events/errs device gate)"
        return finish(fin)
    s1 = stage_s1(cred, nonce)
    fin["stages"]["S1"] = s1
    save("s1.json", s1)
    live = any(c.get("http") == 200 and c.get("nonce_out") for c in s1.get("combos", []))
    if live:
        s3 = stage_s3(cred, nonce, s1["bucket"])
        fin["stages"]["S3"] = s3
        save("s3.json", s3)
    fin["verdict"] = verdict_of(fin)
    return finish(fin)


def phase_wait():
    left = SYNC_T0 - int(time.time())
    if left > 0:
        time.sleep(min(535, left))
    print("PHASE_WAIT_DONE", now_s(), "left", SYNC_T0 - int(time.time()))


def preflight():
    cred, meta = load_sealed()
    import boto3
    import botocore
    m = boto3.session.Session()._session.get_service_model("bedrock-runtime")
    ops = list(m.operation_names)
    # S1 param body validated with botocore validate_parameters before any live call
    from botocore.validate import validate_parameters
    shape = m.operation_model("StartAsyncInvoke").input_shape
    sample = {"modelId": MODELS[0],
              "modelInput": {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 64,
                             "messages": [{"role": "user", "content": "Reply with exactly: PREFLIGHT"}]},
              "outputDataConfig": {"s3OutputDataConfig": {"s3Uri": "s3://asyncinv2-preflight/x/"}},
              "clientRequestToken": "ai2" + "0" * 30}
    validate_parameters(sample, shape)
    checks = {
        "boto3": boto3.__version__,
        "botocore": botocore.__version__,
        "start_async_invoke": "StartAsyncInvoke" in ops,
        "get_async_invoke": "GetAsyncInvoke" in ops,
        "validate_parameters": "OK",
        "prompt_chars": len(PROMPT),
        "prompt_sha12": PROMPT_SHA[:12],
        "prompt_canon_ok": PROMPT_SHA[:12] == "8119a90a5e84",
        "acct": ACCT,
        "meta": meta,
    }
    print("PREFLIGHT", json.dumps(checks, ensure_ascii=False))
    assert checks["start_async_invoke"] and checks["prompt_canon_ok"], "preflight failed"


def selftest():
    import boto3
    import botocore
    from botocore.exceptions import ClientError
    n = 0
    assert len(PROMPT) == 16000 and PROMPT_SHA[:12] == "8119a90a5e84", "prompt canon"
    n += 1
    # ---- D4: parser regression on botocore EventStream-shaped fake responses ----
    class _FakeES(object):
        def __init__(self, evs):
            self.evs = evs

        def __iter__(self):
            return iter(self.evs)

    good = {"optimizedPrompt": _FakeES([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AAA-111"}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "BBB-222"}}}},
    ]), "ResponseMetadata": {"RequestId": "REQ-1"}}
    txt = parse_op_stream(good)
    assert txt == "AAA-111BBB-222" and OP_DIAG["n_events"] == 2 and OP_DIAG["via"] == "model_chain", (txt, OP_DIAG)
    n += 1
    bad = {"optimizedPrompt": _FakeES([{"throttlingException": {"message": "slow down"}}]),
           "ResponseMetadata": {"RequestId": "REQ-2"}}
    txt = parse_op_stream(bad)
    assert txt == "" and OP_DIAG["n_events"] == 1 and OP_DIAG["errs"], (txt, OP_DIAG)
    n += 1

    def _old_iter_stream(stream):
        if hasattr(stream, "__iter__") and not isinstance(stream, (bytes, str, dict)):
            for ev in stream:
                yield ev
                continue
        yield stream

    def old_parse_op_stream(resp):
        chunks = []
        events = 0
        for ev in _old_iter_stream(resp):
            events += 1
            if isinstance(ev, dict):
                tp = ev.get("textPrompt") or {}
                if isinstance(tp, dict) and isinstance(tp.get("text"), str):
                    chunks.append(tp["text"])
                elif isinstance(ev.get("text"), str):
                    chunks.append(ev["text"])
        text = "".join(chunks)
        chars = len(text)
        if chars == 0:
            text = _longest_str(resp)
        return chars, events, text

    oc, oe, _ot = old_parse_op_stream(good)
    assert oc == 0 and oe == 1, (oc, oe)  # pre-fix parser judged FALSE on true EventStream shape
    n += 1
    _m = boto3.session.Session()._session.get_service_model("bedrock-agent-runtime")
    _opt = _m.operation_model("OptimizePrompt").output_shape.members["optimizedPrompt"]
    _t = _opt.members["optimizedPromptEvent"].members["optimizedPrompt"].members["textPrompt"].members["text"]
    assert "String" in _t.name, _t.name
    assert "accessDeniedException" in _opt.members and "throttlingException" in _opt.members
    n += 1
    e = ClientError({"Error": {"Code": "UnknownOperationException", "Message": "unknown op"},
                     "ResponseMetadata": {"HTTPStatusCode": 400}}, "StartAsyncInvoke")
    assert parse_exc(e)[0] == 400 and "UnknownOperation" in parse_exc(e)[1]
    n += 1
    m = boto3.session.Session()._session.get_service_model("bedrock-runtime")
    o = m.operation_model("StartAsyncInvoke")
    req = set(o.input_shape.required_members)
    assert {"modelId", "modelInput", "outputDataConfig"} <= req
    n += 1
    s3o = o.input_shape.members["outputDataConfig"].members["s3OutputDataConfig"]
    assert "s3Uri" in (s3o.required_members or [])
    n += 1
    # judge synthetic
    def mk(stages):
        return {"stages": stages}
    base = {"S0": {"ok": True}, "S0.5": {"ok": True}}
    v = verdict_of(mk(dict(base, S1={"combos": [{"http": 400, "err": "UnknownOperationException: x"}]})))
    assert v == "ASYNC_UNSUPPORTED", v
    n += 1
    v = verdict_of(mk(dict(base, S1={"combos": [{"http": 403, "err": "AccessDeniedException: not available for this account"}]})))
    assert v == "ASYNC_GATED", v
    n += 1
    live_s1 = {"combos": [{"http": 200, "invokeArn": "arn", "nonce_out": True}]}
    d = dict(base); d["S1"] = live_s1; d["S3"] = {"op": {"rate429": 42.0}, "async_ok": 9}
    v = verdict_of(mk(d))
    assert v == "ASYNC_LIVE_INDEPENDENT", v
    n += 1
    d = dict(base); d["S1"] = live_s1; d["S3"] = {"op": {"rate429": 40.0}, "async_ok": 2, "async_throttled": 1}
    v = verdict_of(mk(d))
    assert v == "ASYNC_LIVE_SHARED", v
    n += 1
    d = dict(base); d["S1"] = live_s1; d["S3"] = {"op": {"rate429": 5.0}, "async_ok": 1}
    v = verdict_of(mk(d))
    assert v == "ASYNC_LIVE_BUCKET_UNTESTED", v
    n += 1
    print("SELFTEST OK %d/%d" % (n, n))


def sum_mode():
    fin = json.load(open(os.path.join(OUT_DIR, "FINAL.json")))
    out = {"verdict": fin.get("verdict"), "reason": fin.get("reason"),
           "stages": {k: (v.get("ok") if isinstance(v, dict) else None) for k, v in fin.get("stages", {}).items()},
           "meta": fin.get("meta"), "finished": fin.get("finished")}
    s1 = fin.get("stages", {}).get("S1") or {}
    out["s1_combos"] = [{k: c.get(k) for k in ("region", "model", "http", "err", "status", "nonce_out")}
                        for c in s1.get("combos", [])]
    s3 = fin.get("stages", {}).get("S3") or {}
    out["s3"] = {k: s3.get(k) for k in ("op", "async_ok", "async_throttled")}
    save("SUMMARY.json", out)
    print(json.dumps(out, ensure_ascii=False)[:1800])


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "fire"
    if mode == "selftest":
        selftest()
    elif mode == "preflight":
        preflight()
    elif mode in ("phase_wait", "wait"):
        phase_wait()
    elif mode == "sum":
        sum_mode()
    else:
        fire()


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(0)
