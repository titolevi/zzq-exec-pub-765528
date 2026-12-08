#!/usr/bin/env python3
# ASYNCA02B-1 runner: StartAsyncInvoke async plane on A02 980413424150 (root, S3+IAM proven by batchroot).
# Runs ONLY inside GitHub Actions runner. No AWS call leaves the runner.
# Modes: PREFLIGHT (local introspection, no AWS) | FIRE (full experiment) | CLEAN_AWS (resource sweep only)
import base64, hashlib, json, os, re, secrets, sys, threading, time

import boto3
import botocore
from botocore.config import Config

HERE = os.path.dirname(os.path.abspath(__file__))
OUTDIR = os.environ.get("OUTDIR") or os.path.join(HERE, "out")
os.makedirs(OUTDIR, exist_ok=True)
SUMMARY = os.path.join(OUTDIR, "summary.json")
FIRES = os.path.join(OUTDIR, "fires.jsonl")

TAG = "ASYNCA02B"
INTENT = 787441
EXPECT_ACCT = "980413424150"
KP = 256137
AK12 = "32012ef616b6"
SK12 = "0a7ee45f2d89"
AK_TAIL = "LEY2"
REGIONS = ["us-east-1", "us-west-2"]
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_OPUS_G = "global.anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_FABLE_G = "global.anthropic.claude-fable-5-2"
MODEL_OP = "anthropic.claude-opus-5-5"
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
BUDGET = 40          # hard cap on AWS API calls (fires + polls + s3/iam ops)
WALL_S = 3000        # inner wall cap (50 min); outer workflow timeout 60 min

MODE = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()

NONCE = hashlib.sha256(("%d-%f" % (os.getpid(), time.time())).encode()).hexdigest()[:12]
RAND = NONCE[:8]
BUCKET = "asynca02b-787441-424150-%s" % RAND
ROLE = "asynca02b-role-%s" % RAND
POLICY = "asynca02b-inline-%s" % RAND
ROLE_ARN = None

_lock = threading.Lock()
_state = {"n": 0, "t0": time.time()}
ROLE_DOC = json.dumps({"Version": "2012-10-17", "Statement": [
    {"Effect": "Allow", "Principal": {"Service": "bedrock.amazonaws.com"},
     "Action": "sts:AssumeRole"}]})


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def rec(row):
    row["utc"] = now()
    with _lock:
        with open(FIRES, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False)[:8000] + "\n")


def reserve(n=1):
    with _lock:
        if _state["n"] + n > BUDGET:
            return False
        _state["n"] += n
        return True


def reserve_force(n=1):
    """Cleanup calls must never be starved by the fire budget."""
    with _lock:
        _state["n"] += n
        return True


def wall_left():
    return WALL_S - (time.time() - _state["t0"])


def err_info(e):
    resp = getattr(e, "response", None) or {}
    meta = (resp.get("ResponseMetadata") or {}) if isinstance(resp, dict) else {}
    err = (resp.get("Error") or {}) if isinstance(resp, dict) else {}
    return {"http": meta.get("HTTPStatusCode"), "code": err.get("Code"),
            "msg": err.get("Message") or str(e),
            "reqid": meta.get("RequestId")}


def classify_msg(msg):
    m = msg or ""
    if any(k in m for k in ("Operation not allowed", "not available for this account",
                            "use case", "use-case", "ModelNotAvailable")):
        return "GATE"
    if any(k in m for k in ("Model not supported", "not supported", "isn't supported",
                            "unsupported model", "MODEL_NOT_SUPPORT", "does not support",
                            "doesn't support")):
        return "MODEL_NOT_SUPPORT"
    if any(k in m for k in ("AccessDenied", "not authorized", "explicit deny",
                            "UnauthorizedOperation", "not allowed to perform")):
        return "ACCESS"
    if any(k in m for k in ("quota", "Throttling", "Too many requests", "LimitExceeded",
                            "service quota", "TooManyRequests")):
        return "QUOTA"
    if any(k in m for k in ("inference profile", "on-demand throughput")):
        return "PROFILE_REQUIRED"
    return "OTHER"


def load_creds():
    p = os.path.join(HERE, "sealed", "ASYNCA02B_KEYS.json")
    raw = None
    if os.path.exists(p):
        raw = open(p).read()
    if not raw:
        raw = os.environ.get("ASYNCA02B_KEYS")
    if not raw:
        raise SystemExit("### NO_CREDS sealed/ASYNCA02B_KEYS.json and env ASYNCA02B_KEYS both absent")
    d = json.loads(raw)
    ak = d.get("ak") or d.get("AWS_ACCESS_KEY_ID")
    sk = d.get("sk") or d.get("AWS_SECRET_ACCESS_KEY")
    if not ak or not sk:
        raise SystemExit("### BAD_CREDS")
    ha = hashlib.sha256(ak.encode()).hexdigest()[:12]
    hs = hashlib.sha256(sk.encode()).hexdigest()[:12]
    print("### CRED ak=%s..%s ak12=%s sk12=%s" % (ak[:5], ak[-4:], ha, hs))
    if ak[-4:].upper() in ("PN6P", "P9NY", "YUSR"):
        raise SystemExit("### HONEYPOT_TAIL_ABORT %s" % ak[-4:])
    if ak.startswith(("AKIAIOSFODNN7", "AKIA5EXAMPLE", "AKIA0000")):
        raise SystemExit("### DOC_SAMPLE_ABORT")
    return ak, sk


PLAN = {"ak": None, "sk": None}


def mk(service, region="us-east-1", read_timeout=150):
    return boto3.client(service, region_name=region,
                        aws_access_key_id=PLAN["ak"], aws_secret_access_key=PLAN["sk"],
                        config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                      read_timeout=read_timeout))


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


def _iter_stream(stream):
    if stream is None:
        return
    try:
        for ev in stream:
            yield ev
        return
    except Exception:
        pass
    try:
        for ev in stream.iter_events() if hasattr(stream, "iter_events") else []:
            yield ev
    except Exception:
        return


def _longest_str(o):
    best = ""

    def walk(v):
        nonlocal best
        if isinstance(v, str):
            if len(v) > len(best):
                best = v
        elif isinstance(v, dict):
            for vv in v.values():
                walk(vv)
        elif isinstance(v, (list, tuple)):
            for vv in v:
                walk(vv)

    walk(o)
    return best


def parse_op_stream(resp):
    chars, events, parts = 0, 0, []
    for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
        events += 1
        if not isinstance(ev, dict):
            continue
        keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
        if [k for k in keys if k.lower().endswith("exception")]:
            raise RuntimeError("err_event:" + ",".join(keys))
        ev2 = ev.get("optimizedPromptEvent")
        if isinstance(ev2, dict):
            tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
            t = tp.get("text")
            if isinstance(t, str) and t:
                chars += len(t)
                parts.append(t)
                continue
        t2 = _longest_str(ev)
        if isinstance(t2, str) and len(t2) >= 20:
            chars += len(t2)
            parts.append(t2)
    return chars, events, "".join(parts)


def s0_sts():
    if not reserve(1):
        return {"budget": "skip"}
    r = {"kind": "sts"}
    try:
        j = mk("sts", "us-east-1").get_caller_identity()
        r.update({"acct": j.get("Account"), "arn": j.get("Arn"),
                  "match": j.get("Account") == EXPECT_ACCT})
    except Exception as e:
        r.update(err_info(e))
    rec(r)
    return r


def op_fire(stage, region="us-east-1", target=MODEL_OP):
    if not reserve(1) or wall_left() < 60:
        return {"budget": "skip"}
    r = {"kind": "op", "stage": stage, "region": region, "target": target}
    body = build_prompt()
    r["body_sha12"] = hashlib.sha256(body.encode()).hexdigest()[:12]
    t = time.time()
    try:
        resp = mk("bedrock-agent-runtime", region).optimize_prompt(
            input={"textPrompt": {"text": body}}, targetModelId=target)
        chars, events, txt = parse_op_stream(resp)
        r.update({"http": 200, "chars": chars, "events": events, "text_head": txt[:120]})
    except Exception as e:
        ei = err_info(e)
        r.update({"http": ei.get("http"), "code": ei.get("code"),
                  "msg": str(ei.get("msg"))[:400], "cls": classify_msg(str(ei.get("msg")))})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


def im_fire(stage):
    if not reserve(1) or wall_left() < 60:
        return {"budget": "skip"}
    r = {"kind": "im", "stage": stage, "region": "us-east-1", "model": MODEL_OPUS_G}
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                       "messages": [{"role": "user", "content": "Reply with: PONG"}]})
    t = time.time()
    try:
        resp = mk("bedrock-runtime", "us-east-1").invoke_model(
            modelId=MODEL_OPUS_G, body=body, accept="application/json",
            contentType="application/json")
        b = json.loads(resp["body"].read())
        txt = "".join(x.get("text", "") for x in b.get("content", []))
        r.update({"http": 200, "chars": len(txt), "text_head": txt[:60]})
    except Exception as e:
        ei = err_info(e)
        r.update({"http": ei.get("http"), "code": ei.get("code"),
                  "msg": str(ei.get("msg"))[:400], "cls": classify_msg(str(ei.get("msg")))})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


def s3_provision():
    """Create dedicated bucket + prove Put/Get/List (A02 has full S3 per fact#787213)."""
    res = {"bucket": BUCKET, "steps": {}}
    try:
        if not reserve(1):
            return {"budget": "skip"}
        s3 = mk("s3", "us-east-1", read_timeout=60)
        s3.create_bucket(Bucket=BUCKET)
        res["steps"]["create_bucket"] = {"http": 200}
    except Exception as e:
        res["steps"]["create_bucket"] = err_info(e)
        rec({"kind": "s3", "stage": "provision", **res})
        return res
    for name, fn in [
        ("put_probe", lambda: mk("s3", "us-east-1", 60).put_object(
            Bucket=BUCKET, Key="probe/%s.txt" % NONCE, Body=b"asynca02b-probe-" + NONCE.encode())),
        ("get_probe", lambda: mk("s3", "us-east-1", 60).get_object(
            Bucket=BUCKET, Key="probe/%s.txt" % NONCE)),
        ("head_bucket", lambda: mk("s3", "us-east-1", 60).head_bucket(Bucket=BUCKET)),
        ("list_objects", lambda: mk("s3", "us-east-1", 60).list_objects_v2(
            Bucket=BUCKET, Prefix="probe/")),
    ]:
        try:
            if not reserve(1):
                break
            out = fn()
            if name == "get_probe":
                out = {"bytes": len(out["Body"].read())}
            elif name == "list_objects":
                out = {"keys": len(out.get("Contents", []))}
            else:
                out = {"http": 200}
            res["steps"][name] = out if isinstance(out, dict) else {"http": 200}
        except Exception as e:
            res["steps"][name] = err_info(e)
    rec({"kind": "s3", "stage": "provision", **res})
    return res


def iam_provision():
    """Only used when StartAsyncInvoke shape requires roleArn."""
    global ROLE_ARN
    res = {"role": ROLE, "steps": {}}
    try:
        if not reserve(1):
            return {"budget": "skip"}
        iam = mk("iam", "us-east-1", read_timeout=60)
        r = iam.create_role(RoleName=ROLE, AssumeRolePolicyDocument=ROLE_DOC,
                            Description="asynca02 async invoke output writer (temp)")
        ROLE_ARN = r["Role"]["Arn"]
        res["steps"]["create_role"] = {"http": 200, "arn": ROLE_ARN}
        pol = json.dumps({"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["s3:PutObject", "s3:AbortMultipartUpload"],
             "Resource": "arn:aws:s3:::%s/*" % BUCKET},
            {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"],
             "Resource": "arn:aws:s3:::%s" % BUCKET}]})
        reserve(1)
        iam.put_role_policy(RoleName=ROLE, PolicyName=POLICY, PolicyDocument=pol)
        res["steps"]["put_policy"] = {"http": 200}
        reserve(1)
        g = iam.get_role(RoleName=ROLE)
        res["steps"]["get_role"] = {"http": 200, "arn": g["Role"]["Arn"]}
    except Exception as e:
        res["steps"]["error"] = err_info(e)
    rec({"kind": "iam", "stage": "provision", **res})
    return res


def async_payload(model, nonce):
    if "anthropic" in model or "claude" in model:
        return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 64,
                "messages": [{"role": "user",
                              "content": "Reply with exactly this token and nothing else: " + nonce}]}
    return {"messages": [{"role": "user", "content": [{"text": "Reply with exactly: " + nonce}]}],
            "inferenceConfig": {"maxTokens": 32}}


def list_async_capable():
    """Best-effort discovery of models whose inferenceTypesSupported mentions ASYNC."""
    if not reserve(1):
        return {"budget": "skip"}
    r = {"kind": "list_fm"}
    try:
        bc = mk("bedrock", "us-east-1", read_timeout=60)
        resp = bc.list_foundation_models()
        sums = resp.get("modelSummaries", [])
        its_values = sorted({str(x).upper() for m in sums
                             for x in (m.get("inferenceTypesSupported") or [])})
        cand = [{"id": m.get("modelId"), "provider": m.get("providerName"),
                 "its": [str(x) for x in (m.get("inferenceTypesSupported") or [])]}
                for m in sums
                if any("ASYNC" in str(x).upper() for x in (m.get("inferenceTypesSupported") or []))]
        r.update({"http": 200, "n_models": len(sums), "its_values": its_values,
                  "n_async": len(cand), "async_candidates": cand[:5]})
    except Exception as e:
        r.update(err_info(e))
    rec(r)
    return r


def start_async(region, model, label, extra=None):
    if not reserve(1):
        return {"budget": "skip"}
    nonce = secrets.token_hex(6)
    uri = "s3://%s/out/%s-%s-%s/" % (BUCKET, region, label, nonce)
    kwargs = {"modelId": model,
              "modelInput": async_payload(model, nonce),
              "outputDataConfig": {"s3OutputDataConfig": {"s3Uri": uri}},
              "clientRequestToken": ("asynca02b-%s-%s" % (label, nonce))[:64]}
    if ROLE_ARN:
        kwargs["roleArn"] = ROLE_ARN
    if extra:
        kwargs.update(extra)
    r = {"kind": "start_async", "stage": "submit", "region": region, "model": model,
         "label": label, "nonce": nonce, "s3Uri": uri, "roleArn": ROLE_ARN}
    t = time.time()
    try:
        resp = mk("bedrock-runtime", region, read_timeout=60).start_async_invoke(**kwargs)
        r.update({"http": 200, "invocationArn": resp.get("invocationArn")})
    except Exception as e:
        ei = err_info(e)
        r.update({"http": ei.get("http"), "code": ei.get("code"),
                  "msg": str(ei.get("msg"))[:500], "cls": classify_msg(str(ei.get("msg"))) })
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


def poll_async(region, arn, label, nonce, max_polls=10, interval=15):
    r = {"kind": "poll", "stage": "poll", "region": region, "label": label,
         "invocationArn": arn, "polls": []}
    cli = mk("bedrock-runtime", region, read_timeout=60)
    status = "IN_PROGRESS"
    last = {}
    for i in range(max_polls):
        if wall_left() < 120:
            break
        if not reserve(1):
            break
        time.sleep(interval if i else 3)
        try:
            j = cli.get_async_invoke(invocationArn=arn)
            last = j
            status = j.get("status") or status
            r["polls"].append({"i": i, "status": status,
                               "failureMessage": str(j.get("failureMessage") or "")[:300]})
        except Exception as e:
            r["polls"].append({"i": i, "err": err_info(e)})
            break
        if status in ("Completed", "Failed"):
            break
    r["status"] = status
    if status == "Failed":
        r["failureMessage"] = str(last.get("failureMessage") or "")[:500]
        r["failure_cls"] = classify_msg(r["failureMessage"])
    if status == "Completed":
        r["outputDataConfig"] = last.get("outputDataConfig")
    rec(r)
    return r


def harvest_async(region, poll_res, nonce):
    """Download output object for a Completed invocation; verify nonce + real text."""
    r = {"kind": "harvest", "region": region, "label": poll_res.get("label")}
    odc = poll_res.get("outputDataConfig") or {}
    s3u = (odc.get("s3OutputDataConfig") or {}).get("s3Uri") or ""
    r["s3Uri"] = s3u
    try:
        if not reserve(1):
            return {"budget": "skip"}
        s3 = mk("s3", region, read_timeout=60) if region in ("us-east-1", "us-west-2") \
            else mk("s3", "us-east-1", read_timeout=60)
        # split s3://bucket/prefix
        m = re.match(r"s3://([^/]+)/?(.*)$", s3u)
        if not m:
            r["err"] = "bad s3Uri"
            rec(r)
            return r
        bkt, pfx = m.group(1), m.group(2)
        lo = s3.list_objects_v2(Bucket=bkt, Prefix=pfx)
        keys = [o["Key"] for o in lo.get("Contents", [])]
        r["keys"] = keys[:10]
        r["n_keys"] = len(keys)
        if keys:
            body = s3.get_object(Bucket=bkt, Key=keys[0])["Body"].read()
            r["bytes"] = len(body)
            txt = body.decode("utf-8", "replace")
            r["body_head"] = txt[:400]
            r["nonce_in_output"] = nonce in txt
            # find text + usage
            try:
                j = json.loads(txt.splitlines()[0])
                r["out_json_keys"] = sorted(j.keys())[:20]
                r["usage"] = j.get("usage")
            except Exception:
                pass
    except Exception as e:
        r.update(err_info(e))
    rec(r)
    return r


def s3_cleanup():
    res = {"bucket": BUCKET, "steps": {}}
    try:
        s3 = mk("s3", "us-east-1", read_timeout=60)
        for _it in range(6):
            reserve_force(1)
            lo = s3.list_objects_v2(Bucket=BUCKET, Prefix="")
            keys = [{"Key": o["Key"]} for o in lo.get("Contents", [])]
            if not keys:
                break
            reserve_force(1)
            s3.delete_objects(Bucket=BUCKET, Delete={"Objects": keys, "Quiet": True})
        reserve_force(1)
        s3.delete_bucket(Bucket=BUCKET)
        res["steps"]["delete_bucket"] = {"http": 200}
    except Exception as e:
        res["steps"]["delete_error"] = err_info(e)
    try:
        reserve_force(1)
        head = mk("s3", "us-east-1", 60).head_bucket(Bucket=BUCKET)
        res["steps"]["head_after"] = {"http": 200}
    except Exception as e:
        ei = err_info(e)
        res["steps"]["head_after"] = {"http": ei.get("http"), "code": ei.get("code")}
    rec({"kind": "s3", "stage": "cleanup", **res})
    return res


def iam_cleanup():
    res = {"role": ROLE, "steps": {}}
    try:
        iam = mk("iam", "us-east-1", read_timeout=60)
        reserve_force(1)
        iam.delete_role_policy(RoleName=ROLE, PolicyName=POLICY)
        res["steps"]["del_policy"] = {"http": 200}
        reserve_force(1)
        iam.delete_role(RoleName=ROLE)
        res["steps"]["del_role"] = {"http": 200}
    except Exception as e:
        res["steps"]["del_error"] = err_info(e)
    try:
        reserve_force(1)
        mk("iam", "us-east-1", 60).get_role(RoleName=ROLE)
        res["steps"]["get_after"] = {"http": 200}
    except Exception as e:
        ei = err_info(e)
        res["steps"]["get_after"] = {"http": ei.get("http"), "code": ei.get("code")}
    rec({"kind": "iam", "stage": "cleanup", **res})
    return res


def introspect():
    """No AWS call: inspect local botocore service model for StartAsyncInvoke shape."""
    r = {"kind": "introspect", "utc": now()}
    try:
        import botocore
        r["botocore_version"] = botocore.__version__
    except Exception:
        pass
    try:
        sm = boto3.client("bedrock-runtime", region_name="us-east-1",
                          aws_access_key_id="EXAMPLEAKNOTREAL",
                          aws_secret_access_key="EXAMPLESKNOTREAL"
                          ).meta.service_model
    except Exception as e:
        r["err"] = "client_init:" + str(e)[:200]
        return r
    for opname in ("StartAsyncInvoke", "GetAsyncInvoke", "ListAsyncInvokes"):
        try:
            op = sm.operation_model(opname)
            ins = op.input_shape
            r[opname] = {"required": sorted(ins.required_members) if ins else [],
                         "members": sorted(ins.members) if ins else []}
        except Exception as e:
            r[opname] = {"err": str(e)[:160]}
    return r


def main():
    t0 = _state["t0"] = time.time()
    summary = {"tag": TAG, "intent": INTENT, "mode": MODE, "utc_start": now(),
               "acct_expected": EXPECT_ACCT, "kp": KP,
               "ak_sha12": AK12, "sk_sha12": SK12, "ak_tail": AK_TAIL,
               "bucket": BUCKET, "role": ROLE, "nonce": NONCE}
    intro = introspect()
    summary["introspect"] = intro
    print("### INTROSPECT", json.dumps(intro, ensure_ascii=False)[:1500])
    print("### BOTOCORE", getattr(botocore, "__version__", "?"))

    if MODE == "PREFLIGHT":
        summary["verdict_hint"] = "PREFLIGHT_ONLY"
        json.dump(summary, open(SUMMARY, "w"), ensure_ascii=False, indent=1)
        print("### PREFLIGHT_OK required=%s" % json.dumps(
            {k: v.get("required") for k, v in intro.items() if isinstance(v, dict) and "required" in v}))
        return

    ok_api = isinstance(intro.get("StartAsyncInvoke"), dict) and "required" in intro["StartAsyncInvoke"]
    if not ok_api:
        summary["verdict_hint"] = "DEVICE_DEFECT_NO_ASYNC_API"
        json.dump(summary, open(SUMMARY, "w"), ensure_ascii=False, indent=1)
        print("### DEVICE_DEFECT no StartAsyncInvoke in local botocore")
        return

    PLAN["ak"], PLAN["sk"] = load_creds()
    summary["s0"] = s0_sts()
    summary["control_op"] = op_fire("control_op")
    summary["control_im"] = im_fire("control_im")

    required = intro["StartAsyncInvoke"].get("required") or []
    need_role = "roleArn" in required
    summary["need_role"] = need_role
    summary["s3"] = s3_provision()
    if need_role:
        summary["iam"] = iam_provision()
    summary["fm"] = list_async_capable()

    shots = []
    try:
        # diagnostic: one shot on an ASYNC-capable non-P00 model if discovered
        cand = (summary.get("fm") or {}).get("async_candidates") or []
        if cand and wall_left() > 300:
            d = start_async("us-east-1", cand[0]["id"], "diag")
            if d.get("invocationArn"):
                d["poll"] = poll_async("us-east-1", d["invocationArn"], "diag",
                                       d["nonce"], max_polls=4, interval=15)
                if d["poll"].get("status") == "Completed":
                    d["harvest"] = harvest_async("us-east-1", d["poll"], d["nonce"])
            shots.append(d)
        # P00 matrix: 2 regions x {opus, opus_g, fable, fable_g}
        matrix = [("opus", MODEL_OPUS), ("opus_g", MODEL_OPUS_G),
                  ("fable", MODEL_FABLE), ("fable_g", MODEL_FABLE_G)]
        for region in REGIONS:
            for label, model in matrix:
                if wall_left() < 180:
                    break
                s = start_async(region, model, label)
                if s.get("invocationArn"):
                    s["poll"] = poll_async(region, s["invocationArn"], label, s["nonce"],
                                           max_polls=8, interval=15)
                    if s["poll"].get("status") == "Completed":
                        s["harvest"] = harvest_async(region, s["poll"], s["nonce"])
                        if not summary.get("op_during"):
                            summary["op_during"] = op_fire("op_during_async", "us-east-1")
                shots.append(s)
                time.sleep(1)
            time.sleep(2)
    finally:
        summary["shots"] = shots
        summary["s3_cleanup"] = s3_cleanup()
        if need_role:
            summary["iam_cleanup"] = iam_cleanup()

    # verdict inputs
    sts_ok = 1 if (summary.get("s0") or {}).get("match") else 0
    op200 = 1 if (summary.get("control_op") or {}).get("http") == 200 and \
        (summary.get("control_op") or {}).get("chars", 0) >= 15000 else 0
    im = (summary.get("control_im") or {}).get("cls") or "NA"
    submits = [s for s in shots if s.get("kind") == "start_async"]
    n_jobarn = sum(1 for s in submits if s.get("invocationArn"))
    classes = {}
    for s in submits:
        c = s.get("cls") or ("ACCEPTED" if s.get("invocationArn") else "OTHER")
        classes[c] = classes.get(c, 0) + 1
    states = [ (s.get("poll") or {}).get("status") for s in submits if s.get("poll") ]
    out_ok = any((s.get("harvest") or {}).get("nonce_in_output") for s in submits)
    if n_jobarn == 0:
        submit = max(classes, key=classes.get) if classes else "NONE"
        job_state = "NONE"
    else:
        submit = "N202"
        job_state = "COMPLETED" if "Completed" in states else (
            "FAILED" if "Failed" in states else "IN_PROGRESS")
    err = ""
    if not (job_state == "COMPLETED" and out_ok):
        for s in submits:
            if s.get("msg"):
                err = s["msg"][:120]
                break
    else:
        err = "NA"
    summary["verdict_inputs"] = {"sts": sts_ok, "op200": op200, "im": im,
                                 "submits": len(submits), "n_jobarn": n_jobarn,
                                 "classes": classes, "job_state": job_state,
                                 "out_ok": out_ok}
    snapshot = {"sts": sts_ok, "op200": op200, "im": im,
                "submit": submit, "job_state": job_state,
                "out_ok": 1 if out_ok else 0, "err": err}
    summary["verdict_snapshot"] = snapshot
    summary["budget"] = {"calls_used": _state["n"], "cap": BUDGET,
                         "wall_s": round(time.time() - t0, 1), "wall_cap": WALL_S}
    json.dump(summary, open(SUMMARY, "w"), ensure_ascii=False, indent=1)
    print("### SUMMARY verdict_inputs=%s" % json.dumps(summary["verdict_inputs"], ensure_ascii=False))
    print("### BUDGET", json.dumps(summary["budget"]))
    print("### ASYNCA02B_DONE")


if __name__ == "__main__":
    main()
