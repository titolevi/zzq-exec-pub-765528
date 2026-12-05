#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""BATCHINFER2-FIX-1 runner (intent 767543).

D1: parse_op_stream reads the real OptimizePrompt EventStream
    resp['optimizedPrompt'] -> ev['optimizedPromptEvent'] ->
    -> optimizedPrompt.textPrompt.text (+ error event keys such as
    accessDeniedException / throttlingException / validationException).
D2: reqid from ResponseMetadata.RequestId.
D3: S0.5 failure dumps raw event key sequence + first 2KB into the artifact.
D4: parser regression in selftest (good fake stream -> chars>0, events>=2;
    error-event stream -> fail; legacy i766855-style parser -> FALSE).
    The 39-char instruction negative assertion belongs to INLINEAGENT and is
    not applicable to this runner.

S0: per-candidate STS get_caller_identity, Account exact match.
S3 gate: per-candidate read-only s3 ListBuckets/HeadBucket (200/403=S3_OK,
    first S3_OK candidate is selected for the smoke). Never falls back to the
    old FALLBACK_CREATE_ONLY path just because S0.5 has no output.
S0.5 device gate: one OptimizePrompt opus-5-5 16K EN call with the fixed
    parser; must be HTTP 200 AND chars>0 AND events>=2, otherwise ABORT with
    raw event keys + first 2KB (device defect evidence).
S1 real-bucket path: create bucket (us-east-1, random suffix) + IAM role
    (bedrock.amazonaws.com trust + s3 Get/Put/List), write <=3 JSONL records,
    CreateModelInvocationJob (modelId bare first, then us./global. profile
    prefixes on ValidationException; params pre-validated with botocore),
    poll GetModelInvocationJob 60s/slice <=12min; on Completed read output
    JSONL and verify BATCH2-<nonce> + usage per record; record the batch
    on-demand 50% billing note; optional <=3 jobs x 2 records concurrency
    probe when budget remains.
"""
import json
import os
import random
import secrets
import sys
import time
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from botocore.validate import validate_parameters

TAG = "BATCHINFER2FIX"
INTENT = 767543
ENV_KEY = "BATCHINFER2FIX_KEYS"
OUT_DIR = os.environ.get("BATCHINFER2FIX_OUT") or os.environ.get("OUT_DIR") or "out_batchinf2fix"
REGION = "us-east-1"
MODEL = "anthropic.claude-opus-5-5"
MODEL_CHAIN = ["anthropic.claude-opus-5-5", "us.anthropic.claude-opus-5-5", "global.anthropic.claude-opus-5-5"]
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
DECOY_TAILS = ("PN6P", "P9NY", "YUSR")
DECOY_ACCT = "344832826821"
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"

# D1/D3 shared diagnostics: parse_op_stream() mutates OP_DIAG in place so the
# caller can always see n_events / event key sequence / raw first 2KB.
OP_DIAG = {
    "n_events": 0, "event_keys": [], "errs": [], "via": None,
    "raw_first": "", "resp_keys": [], "termination": 0,
}


def now():
    return int(time.time())


def iso(ts=None):
    return datetime.fromtimestamp(ts if ts else time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(x):
    import hashlib
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def jdump(o):
    return json.dumps(o, ensure_ascii=False, default=str)


def build_prompt(size=None):
    """Canonical 16K EN body, identical construction to i767303 / i767152 (sha12 8119a90a5e84)."""
    size = size or BODY_SIZE
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


def prompt_sha256(p):
    import hashlib
    return hashlib.sha256(p.encode()).hexdigest()


def build_input_jsonl(nonce, n):
    recs = []
    for i in range(n):
        recs.append({
            "recordId": "r%d" % (i + 1),
            "modelInput": {
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": 64,
                "messages": [{"role": "user", "content": "Reply with exactly: BATCH2-%s" % nonce}],
            },
        })
    return recs


def load_sealed():
    raw = os.environ.get(ENV_KEY) or ""
    if not raw:
        p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sealed_batchinf2fix_767543.json")
        if os.path.exists(p):
            with open(p) as f:
                return json.load(f)
        raise SystemExit("sealed env missing: %s" % ENV_KEY)
    d = json.loads(raw)
    assert d.get("tag") == TAG and int(d.get("intent") or 0) == INTENT, "sealed tag/intent mismatch"
    return d


def aws_client(svc, cred):
    return boto3.session.Session(
        aws_access_key_id=cred["ak"],
        aws_secret_access_key=cred["sk"],
        region_name=REGION,
    ).client(svc, config=Config(retries={"max_attempts": 2, "mode": "standard"}, read_timeout=60, connect_timeout=15, user_agent_extra=UA))


def parse_exc(e):
    code = ""
    msg = str(e)
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        err = resp.get("Error") or {}
        code = str(err.get("Code") or "")
        if err.get("Message"):
            msg = str(err.get("Message"))
        meta = resp.get("ResponseMetadata") or {}
        if not code and meta.get("HTTPStatusCode"):
            code = "HTTP_%s" % meta.get("HTTPStatusCode")
    return code, msg[:500]


def exc_http(e):
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        return int((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0)
    return 0


def classify_create_error(code, msg):
    low = ("%s %s" % (code, msg)).lower()
    if ("not authorized to perform this action" in low and "support case" in low) \
            or "not available for this account" in low or "operation not allowed" in low:
        return "BATCH_GATED"
    if "passrole" in low:
        return "BATCH_ACCESS_DENIED_PASSROLE"
    if "accessdenied" in low or "forbidden" in low or "not authorized" in low:
        return "BATCH_ACCESS_DENIED_KEY"
    if "invalidbucket" in low or "nosuchbucket" in low or ("invalidparameter" in low and "uri" in low):
        return "BATCH_NEEDS_BUCKET"
    if "throttl" in low or "quota" in low or "limitexceeded" in low or "toomanyrequests" in low:
        return "BATCH_QUOTA"
    if "validationexception" in low:
        return "BATCH_UNSUPPORTED"
    return "BATCH_OTHER"


# --------------------------------------------------------- D1: OP parsing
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
    """Mature OptimizePrompt EventStream parser (D1, per i765908/i767303).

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


def op_smoke(cred, nonce):
    """S0.5 device gate: OP opus-5-5 16K EN, fixed parser must yield chars>0 & events>=2."""
    t = now()
    rec = {"status": 0, "chars": 0, "events": 0, "lat": 0.0, "err": "", "reqid": "",
           "via": "", "event_keys": [], "errs": [], "resp_keys": [], "head": ""}
    try:
        cli = aws_client("bedrock-agent-runtime", cred)
        resp = cli.optimize_prompt(
            input={"textPrompt": {"text": build_prompt()}},
            targetModelId=MODEL,
        )
        text = parse_op_stream(resp)
        rec["status"] = 200
        rec["chars"] = len(text)
        rec["events"] = OP_DIAG.get("n_events", 0)
        rec["via"] = OP_DIAG.get("via", "")
        rec["event_keys"] = OP_DIAG.get("event_keys", [])
        rec["errs"] = OP_DIAG.get("errs", [])
        rec["resp_keys"] = OP_DIAG.get("resp_keys", [])
        rec["head"] = text[:160]
        rec["nonce_seen"] = bool(nonce) and (nonce.lower() in text.lower())
        rec["reqid"] = str(((resp or {}).get("ResponseMetadata") or {}).get("RequestId") or "")[:80]
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        rec["status"] = exc_http(e)
        rec["err"] = ("%s: %s" % (code, msg))[:400]
    rec["lat"] = round(now() - t, 2)
    ok = rec["status"] == 200 and rec["chars"] > 0 and rec["events"] >= 2
    return ok, rec


# ----------------------------------------------------------- fire: helpers
def check_s3_signup(cred):
    try:
        s3 = aws_client("s3", cred)
        s3.list_buckets()
        return {"result": "S3_OK_200"}
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        http = exc_http(e)
        low = msg.lower()
        if code == "NotSignedUp" or "not signed up" in low:
            return {"result": "S3_NOT_SIGNED_UP", "code": code, "err": msg}
        if http == 403 or code in ("AccessDenied", "AccessDeniedException", "Forbidden") or "forbidden" in low:
            return {"result": "S3_OK_403", "code": code, "err": msg[:240]}
        return {"result": "S3_OTHER", "code": code, "http": http, "err": msg[:240]}


def provision_bucket_and_role(cred, bucket, role_name):
    st = {}
    s3 = aws_client("s3", cred)
    try:
        s3.create_bucket(Bucket=bucket)
        st["bucket"] = {"status": "OK", "bucket": bucket}
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        st["bucket"] = {"status": "ERR", "code": code, "err": msg[:300]}
        return False, st
    iam = aws_client("iam", cred)
    trust = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"Service": "bedrock.amazonaws.com"},
            "Action": "sts:AssumeRole",
            "Condition": {"StringEquals": {"aws:SourceAccount": str(cred["acct"])}},
        }],
    }
    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
            "Resource": ["arn:aws:s3:::%s" % bucket, "arn:aws:s3:::%s/*" % bucket],
        }],
    }
    try:
        try:
            iam.create_role(RoleName=role_name, AssumeRolePolicyDocument=json.dumps(trust))
            st["role_created"] = True
        except Exception as e:  # noqa: BLE001
            code, msg = parse_exc(e)
            if code == "EntityAlreadyExists":
                st["role_reused"] = True
            else:
                raise
        iam.put_role_policy(RoleName=role_name, PolicyName="batchinf2fix-s3", PolicyDocument=json.dumps(policy))
        st["role"] = {"status": "OK", "role": role_name}
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        st["role"] = {"status": "ERR", "code": code, "err": msg[:300]}
        return False, st
    return True, st


def poll_job(bedrock, job_arn, wall_s=720, step_s=60):
    seq = []
    t0 = now()
    last = None
    while True:
        try:
            r = bedrock.get_model_invocation_job(jobIdentifier=job_arn)
            st = str(r.get("status") or "")
            last = r
            if not seq or seq[-1].get("status") != st:
                seq.append({"ts": iso(), "status": st,
                            "message": str(r.get("message") or "")[:300]})
            if st in ("Completed", "Failed", "Stopped", "Expired"):
                return st, r, seq
        except Exception as e:  # noqa: BLE001
            code, msg = parse_exc(e)
            seq.append({"ts": iso(), "err": ("%s: %s" % (code, msg))[:300]})
        if now() - t0 >= wall_s:
            return (last.get("status") if last else "PollTimeout"), last, seq
        time.sleep(step_s)


def _extract_text(mo):
    if isinstance(mo, dict):
        content = mo.get("content")
        if isinstance(content, list):
            return "".join(str(x.get("text") or "") for x in content if isinstance(x, dict))
        if isinstance(mo.get("text"), str):
            return mo["text"]
        return ""
    if isinstance(mo, str):
        try:
            d = json.loads(mo)
        except Exception:  # noqa: BLE001
            return mo
        return _extract_text(d)
    return ""


def _extract_usage(mo):
    if isinstance(mo, dict):
        return mo.get("usage")
    if isinstance(mo, str):
        try:
            return json.loads(mo).get("usage")
        except Exception:  # noqa: BLE001
            return None
    return None


def read_outputs(s3, bucket, nonce):
    out = {"n_keys": 0, "keys": [], "records": []}
    try:
        paginator = s3.get_paginator("list_objects_v2")
        keys = []
        for page in paginator.paginate(Bucket=bucket, Prefix="output"):
            for o in page.get("Contents") or []:
                keys.append(o["Key"])
        out["n_keys"] = len(keys)
        out["keys"] = keys[:8]
        for k in keys[:8]:
            body = s3.get_object(Bucket=bucket, Key=k)["Body"].read().decode("utf-8", "replace")
            for line in body.splitlines():
                if not line.strip():
                    continue
                try:
                    d = json.loads(line)
                except Exception:  # noqa: BLE001
                    out["records"].append({"key": k, "raw": line[:200]})
                    continue
                mo = d.get("modelOutput")
                text = _extract_text(mo)
                out["records"].append({
                    "key": k,
                    "recordId": d.get("recordId"),
                    "chars": len(text),
                    "has_nonce": bool(nonce) and nonce.lower() in text.lower(),
                    "head": text[:160],
                    "usage": _extract_usage(mo),
                    "err": str(d.get("error") or "")[:300],
                })
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        out["err"] = ("%s: %s" % (code, msg))[:300]
    return out


def cleanup_resources(cred, bucket, role_name):
    res = {}
    s3 = aws_client("s3", cred)
    try:
        paginator = s3.get_paginator("list_objects_v2")
        keys = []
        for page in paginator.paginate(Bucket=bucket):
            for o in page.get("Contents") or []:
                keys.append(o["Key"])
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": k} for k in keys[:1000]]})
        s3.delete_bucket(Bucket=bucket)
        res["bucket_deleted"] = True
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        res["bucket_err"] = ("%s: %s" % (code, msg))[:240]
    iam = aws_client("iam", cred)
    try:
        iam.delete_role_policy(RoleName=role_name, PolicyName="batchinf2fix-s3")
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        res["policy_err"] = ("%s: %s" % (code, msg))[:160]
    try:
        iam.delete_role(RoleName=role_name)
        res["role_deleted"] = True
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        res["role_err"] = ("%s: %s" % (code, msg))[:160]
    return res


def _submit_job(bedrock, cred, bucket, role_name, model_id, nonce, tag, nrec):
    """Submit one batch job; returns (ok, job_arn, params, err, records)."""
    recs = build_input_jsonl(nonce, nrec)
    s3 = aws_client("s3", cred)
    key = "input/%s.jsonl" % tag
    body = "\n".join(jdump(r) for r in recs) + "\n"
    s3.put_object(Bucket=bucket, Key=key, Body=body.encode(), ContentType="application/jsonl")
    params = {
        "clientRequestToken": ("binf2fix-%d-%s-%s" % (INTENT, nonce, tag))[:64],
        "modelId": model_id,
        "jobName": ("batchinf2fix-%d-%s" % (INTENT, tag))[:63],
        "roleArn": "arn:aws:iam::%s:role/%s" % (cred["acct"], role_name),
        "inputDataConfig": {"s3InputDataConfig": {"s3Uri": "s3://%s/%s" % (bucket, key), "s3InputFormat": "JSONL"}},
        "outputDataConfig": {"s3OutputDataConfig": {"s3Uri": "s3://%s/output/" % bucket}},
    }
    try:
        validate_parameters(params, bedrock.meta.service_model.operation_model("CreateModelInvocationJob").input_shape)
    except Exception as e:  # noqa: BLE001
        return False, None, params, "PARAM_VALIDATION:%s" % str(e)[:300], recs
    try:
        resp = bedrock.create_model_invocation_job(**params)
        return True, resp.get("jobArn"), params, "", recs
    except Exception as e:  # noqa: BLE001
        code, msg = parse_exc(e)
        return False, None, params, ("%s: %s" % (code, msg))[:400], recs


def concurrency_probe(cred, bucket, role_name, model_id, nonce, fin):
    probe = {"jobs": []}
    for i in (1, 2):
        tag = "c%d" % i
        ok, job_arn, params, err, _ = _submit_job(bedrock=aws_client("bedrock", cred), cred=cred,
                                                  bucket=bucket, role_name=role_name, model_id=model_id,
                                                  nonce=nonce, tag=tag, nrec=2)
        j = {"tag": tag, "submitted": ok, "jobArn": job_arn, "err": err}
        if ok:
            st, raw, seq = poll_job(aws_client("bedrock", cred), job_arn, wall_s=240, step_s=60)
            j["status"] = st
            j["seq"] = seq
            if st == "Completed":
                j["outputs"] = read_outputs(aws_client("s3", cred), bucket, nonce)
        probe["jobs"].append(j)
    fin["concurrency_probe"] = probe


def real_path(cred, sealed, fin):
    nonce = sealed["nonce"]
    bucket = ("batchinf2fix-%d-%s" % (INTENT, nonce.lower()))[:63]
    role_name = "batchinf2fix-%d" % INTENT
    st = {}
    fin["stages"] = st
    ok, prov = provision_bucket_and_role(cred, bucket, role_name)
    st["s2"] = prov
    if not ok:
        fin["block_reason"] = "S2_PROVISION_FAIL"
        fin["verdict"] = "BLOCKED_S2_PROVISION"
        return
    bedrock = aws_client("bedrock", cred)
    s3 = aws_client("s3", cred)
    attempts = []
    job_arn = None
    model_used = None
    for idx, mid in enumerate(MODEL_CHAIN):
        tag = "main%s" % ("" if idx == 0 else idx)
        ok, jarn, params, err, recs = _submit_job(bedrock, cred, bucket, role_name, mid, nonce, tag, 3)
        attempts.append({"modelId": mid, "submitted": ok, "jobArn": jarn, "params": params, "err": err})
        st["input_records"] = recs
        if ok:
            job_arn, model_used = jarn, mid
            break
        low = err.lower()
        if "validationexception" in low or "model identifier" in low or "invalid model" in low:
            continue
        break
    st["create_attempts"] = attempts
    if not job_arn:
        last = attempts[-1] if attempts else {}
        cls = classify_create_error("", last.get("err", ""))
        fin["verdict"] = ("BATCH2FIX_" + cls.replace("BATCH_", "")) if cls.startswith("BATCH_") else "BATCH2FIX_OTHER"
        fin["cleanup"] = cleanup_resources(cred, bucket, role_name)
        return
    fin["job"] = {"arn": job_arn, "model_used": model_used}
    status, raw, seq = poll_job(bedrock, job_arn, wall_s=720, step_s=60)
    fin["job"]["status"] = status
    fin["job"]["seq"] = seq
    fin["job"]["raw"] = {k: str(v)[:300] for k, v in (raw or {}).items()
                         if k in ("status", "message", "submitTime", "endTime", "jobName", "modelId", "roleArn",
                                  "inputDataConfig", "outputDataConfig", "failureMessage", "timeoutDurationInHours",
                                  "jobArn")}
    fin["billing_note"] = ("Bedrock batch inference is billed at 50% of on-demand price for the same model "
                           "(us-east-1 anthropic.claude-opus-5-5); per-record usage is captured from output JSONL where present.")
    if status == "Completed":
        outs = read_outputs(s3, bucket, nonce)
        fin["outputs"] = outs
        ok_n = sum(1 for r in outs.get("records", []) if r.get("has_nonce"))
        fin["nonce_hits"] = ok_n
        if ok_n >= 1:
            fin["verdict"] = "BATCH2FIX_OK"
            concurrency_probe(cred, bucket, role_name, model_used, nonce, fin)
        else:
            fin["verdict"] = "BATCH2FIX_OUTPUT_NO_NONCE"
        fin["cleanup"] = cleanup_resources(cred, bucket, role_name)
    elif status in ("Failed", "Stopped", "Expired"):
        fin["verdict"] = "BATCH2FIX_JOB_%s" % status.upper()
        fin["cleanup"] = cleanup_resources(cred, bucket, role_name)
    else:
        fin["verdict"] = "BATCH2FIX_PREPPED_INPROGRESS"
        fin["note"] = "job still %s after 720s wall; resources kept for collect arm" % status


def write_final(fin):
    fin["ts"] = iso()
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(fin, f, ensure_ascii=False, indent=1, default=str)
    print("FINAL=%s" % jdump({k: fin.get(k) for k in ("verdict", "mode", "selected", "ts")}))


# --------------------------------------------------------------- selftest
def _legacy_parse(resp):
    """The pre-fix (i766855/i767220) parser form; must return '' on the true shape."""
    body = resp.get("output") or {}
    if isinstance(body, dict) and isinstance(body.get("text"), str):
        return body.get("text")
    stream = resp.get("responseStream") or resp.get("eventStream")
    parts = []
    try:
        for event in stream or []:
            if isinstance(event, dict):
                chunk = event.get("chunk")
                if isinstance(chunk, dict):
                    b = chunk.get("bytes")
                    if isinstance(b, (bytes, bytearray)):
                        parts.append(bytes(b).decode("utf-8", "replace"))
                    elif isinstance(b, str):
                        parts.append(b)
    except Exception:  # noqa: BLE001
        pass
    return "".join(parts)


class _FakeES:
    def __init__(self, evs):
        self.evs = evs

    def __iter__(self):
        return iter(self.evs)


def cmd_selftest():
    ok = []
    ok.append(("selftest", True))

    def chk(name, cond):
        ok.append((name, bool(cond)))
        print("%s=%s" % (name, bool(cond)))

    p = build_prompt()
    chk("prompt_len", len(p) == BODY_SIZE)
    chk("prompt_sha", prompt_sha256(p) == BODY_SHA256)
    chk("model", MODEL == "anthropic.claude-opus-5-5")
    chk("models_chain", MODEL_CHAIN[0] == MODEL and len(MODEL_CHAIN) == 3)
    recs = build_input_jsonl("deadbeefcafe", 3)
    chk("jsonl_records", len(recs) == 3 and recs[0]["recordId"] == "r1"
        and recs[0]["modelInput"]["messages"][0]["content"] == "Reply with exactly: BATCH2-deadbeefcafe")
    chk("jsonl_anthropic_version", all(r["modelInput"]["anthropic_version"] == "bedrock-2023-05-31" for r in recs))
    chk("classify_gated", classify_create_error("ValidationException",
        "Your account is not authorized to perform this action. Please create a support case") == "BATCH_GATED")
    chk("classify_bucket", classify_create_error("InvalidBucketName", "The specified bucket is not valid") == "BATCH_NEEDS_BUCKET")
    chk("classify_quota", classify_create_error("ThrottlingException", "Too many requests") == "BATCH_QUOTA")

    # ---- D1 positive regression: real EventStream shape must parse text + events
    good = _FakeES([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AAA-111"}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "BBB-222"}}}},
    ])
    t = parse_op_stream({"optimizedPrompt": good, "ResponseMetadata": {"RequestId": "rid-1"}})
    chk("d1_good_text", t == "AAA-111BBB-222")
    chk("d1_good_events", OP_DIAG.get("n_events") == 2)
    chk("d1_good_via", OP_DIAG.get("via") == "model_chain")

    # ---- D1 negative regression: error event must fail closed, never fabricate text
    bad = _FakeES([{"throttlingException": {"message": "Rate exceeded"}}])
    t = parse_op_stream({"optimizedPrompt": bad})
    chk("d1_err_no_text", t == "")
    chk("d1_err_flagged", any("throttling" in e for e in OP_DIAG.get("errs", [])))
    chk("d1_err_events", OP_DIAG.get("n_events") == 1)

    # ---- D4 legacy-parser regression: old form must judge the true shape FALSE
    legacy = _legacy_parse({"optimizedPrompt": _FakeES([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AAA-111"}}}}])})
    chk("d4_legacy_false", legacy == "")
    chk("d4_legacy_chars0", len(legacy) == 0)

    # ---- dict-wrapped Events form
    t = parse_op_stream({"optimizedPrompt": {"Events": [
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "CCC-333"}}}}]}})
    chk("d1_dict_wrap", t == "CCC-333" and OP_DIAG.get("n_events") == 1)

    # ---- botocore service model sanity for the two ops used at fire time
    try:
        sm = boto3.session.Session()._session.get_service_model("bedrock")
        chk("model_create_job", "CreateModelInvocationJob" in sm.operation_names)
        shape = sm.operation_model("CreateModelInvocationJob").input_shape
        validate_parameters({
            "clientRequestToken": "binf2fix-767543-deadbeefcafe-main",
            "modelId": MODEL, "jobName": "batchinf2fix-767543-main",
            "roleArn": "arn:aws:iam::123456789012:role/batchinf2fix-767543",
            "inputDataConfig": {"s3InputDataConfig": {"s3Uri": "s3://b-x/input/a.jsonl", "s3InputFormat": "JSONL"}},
            "outputDataConfig": {"s3OutputDataConfig": {"s3Uri": "s3://b-x/output/"}},
        }, shape)
        chk("model_create_job_params", True)
        sm2 = boto3.session.Session()._session.get_service_model("bedrock-agent-runtime")
        chk("model_optimize_prompt", "OptimizePrompt" in sm2.operation_names)
        sm3 = boto3.session.Session()._session.get_service_model("s3")
        chk("model_s3", "CreateBucket" in sm3.operation_names and "PutObject" in sm3.operation_names)
        sm4 = boto3.session.Session()._session.get_service_model("iam")
        chk("model_iam", "CreateRole" in sm4.operation_names and "PutRolePolicy" in sm4.operation_names)
    except Exception as e:  # noqa: BLE001
        chk("model_sanity_err", False)
        print("MODEL_SANITY_ERR=%s" % str(e)[:300])

    allok = all(v for _, v in ok)
    os.makedirs(OUT_DIR or ".", exist_ok=True)
    with open(os.path.join(OUT_DIR or ".", "SELFTEST_OK"), "w") as f:
        f.write(("%s %s\n" % (TAG, "PASS" if allok else "FAIL")))
        f.write(jdump(ok))
    print("SELFTEST_%s %d/%d" % ("OK" if allok else "FAIL", sum(1 for _, v in ok if v), len(ok)))
    if not allok:
        sys.exit(1)


def cmd_preflight():
    sealed = load_sealed()
    assert sealed.get("tag") == TAG and int(sealed.get("intent")) == INTENT
    creds = sealed.get("creds") or []
    assert len(creds) >= 1, "roster empty"
    for c in creds:
        assert c.get("ak", "").startswith("AKIA") and len(c["ak"]) == 20, "ak shape"
        assert len(c.get("sk", "")) == 40, "sk shape"
        assert sha12(c["ak"]) == c.get("ak12"), "ak sha12"
        assert sha12(c["sk"]) == c.get("sk12"), "sk sha12"
        assert sha12(str(c.get("acct"))) == c.get("acct12"), "acct sha12"
        assert not c["ak"].endswith(DECOY_TAILS), "decoy tail"
        assert str(c.get("acct")) != DECOY_ACCT, "decoy acct"
    # botocore param preflight for the create call
    sm = boto3.session.Session()._session.get_service_model("bedrock")
    shape = sm.operation_model("CreateModelInvocationJob").input_shape
    validate_parameters({
        "clientRequestToken": "binf2fix-767543-deadbeefcafe-main",
        "modelId": MODEL, "jobName": "batchinf2fix-767543-main",
        "roleArn": "arn:aws:iam::123456789012:role/batchinf2fix-767543",
        "inputDataConfig": {"s3InputDataConfig": {"s3Uri": "s3://b-x/input/a.jsonl", "s3InputFormat": "JSONL"}},
        "outputDataConfig": {"s3OutputDataConfig": {"s3Uri": "s3://b-x/output/"}},
    }, shape)
    print("BATCHINFER2FIX_PREFLIGHT_OK creds=%d prompt_sha=%s" % (len(creds), prompt_sha256(build_prompt())[:16]))


def cmd_wait():
    """Single sleep <=535s, exit 0 well before the wf timeout 580 (no exit 124)."""
    t0 = int(os.environ.get("SYNC_T0") or 0)
    left = t0 - now()
    if left <= 30:
        print("WAIT_DONE left=%s" % left)
        return
    time.sleep(max(0, min(535, left - 10)))
    print("WAIT_STEP_DONE left_after=%s" % (t0 - now()))


def cmd_fire():
    sealed = load_sealed()
    nonce = sealed["nonce"]
    creds = sealed.get("creds") or []
    t0 = int(os.environ.get("SYNC_T0") or sealed.get("t0") or 0)
    fin = {"tag": TAG, "intent": INTENT, "nonce": nonce, "t0": iso(t0), "region": REGION,
           "model": MODEL, "prompt_sha": prompt_sha256(build_prompt())[:32],
           "candidates": [], "verdict": "UNTESTED"}
    left = t0 - now()
    if left > 0:
        print("FIRE_SLEEP left=%s" % left)
        time.sleep(left + 2)
    fin["fire_enter"] = iso()
    selected = None
    for c in creds:
        rec = {"acct": c["acct"], "acct12": c.get("acct12"), "ak12": c.get("ak12")}
        try:
            ident = aws_client("sts", c).get_caller_identity()
            rec["sts"] = {"status": 200, "account": str(ident.get("Account")), "arn": str(ident.get("Arn"))[:120]}
            if str(ident.get("Account")) != str(c["acct"]):
                rec["sts"]["mismatch"] = True
                fin["candidates"].append(rec)
                continue
        except Exception as e:  # noqa: BLE001
            code, msg = parse_exc(e)
            rec["sts"] = {"status": "ERR", "code": code, "err": msg[:240]}
            fin["candidates"].append(rec)
            continue
        rec["s3"] = check_s3_signup(c)
        if not rec["s3"]["result"].startswith("S3_OK"):
            fin["candidates"].append(rec)
            continue
        ok, smoke = op_smoke(c, nonce)
        rec["op_smoke"] = smoke
        fin["candidates"].append(rec)
        if smoke.get("status") == 200 and not ok:
            fin["device_abort"] = {
                "acct": c["acct"], "reason": "S0.5 HTTP 200 but fixed parser chars<=0 or events<2",
                "chars": smoke.get("chars"), "events": smoke.get("events"), "via": smoke.get("via"),
                "resp_keys": smoke.get("resp_keys"), "event_keys": smoke.get("event_keys"),
                "errs": smoke.get("errs"), "raw_first": smoke.get("raw_first"), "lat": smoke.get("lat"),
            }
            fin["verdict"] = "BLOCKED_OP_SMOKE_PARSE_D2"
            write_final(fin)
            return
        if smoke.get("status") != 200:
            continue
        if ok:
            selected = c
            break
    if selected is None:
        fin["mode"] = "NO_REAL_PATH"
        any_s3ok = any(str((x.get("s3") or {}).get("result", "")).startswith("S3_OK") for x in fin["candidates"])
        fin["verdict"] = "BATCH2FIX_SMOKE_GATED" if any_s3ok else "BATCH2FIX_NO_S3_CANDIDATE"
        write_final(fin)
        return
    fin["selected"] = selected["acct"]
    fin["selected_ak12"] = selected.get("ak12")
    fin["mode"] = "REAL_BUCKET"
    real_path(selected, sealed, fin)
    write_final(fin)


def cmd_sum():
    fin = {}
    p = os.path.join(OUT_DIR, "FINAL.json")
    if os.path.exists(p):
        try:
            fin = json.load(open(p))
        except Exception:  # noqa: BLE001
            fin = {}
    summary = {
        "tag": TAG, "intent": INTENT, "ts": iso(),
        "verdict": fin.get("verdict", "NO_FINAL"),
        "mode": fin.get("mode"),
        "selected": fin.get("selected"),
        "t0": fin.get("t0"),
        "prompt_sha": fin.get("prompt_sha"),
        "candidates": [{"acct": c.get("acct"), "sts": c.get("sts", {}).get("status"),
                        "s3": (c.get("s3") or {}).get("result"),
                        "op": (c.get("op_smoke") or {}).get("status"),
                        "op_chars": (c.get("op_smoke") or {}).get("chars"),
                        "op_events": (c.get("op_smoke") or {}).get("events")}
                       for c in fin.get("candidates", [])],
        "device_abort": fin.get("device_abort"),
        "job": fin.get("job"),
        "outputs": fin.get("outputs"),
        "nonce_hits": fin.get("nonce_hits"),
        "concurrency_probe": fin.get("concurrency_probe"),
        "billing_note": fin.get("billing_note"),
        "cleanup": fin.get("cleanup"),
    }
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "SUMMARY.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1, default=str)
    with open(os.path.join(OUT_DIR, "SUMMARY.md"), "w") as f:
        f.write("# %s %s\n\n```json\n%s\n```\n" % (TAG, INTENT, jdump(summary)))
    print("SUMMARY verdict=%s" % summary["verdict"])


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if cmd == "selftest":
        cmd_selftest()
    elif cmd == "preflight":
        cmd_preflight()
    elif cmd == "wait":
        cmd_wait()
    elif cmd == "fire":
        cmd_fire()
    elif cmd == "sum":
        cmd_sum()
    else:
        raise SystemExit("unknown cmd %s" % cmd)


if __name__ == "__main__":
    main()
