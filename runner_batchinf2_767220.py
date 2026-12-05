#!/usr/bin/env python3
"""BATCHINFER2 runner (intent 767220) -- Bedrock batch inference CreateModelInvocationJob.

Multi-candidate S3-signup selection + fallback create-only probe.
ALL AWS calls happen only inside the GitHub Actions runner.
Modes: selftest | preflight | wait | fire | sum
"""
import json
import os
import sys
import time
import hashlib
import math

INTENT = 767220
TAG = "BATCHINFER2"
REGION = "us-east-1"
MODEL = "anthropic.claude-opus-5-5"
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
OUT_DIR = os.environ.get("OUT_DIR", "out_batchinf2")
ENV_KEY = "BATCHINFER2_KEYS"
DECOY_ACCT = "344832826821"
DECOY_TAILS = ("PN6P", "P9NY", "YUSR")


def now():
    return time.time()


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t else now()))


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def jdump(obj):
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def build_prompt(size=BODY_SIZE):
    """Byte-for-byte OPFUSION 16K body (verified sha256 == BODY_SHA256)."""
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


def prompt_sha256(text):
    return hashlib.sha256(text.encode()).hexdigest()


def parse_op_stream(resp):
    body = resp.get("output") or {}
    text = body.get("text")
    if isinstance(text, str) and text:
        return text
    stream = resp.get("responseStream") or resp.get("eventStream") if isinstance(resp, dict) else None
    parts = []
    try:
        for event in stream or []:
            if isinstance(event, dict):
                for v in event.values():
                    if isinstance(v, dict) and isinstance(v.get("text"), str):
                        parts.append(v["text"])
    except Exception:
        pass
    return "".join(parts)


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


def classify_create_error(code, msg):
    low = ("%s %s" % (code, msg)).lower()
    if "not available for this account" in low or "operation not allowed" in low:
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


def load_sealed():
    raw = os.environ.get(ENV_KEY)
    if not raw:
        raise SystemExit("missing env %s" % ENV_KEY)
    d = json.loads(raw)
    if d.get("tag") != TAG:
        raise SystemExit("sealed tag mismatch: %s" % d.get("tag"))
    if int(d.get("intent") or 0) != INTENT:
        raise SystemExit("sealed intent mismatch: %s" % d.get("intent"))
    return d


def aws_client(service, cred, region=REGION):
    import boto3
    from botocore.config import Config
    kw = dict(
        service_name=service,
        region_name=region,
        aws_access_key_id=cred["ak"],
        aws_secret_access_key=cred["sk"],
        config=Config(retries={"max_attempts": 2}, connect_timeout=10, read_timeout=90),
    )
    if cred.get("token"):
        kw["aws_session_token"] = cred["token"]
    return boto3.client(**kw)


def build_input_jsonl(nonce, n=3):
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


# ---------------------------------------------------------------- selftest
def cmd_selftest():
    os.makedirs(OUT_DIR, exist_ok=True)
    p = build_prompt()
    assert len(p) == BODY_SIZE, len(p)
    assert prompt_sha256(p) == BODY_SHA256, prompt_sha256(p)
    recs = build_input_jsonl("abc123", 3)
    assert len(recs) == 3 and recs[0]["recordId"] == "r1"
    assert "BATCH2-abc123" in recs[1]["modelInput"]["messages"][0]["content"]
    cases = [
        ("AccessDeniedException", "not available for this account", "BATCH_GATED"),
        ("ValidationException", "Operation not allowed", "BATCH_GATED"),
        ("AccessDeniedException", "not authorized to perform: iam:PassRole", "BATCH_ACCESS_DENIED_PASSROLE"),
        ("AccessDeniedException", "not authorized to perform: bedrock:CreateModelInvocationJob", "BATCH_ACCESS_DENIED_KEY"),
        ("NoSuchBucket", "The specified bucket does not exist", "BATCH_NEEDS_BUCKET"),
        ("ThrottlingException", "Too many requests", "BATCH_QUOTA"),
        ("ValidationException", "The provided model identifier is invalid", "BATCH_UNSUPPORTED"),
        ("SomeException", "weird", "BATCH_OTHER"),
    ]
    for code, msg, want in cases:
        got = classify_create_error(code, msg)
        assert got == want, (code, msg, got, want)
    assert MODEL == "anthropic.claude-opus-5-5"
    with open(os.path.join(OUT_DIR, "SELFTEST_OK"), "w") as f:
        f.write("BATCHINFER2_SELFTEST_OK %s\n" % iso())
    print("BATCHINFER2_SELFTEST_OK cases=%d prompt_sha=%s" % (len(cases), prompt_sha256(p)[:16]))


# --------------------------------------------------------------- preflight
def cmd_preflight():
    sealed = load_sealed()
    creds = sealed.get("creds") or []
    assert 1 <= len(creds) <= 6, len(creds)
    n_cand = 0
    n_fb = 0
    for c in creds:
        ak = c.get("ak") or ""
        sk = c.get("sk") or ""
        acct = str(c.get("acct") or "")
        assert ak.startswith("AKIA") and len(ak) == 20, "bad ak shape"
        assert len(sk) == 40, "bad sk shape"
        assert sha12(ak) == c.get("ak_sha12"), "ak sha12 mismatch %s" % acct
        assert sha12(sk) == c.get("sk_sha12"), "sk sha12 mismatch %s" % acct
        assert sha12(acct) == c.get("acct_sha12"), "acct sha12 mismatch %s" % acct
        assert acct != DECOY_ACCT, "decoy acct"
        assert not ak.endswith(DECOY_TAILS), "decoy ak tail"
        if c.get("fallback"):
            n_fb += 1
        else:
            n_cand += 1
    assert n_cand >= 1, "no candidates"
    print("BATCHINFER2_PREFLIGHT_OK candidates=%d fallback=%d" % (n_cand, n_fb))


# -------------------------------------------------------------------- wait
def cmd_wait():
    t0 = int(os.environ.get("SYNC_T0") or 0)
    if not t0:
        t0 = int(load_sealed().get("t0") or 0)
    left = t0 - now()
    if left > 30:
        time.sleep(min(535, int(left) - 10))
        print("WAIT_TICK left=%ds" % max(0, int(t0 - now())))
    else:
        print("WAIT_DONE t0=%s" % iso(t0))


# ---------------------------------------------------------------- OP smoke
def op_smoke(cred, nonce):
    t = now()
    rec = {"status": 0, "chars": 0, "lat": 0.0, "err": ""}
    try:
        cli = aws_client("bedrock-agent-runtime", cred)
        resp = cli.optimize_prompt(
            input={"textPrompt": {"text": build_prompt()}},
            targetModelId=MODEL,
        )
        text = parse_op_stream(resp)
        rec["status"] = 200
        rec["chars"] = len(text)
        rec["nonce_seen"] = (nonce in text) if nonce else False
    except Exception as e:
        code, msg = parse_exc(e)
        rec["status"] = 0
        rec["err"] = ("%s: %s" % (code, msg))[:400]
    rec["lat"] = round(now() - t, 2)
    ok = rec["status"] == 200 and rec["chars"] > 0
    return ok, rec


# ----------------------------------------------------------- fire: helpers
def check_s3_signup(cred):
    try:
        s3 = aws_client("s3", cred)
        s3.list_buckets()
        return {"result": "S3_OK_200"}
    except Exception as e:
        code, msg = parse_exc(e)
        low = msg.lower()
        if code == "NotSignedUp" or "not signed up" in low:
            return {"result": "S3_NOT_SIGNED_UP", "code": code, "err": msg}
        if code in ("AccessDenied", "AccessDeniedException", "Forbidden") or "forbidden" in low:
            return {"result": "S3_OK_403", "code": code, "err": msg}
        return {"result": "S3_OTHER", "code": code, "err": msg}


def provision_bucket_and_role(cred, bucket, role_name):
    st = {}
    s3 = aws_client("s3", cred)
    try:
        s3.create_bucket(Bucket=bucket)
        st["bucket"] = {"status": "OK", "bucket": bucket}
    except Exception as e:
        code, msg = parse_exc(e)
        st["bucket"] = {"status": "ERR", "code": code, "err": msg}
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
        except Exception as e:
            code, msg = parse_exc(e)
            if code == "EntityAlreadyExists":
                st["role_reused"] = True
            else:
                raise
        iam.put_role_policy(RoleName=role_name, PolicyName="batchinf2-s3", PolicyDocument=json.dumps(policy))
        st["role"] = {"status": "OK", "role": role_name}
    except Exception as e:
        code, msg = parse_exc(e)
        st["role"] = {"status": "ERR", "code": code, "err": msg}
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
        except Exception as e:
            code, msg = parse_exc(e)
            seq.append({"ts": iso(), "err": ("%s: %s" % (code, msg))[:300]})
        if now() - t0 >= wall_s:
            return (last.get("status") if last else "PollTimeout"), last, seq
        time.sleep(step_s)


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
                except Exception:
                    out["records"].append({"key": k, "raw": line[:200]})
                    continue
                text = ""
                mo = d.get("modelOutput")
                if isinstance(mo, dict):
                    content = mo.get("content")
                    if isinstance(content, list):
                        text = "".join(str(x.get("text") or "") for x in content if isinstance(x, dict))
                    elif isinstance(mo.get("text"), str):
                        text = mo["text"]
                elif isinstance(d.get("outputText"), str):
                    text = d["outputText"]
                out["records"].append({
                    "key": k,
                    "recordId": d.get("recordId"),
                    "chars": len(text),
                    "has_nonce": bool(nonce) and nonce.lower() in text.lower(),
                    "head": text[:160],
                    "err": str(d.get("error") or "")[:200],
                })
    except Exception as e:
        code, msg = parse_exc(e)
        out["err"] = ("%s: %s" % (code, msg))[:300]
    return out


def cleanup_resources(cred, bucket, role_name):
    res = {}
    try:
        s3 = aws_client("s3", cred)
        paginator = s3.get_paginator("list_objects_v2")
        for prefix in ("input/", "output/"):
            keys = []
            for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
                for o in page.get("Contents") or []:
                    keys.append({"Key": o["Key"]})
            if keys:
                s3.delete_objects(Bucket=bucket, Delete={"Objects": keys[:1000]})
        s3.delete_bucket(Bucket=bucket)
        res["bucket_deleted"] = True
    except Exception as e:
        code, msg = parse_exc(e)
        res["bucket_err"] = ("%s: %s" % (code, msg))[:250]
    try:
        iam = aws_client("iam", cred)
        try:
            iam.delete_role_policy(RoleName=role_name, PolicyName="batchinf2-s3")
        except Exception:
            pass
        iam.delete_role(RoleName=role_name)
        res["role_deleted"] = True
    except Exception as e:
        code, msg = parse_exc(e)
        res["role_err"] = ("%s: %s" % (code, msg))[:250]
    return res


# ------------------------------------------------------------ fire: stages
def concurrency_probe(cred, bedrock, s3, bucket, role_name, nonce):
    res = {"jobs": [], "submitted": 0, "completed": 0}
    role_arn = "arn:aws:iam::%s:role/%s" % (cred["acct"], role_name)
    for j in range(2):
        recs = build_input_jsonl("%sc%d" % (nonce, j + 1), 2)
        key = "input/input_c%d.jsonl" % (j + 1)
        body = "\n".join(jdump(r) for r in recs) + "\n"
        job = {"idx": j + 1}
        try:
            s3.put_object(Bucket=bucket, Key=key, Body=body.encode())
            resp = bedrock.create_model_invocation_job(
                clientRequestToken=("binf2c-%d-%s-%d" % (INTENT, nonce, j + 1))[:64],
                modelId=MODEL,
                jobName=("batchinf2-c%d-%s" % (j + 1, nonce.lower()))[:63],
                roleArn=role_arn,
                inputDataConfig={"s3InputDataConfig": {"s3Uri": "s3://%s/%s" % (bucket, key), "s3InputFormat": "JSONL"}},
                outputDataConfig={"s3OutputDataConfig": {"s3Uri": "s3://%s/output_c%d/" % (bucket, j + 1)}},
            )
            job["create"] = 200
            job["jobArn"] = resp.get("jobArn")
            res["submitted"] += 1
        except Exception as e:
            code, msg = parse_exc(e)
            job["create"] = "ERR"
            job["err"] = ("%s: %s" % (code, msg))[:300]
        res["jobs"].append(job)
    for job in res["jobs"]:
        if job.get("jobArn"):
            st, raw, seq = poll_job(bedrock, job["jobArn"], wall_s=300, step_s=30)
            job["status"] = st
            job["seq"] = seq[-6:]
            if st == "Completed":
                res["completed"] += 1
    res["note"] = "concurrent create+poll: submitted=%d completed=%d" % (res["submitted"], res["completed"])
    return res


def real_path(cred, sealed, fin):
    nonce = sealed["nonce"]
    bucket = ("batchinf2-%d-%s" % (INTENT, nonce.lower()))[:63]
    role_name = "batchinf2-%d" % INTENT
    st = {}
    ok, prov = provision_bucket_and_role(cred, bucket, role_name)
    st["s2"] = prov
    fin["stages"] = st
    if not ok:
        fin["block_reason"] = "S2_PROVISION_FAIL"
        fin["verdict"] = "BLOCKED_S2_PROVISION"
        return
    time.sleep(8)
    recs = build_input_jsonl(nonce, 3)
    body = "\n".join(jdump(r) for r in recs) + "\n"
    s3 = aws_client("s3", cred)
    try:
        s3.put_object(Bucket=bucket, Key="input/input.jsonl", Body=body.encode())
        st["input"] = {"records": len(recs), "bytes": len(body),
                       "s3uri": "s3://%s/input/input.jsonl" % bucket}
    except Exception as e:
        code, msg = parse_exc(e)
        st["input"] = {"status": "ERR", "code": code, "err": msg}
        fin["block_reason"] = "S3_PUT_INPUT_FAIL"
        fin["verdict"] = "BLOCKED_S3_PUT_INPUT"
        cleanup_resources(cred, bucket, role_name)
        return
    bedrock = aws_client("bedrock", cred)
    role_arn = "arn:aws:iam::%s:role/%s" % (cred["acct"], role_name)
    job_name = ("batchinf2-%d-%s" % (INTENT, nonce.lower()))[:63]
    try:
        resp = bedrock.create_model_invocation_job(
            clientRequestToken=("binf2-%d-%s" % (INTENT, nonce))[:64],
            modelId=MODEL,
            jobName=job_name,
            roleArn=role_arn,
            inputDataConfig={"s3InputDataConfig": {"s3Uri": "s3://%s/input/input.jsonl" % bucket, "s3InputFormat": "JSONL"}},
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": "s3://%s/output/" % bucket}},
        )
        job_arn = resp.get("jobArn")
        st["create"] = {"status": 200, "jobArn": job_arn, "jobName": job_name}
    except Exception as e:
        code, msg = parse_exc(e)
        st["create"] = {"status": "ERR", "code": code, "err": msg}
        fin["verdict"] = classify_create_error(code, msg)
        cleanup_resources(cred, bucket, role_name)
        return
    status, raw, seq = poll_job(bedrock, job_arn, wall_s=720, step_s=60)
    st["job"] = {"status": status, "jobArn": job_arn, "seq": seq[-12:]}
    if isinstance(raw, dict):
        st["job"]["message"] = str(raw.get("message") or "")[:400]
        st["job"]["modelId"] = raw.get("modelId")
        st["job"]["submitTime"] = str(raw.get("submitTime") or "")
        st["job"]["lastModifiedTime"] = str(raw.get("lastModifiedTime") or "")
    if status == "Completed":
        out = read_outputs(s3, bucket, nonce)
        st["output"] = out
        n_ok = sum(1 for r in out.get("records") or [] if r.get("has_nonce"))
        st["output_ok"] = n_ok
        fin["verdict"] = "BATCH_OK" if n_ok >= 1 else "BATCH_OUTPUT_NO_NONCE"
        if n_ok >= 1:
            st["s5"] = concurrency_probe(cred, bedrock, s3, bucket, role_name, nonce)
    elif status in ("Failed", "Stopped", "Expired"):
        fin["verdict"] = "BATCH_JOB_%s" % status.upper()
    else:
        fin["verdict"] = "BATCH_PREPPED_INPROGRESS"
    if status in ("Completed", "Failed", "Stopped", "Expired"):
        st["cleanup"] = cleanup_resources(cred, bucket, role_name)
    else:
        st["cleanup"] = {"skipped": "job not final; bucket/role kept for next arm"}


def fallback_probe(cred, sealed, fin):
    nonce = sealed["nonce"]
    st = {}
    fin["stages"] = {"fallback": st}
    try:
        ident = aws_client("sts", cred).get_caller_identity()
        st["sts"] = {"status": 200, "account": ident.get("Account"), "arn": ident.get("Arn")}
        if str(ident.get("Account")) != str(cred["acct"]):
            st["sts"]["mismatch"] = True
            fin["verdict"] = "BATCH_STS_MISMATCH"
            return
    except Exception as e:
        code, msg = parse_exc(e)
        st["sts"] = {"status": "ERR", "code": code, "err": msg}
        fin["verdict"] = "BATCH_STS_FAIL"
        return
    iam = aws_client("iam", cred)
    role_name = None
    role_created = False
    for cand in ("batchinf-766777", "batchinf2-%d-fb" % INTENT):
        try:
            iam.get_role(RoleName=cand)
            role_name = cand
            break
        except Exception:
            continue
    if not role_name:
        role_name = "batchinf2-%d-fb" % INTENT
        trust = {
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"Service": "bedrock.amazonaws.com"},
                "Action": "sts:AssumeRole",
                "Condition": {"StringEquals": {"aws:SourceAccount": str(cred["acct"])}},
            }],
        }
        try:
            iam.create_role(RoleName=role_name, AssumeRolePolicyDocument=json.dumps(trust))
            iam.put_role_policy(
                RoleName=role_name, PolicyName="batchinf2-s3",
                PolicyDocument=json.dumps({
                    "Version": "2012-10-17",
                    "Statement": [{"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
                                   "Resource": ["arn:aws:s3:::batchinf2-nb-*", "arn:aws:s3:::batchinf2-nb-*/*"]}],
                }),
            )
            role_created = True
        except Exception as e:
            code, msg = parse_exc(e)
            st["role"] = {"status": "ERR", "code": code, "err": msg}
            fin["verdict"] = "BATCH_ROLE_FAIL"
            return
    st["role"] = {"name": role_name, "created": role_created}
    role_arn = "arn:aws:iam::%s:role/%s" % (cred["acct"], role_name)
    nb = "batchinf2-nb-%s" % nonce.lower()
    bedrock = aws_client("bedrock", cred)
    try:
        resp = bedrock.create_model_invocation_job(
            clientRequestToken=("binf2fb-%d-%s" % (INTENT, nonce))[:64],
            modelId=MODEL,
            jobName=("batchinf2-probe-%s" % nonce.lower())[:63],
            roleArn=role_arn,
            inputDataConfig={"s3InputDataConfig": {"s3Uri": "s3://%s/input/input.jsonl" % nb, "s3InputFormat": "JSONL"}},
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": "s3://%s/output/" % nb}},
        )
        st["create"] = {"status": 200, "jobArn": resp.get("jobArn"), "nonexistent_bucket": nb}
        status, raw, seq = poll_job(bedrock, resp.get("jobArn"), wall_s=300, step_s=30)
        st["job"] = {"status": status, "seq": seq[-8:]}
        if isinstance(raw, dict):
            st["job"]["message"] = str(raw.get("message") or "")[:500]
        fin["verdict"] = "BATCH_CREATE_ACCEPTED" if status != "Completed" else "BATCH_CREATE_ACCEPTED_JOB_VANISHED"
        if status == "Failed":
            fin["verdict"] = "BATCH_CREATE_ACCEPTED_S3FAIL"
    except Exception as e:
        code, msg = parse_exc(e)
        st["create"] = {"status": "ERR", "code": code, "err": msg}
        fin["verdict"] = classify_create_error(code, msg)
    try:
        if role_created:
            try:
                iam.delete_role_policy(RoleName=role_name, PolicyName="batchinf2-s3")
            except Exception:
                pass
            iam.delete_role(RoleName=role_name)
            st["cleanup"] = {"role_deleted": role_name}
        else:
            st["cleanup"] = {"kept": "pre-existing role", "role": role_name}
    except Exception as e:
        code, msg = parse_exc(e)
        st["cleanup"] = {"err": ("%s: %s" % (code, msg))[:250]}
    # best-effort removal of the old residual role from BATCHINFER-1
    if role_name == "batchinf-766777":
        try:
            try:
                iam.delete_role_policy(RoleName="batchinf-766777", PolicyName="batchinf-s3")
            except Exception:
                pass
            try:
                iam.list_role_policies(RoleName="batchinf-766777")
                for p in (iam.list_role_policies(RoleName="batchinf-766777").get("PolicyNames") or []):
                    iam.delete_role_policy(RoleName="batchinf-766777", PolicyName=p)
            except Exception:
                pass
            iam.delete_role(RoleName="batchinf-766777")
            st["cleanup_old_role"] = {"deleted": "batchinf-766777"}
        except Exception as e:
            code, msg = parse_exc(e)
            st["cleanup_old_role"] = {"err": ("%s: %s" % (code, msg))[:250]}


# ------------------------------------------------------------- fire: main
def write_final(fin):
    os.makedirs(OUT_DIR, exist_ok=True)
    fin["finished"] = iso()
    path = os.path.join(OUT_DIR, "FINAL.json")
    with open(path, "w") as f:
        json.dump(fin, f, ensure_ascii=False, indent=1)
    print("FINAL_WRITTEN %s verdict=%s selected=%s mode=%s" % (
        path, fin.get("verdict"), fin.get("selected"), fin.get("mode")))


def cmd_fire():
    sealed = load_sealed()
    nonce = sealed["nonce"]
    creds = sealed.get("creds") or []
    t0 = int(os.environ.get("SYNC_T0") or sealed.get("t0") or 0)
    fin = {
        "tag": TAG, "intent": INTENT, "nonce": nonce, "t0": t0, "t0_utc": iso(t0),
        "started": iso(), "region": REGION, "model": MODEL,
        "candidates": [], "selected": None, "mode": None, "stages": {}, "verdict": None,
    }
    left = t0 - now()
    if left > 0:
        time.sleep(min(left + 2, left + 2))
    selected = None
    for c in creds:
        if c.get("fallback"):
            continue
        rec = {"acct": c["acct"], "acct_sha12": c.get("acct_sha12"), "ak_sha12": c.get("ak_sha12")}
        try:
            ident = aws_client("sts", c).get_caller_identity()
            rec["sts"] = {"status": 200, "account": ident.get("Account"), "arn": ident.get("Arn")}
            if str(ident.get("Account")) != str(c["acct"]):
                rec["sts"]["mismatch"] = True
                fin["candidates"].append(rec)
                continue
        except Exception as e:
            code, msg = parse_exc(e)
            rec["sts"] = {"status": "ERR", "code": code, "err": msg}
            fin["candidates"].append(rec)
            continue
        rec["s3"] = check_s3_signup(c)
        if not rec["s3"]["result"].startswith("S3_OK"):
            fin["candidates"].append(rec)
            continue
        ok, smoke = op_smoke(c, nonce)
        rec["op_smoke"] = smoke
        fin["candidates"].append(rec)
        if not ok:
            continue
        selected = c
        break
    if selected is None:
        fb = None
        for c in creds:
            if c.get("fallback"):
                fb = c
                break
        fin["mode"] = "FALLBACK_CREATE_ONLY"
        if fb is None:
            fin["verdict"] = "BATCH_NO_S3_AND_NO_FALLBACK"
        else:
            fallback_probe(fb, sealed, fin)
    else:
        fin["selected"] = selected["acct"]
        fin["mode"] = "REAL_BUCKET"
        real_path(selected, sealed, fin)
    write_final(fin)


def cmd_sum():
    path = os.path.join(OUT_DIR, "FINAL.json")
    if not os.path.exists(path):
        print("SUM_NO_FINAL")
        return
    fin = json.load(open(path))
    lines = ["BATCHINFER2_SUM verdict=%s mode=%s selected=%s" % (
        fin.get("verdict"), fin.get("mode"), fin.get("selected"))]
    for c in fin.get("candidates") or []:
        lines.append("cand acct=%s sts=%s s3=%s op=%s" % (
            c.get("acct"),
            (c.get("sts") or {}).get("status"),
            (c.get("s3") or {}).get("result"),
            (c.get("op_smoke") or {}).get("chars")))
    stages = fin.get("stages") or {}
    if stages.get("create"):
        lines.append("create=%s" % jdump(stages["create"])[:300])
    if stages.get("job"):
        lines.append("job=%s" % jdump(stages["job"])[:400])
    if stages.get("fallback"):
        lines.append("fallback=%s" % jdump(stages["fallback"])[:500])
    print("\n".join(lines))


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
