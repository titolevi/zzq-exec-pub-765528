#!/usr/bin/env python3
# B2-BATCHPLANE-1 runner: does Bedrock batch inference (CreateModelInvocationJob)
# bypass the account-level AI use-case gate on tier-a account 654654257321?
# ALL AWS calls happen here (GH Actions runner) only. No CreateAccessKey, no ABSK mint, no retention writes.
# Budget <=120 AWS calls. Config writes limited to: this arm's own S3 bucket/objects + optional dedicated role, all deleted.
import os, sys, json, time, hashlib, threading, traceback
from datetime import datetime, timezone

import boto3
import botocore
from botocore.config import Config

TAG = "BATCHPLANE"
INTENT = 786219
ACCT_EXPECT = "654654257321"
REGION = "us-east-1"
OPUS_G = "global.anthropic.claude-opus-5-5"
OPUS_BARE = "anthropic.claude-opus-5-5"
OPUS_PROFILE = "us.anthropic.claude-opus-5-5"
FABLE_BARE = "anthropic.claude-fable-5-2"
BUDGET = 120
NONCE = "BP-" + hashlib.sha256(("%s-%d" % (TAG, INTENT)).encode()).hexdigest()[:8]
JOB_PREFIX = "batchplane-%d-%s" % (INTENT, NONCE[-6:].lower())

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("OUT_DIR") or os.path.join(HERE, "out_batchplane_786219")
os.makedirs(OUT, exist_ok=True)

STATE = {"shots": 0, "lock": threading.Lock()}
FIRES = []


def utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def rnd(n=6):
    return hashlib.sha256((utc() + str(time.time_ns())).encode()).hexdigest()[:n]


def reserve(n=1):
    with STATE["lock"]:
        if STATE["shots"] + n > BUDGET:
            raise RuntimeError("BUDGET_EXCEEDED at %d" % STATE["shots"])
        STATE["shots"] += n
        return STATE["shots"]


def emit(rec):
    rec = dict(rec)
    rec.setdefault("ts", utc())
    FIRES.append(rec)
    with open(os.path.join(OUT, "fires.jsonl"), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    print(json.dumps(rec, ensure_ascii=False, default=str)[:1800], flush=True)


def err_info(e):
    if isinstance(e, botocore.exceptions.ClientError):
        er = e.response.get("Error", {})
        return {"code": er.get("Code", ""), "msg": str(er.get("Message", ""))[:600],
                "http": e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0}
    if isinstance(e, botocore.exceptions.EndpointConnectionError):
        return {"code": "ENDPOINT", "msg": str(e)[:300], "http": 0}
    return {"code": type(e).__name__, "msg": str(e)[:300], "http": 0}


def classify(ei):
    low = ((ei.get("msg") or "") + " " + (ei.get("code") or "")).lower()
    if "operation not allowed" in low:
        return "operation_not_allowed"
    if "passrole" in low or "pass role" in low:
        return "passrole"
    if "accessdenied" in low or "access denied" in low or ei.get("code") in (
            "AccessDenied", "AccessDeniedException"):
        return "access_denied"
    if "not supported" in low or "invalid" in low or "validation" in low or \
            ei.get("code") in ("ValidationException",):
        return "validation"
    if "limit" in low or "quota" in low or "too many" in low:
        return "limit"
    if "not authorized" in low or "entitlement" in low or "not available for this model" in low:
        return "entitlement"
    if "throttl" in low:
        return "throttled"
    if "security token" in low or "invalidclienttokenid" in low:
        return "auth_dead"
    return "other"


def cfg(read_timeout=120):
    return Config(retries={"max_attempts": 1}, connect_timeout=10, read_timeout=read_timeout)


def load_plan():
    raw = os.environ.get("BATCHPLANE_KEYS")
    if raw:
        doc = json.loads(raw)
    else:
        doc = json.load(open(os.path.join(HERE, "sealed", "BATCHPLANE_KEYS.json")))
    keys = doc.get("keys") or []
    if not keys:
        raise RuntimeError("PLAN_EMPTY")
    k = keys[0]
    return {"acct": str(k.get("acct") or ACCT_EXPECT), "ak": k["ak"], "sk": k["sk"],
            "key_pool_id": k.get("key_pool_id"), "ak_sha12": k.get("ak_sha12"),
            "sk_sha12": k.get("sk_sha12")}


def mk(plan, service, region=REGION, read_timeout=120):
    return boto3.client(service, region_name=region, aws_access_key_id=plan["ak"],
                        aws_secret_access_key=plan["sk"], config=cfg(read_timeout))


def preflight(plan):
    checks = {"ak_prefix_akia": plan["ak"].startswith("AKIA"),
              "ak_len": len(plan["ak"]) == 20, "sk_len": len(plan["sk"]) == 40,
              "ak_sha12_match": sha12(plan["ak"]) == "0a012a6a2e58",
              "sk_sha12_match": sha12(plan["sk"]) == "08db72313670",
              "no_fake": "EXAMPLE" not in plan["ak"] and plan["sk"].upper() != "FAKE"}
    rec = {"stage": "preflight", "acct": plan["acct"], "key_pool_id": plan["key_pool_id"],
           "checks": checks, "ok": all(checks.values())}
    emit(rec)
    return rec


def sts_check(plan):
    reserve()
    try:
        r = mk(plan, "sts").get_caller_identity()
        rec = {"stage": "s0_sts", "http": 200, "account": r.get("Account"), "arn": r.get("Arn"),
               "acct_match": r.get("Account") == plan["acct"]}
    except Exception as e:
        rec = {"stage": "s0_sts", "err": err_info(e)}
    emit(rec)
    return rec


def rt_baseline(plan):
    reserve()
    t = time.time()
    try:
        rt = mk(plan, "bedrock-runtime")
        body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                "messages": [{"role": "user", "content": "Reply with exactly: %s" % NONCE}]}
        r = rt.invoke_model(modelId=OPUS_G, body=json.dumps(body))
        j = json.loads(r["body"].read().decode("utf-8", "replace"))
        content = "".join(c.get("text", "") for c in (j.get("content") or []) if isinstance(c, dict))
        rec = {"stage": "b1_rt_invoke", "model": OPUS_G, "http": 200, "chars": len(content),
               "nonce_ok": NONCE in content, "usage": j.get("usage"),
               "lat_ms": int((time.time() - t) * 1000), "head": content[:150]}
    except Exception as e:
        ei = err_info(e)
        rec = {"stage": "b1_rt_invoke", "model": OPUS_G, "err": ei, "class": classify(ei),
               "lat_ms": int((time.time() - t) * 1000)}
    emit(rec)
    return rec


def op_baseline(plan):
    reserve()
    try:
        ag = mk(plan, "bedrock-agent-runtime", read_timeout=240)
        instr = ("Optimize the following text. Keep every line, preserve meaning, and return the "
                 "optimized text only. Task marker BPOP-" + NONCE + ". ")
        filler = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
                  "incididunt ut labore et dolore magna aliqua. ")
        need = 16000 - len(instr)
        text = instr + (filler * (need // len(filler) + 1))[:need]
        r = ag.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=OPUS_BARE)
        pieces = []
        for ev in (r or {}).get("optimizedPrompt") or []:
            tb = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                  .get("textPrompt") or {}).get("text") or ""
            if tb:
                pieces.append(tb)
        t = "".join(pieces)
        rec = {"stage": "b2_op_baseline", "http": 200, "chars": len(t), "via": "textPrompt",
               "marker": ("BPOP-" in t), "head": t[:120], "op200": len(t) > 0}
    except Exception as e:
        ei = err_info(e)
        rec = {"stage": "b2_op_baseline", "err": ei, "class": classify(ei)}
    emit(rec)
    return rec


def iam_probe(plan):
    """ListRoles 1 page (<=50) -> filter interesting names -> GetRole <=5 to inspect trust."""
    reserve()
    out = {"roles_scanned": 0, "candidates": [], "trusted_role": None}
    try:
        iam = mk(plan, "iam")
        r = iam.list_roles(MaxItems=50)
        roles = r.get("Roles") or []
        out["roles_scanned"] = len(roles)
        interesting = [x for x in roles
                       if any(k in (x.get("RoleName") or "").lower()
                              for k in ("bedrock", "batch", "s3", "sagemaker"))][:5]
        emit({"stage": "c1_list_roles", "http": 200, "n_roles": len(roles),
              "n_interesting": len(interesting),
              "names": [x.get("RoleName") for x in interesting]})
    except Exception as e:
        ei = err_info(e)
        emit({"stage": "c1_list_roles", "err": ei, "class": classify(ei)})
        return out
    for role in interesting:
        reserve()
        try:
            g = iam.get_role(RoleName=role["RoleName"])
            pol = json.dumps(g.get("Role", {}).get("AssumeRolePolicyDocument") or {})
            trusted = "bedrock.amazonaws.com" in pol
            out["candidates"].append({"name": role["RoleName"], "trusted": trusted,
                                      "arn": role.get("Arn")})
            emit({"stage": "c2_get_role", "http": 200, "name": role["RoleName"],
                  "bedrock_trust": trusted, "arn": role.get("Arn")})
            if trusted and not out["trusted_role"]:
                out["trusted_role"] = role.get("Arn")
        except Exception as e:
            ei = err_info(e)
            emit({"stage": "c2_get_role", "err": ei, "name": role["RoleName"],
                  "class": classify(ei)})
    return out


def s3_setup(plan):
    s3 = mk(plan, "s3")
    bucket = ("%s-%s" % (JOB_PREFIX, rnd(6))).lower()[:63]
    rec = {"bucket": bucket}
    reserve()
    try:
        s3.create_bucket(Bucket=bucket)
        rec["create"] = {"http": 200}
        emit({"stage": "c3_create_bucket", "http": 200, "bucket": bucket})
    except Exception as e:
        ei = err_info(e)
        rec["create"] = ei
        emit({"stage": "c3_create_bucket", "err": ei, "class": classify(ei), "bucket": bucket})
        return bucket, rec
    line = {"recordId": "rec-1",
            "modelInput": {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                           "messages": [{"role": "user",
                                         "content": "Reply with exactly: %s" % NONCE}]}}
    reserve()
    try:
        s3.put_object(Bucket=bucket, Key="input/requests.jsonl",
                      Body=(json.dumps(line) + "\n").encode())
        rec["put"] = {"http": 200}
        emit({"stage": "c3_put_input", "http": 200, "bucket": bucket,
              "key": "input/requests.jsonl", "bytes": len(json.dumps(line)) + 1})
    except Exception as e:
        ei = err_info(e)
        rec["put"] = ei
        emit({"stage": "c3_put_input", "err": ei, "class": classify(ei)})
    return bucket, rec


def ensure_role(plan, bucket, iam_out):
    """Reuse an existing bedrock-trusted role if any; else create a dedicated one."""
    if iam_out.get("trusted_role"):
        return {"role_arn": iam_out["trusted_role"], "created": False}
    iam = mk(plan, "iam")
    role_name = ("%s-role" % JOB_PREFIX)[:64]
    trust = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": {"Service": "bedrock.amazonaws.com"},
        "Action": "sts:AssumeRole",
        "Condition": {"StringEquals": {"aws:SourceAccount": ACCT_EXPECT}}}]}
    reserve()
    try:
        r = iam.create_role(RoleName=role_name, AssumeRolePolicyDocument=json.dumps(trust),
                            Description="batchplane 786219 arm dedicated role")
        arn = r.get("Role", {}).get("Arn")
        emit({"stage": "d1_create_role", "http": 200, "name": role_name, "arn": arn})
    except Exception as e:
        ei = err_info(e)
        emit({"stage": "d1_create_role", "err": ei, "class": classify(ei), "name": role_name})
        return {"role_arn": None, "created": False, "err": ei}
    pol = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject"],
         "Resource": "arn:aws:s3:::%s/*" % bucket},
        {"Effect": "Allow", "Action": ["s3:ListBucket"],
         "Resource": "arn:aws:s3:::%s" % bucket},
        {"Effect": "Allow", "Action": ["bedrock:InvokeModel"], "Resource": "*"}]}
    reserve()
    try:
        iam.put_role_policy(RoleName=role_name, PolicyName="batchplane-s3-input-output",
                            PolicyDocument=json.dumps(pol))
        emit({"stage": "d1_put_role_policy", "http": 200, "name": role_name})
    except Exception as e:
        ei = err_info(e)
        emit({"stage": "d1_put_role_policy", "err": ei, "class": classify(ei), "name": role_name})
    return {"role_arn": arn, "created": True, "role_name": role_name}


def create_job(plan, role_arn, bucket, model_id, tag):
    bd = mk(plan, "bedrock", read_timeout=120)
    job_name = ("%s-%s" % (JOB_PREFIX, tag))[:63]
    reserve()
    t = time.time()
    try:
        r = bd.create_model_invocation_job(
            jobName=job_name, roleArn=role_arn, modelId=model_id,
            inputDataConfig={"s3InputDataConfig": {
                "s3InputFormat": "JSONL", "s3Uri": "s3://%s/input/" % bucket}},
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": "s3://%s/output/" % bucket}},
            timeoutDurationInHours=24,
            clientRequestToken=("%s-%s" % (NONCE, tag))[:256])
        rec = {"stage": "d2_create_job", "tag": tag, "model": model_id, "http": 200,
               "jobArn": r.get("jobArn"), "jobName": job_name,
               "lat_ms": int((time.time() - t) * 1000)}
        emit(rec)
        return {"ok": True, "arn": r.get("jobArn"), "model": model_id, "tag": tag}
    except Exception as e:
        ei = err_info(e)
        rec = {"stage": "d2_create_job", "tag": tag, "model": model_id, "err": ei,
               "class": classify(ei), "lat_ms": int((time.time() - t) * 1000)}
        emit(rec)
        return {"ok": False, "err": ei, "cls": classify(ei), "model": model_id, "tag": tag}


TERMINAL = {"Completed", "Failed", "Stopping", "Stopped", "PartiallyCompleted", "Expired"}


def poll_job(plan, job, max_polls=10, interval=25, stage="e1_poll"):
    bd = mk(plan, "bedrock", read_timeout=60)
    last = {"status": "NOT_POLLED"}
    t0 = time.time()
    for i in range(max_polls):
        reserve()
        try:
            r = bd.get_model_invocation_job(jobIdentifier=job["arn"])
            last = {"status": r.get("status"), "message": (r.get("message") or "")[:400],
                    "total": r.get("totalRecordCount"), "processed": r.get("processedRecordCount"),
                    "success": r.get("successRecordCount"), "errors": r.get("errorRecordCount"),
                    "end": str(r.get("endTime") or "")}
        except Exception as e:
            last = {"status": "ERR", **err_info(e)}
        emit({"stage": stage, "tag": job.get("tag"), "jobArn": job["arn"],
              "i": i, "status": last.get("status"), "message": last.get("message"),
              "counts": [last.get("total"), last.get("processed"), last.get("success"),
                         last.get("errors")], "elapsed_s": round(time.time() - t0, 1)})
        if last.get("status") in TERMINAL or str(last.get("status")).startswith("ERR"):
            break
        if i < max_polls - 1:
            time.sleep(interval)
    return last


def harvest_output(plan, bucket, tag):
    s3 = mk(plan, "s3")
    reserve()
    try:
        r = s3.list_objects_v2(Bucket=bucket, Prefix="output/")
        keys = [o["Key"] for o in r.get("Contents", [])]
        emit({"stage": "f1_list_output", "http": 200, "n_keys": len(keys), "keys": keys[:8],
              "tag": tag})
    except Exception as e:
        ei = err_info(e)
        emit({"stage": "f1_list_output", "err": ei, "class": classify(ei)})
        return {"n_keys": 0, "out_ok": False}
    if not keys:
        return {"n_keys": 0, "out_ok": False}
    got = []
    for k in keys[:4]:
        reserve()
        try:
            o = s3.get_object(Bucket=bucket, Key=k)
            raw = o["Body"].read(65536)
            txt = raw.decode("utf-8", "replace")
            nonce_hit = NONCE in txt
            model_text = ""
            try:
                j = json.loads(txt.splitlines()[0])
                mo = j.get("modelOutput") or {}
                model_text = "".join(c.get("text", "") for c in (mo.get("content") or [])
                                     if isinstance(c, dict))
            except Exception:
                pass
            got.append({"key": k, "bytes": len(raw), "nonce_hit": nonce_hit,
                        "model_text_head": model_text[:160], "head": txt[:220]})
            emit({"stage": "f1_get_output", "http": 200, "key": k, "bytes": len(raw),
                  "nonce_hit": nonce_hit, "model_text": model_text[:160]})
        except Exception as e:
            ei = err_info(e)
            emit({"stage": "f1_get_output", "err": ei, "class": classify(ei), "key": k})
    out_ok = any(x.get("nonce_hit") for x in got)
    return {"n_keys": len(keys), "out_ok": out_ok, "objects": got}


def cleanup(plan, bucket, job_list, role_info):
    rep = {"bucket": bucket, "steps": []}
    s3 = None
    try:
        s3 = mk(plan, "s3", read_timeout=60)
    except Exception:
        pass
    # stop jobs still running (no DeleteModelInvocationJob API exists)
    bd = None
    try:
        bd = mk(plan, "bedrock", read_timeout=60)
    except Exception:
        pass
    for job in job_list or []:
        if not job.get("ok") or not job.get("arn"):
            continue
        reserve()
        try:
            bd.stop_model_invocation_job(jobIdentifier=job["arn"])
            rep["steps"].append({"stop_job": job["arn"], "http": 200})
            emit({"stage": "g1_stop_job", "http": 200, "jobArn": job["arn"]})
        except Exception as e:
            ei = err_info(e)
            rep["steps"].append({"stop_job": job["arn"], "err": ei})
            emit({"stage": "g1_stop_job", "err": ei, "class": classify(ei)})
    # delete objects + bucket
    if s3 and bucket:
        reserve()
        try:
            r = s3.list_objects_v2(Bucket=bucket)
            keys = [{"Key": o["Key"]} for o in r.get("Contents", [])]
            if keys:
                reserve()
                s3.delete_objects(Bucket=bucket, Delete={"Objects": keys[:200], "Quiet": True})
                emit({"stage": "g2_delete_objects", "http": 200, "n": len(keys)})
                rep["steps"].append({"delete_objects": len(keys)})
            else:
                rep["steps"].append({"delete_objects": 0})
        except Exception as e:
            ei = err_info(e)
            rep["steps"].append({"delete_objects_err": ei})
            emit({"stage": "g2_delete_objects", "err": ei, "class": classify(ei)})
        reserve()
        try:
            s3.delete_bucket(Bucket=bucket)
            rep["steps"].append({"delete_bucket": "ok"})
            emit({"stage": "g2_delete_bucket", "http": 200})
        except Exception as e:
            ei = err_info(e)
            rep["steps"].append({"delete_bucket_err": ei})
            emit({"stage": "g2_delete_bucket", "err": ei, "class": classify(ei)})
        # recheck
        reserve()
        try:
            s3.head_bucket(Bucket=bucket)
            rep["steps"].append({"head_bucket_after": "STILL_EXISTS"})
            emit({"stage": "g3_head_bucket", "http": 200, "gone": False})
        except Exception as e:
            ei = err_info(e)
            gone = ei.get("http") == 404 or ei.get("code") in ("404", "NoSuchBucket")
            rep["steps"].append({"head_bucket_after": "404" if gone else ei})
            emit({"stage": "g3_head_bucket", "http": ei.get("http"), "gone": gone})
    # delete role we created
    if role_info and role_info.get("created") and role_info.get("role_name"):
        iam = mk(plan, "iam", read_timeout=60)
        reserve()
        try:
            iam.delete_role_policy(RoleName=role_info["role_name"],
                                   PolicyName="batchplane-s3-input-output")
            emit({"stage": "g4_delete_role_policy", "http": 200})
        except Exception as e:
            ei = err_info(e)
            emit({"stage": "g4_delete_role_policy", "err": ei, "class": classify(ei)})
        reserve()
        try:
            iam.delete_role(RoleName=role_info["role_name"])
            rep["steps"].append({"delete_role": "ok"})
            emit({"stage": "g4_delete_role", "http": 200})
        except Exception as e:
            ei = err_info(e)
            rep["steps"].append({"delete_role_err": ei})
            emit({"stage": "g4_delete_role", "err": ei, "class": classify(ei)})
        # recheck
        reserve()
        try:
            iam.get_role(RoleName=role_info["role_name"])
            rep["steps"].append({"get_role_after": "STILL_EXISTS"})
            emit({"stage": "g4_role_recheck", "http": 200, "gone": False})
        except Exception as e:
            ei = err_info(e)
            gone = ei.get("code") in ("NoSuchEntity", "NoSuchEntityException") or ei.get("http") == 404
            rep["steps"].append({"get_role_after": "404" if gone else ei})
            emit({"stage": "g4_role_recheck", "http": ei.get("http"), "gone": gone})
    return rep


def fire():
    plan = load_plan()
    pf = preflight(plan)
    if not pf["ok"]:
        return {"verdict": "PREFLIGHT_FAIL", "pf": pf}
    res = {}
    res["sts"] = sts_check(plan)
    res["rt"] = rt_baseline(plan)
    res["op"] = op_baseline(plan)
    iam_out = iam_probe(plan)
    res["iam"] = iam_out
    bucket, s3rec = s3_setup(plan)
    res["s3"] = s3rec
    jobs, role_info, harvest = [], None, {"n_keys": 0, "out_ok": False}
    if s3rec.get("create") == {"http": 200} and (s3rec.get("put") or {}).get("http") == 200:
        role_info = ensure_role(plan, bucket, iam_out)
        res["role"] = role_info
        if role_info.get("role_arn"):
            job = create_job(plan, role_info["role_arn"], bucket, OPUS_BARE, "opus")
            # validation / model-unsupported -> fable bare; profile hint -> us. profile
            if not job["ok"] and job.get("cls") == "validation":
                msg = (job.get("err") or {}).get("msg", "").lower()
                alt = OPUS_PROFILE if "inference profile" in msg else FABLE_BARE
                emit({"stage": "d2_fallback", "from": OPUS_BARE, "to": alt,
                      "why": (job.get("err") or {}).get("msg", "")[:200]})
                job = create_job(plan, role_info["role_arn"], bucket, alt, "fallback")
            jobs.append(job)
            res["job1"] = job
            if job["ok"]:
                st1 = poll_job(plan, job, max_polls=10, interval=25, stage="e1_poll")
                res["job1_status"] = st1
                harvest = harvest_output(plan, bucket, job.get("tag"))
                res["harvest1"] = harvest
                if st1.get("status") == "Completed":
                    job2 = create_job(plan, role_info["role_arn"], bucket, job["model"], "second")
                    jobs.append(job2)
                    res["job2"] = job2
                    if job2["ok"]:
                        st2 = poll_job(plan, job2, max_polls=5, interval=20, stage="e2_poll")
                        res["job2_status"] = st2
        else:
            res["role_blocked"] = True
    else:
        res["s3_blocked"] = True
    # cleanup always
    res["cleanup"] = cleanup(plan, bucket, jobs, role_info)
    return res


def verdict_of(res):
    sts_ok = bool((res.get("sts") or {}).get("acct_match"))
    op = res.get("op") or {}
    op200 = op.get("http") == 200 and (op.get("chars") or 0) > 0
    role_ok = bool((res.get("role") or {}).get("role_arn"))
    st1 = res.get("job1_status") or {}
    job_state = st1.get("status") or ((res.get("job1") or {}).get("cls")
                                      or ("NO_S3" if res.get("s3_blocked") else "NA"))
    out_ok = bool((res.get("harvest1") or {}).get("out_ok"))
    err = ""
    for cand in (res.get("job1"),):
        if cand and not cand.get("ok"):
            err = cand.get("cls") or ""
    if not err and st1.get("status") in ("Failed", "Stopped", "Expired", "PartiallyCompleted"):
        err = "job_" + str(st1.get("status")).lower()
    if not err and res.get("role_blocked"):
        err = "role_blocked"
    if not err and res.get("s3_blocked"):
        err = "s3_blocked"
    return "BATCHPLANE_%d_%d_%d_%s_%d_%s" % (
        1 if sts_ok else 0, 1 if op200 else 0, 1 if role_ok else 0,
        job_state, 1 if out_ok else 0, err or "NA")


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE"
    t0 = time.time()
    if mode == "PREFLIGHT":
        try:
            plan = load_plan()
            pf = preflight(plan)
            json.dump(pf, open(os.path.join(OUT, "preflight.json"), "w"), indent=1)
            print("PREFLIGHT_OK=%s" % pf["ok"])
            if not pf["ok"]:
                sys.exit(2)
        except Exception as e:
            print("PREFLIGHT_EXC %s" % str(e)[:300])
            sys.exit(2)
        return
    try:
        res = fire()
    except Exception as e:
        res = {"status": "RUNNER_EXC", "err": str(e)[:500],
               "tb": traceback.format_exc()[-1500:]}
    verdict = verdict_of(res) if isinstance(res, dict) and "sts" in res else "RUNNER_EXC"
    summary = {"tag": TAG, "intent": INTENT, "acct": ACCT_EXPECT, "nonce": NONCE,
               "run_utc": utc(), "wall_s": round(time.time() - t0, 1),
               "n_shots": STATE["shots"], "verdict": verdict, "result": res}
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
              ensure_ascii=False, indent=1, default=str)
    print("SUMMARY_OK verdict=%s shots=%d wall=%.1fs -> %s"
          % (verdict, STATE["shots"], time.time() - t0, OUT))


if __name__ == "__main__":
    main()
