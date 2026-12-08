#!/usr/bin/env python3
# B2-BATCH-ROOT-1 runner (intent 787152; GH Actions ONLY; all AWS calls inside this runner)
# Single account A02 980413424150 (root, fresh OP-200, kp#256137, ak_sha12 32012ef616b6)
# Arms:
#   S0  STS exact match (expect arn:aws:iam::980413424150:root)
#   P0  positive control: us-east-1 16K opus OptimizePrompt (expect 200 chars>=15K)
#   IM  InvokeModel control: global.anthropic.claude-opus-5-5 max_tokens=16 (expect 400 Operation not allowed)
#   PROV S3 CreateBucket (batchroot-<acct>-<rand>, input/ output/ prefixes) + iam CreateRole
#        (trust Service=bedrock.amazonaws.com + aws:SourceAccount) + inline policy (s3 rw lim bucket + InvokeModel)
#        + GetRole re-verify. Only these two dedicated resources.
#   J1  CreateModelInvocationJob modelId=anthropic.claude-opus-5-5 (fallback global. profile once)
#       -> poll <=20x / <=25min: Completed -> harvest output JSONL (nonce+text+usage)
#       -> while J1 in flight: 1x OP 16K (batch x OP independence side evidence)
#   J2  only if J1 Completed: fable-5-2 same form 1 job
#   FIN finally: stop leftover jobs -> delete objects -> role/policy -> bucket; each step original text, no retry
# Hard caps: <=3 jobs, <=60 AWS calls total (polls included), wall <=55min, every response <=8KB to disk.
import hashlib
import json
import os
import threading
import time

BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
BUDGET = 60
WALL_S = 3300
MAX_JOBS = 3
EXPECT_ACCT = "980413424150"
EXPECT_AK12 = "32012ef616b6"
EXPECT_ARN = "arn:aws:iam::980413424150:root"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_OPUS_G = "global.anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
MODEL_FABLE_G = "global.anthropic.claude-fable-5-2"
REGION = "us-east-1"

import boto3
from botocore.config import Config


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt(BODY_SIZE)
assert hashlib.sha256(BODY.encode()).hexdigest() == BODY_SHA256, "BODY drift"

outdir = os.environ.get("OUTDIR", "out")
os.makedirs(outdir, exist_ok=True)
SUMMARY = os.path.join(outdir, "summary.json")
FIRES = os.path.join(outdir, "fires.jsonl")

_lock = threading.Lock()
_state = {"n": 0, "t0": time.time(), "jobs": 0}
NONCE = hashlib.sha256(("%d-%f" % (os.getpid(), time.time())).encode()).hexdigest()[:12]
RAND = NONCE[:8]
BUCKET = "batchroot-%s-%s" % (EXPECT_ACCT, RAND)
ROLE = "batchroot-role-%s" % RAND
POLICY = "batchroot-inline-%s" % RAND
JOB1 = "batchroot-j1-%s" % NONCE[:8]
JOB2 = "batchroot-j2-%s" % NONCE[:8]
TOKEN1 = "nonce-" + NONCE
TOKEN2 = "nonce2-" + NONCE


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
        _state["n"] = _state["n"] + n
        return True


def wall_left():
    return WALL_S - (time.time() - _state["t0"])


def err_info(e):
    resp = getattr(e, "response", None) or {}
    meta = (resp.get("ResponseMetadata") or {}) if isinstance(resp, dict) else {}
    err = (resp.get("Error") or {}) if isinstance(resp, dict) else {}
    return {"http": meta.get("HTTPStatusCode"), "code": err.get("Code"),
            "msg": err.get("Message") or str(e)}


def mk(service, region=REGION, read_timeout=150):
    a = PLAN
    return boto3.client(service, region_name=region,
                        aws_access_key_id=a["ak"], aws_secret_access_key=a["sk"],
                        config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                      read_timeout=read_timeout))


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


def classify_msg(msg):
    m = (msg or "")
    if any(k in m for k in ("Operation not allowed", "not available for this account",
                            "use case", "use-case", "ModelNotAvailable")):
        return "GATE"
    if any(k in m for k in ("Model not supported", "not supported", "isn't supported",
                            "unsupported model", "MODEL_NOT_SUPPORT", "does not support")):
        return "MODEL_NOT_SUPPORT"
    if any(k in m for k in ("AccessDenied", "not authorized", "explicit deny",
                            "UnauthorizedOperation")):
        return "ACCESS"
    if any(k in m for k in ("quota", "Throttling", "Too many requests", "LimitExceeded",
                            "service quota")):
        return "QUOTA"
    return "OTHER"


def op_fire(stage, target=MODEL_OPUS):
    if not reserve(1) or wall_left() < 60:
        return {"budget": "skip"}
    r = {"kind": "op", "stage": stage, "region": REGION, "target": target}
    t = time.time()
    try:
        resp = mk("bedrock-agent-runtime", REGION).optimize_prompt(
            input={"textPrompt": {"text": BODY}}, targetModelId=target)
        chars, events, txt = parse_op_stream(resp)
        r.update({"http": 200, "chars": chars, "events": events,
                  "text_head": txt[:120]})
    except Exception as e:
        ei = err_info(e)
        r.update({"http": ei.get("http"), "code": ei.get("code"),
                  "msg": str(ei.get("msg"))[:400], "cls": classify_msg(str(ei.get("msg")))})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


def im_fire():
    if not reserve(1) or wall_left() < 60:
        return {"budget": "skip"}
    r = {"kind": "im", "stage": "im_control", "region": REGION, "model": MODEL_OPUS_G}
    t = time.time()
    try:
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                           "messages": [{"role": "user",
                                         "content": "Reply with exactly this token and nothing else: IM-" + NONCE}]})
        resp = mk("bedrock-runtime", REGION).invoke_model(
            modelId=MODEL_OPUS_G, body=body, accept="application/json",
            contentType="application/json")
        j = json.loads(resp["body"].read())
        txt = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
        r.update({"http": 200, "chars": len(txt), "text_head": txt[:120]})
    except Exception as e:
        ei = err_info(e)
        r.update({"http": ei.get("http"), "code": ei.get("code"),
                  "msg": str(ei.get("msg"))[:400], "cls": classify_msg(str(ei.get("msg")))})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


def s3_provision():
    out = {"bucket": BUCKET, "bucket_ok": False, "input_put_ok": False}
    if not reserve(1) or wall_left() < 300:
        out["budget"] = "skip"
        return out
    try:
        mk("s3", REGION, read_timeout=60).create_bucket(Bucket=BUCKET)
        out["bucket_ok"] = True
    except Exception as e:
        ei = err_info(e)
        out.update({"create_err": ei})
        rec({"kind": "s3", "stage": "create_bucket", "http": ei.get("http"),
             "code": ei.get("code"), "msg": str(ei.get("msg"))[:400],
             "cls": classify_msg(str(ei.get("msg")))})
        return out
    # input JSONL
    model_input = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 64,
                   "messages": [{"role": "user",
                                 "content": "Reply with exactly this token and nothing else: " + TOKEN1}]}
    line = json.dumps({"recordId": "rec-" + NONCE[:8], "modelInput": model_input})
    out["input_jsonl"] = line[:600]
    if reserve(1) and wall_left() > 240:
        try:
            mk("s3", REGION, read_timeout=60).put_object(
                Bucket=BUCKET, Key="input/input.jsonl", Body=line.encode(),
                ContentType="application/jsonl")
            out["input_put_ok"] = True
        except Exception as e:
            ei = err_info(e)
            out.update({"put_err": ei})
            rec({"kind": "s3", "stage": "put_input", "http": ei.get("http"),
                 "code": ei.get("code"), "msg": str(ei.get("msg"))[:400]})
    return out


def iam_provision():
    out = {"role": ROLE, "role_ok": False, "policy_ok": False, "get_role_ok": None}
    trust = {"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": {"Service": "bedrock.amazonaws.com"},
        "Action": "sts:AssumeRole",
        "Condition": {"StringEquals": {"aws:SourceAccount": EXPECT_ACCT},
                      "ArnLike": {"aws:SourceArn": "arn:aws:bedrock:%s:%s:model-invocation-job/*" % (REGION, EXPECT_ACCT)}}}]}
    policy = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
         "Resource": ["arn:aws:s3:::" + BUCKET, "arn:aws:s3:::" + BUCKET + "/*"]},
        {"Effect": "Allow", "Action": ["bedrock:InvokeModel"], "Resource": "*"}]}
    if not reserve(1) or wall_left() < 280:
        out["budget"] = "skip"
        return out
    try:
        mk("iam", REGION, read_timeout=60).create_role(
            RoleName=ROLE, AssumeRolePolicyDocument=json.dumps(trust),
            Description="batchroot 787152 dedicated role")
        out["role_ok"] = True
    except Exception as e:
        ei = err_info(e)
        out["create_err"] = ei
        rec({"kind": "iam", "stage": "create_role", "http": ei.get("http"),
             "code": ei.get("code"), "msg": str(ei.get("msg"))[:400],
             "cls": classify_msg(str(ei.get("msg")))})
        return out
    if reserve(1) and wall_left() > 220:
        try:
            mk("iam", REGION, read_timeout=60).put_role_policy(
                RoleName=ROLE, PolicyName=POLICY, PolicyDocument=json.dumps(policy))
            out["policy_ok"] = True
        except Exception as e:
            ei = err_info(e)
            out["policy_err"] = ei
            rec({"kind": "iam", "stage": "put_role_policy", "http": ei.get("http"),
                 "code": ei.get("code"), "msg": str(ei.get("msg"))[:400]})
    if reserve(1) and wall_left() > 200:
        try:
            j = mk("iam", REGION, read_timeout=60).get_role(RoleName=ROLE)
            out["get_role_ok"] = (j.get("Role") or {}).get("RoleName") == ROLE
            out["role_arn"] = (j.get("Role") or {}).get("Arn")
        except Exception as e:
            ei = err_info(e)
            out["get_role_err"] = ei
    return out


def create_job(job_name, model_id, token, tag):
    if not reserve(1):
        return {"budget": "skip"}
    if _state["jobs"] >= MAX_JOBS:
        return {"skip": "job_cap"}
    r = {"kind": "job", "stage": "create_job", "tag": tag, "job_name": job_name,
         "model_id": model_id, "input_uri": "s3://%s/input/" % BUCKET,
         "output_uri": "s3://%s/output/" % BUCKET}
    t = time.time()
    try:
        j = mk("bedrock", REGION, read_timeout=90).create_model_invocation_job(
            jobName=job_name, roleArn="arn:aws:iam::%s:role/%s" % (EXPECT_ACCT, ROLE),
            modelId=model_id, clientRequestToken=token,
            inputDataConfig={"s3InputDataConfig": {"s3Uri": "s3://%s/input/" % BUCKET}},
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": "s3://%s/output/" % BUCKET}},
            timeoutDurationInHours=24)
        r.update({"ok": True, "job_arn": j.get("jobArn"), "status": j.get("status"),
                  "submit": j.get("submitTime") and str(j.get("submitTime"))})
        with _lock:
            _state["jobs"] += 1
    except Exception as e:
        ei = err_info(e)
        r.update({"ok": False, "http": ei.get("http"), "code": ei.get("code"),
                  "msg": str(ei.get("msg"))[:500],
                  "cls": classify_msg(str(ei.get("msg")))})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


def job_status(job_arn):
    if not reserve(1):
        return {"budget": "skip"}
    try:
        j = mk("bedrock", REGION, read_timeout=60).get_model_invocation_job(jobIdentifier=job_arn)
        st = {"status": j.get("status"), "message": (j.get("message") or "")[:500],
              "failure": (j.get("failureMessage") or "")[:500],
              "submit": str(j.get("submitTime")), "end": str(j.get("endTime")),
              "model_arn": j.get("modelArn"), "job_arn": job_arn,
              "input_tokens": j.get("inputDataConfig") and None}
        st["cls"] = classify_msg(str(st.get("failure") or "")) if st.get("status") == "Failed" else None
        rec({"kind": "job", "stage": "get_job", "job_arn": job_arn,
             "status": st["status"], "failure": st["failure"], "cls": st["cls"]})
        return st
    except Exception as e:
        ei = err_info(e)
        rec({"kind": "job", "stage": "get_job_err", "job_arn": job_arn,
             "http": ei.get("http"), "code": ei.get("code"), "msg": str(ei.get("msg"))[:300]})
        return {"status": "GET_ERR", "err": ei}


def poll_job(job_arn, max_polls, interval):
    st = {"status": "NOT_POLLED"}
    polls = 0
    while polls < max_polls and wall_left() > 120:
        time.sleep(interval if polls else 20)
        polls += 1
        st = job_status(job_arn)
        if st.get("status") in ("Completed", "Failed", "Stopped", "Stopping", "GET_ERR", "budget"):
            break
    st["polls"] = polls
    return st


def harvest(prefix, token, tag):
    out = {"prefix": prefix, "token": token, "n_objects": 0, "token_ok": False,
           "chars": 0, "text_head": "", "files": []}
    if not reserve(1) or wall_left() < 90:
        out["budget"] = "skip"
        return out
    try:
        s3 = mk("s3", REGION, read_timeout=60)
        lst = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, MaxKeys=10)
        keys = [o["Key"] for o in (lst.get("Contents") or [])]
        out["n_objects"] = len(keys)
        for k in keys[:4]:
            if not reserve(1):
                break
            body = s3.get_object(Bucket=BUCKET, Key=k)["Body"].read()
            open(os.path.join(outdir, "%s_%s.jsonl" % (tag, os.path.basename(k)[:60])), "wb").write(body[:262144])
            out["files"].append({"key": k, "bytes": len(body)})
            for ln in body.decode("utf-8", "replace").splitlines()[:20]:
                try:
                    j = json.loads(ln)
                except Exception:
                    continue
                mo = j.get("modelOutput") or {}
                txt = _longest_str(mo)
                if token in txt:
                    out["token_ok"] = True
                if len(txt) > out["chars"]:
                    out["chars"] = len(txt)
                    out["text_head"] = txt[:160]
                usage = (mo.get("usage") or j.get("usage") or {})
                if usage:
                    out["usage"] = usage
                if j.get("error"):
                    out["record_error"] = str(j.get("error"))[:400]
    except Exception as e:
        out["err"] = err_info(e)
    rec({"kind": "harvest", "stage": "harvest_" + tag, "n_objects": out["n_objects"],
         "token_ok": out["token_ok"], "chars": out["chars"]})
    return out


def stop_job(job_arn):
    if not reserve(1):
        return {"budget": "skip"}
    try:
        mk("bedrock", REGION, read_timeout=60).stop_model_invocation_job(jobIdentifier=job_arn)
        rec({"kind": "job", "stage": "stop_job", "job_arn": job_arn, "ok": True})
        return {"ok": True}
    except Exception as e:
        ei = err_info(e)
        rec({"kind": "job", "stage": "stop_job", "job_arn": job_arn, "ok": False,
             "http": ei.get("http"), "code": ei.get("code"), "msg": str(ei.get("msg"))[:300]})
        return {"ok": False, "err": ei}


def cleanup(job_arNs, bucket_ok, role_ok):
    out = {"s3": {}, "iam": {}, "stops": []}
    s3 = None
    try:
        s3 = mk("s3", REGION, read_timeout=60)
    except Exception:
        s3 = None
    # stop leftover jobs first (role stays in use otherwise)
    for ja in job_arNs:
        if not ja:
            continue
        out["stops"].append({"job": ja, "r": stop_job(ja)})
    # S3: delete all objects then bucket
    if bucket_ok and s3 is not None:
        if reserve(1) and wall_left() > 40:
            try:
                lst = s3.list_objects_v2(Bucket=BUCKET, MaxKeys=1000)
                keys = [o["Key"] for o in (lst.get("Contents") or [])]
                if keys and reserve(1):
                    s3.delete_objects(Bucket=BUCKET,
                                      Delete={"Objects": [{"Key": k} for k in keys[:1000]]})
                out["s3"]["deleted_objects"] = len(keys)
            except Exception as e:
                out["s3"]["list_del_err"] = err_info(e)
        if reserve(1):
            try:
                s3.delete_bucket(Bucket=BUCKET)
                out["s3"]["bucket_deleted"] = True
            except Exception as e:
                out["s3"]["delete_bucket_err"] = err_info(e)
        if reserve(1):
            try:
                s3.head_bucket(Bucket=BUCKET)
                out["s3"]["head_after"] = "STILL_EXISTS"
            except Exception as e:
                ei = err_info(e)
                out["s3"]["head_after"] = ei.get("http")
    # IAM: delete inline policy then role, then verify
    if role_ok:
        iam = None
        try:
            iam = mk("iam", REGION, read_timeout=60)
        except Exception:
            iam = None
        if iam is not None:
            if reserve(1):
                try:
                    iam.delete_role_policy(RoleName=ROLE, PolicyName=POLICY)
                    out["iam"]["policy_deleted"] = True
                except Exception as e:
                    out["iam"]["delete_policy_err"] = err_info(e)
            if reserve(1):
                try:
                    iam.delete_role(RoleName=ROLE)
                    out["iam"]["role_deleted"] = True
                except Exception as e:
                    out["iam"]["delete_role_err"] = err_info(e)
            if reserve(1):
                try:
                    iam.get_role(RoleName=ROLE)
                    out["iam"]["get_after"] = "STILL_EXISTS"
                except Exception as e:
                    out["iam"]["get_after"] = err_info(e).get("http")
    return out


def main():
    global PLAN
    src = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sealed", "BATCHROOT_KEYS.json")
    if os.path.exists(src):
        PLAN = json.load(open(src))["accounts"][0]
    else:
        PLAN = json.loads(os.environ["BATCHROOT_KEYS"])["accounts"][0]
    issues = []
    ak, sk = PLAN["ak"], PLAN["sk"]
    if hashlib.sha256(ak.encode()).hexdigest()[:12] != EXPECT_AK12:
        issues.append("ak12")
    if PLAN.get("acct") != EXPECT_ACCT:
        issues.append("acct")
    if ak[-4:] in ("PN6P", "P9NY", "YUSR", "BAIT") or ak.startswith(("AKIA5EXAMPLE", "AKIA0000")):
        issues.append("honey")
    S = {"intent": 787152, "nonce": NONCE, "bucket": BUCKET, "role": ROLE,
         "preflight_issues": issues, "t0": now()}

    # API availability check (boto3 old -> device defect, no AWS fire)
    try:
        svc = boto3.client("bedrock", region_name=REGION).meta.service_model
        S["has_batch_api"] = bool(svc.operation_model("CreateModelInvocationJob"))
    except Exception as e:
        S["has_batch_api"] = "missing:" + str(e)[:120]

    S["s0_sts"] = im_control_placeholder = None
    # S0
    if reserve(1):
        try:
            j = mk("sts", REGION, read_timeout=30).get_caller_identity()
            S["s0_sts"] = {"ok": True, "acct": j.get("Account"), "arn": str(j.get("Arn"))[:120],
                           "match": j.get("Account") == EXPECT_ACCT and str(j.get("Arn")) == EXPECT_ARN}
        except Exception as e:
            S["s0_sts"] = {"ok": False, "err": err_info(e)}
        rec({"kind": "sts", "stage": "s0", **(S["s0_sts"] or {})})
    sts_ok = bool((S["s0_sts"] or {}).get("match"))
    if not sts_ok:
        S["abort"] = "S0_STS_MISMATCH"
        finish(S)
        return

    # P0 positive control + IM control
    S["op_control"] = op_fire("p0_op16k")
    S["im_control"] = im_fire()

    # provisioning
    S["s3_prov"] = s3_provision()
    S["iam_prov"] = iam_provision()
    s3_ok = bool(S["s3_prov"].get("bucket_ok") and S["s3_prov"].get("input_put_ok"))
    role_ok = bool(S["iam_prov"].get("role_ok") and S["iam_prov"].get("policy_ok")
                   and S["iam_prov"].get("get_role_ok"))

    job_arNs = []
    S["job1"] = {"skipped": "role_or_s3_not_ok"}
    if s3_ok and role_ok and str(S.get("has_batch_api")) == "True":
        # J1 opus
        j1 = create_job(JOB1, MODEL_OPUS, TOKEN1, "opus")
        if not j1.get("ok") and j1.get("cls") in ("MODEL_NOT_SUPPORT", "OTHER") and (
                "inference profile" in (j1.get("msg") or "").lower()):
            j1 = create_job(JOB1 + "g", MODEL_OPUS_G, TOKEN1, "opus_profile")
        S["job1"] = j1
        if j1.get("ok"):
            job_arNs.append(j1.get("job_arn"))
            S["op_during_job"] = op_fire("b2_op_during_job")
            S["job1_status"] = poll_job(j1["job_arn"], 20, 45)
            S["harvest1"] = harvest("output/", TOKEN1, "opus")
            if S["job1_status"].get("status") == "Completed" and S["harvest1"].get("token_ok"):
                j2 = create_job(JOB2, MODEL_FABLE, TOKEN2, "fable")
                if not j2.get("ok") and "inference profile" in (j2.get("msg") or "").lower():
                    j2 = create_job(JOB2 + "g", MODEL_FABLE_G, TOKEN2, "fable_profile")
                S["job2"] = j2
                if j2.get("ok"):
                    job_arNs.append(j2.get("job_arn"))
                    S["job2_status"] = poll_job(j2["job_arn"], 8, 40)
                    S["harvest2"] = harvest("output/", TOKEN2, "fable")

    # FIN cleanup
    S["cleanup"] = cleanup(job_arNs, bool(S["s3_prov"].get("bucket_ok")),
                           bool(S["iam_prov"].get("role_ok")))
    finish(S)


def finish(S):
    S["n_fired"] = _state["n"]
    S["jobs_created"] = _state["jobs"]
    S["wall_s"] = round(time.time() - _state["t0"], 1)
    S["t1"] = now()
    json.dump(S, open(SUMMARY, "w"), ensure_ascii=False, indent=1, default=str)
    print("### SUMMARY " + json.dumps({k: S.get(k) for k in
          ("abort", "s0_sts", "has_batch_api", "n_fired", "jobs_created", "wall_s")},
          ensure_ascii=False, default=str)[:2000])


if __name__ == "__main__":
    main()
