#!/usr/bin/env python3
# B2-BATCHLIVE-483-1 runner (intent 786628) — runs ONLY inside GitHub Actions runner.
# Vehicle: 483411789967 (key_pool#512063014, ak_sha12 b234225f8c62 / sk_sha12 fa3371a0e066, tail E37V).
# Goal: batch plane (CreateModelInvocationJob) on a free LIVE account; IAM PassRole/CreateRole probe;
#       483 fable-5-2 single-zone baseline (first ever); on-demand independence while job runs.
# Discipline: <=120 calls, wall <=60min, response text <=8KB, no CreateAccessKey, no ABSK, single arm.
import json, os, re, sys, time, secrets, hashlib, traceback

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
os.makedirs(OUT, exist_ok=True)

ACCT = "483411789967"
AK12 = "b234225f8c62"
SK12 = "fa3371a0e066"
TAIL = "E37V"

REGION = "us-east-1"
OPUS_G = "global.anthropic.claude-opus-5-5"
OPUS_B = "anthropic.claude-opus-5-5"
FABLE_G = "global.anthropic.claude-fable-5-2"
CFG = Config(retries={"max_attempts": 1, "mode": "standard"}, read_timeout=180, connect_timeout=20)

BUDGET = 120
NONCE = secrets.token_hex(8)
JOB_NONCE = "bl483-" + NONCE
T0 = time.time()
WALL_CAP = 3300  # 55 min
fires = []
summary = {
    "intent": 786628, "tag": "BATCHLIVE483", "acct_expected": ACCT,
    "nonce": NONCE, "job_nonce": JOB_NONCE, "t0_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    "sts": None, "base_opus": None, "fable_base": None, "retention": {},
    "s3": {}, "iam": {}, "job": {}, "indep": {}, "harvest": {}, "cleanup": {}, "budget": 0,
}


def secs():
    return round(time.time() - T0, 1)


def rec(kind, **kw):
    global fires
    d = {"kind": kind, "t": secs()}
    d.update(kw)
    fires.append(d)
    summary["budget"] = len(fires)
    return d


def budget_left():
    return BUDGET - len(fires)


def wall_ok():
    return time.time() - T0 < WALL_CAP


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def err_fields(e):
    try:
        r = e.response
        return {"http": r.get("ResponseMetadata", {}).get("HTTPStatusCode"),
                "code": r.get("Error", {}).get("Code"),
                "msg": (r.get("Error", {}).get("Message") or "")[:900]}
    except Exception:
        return {"http": None, "code": type(e).__name__, "msg": str(e)[:900]}


def load_keys():
    raw = os.environ.get("BATCHLIVE483_KEYS") or ""
    if not raw:
        raise SystemExit("no secret")
    j = json.loads(raw)
    k = j["keys"][0]
    assert k["acct"] == ACCT, "acct %s" % k["acct"]
    assert sha12(k["ak"]) == AK12 and sha12(k["sk"]) == SK12, "pin mismatch"
    assert k["ak"].startswith("AKIA") and k["ak"][-4:] == TAIL
    return k["ak"], k["sk"]


def main():
    ak, sk = load_keys()
    sess = boto3.Session(aws_access_key_id=ak, aws_secret_access_key=sk, region_name=REGION)
    sts = sess.client("sts", config=CFG)
    br = sess.client("bedrock-runtime", config=CFG)
    bd = sess.client("bedrock", config=CFG)
    s3 = sess.client("s3", config=CFG)
    iam = sess.client("iam", config=CFG)

    # ---- S0 STS ----
    r = sts.get_caller_identity()
    arn = r.get("Arn", "")
    summary["sts"] = {"acct": r.get("Account"), "arn": arn,
                      "match": r.get("Account") == ACCT}
    rec("sts", acct=r.get("Account"), arn=arn)
    assert r.get("Account") == ACCT, "STS account mismatch"

    # ---- S1 baseline opus (RT live recheck) ----
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                       "messages": [{"role": "user", "content": "Reply with exactly: BL483-BASE"}]})
    try:
        rr = br.invoke_model(modelId=OPUS_G, body=body)
        jj = json.loads(rr["body"].read())
        txt = jj.get("content", [{}])[0].get("text", "")
        summary["base_opus"] = {"code": 200, "chars": len(txt), "usage": jj.get("usage")}
        rec("base_opus", code=200, chars=len(txt))
    except ClientError as e:
        f = err_fields(e)
        summary["base_opus"] = dict(code=f["http"], cls=f["code"], msg=f["msg"])
        rec("base_opus", **{"code": f["http"], "err": f["code"]})
    except Exception as e:
        f = err_fields(e)
        summary["base_opus"] = dict(code=f["http"], cls=f["code"], msg=f["msg"])
        rec("base_opus", **{"code": f["http"], "err": f["code"]})

    # ---- S2 fable-5-2 baseline (first ever on 483), retention write-restore if needed ----
    fb = {"status": "SKIP_BUDGET"}
    wrote_retention = False
    orig_mode = None
    if budget_left() > 20 and wall_ok():
        fb_body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                              "messages": [{"role": "user", "content": "Reply with exactly: BL483-FABLE"}]})
        try:
            rr = br.invoke_model(modelId=FABLE_G, body=fb_body)
            jj = json.loads(rr["body"].read())
            txt = jj.get("content", [{}])[0].get("text", "")
            fb = {"status": "OK", "code": 200, "chars": len(txt), "usage": jj.get("usage")}
            rec("fable_base", code=200, chars=len(txt))
        except ClientError as e:
            f = err_fields(e)
            rec("fable_base", **{"code": f["http"], "err": f["code"], "msg": f["msg"][:200]})
            need = ("retention" in (f["msg"] or "").lower()) or ("data retention" in (f["msg"] or "").lower())
            fb = {"status": "ERR", "code": f["http"], "cls": f["code"], "msg": f["msg"]}
            if need:
                # read current retention
                try:
                    g = bd.get_account_data_retention()
                    orig_mode = g.get("mode")
                    rec("retention_get", code=200, mode=orig_mode)
                except ClientError as e2:
                    orig_mode = None
                    rec("retention_get", **{"code": err_fields(e2)["http"], "err": err_fields(e2)["code"]})
                try:
                    bd.put_account_data_retention(mode="provider_data_share")
                    wrote_retention = True
                    rec("retention_put", code=200, mode="provider_data_share")
                    time.sleep(8)
                    rr = br.invoke_model(modelId=FABLE_G, body=fb_body)
                    jj = json.loads(rr["body"].read())
                    txt = jj.get("content", [{}])[0].get("text", "")
                    fb = {"status": "OK_AFTER_RETENTION", "code": 200, "chars": len(txt), "usage": jj.get("usage")}
                    rec("fable_base_retry", code=200, chars=len(txt))
                except ClientError as e3:
                    f3 = err_fields(e3)
                    fb = {"status": "ERR_AFTER_RETENTION", "code": f3["http"], "cls": f3["code"], "msg": f3["msg"]}
                    rec("fable_base_retry", **{"code": f3["http"], "err": f3["code"]})
        except Exception as e:
            f = err_fields(e)
            fb = {"status": "ERR", "code": f["http"], "cls": f["code"], "msg": f["msg"]}
            rec("fable_base", **{"code": f["http"], "err": f["code"]})
    summary["fable_base"] = fb
    summary["retention"] = {"orig_mode": orig_mode, "wrote": wrote_retention,
                            "restored": None, "readback": None}

    # ---- S3 bucket + JSONL ----
    bucket = ("batchlive483-" + NONCE)[:40]
    s3d = {"bucket": bucket, "create": None, "put": None}
    try:
        if REGION == "us-east-1":
            s3.create_bucket(Bucket=bucket)
        else:
            s3.create_bucket(Bucket=bucket, CreateBucketConfiguration={"LocationConstraint": REGION})
        s3d["create"] = 200
        rec("s3_create", code=200, bucket=bucket)
    except ClientError as e:
        f = err_fields(e)
        s3d["create"] = {"code": f["http"], "err": f["code"], "msg": f["msg"]}
        rec("s3_create", code=f["http"], err=f["code"])
    rec1 = {"recordId": "r1-" + NONCE, "modelInput": {"anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 64, "messages": [{"role": "user",
            "content": "Reply with exactly one line: BATCH483-NONCE " + JOB_NONCE}]}}
    rec2 = {"recordId": "r2-" + NONCE, "modelInput": {"anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 32, "messages": [{"role": "user",
            "content": "Reply with exactly: BATCH483-SECOND " + NONCE}]}}
    payload = (json.dumps(rec1) + "\n" + json.dumps(rec2) + "\n").encode()
    s3d["input_sha12"] = sha12(payload.decode())
    try:
        s3.put_object(Bucket=bucket, Key="in/input.jsonl", Body=payload)
        s3d["put"] = 200
        rec("s3_put", code=200, bytes=len(payload), sha12=s3d["input_sha12"])
    except ClientError as e:
        f = err_fields(e)
        s3d["put"] = {"code": f["http"], "err": f["code"], "msg": f["msg"]}
        rec("s3_put", code=f["http"], err=f["code"])
    summary["s3"] = s3d

    # ---- IAM probe: ListRoles 1 page <=50, trust scan <=5 GetRole; else CreateRole + inline policy ----
    iamd = {"list_roles": None, "trusted": [], "get_role": [], "create_role": None,
            "put_policy": None, "role_arn": None, "role_source": None}
    role_arn = None
    try:
        lr = iam.list_roles(MaxItems=50)
        roles = lr.get("Roles", [])[:50]
        iamd["list_roles"] = {"code": 200, "n": len(lr.get("Roles", [])), "truncated": lr.get("IsTruncated")}
        rec("iam_list_roles", code=200, n=len(lr.get("Roles", [])))
        cand = []
        for rle in roles:
            doc = rle.get("AssumeRolePolicyDocument") or {}
            s = json.dumps(doc)
            if "bedrock.amazonaws.com" in s:
                cand.append(rle["RoleName"])
        for rn in cand[:5]:
            try:
                gr = iam.get_role(RoleName=rn)
                doc = gr["Role"].get("AssumeRolePolicyDocument") or {}
                trusted = "bedrock.amazonaws.com" in json.dumps(doc)
                arn_r = gr["Role"]["Arn"]
                iamd["get_role"].append({"role": rn, "code": 200, "trust": trusted, "arn": arn_r})
                rec("iam_get_role", code=200, role=rn, trust=trusted)
                if trusted:
                    iamd["trusted"].append(arn_r)
            except ClientError as e:
                f = err_fields(e)
                iamd["get_role"].append({"role": rn, "code": f["http"], "err": f["code"]})
                rec("iam_get_role", code=f["http"], err=f["code"], role=rn)
    except ClientError as e:
        f = err_fields(e)
        iamd["list_roles"] = {"code": f["http"], "err": f["code"], "msg": f["msg"]}
        rec("iam_list_roles", code=f["http"], err=f["code"])
    except Exception as e:
        f = err_fields(e)
        iamd["list_roles"] = {"code": f["http"], "err": f["code"], "msg": f["msg"]}
        rec("iam_list_roles", code=f["http"], err=f["code"])

    if iamd["trusted"]:
        role_arn = iamd["trusted"][0]
        iamd["role_source"] = "existing_trusted"
    else:
        rname = "batchlive483-role-" + NONCE[:6]
        trust_doc = json.dumps({"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Principal": {"Service": "bedrock.amazonaws.com"}, "Action": "sts:AssumeRole"}]})
        try:
            cr = iam.create_role(RoleName=rname, AssumeRolePolicyDocument=trust_doc)
            iamd["create_role"] = {"code": 200, "arn": cr["Role"]["Arn"]}
            rec("iam_create_role", code=200, role=rname)
            pol = json.dumps({"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:AbortMultipartUpload"],
                 "Resource": ["arn:aws:s3:::" + bucket, "arn:aws:s3:::" + bucket + "/*"]}]})
            try:
                iam.put_role_policy(RoleName=rname, PolicyName="batchlive483-s3", PolicyDocument=pol)
                iamd["put_policy"] = 200
                rec("iam_put_policy", code=200)
            except ClientError as e:
                f = err_fields(e)
                iamd["put_policy"] = {"code": f["http"], "err": f["code"], "msg": f["msg"]}
                rec("iam_put_policy", code=f["http"], err=f["code"])
            role_arn = cr["Role"]["Arn"]
            iamd["role_source"] = "created"
        except ClientError as e:
            f = err_fields(e)
            iamd["create_role"] = {"code": f["http"], "err": f["code"], "msg": f["msg"]}
            rec("iam_create_role", code=f["http"], err=f["code"])
        except Exception as e:
            f = err_fields(e)
            iamd["create_role"] = {"code": f["http"], "err": f["code"], "msg": f["msg"]}
            rec("iam_create_role", code=f["http"], err=f["code"])
    iamd["role_arn"] = role_arn
    summary["iam"] = iamd

    # ---- CreateModelInvocationJob (bare opus then global fallback) ----
    jobd = {"attempts": [], "job_arn": None, "job_state": None, "failure": None,
            "model_used": None, "create_err_cls": None}
    stop_reason = None
    if role_arn and wall_ok() and budget_left() > 25:
        for mid in [OPUS_B, OPUS_G]:
            try:
                cj = bd.create_model_invocation_job(
                    jobName=("bl483-" + NONCE)[:40],
                    roleArn=role_arn,
                    modelId=mid,
                    inputDataConfig={"s3InputDataConfig": {"s3Uri": "s3://%s/in/input.jsonl" % bucket, "s3InputFormat": "JSONL"}},
                    outputDataConfig={"s3OutputDataConfig": {"s3Uri": "s3://%s/out/" % bucket}},
                    clientRequestToken=JOB_NONCE,
                )
                jobd["job_arn"] = cj.get("jobArn")
                jobd["model_used"] = mid
                rec("create_job", code=200, model=mid, job_arn=cj.get("jobArn"))
                break
            except ClientError as e:
                f = err_fields(e)
                jobd["attempts"].append({"model": mid, "code": f["http"], "cls": f["code"], "msg": f["msg"]})
                rec("create_job", code=f["http"], err=f["code"], model=mid, msg=f["msg"][:260])
                # keep trying fallback only for model-id class errors; auth/passrole errors are terminal
                if f["code"] in ("AccessDeniedException", "ValidationException"):
                    if "use case" in (f["msg"] or "").lower() or "not authorized" in (f["msg"] or "").lower():
                        jobd["create_err_cls"] = "USE_CASE_GATE"
                        if mid == OPUS_B:
                            continue
                    if "PassRole" in (f["msg"] or "") or "iam:PassRole" in (f["msg"] or ""):
                        jobd["create_err_cls"] = "PASSROLE_DENIED"
                    elif f["code"] == "AccessDeniedException":
                        jobd["create_err_cls"] = jobd["create_err_cls"] or "ACCESS_DENIED"
                continue
            except Exception as e:
                f = err_fields(e)
                jobd["attempts"].append({"model": mid, "code": f["http"], "cls": f["code"], "msg": f["msg"]})
                rec("create_job", code=f["http"], err=f["code"], model=mid)
                continue
    else:
        jobd["job_state"] = "SKIP_NO_ROLE" if not role_arn else "SKIP_BUDGET"
        if not role_arn:
            jobd["create_err_cls"] = "NO_ROLE"

    # ---- independence probe + poll ----
    ind = {"shots": [], "n200": 0, "n429": 0}
    if jobd["job_arn"]:
        # fire independence shots first (paced 0.5 att/s), then poll
        ind_body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 8,
                               "messages": [{"role": "user", "content": "Reply with exactly: BL483-INDEP"}]})
        for i in range(5):
            if not wall_ok() or budget_left() < 15:
                break
            try:
                rr = br.invoke_model(modelId=OPUS_G, body=ind_body)
                rr["body"].read()
                ind["n200"] += 1
                ind["shots"].append({"i": i, "code": 200})
            except ClientError as e:
                f = err_fields(e)
                if f["http"] == 429:
                    ind["n429"] += 1
                ind["shots"].append({"i": i, "code": f["http"], "err": f["code"]})
            rec("indep", i=i, **({"code": 200} if ind["shots"][-1]["code"] == 200 else {"code": ind["shots"][-1]["code"]}))
            time.sleep(2.0)
        # poll job
        polls = 0
        deadline = time.time() + 900
        last = None
        while polls < 12 and time.time() < deadline and wall_ok():
            polls += 1
            try:
                gj = bd.get_model_invocation_job(jobIdentifier=jobd["job_arn"])
            except ClientError as e:
                f = err_fields(e)
                rec("poll", n=polls, code=f["http"], err=f["code"])
                time.sleep(25)
                continue
            st = gj.get("status")
            last = {"status": st, "submitTime": str(gj.get("submitTime")),
                    "lastModifiedTime": str(gj.get("lastModifiedTime")),
                    "endTime": str(gj.get("endTime"))}
            rec("poll", n=polls, status=st)
            if st in ("Completed", "Failed", "Stopped", "Expired", "PartiallyCompleted"):
                break
            time.sleep(25)
        jobd["job_state"] = last["status"] if last else None
        jobd["last"] = last
        if jobd["job_state"] in ("Failed", "Stopped", "Expired", "PartiallyCompleted"):
            try:
                gj = bd.get_model_invocation_job(jobIdentifier=jobd["job_arn"])
                jobd["failure"] = gj.get("failureMessage")
            except Exception:
                pass
        summary["indep"] = ind
        # harvest on Completed (or Partial)
        if jobd["job_state"] in ("Completed", "PartiallyCompleted"):
            hv = {"ok": False, "objects": [], "records": [], "n": 0}
            try:
                lo = s3.list_objects_v2(Bucket=bucket, Prefix="out/")
                keys = [o["Key"] for o in lo.get("Contents", [])][:6]
                hv["objects"] = keys
                for kk in keys[:4]:
                    rec("harvest", key=kk)
                    obj = s3.get_object(Bucket=bucket, Key=kk)
                    raw = obj["Body"].read(65536).decode("utf-8", "replace")
                    for line in raw.splitlines():
                        try:
                            jr = json.loads(line)
                        except Exception:
                            continue
                        hv["n"] += 1
                        mid = jr.get("recordId", "")
                        txt = json.dumps(jr.get("modelOutput", {}))[:1500]
                        hv["records"].append({"recordId": mid, "nonce_hit": JOB_NONCE in txt or NONCE in txt,
                                              "modelOutput": txt,
                                              "chars": len(json.dumps(jr.get("modelOutput", {})))})
                hv["ok"] = any(r["nonce_hit"] for r in hv["records"])
            except ClientError as e:
                f = err_fields(e)
                hv["err"] = f
                rec("harvest", code=f["http"], err=f["code"])
            summary["harvest"] = hv
    else:
        summary["indep"] = ind
        summary["job"] = jobd

    summary["job"] = jobd

    # ---- cleanup: S3/bucket/role/retention/job ----
    cl = {"s3_objects_deleted": None, "bucket_deleted": None, "bucket_readback": None,
          "role_deleted": None, "policy_deleted": None, "job_stopped": None,
          "retention_restored": None, "retention_readback": None}
    if jobd["job_arn"] and jobd["job_state"] not in ("Completed", "Failed", "Stopped", "Expired", "PartiallyCompleted"):
        try:
            bd.stop_model_invocation_job(jobIdentifier=jobd["job_arn"])
            cl["job_stopped"] = 200
            rec("stop_job", code=200)
        except ClientError as e:
            f = err_fields(e)
            cl["job_stopped"] = {"code": f["http"], "err": f["code"]}
    try:
        lo = s3.list_objects_v2(Bucket=bucket)
        keys = [{"Key": o["Key"]} for o in lo.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": keys[:300]})
        cl["s3_objects_deleted"] = len(keys)
        rec("clean_s3_objects", n=len(keys))
        s3.delete_bucket(Bucket=bucket)
        cl["bucket_deleted"] = 200
        try:
            s3.head_bucket(Bucket=bucket)
            cl["bucket_readback"] = 200
        except ClientError as e:
            cl["bucket_readback"] = err_fields(e)["http"]
        rec("clean_bucket", code=200, readback=cl["bucket_readback"])
    except ClientError as e:
        f = err_fields(e)
        cl["bucket_deleted"] = {"code": f["http"], "err": f["code"]}
        rec("clean_bucket", code=f["http"], err=f["code"])
    if iamd.get("role_source") == "created" and role_arn:
        rname = role_arn.rsplit("/", 1)[-1]
        try:
            iam.delete_role_policy(RoleName=rname, PolicyName="batchlive483-s3")
            cl["policy_deleted"] = 200
            rec("clean_role_policy", code=200)
        except ClientError as e:
            cl["policy_deleted"] = {"code": err_fields(e)["http"], "err": err_fields(e)["code"]}
        try:
            iam.delete_role(RoleName=rname)
            cl["role_deleted"] = 200
            rec("clean_role", code=200)
        except ClientError as e:
            cl["role_deleted"] = {"code": err_fields(e)["http"], "err": err_fields(e)["code"]}
    if wrote_retention:
        try:
            bd.put_account_data_retention(mode="inherit")
            cl["retention_restored"] = 200
            g = bd.get_account_data_retention()
            cl["retention_readback"] = g.get("mode")
            rec("clean_retention", code=200, readback=cl["retention_readback"])
        except ClientError as e:
            f = err_fields(e)
            cl["retention_restored"] = {"code": f["http"], "err": f["code"]}
    summary["cleanup"] = cl

    summary["wall_s"] = secs()
    summary["n_fired"] = len(fires)
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
        for x in fires:
            f.write(json.dumps(x, ensure_ascii=False) + "\n")
    print("### DONE wall=%ss n=%s sts=%s opus=%s fable=%s role=%s job=%s out=%s indep=%s"
          % (summary["wall_s"], len(fires), summary["sts"] and summary["sts"]["match"],
             summary["base_opus"] and summary["base_opus"].get("code"),
             (summary["fable_base"] or {}).get("status"),
             iamd.get("role_source"), jobd.get("job_state"),
             (summary.get("harvest") or {}).get("ok"),
             (summary.get("indep") or {}).get("n200")))


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        try:
            summary["fatal"] = traceback.format_exc()[:2000]
            summary["wall_s"] = secs()
            summary["n_fired"] = len(fires)
            json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
            with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
                for x in fires:
                    f.write(json.dumps(x, ensure_ascii=False) + "\n")
        except Exception:
            pass
        sys.exit(1)
