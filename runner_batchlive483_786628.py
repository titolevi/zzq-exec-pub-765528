#!/usr/bin/env python3
# B2-BATCHLIVE-483-1 attempt2 — single corrective dispatch in the SAME namespace.
# Reason (attempt1 flow gap): attempt1 short-circuited at role provisioning (CreateRole 403 / no trusted
# role in ListRoles page 1) and therefore never issued the intent-required CreateModelInvocationJob call,
# leaving the iam:PassRole classification (and job-submit error class) unmeasured. This attempt ONLY closes
# that gap: GetRole trust verification (<=5) + CreateModelInvocationJob submit with existing role ARN(s) (<=2)
# to capture verbatim PassRole/validation errors. No S3 retry (CreateBucket 403 identity-denied, already proven).
# Discipline: <=40 calls, wall <=20min, all AWS calls only in runner, no CreateAccessKey, no ABSK.
import json, os, sys, time, secrets, hashlib, traceback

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
OPUS_B = "anthropic.claude-opus-5-5"
CFG = Config(retries={"max_attempts": 1, "mode": "standard"}, read_timeout=120, connect_timeout=20)
BUDGET = 40
NONCE = secrets.token_hex(8)
JOB_NONCE = "bl483p-" + NONCE
T0 = time.time()
fires = []
summary = {"intent": 786628, "attempt": 3, "tag": "BATCHLIVE483",
           "acct_expected": ACCT, "nonce": NONCE, "job_nonce": JOB_NONCE,
           "t0_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
           "sts": None, "roles_page": {}, "get_role": [], "role_candidates": [],
           "job_attempts": [], "job_state": None, "job_stopped": None, "budget": 0}


def secs():
    return round(time.time() - T0, 1)


def rec(kind, **kw):
    d = {"kind": kind, "t": secs()}
    d.update(kw)
    fires.append(d)
    summary["budget"] = len(fires)
    return d


def errf(e):
    try:
        r = e.response
        return {"http": r.get("ResponseMetadata", {}).get("HTTPStatusCode"),
                "code": r.get("Error", {}).get("Code"),
                "msg": (r.get("Error", {}).get("Message") or "")[:900]}
    except Exception:
        return {"http": None, "code": type(e).__name__, "msg": str(e)[:900]}


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def load_keys():
    raw = os.environ.get("BATCHLIVE483_KEYS") or ""
    if not raw:
        raise SystemExit("no secret")
    k = json.loads(raw)["keys"][0]
    assert k["acct"] == ACCT and sha12(k["ak"]) == AK12 and sha12(k["sk"]) == SK12
    assert k["ak"][-4:] == TAIL
    return k["ak"], k["sk"]


def tf(doc):
    return "bedrock.amazonaws.com" in json.dumps(doc)


def main():
    ak, sk = load_keys()
    sess = boto3.Session(aws_access_key_id=ak, aws_secret_access_key=sk, region_name=REGION)
    sts = sess.client("sts", config=CFG)
    bd = sess.client("bedrock", config=CFG)
    br = sess.client("bedrock-runtime", config=CFG)
    iam = sess.client("iam", config=CFG)

    r = sts.get_caller_identity()
    summary["sts"] = {"acct": r.get("Account"), "arn": r.get("Arn"), "match": r.get("Account") == ACCT}
    rec("sts", acct=r.get("Account"), arn=r.get("Arn"))
    assert r.get("Account") == ACCT

    # opus live re-stamp (1 call, same-run evidence)
    try:
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 8,
                           "messages": [{"role": "user", "content": "Reply with exactly: BL483-A2"}]})
        rr = br.invoke_model(modelId="global.anthropic.claude-opus-5-5", body=body)
        jj = json.loads(rr["body"].read())
        summary["opus_restamp"] = {"code": 200, "chars": len(jj.get("content", [{}])[0].get("text", ""))}
        rec("opus_restamp", code=200)
    except ClientError as e:
        f = errf(e)
        summary["opus_restamp"] = {"code": f["http"], "cls": f["code"], "msg": f["msg"]}
        rec("opus_restamp", code=f["http"], err=f["code"])

    # ListRoles 1 page <=50
    roles = []
    try:
        lr = iam.list_roles(MaxItems=50)
        roles = lr.get("Roles", [])[:50]
        inline_trust = []
        for rle in roles:
            if tf(rle.get("AssumeRolePolicyDocument") or {}):
                inline_trust.append(rle["RoleName"])
        summary["roles_page"] = {"code": 200, "n": len(lr.get("Roles", [])),
                                 "truncated": lr.get("IsTruncated"),
                                 "inline_bedrock_trust": inline_trust,
                                 "names": [x["RoleName"] for x in roles][:10]}
        rec("list_roles", code=200, n=len(roles), inline_trust=len(inline_trust))
    except ClientError as e:
        f = errf(e)
        summary["roles_page"] = {"code": f["http"], "err": f["code"], "msg": f["msg"]}
        rec("list_roles", code=f["http"], err=f["code"])

    # GetRole trust verification: prioritize name hints, then first roles; <=5
    def prio(name):
        s = name.lower()
        for i, kw in enumerate(["bedrock", "batch", "invoke", "s3", "data", "lambda", "ecs", "firehose", "sagemaker"]):
            if kw in s:
                return i
        return 99
    cand = sorted(roles, key=lambda x: prio(x["RoleName"]))[:5]
    trusted = []
    for rle in cand:
        try:
            gr = iam.get_role(RoleName=rle["RoleName"])
            ok = tf(gr["Role"].get("AssumeRolePolicyDocument") or {})
            arn_r = gr["Role"]["Arn"]
            summary["get_role"].append({"role": rle["RoleName"], "code": 200, "trust": ok, "arn": arn_r})
            rec("get_role", code=200, role=rle["RoleName"], trust=ok)
            if ok:
                trusted.append(arn_r)
        except ClientError as e:
            f = errf(e)
            summary["get_role"].append({"role": rle["RoleName"], "code": f["http"], "err": f["code"]})
            rec("get_role", code=f["http"], err=f["code"], role=rle["RoleName"])

    # job submit with roleArn: trusted first then up to 2 existing role ARNs total
    submit = []
    for a in trusted[:2]:
        submit.append(a)
    if not submit:
        for rle in roles[:2]:
            submit.append(rle["Arn"])
    elif len(submit) < 2:
        for rle in roles[:2]:
            if rle["Arn"] not in submit:
                submit.append(rle["Arn"])
                break
    submit = submit[:2]
    summary["role_candidates"] = submit

    job_arn = None
    for arn_r in submit:
        try:
            cj = bd.create_model_invocation_job(
                jobName=("bl483p-" + NONCE)[:40],
                roleArn=arn_r,
                modelId=OPUS_B,
                inputDataConfig={"s3InputDataConfig": {
                    "s3Uri": "s3://batchlive483-%s/in/input.jsonl" % NONCE}},
                outputDataConfig={"s3OutputDataConfig": {
                    "s3Uri": "s3://batchlive483-%s/out/" % NONCE}},
                clientRequestToken=JOB_NONCE,
            )
            job_arn = cj.get("jobArn")
            summary["job_attempts"].append({"role": arn_r, "code": 200, "jobArn": job_arn})
            summary["model_used"] = OPUS_B
            rec("create_job", code=200, role=arn_r[-40:], job_arn=job_arn)
            break
        except ClientError as e:
            f = errf(e)
            cls = "PASSROLE" if ("PassRole" in (f["msg"] or "") or "iam:PassRole" in (f["msg"] or "")) else f["code"]
            summary["job_attempts"].append({"role": arn_r, "code": f["http"], "cls": cls,
                                            "code_raw": f["code"], "msg": f["msg"]})
            rec("create_job", code=f["http"], err=f["code"], cls=cls, role=arn_r[-40:], msg=f["msg"][:300])
        except Exception as e:
            f = errf(e)
            summary["job_attempts"].append({"role": arn_r, "code": f["http"], "cls": f["code"], "msg": f["msg"]})
            rec("create_job", code=f["http"], err=f["code"], role=arn_r[-40:])

    if job_arn:
        last = None
        for i in range(3):
            time.sleep(10)
            try:
                gj = bd.get_model_invocation_job(jobIdentifier=job_arn)
                last = {"status": gj.get("status"), "failureMessage": gj.get("failureMessage"),
                        "submitTime": str(gj.get("submitTime"))}
                rec("poll", n=i + 1, status=last["status"])
                if last["status"] in ("Completed", "Failed", "Stopped", "Expired", "PartiallyCompleted"):
                    break
            except ClientError as e:
                f = errf(e)
                rec("poll", n=i + 1, code=f["http"], err=f["code"])
        summary["job_state"] = (last or {}).get("status")
        if summary["job_state"] not in ("Completed", "Failed", "Stopped", "Expired", "PartiallyCompleted"):
            try:
                bd.stop_model_invocation_job(jobIdentifier=job_arn)
                summary["job_stopped"] = 200
                rec("stop_job", code=200)
            except ClientError as e:
                summary["job_stopped"] = errf(e)

    for x in fires:
        if x.get("kind") in ("get_role", "create_job", "list_roles", "sts", "opus_restamp", "poll", "stop_job"):
            print("FIRE " + json.dumps(x, ensure_ascii=False)[:1200])
    summary["wall_s"] = secs()
    summary["n_fired"] = len(fires)
    json.dump(summary, open(os.path.join(OUT, "summary2.json"), "w"), ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, "fires2.jsonl"), "w") as f:
        for x in fires:
            f.write(json.dumps(x, ensure_ascii=False) + "\n")
    print("### ATTEMPT3_DONE wall=%ss n=%s roles=%s trusted=%s submit=%s job=%s"
          % (summary["wall_s"], len(fires), len(roles), len(trusted), len(submit),
             summary["job_state"]))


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
            json.dump(summary, open(os.path.join(OUT, "summary2.json"), "w"), ensure_ascii=False, indent=1)
            with open(os.path.join(OUT, "fires2.jsonl"), "w") as f:
                for x in fires:
                    f.write(json.dumps(x, ensure_ascii=False) + "\n")
        except Exception:
            pass
        sys.exit(1)
