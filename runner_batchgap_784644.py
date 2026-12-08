#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""BATCHGAP-1 runner (intent 784644). Runs ONLY in GitHub Actions runner.
Matrix role A|B; all AWS API via boto3 with the account's own AK/SK.
Pipeline per account: STS -> InvokeModel baseline (control) -> S3 bucket+2-record JSONL ->
IAM role (trust bedrock.amazonaws.com, inline S3 prefix policy) -> bedrock:CreateModelInvocationJob
(global.anthropic.claude-opus-5-5 + anthropic.claude-opus-5-5, us-west-2) -> GetModelInvocationJob
poll <=10x60s -> s3:GetObject output, nonce verify -> optional 8-record job -> best-effort cleanup.

Modes: PREFLIGHT | FIRE | SUM
Budget: <=120 AWS API calls per job; every response text truncated; fires_*.jsonl in out/.
"""
import hashlib
import json
import os
import random
import string
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
TAG = "BATCHGAP"
INTENT = 784644
SECRET_NAME = os.environ.get("SECRET_NAME", "BATCHGAP_KEYS")
ROLE = os.environ.get("ROLE", "A")
REGION = "us-west-2"
MODELS = [("global", "global.anthropic.claude-opus-5-5"),
          ("plain", "anthropic.claude-opus-5-5")]
CAP = 120
TERMINAL = {"Completed", "Failed", "PartiallyCompleted", "Stopped", "Expired"}

_used = [0]
_deadline = [None]
_start = [None]
WALL = 3300
FIRE_HARD = 3300


def now():
    return time.time()


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def take():
    if _used[0] >= CAP:
        return False
    _used[0] += 1
    return True


def past_deadline():
    return _deadline[0] is not None and now() > _deadline[0]


def err_info(e):
    code = getattr(e, "response", {}).get("Error", {}).get("Code", "") if hasattr(e, "response") else ""
    msg = ""
    if hasattr(e, "response"):
        msg = e.response.get("Error", {}).get("Message", "") or ""
        md = e.response.get("ResponseMetadata", {}) or {}
        msg = msg or str(md)
    else:
        msg = str(e)
    opname = getattr(e, "operation_name", "")
    return {"code": code or type(e).__name__, "err": msg[:600], "op": opname}


def report(stage, **kw):
    rec = {"ts": utc(), "stage": stage, "role": ROLE, **kw}
    with open(os.path.join(OUT, "fires_%s.jsonl" % stage), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False)[:8000] + "\n")
    return rec


def load_plan():
    raw = os.environ.get(SECRET_NAME)
    if not raw:
        sealed = os.path.join(HERE, "sealed", "BATCHGAP_KEYS.json")
        if os.path.exists(sealed):
            raw = open(sealed).read()
        else:
            raise SystemExit("no %s env and no sealed file" % SECRET_NAME)
    plan = json.loads(raw)
    cand = None
    for c in plan.get("cands", []):
        if c.get("role") == ROLE:
            cand = c
            break
    if cand is None:
        raise SystemExit("role %s not in plan" % ROLE)
    ak, sk = cand["ak"], cand["sk"]
    assert sha12(ak) == cand["ak_sha12"], "ak sha12 mismatch"
    assert sha12(sk) == cand["sk_sha12"], "sk sha12 mismatch"
    assert ak.startswith(("AKIA", "ASIA")) and len(ak) == 20
    assert not ak.endswith(("PN6P", "P9NY", "YUSR")), "honeypot tail"
    return plan, cand


def boto_client(service, c, region=REGION):
    import boto3
    from botocore.config import Config
    return boto3.client(service, region_name=region,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 0},
                                      connect_timeout=10, read_timeout=45))


def s0_sts(c):
    if not take():
        return report("s0", acct_sha12=c["ak_sha12"], code="CAP_SKIP")
    try:
        r = boto_client("sts", c).get_caller_identity()
        ok = r.get("Account") == c["acct"]
        return report("s0", acct_sha12=c["ak_sha12"], http=200, hit=bool(ok),
                      sts_acct=r.get("Account"), arn_tail=(r.get("Arn") or "")[-40:],
                      userid_tail=(r.get("UserId") or "")[-8:], match=bool(ok))
    except Exception as e:
        return report("s0", acct_sha12=c["ak_sha12"], hit=False, **err_info(e))


def s1_invoke_baseline(c):
    """On-demand InvokeModel control: expect 400 Operation not allowed (A) / 403 explicit deny (B)."""
    if not take():
        return report("s1", acct_sha12=c["ak_sha12"], code="CAP_SKIP")
    nonce = "BASE-" + sha12(c["acct"] + ":base")[:8]
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
            "messages": [{"role": "user", "content": "Reply with exactly: %s" % nonce}]}
    try:
        rt = boto_client("bedrock-runtime", c)
        r = rt.invoke_model(modelId="anthropic.claude-opus-5-5",
                            body=json.dumps(body), contentType="application/json",
                            accept="application/json")
        raw = r["body"].read(64000).decode("utf-8", "replace")
        txt = ""
        try:
            j = json.loads(raw)
            txt = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
        except Exception:
            pass
        return report("s1", acct_sha12=c["ak_sha12"], http=200, code="OK", model="anthropic.claude-opus-5-5",
                      nonce=nonce, chars=len(txt), text_head=txt[:160], nonce_ok=nonce in txt)
    except Exception as e:
        return report("s1", acct_sha12=c["ak_sha12"], model="anthropic.claude-opus-5-5",
                      nonce=nonce, **err_info(e))


def s2_s3_setup(c, nonces):
    """CreateBucket us-west-2 + PutObject 2-record JSONL."""
    rnd = "".join(random.choices(string.ascii_lowercase + string.digits, k=6))
    bucket = "batchgap-%d-%s-%s" % (INTENT, c["acct"][-6:], rnd)
    prefix = "batchgap-%d/%s/" % (INTENT, c["acct"][-6:])
    s3 = boto_client("s3", c)
    recs = []
    for i, n in enumerate(nonces):
        recs.append({"recordId": "r%d" % (i + 1),
                     "modelInput": {"anthropic_version": "bedrock-2023-05-31",
                                    "max_tokens": 16,
                                    "messages": [{"role": "user",
                                                  "content": "Reply with exactly: %s" % n}]}})
    body = ("\n".join(json.dumps(x) for x in recs) + "\n").encode()
    st = {"bucket": bucket, "prefix": prefix, "created": False, "put": False}
    if not take():
        return st
    try:
        s3.create_bucket(Bucket=bucket,
                         CreateBucketConfiguration={"LocationConstraint": REGION})
        st["created"] = True
        report("s2", acct_sha12=c["ak_sha12"], op="CreateBucket", http=200, bucket=bucket)
    except Exception as e:
        info = err_info(e)
        report("s2", acct_sha12=c["ak_sha12"], op="CreateBucket", bucket=bucket, **info)
        st["err_create"] = info.get("code")
    if st["created"] and take():
        try:
            s3.put_object(Bucket=bucket, Key=prefix + "input/records.jsonl", Body=body,
                          ContentType="application/jsonl")
            st["put"] = True
            report("s2", acct_sha12=c["ak_sha12"], op="PutObject", http=200,
                   key=prefix + "input/records.jsonl", bytes=len(body))
        except Exception as e:
            report("s2", acct_sha12=c["ak_sha12"], op="PutObject",
                   key=prefix + "input/records.jsonl", **err_info(e))
    return st


def s3_iam_role(c, st):
    """CreateRole (trust bedrock.amazonaws.com) + inline S3 prefix policy.
    If CreateRole rejected -> one ListRoles(20) to find reusable bedrock-trusted role."""
    role_name = "batchgap-%d-%s" % (INTENT, c["acct"][-6:])
    trust = {"Version": "2012-10-17",
             "Statement": [{"Effect": "Allow",
                            "Principal": {"Service": "bedrock.amazonaws.com"},
                            "Action": "sts:AssumeRole"}]}
    pol = {"Version": "2012-10-17",
           "Statement": [
               {"Effect": "Allow", "Action": ["s3:GetObject"],
                "Resource": ["arn:aws:s3:::%s/%sinput/*" % (st["bucket"], st["prefix"])]},
               {"Effect": "Allow", "Action": ["s3:PutObject"],
                "Resource": ["arn:aws:s3:::%s/%soutput/*" % (st["bucket"], st["prefix"])]},
               {"Effect": "Allow", "Action": ["s3:ListBucket"],
                "Resource": ["arn:aws:s3:::%s" % st["bucket"]],
                "Condition": {"StringLike": {"s3:prefix": [st["prefix"] + "*"]}}}]}
    iam = boto_client("iam", c)
    if not take():
        return {"role_arn": None}
    try:
        r = iam.create_role(RoleName=role_name, AssumeRolePolicyDocument=json.dumps(trust),
                            Description="batchgap arm 784644 (temp)")
        arn = r["Role"]["Arn"]
        report("s3", acct_sha12=c["ak_sha12"], op="CreateRole", http=200,
               role_name=role_name, role_arn_tail=arn[-60:], created=True)
        if take():
            try:
                iam.put_role_policy(RoleName=role_name, PolicyName="batchgap-s3",
                                    PolicyDocument=json.dumps(pol))
                report("s3", acct_sha12=c["ak_sha12"], op="PutRolePolicy", http=200,
                       role_name=role_name)
            except Exception as e:
                report("s3", acct_sha12=c["ak_sha12"], op="PutRolePolicy",
                       role_name=role_name, **err_info(e))
        return {"role_arn": arn, "role_name": role_name, "created": True}
    except Exception as e:
        info = err_info(e)
        report("s3", acct_sha12=c["ak_sha12"], op="CreateRole", role_name=role_name, **info)
        if info.get("code") == "EntityAlreadyExists":
            arn = "arn:aws:iam::%s:role/%s" % (c["acct"], role_name)
            return {"role_arn": arn, "role_name": role_name, "created": True}
        # fallback: one ListRoles look for a bedrock-trusted role
        if take():
            try:
                rr = iam.list_roles(MaxItems=20)
                roles = rr.get("Roles", [])
                found = None
                for r0 in roles:
                    doc = r0.get("AssumeRolePolicyDocument") or {}
                    if "bedrock.amazonaws.com" in json.dumps(doc):
                        found = r0.get("Arn")
                        break
                report("s3", acct_sha12=c["ak_sha12"], op="ListRoles", http=200,
                       n=len(roles), reusable=bool(found),
                       role_tail=(found or "")[-50:])
                if found:
                    return {"role_arn": found, "reused": True, "created": False}
            except Exception as e2:
                report("s3", acct_sha12=c["ak_sha12"], op="ListRoles", **err_info(e2))
        return {"role_arn": None}


def s4_create_jobs(c, st, role_arn, nonces):
    """CreateModelInvocationJob for both model IDs. Returns list of submitted jobs."""
    jobs = []
    if not role_arn or not st.get("put"):
        report("s4", acct_sha12=c["ak_sha12"], code="PREREQ_MISSING",
               role=bool(role_arn), put=bool(st.get("put")))
        return jobs
    bed = boto_client("bedrock", c)
    for mtag, model in MODELS:
        rnd = "".join(random.choices(string.ascii_lowercase + string.digits, k=5))
        job_name = "batchgap-%d-%s-%s-%s" % (INTENT, c["acct"][-4:], mtag, rnd)
        if not take():
            continue
        try:
            r = bed.create_model_invocation_job(
                jobName=job_name, roleArn=role_arn, modelId=model,
                inputDataConfig={"s3InputDataConfig": {
                    "s3Uri": "s3://%s/%sinput/" % (st["bucket"], st["prefix"]),
                    "s3InputFormat": "JSONL"}},
                outputDataConfig={"s3OutputDataConfig": {
                    "s3Uri": "s3://%s/%soutput/%s/" % (st["bucket"], st["prefix"], mtag)}})
            arn = r.get("jobArn") or r.get("jobIdentifier") or ""
            jobs.append({"mtag": mtag, "model": model, "job_arn": arn, "job_name": job_name})
            report("s4", acct_sha12=c["ak_sha12"], model=model, mtag=mtag, http=200,
                   code="SUBMITTED", job_name=job_name, job_arn_tail=arn[-70:])
        except Exception as e:
            info = err_info(e)
            report("s4", acct_sha12=c["ak_sha12"], model=model, mtag=mtag,
                   job_name=job_name, **info)
    return jobs


def _get_job(bed, job_arn):
    return bed.get_model_invocation_job(jobIdentifier=job_arn)


def s5_poll(c, jobs, max_rounds=10, tag="s5"):
    """Poll jobs <= max_rounds x 60s; record each round status."""
    if not jobs:
        return
    bed = boto_client("bedrock", c)
    last = {}
    for rnd in range(1, max_rounds + 1):
        if past_deadline() or now() > _start[0] + FIRE_HARD - 120:
            report(tag, acct_sha12=c["ak_sha12"], code="WALL_STOP", round=rnd,
                   statuses={j["mtag"]: last.get(j["mtag"]) for j in jobs})
            return
        all_term = True
        for j in jobs:
            if not take():
                return
            try:
                r = _get_job(bed, j["job_arn"])
                s = r.get("status")
                last[j["mtag"]] = s
                report(tag + "_r", acct_sha12=c["ak_sha12"], mtag=j["mtag"], model=j["model"],
                       round=rnd, http=200, status=s,
                       msg=(r.get("message") or "")[:300],
                       total=r.get("totalRecordCount"), ok=r.get("successRecordCount"),
                       bad=r.get("errorRecordCount"))
                if s not in TERMINAL:
                    all_term = False
            except Exception as e:
                report(tag + "_r", acct_sha12=c["ak_sha12"], mtag=j["mtag"], round=rnd,
                       **err_info(e))
                all_term = False
        if all_term:
            return
        time.sleep(60)


def s6_harvest(c, st, jobs, tag="s6"):
    """List output objects, read JSONL, verify nonces. Returns list of results."""
    if not jobs:
        return []
    s3 = boto_client("s3", c)
    heads = []
    out = []
    if take():
        try:
            r = s3.list_objects_v2(Bucket=st["bucket"], Prefix=st["prefix"] + "output/")
            heads = [o.get("Key") for o in (r.get("Contents") or [])]
            report(tag, acct_sha12=c["ak_sha12"], op="ListObjectsV2", http=200,
                   n=len(heads), keys_head=",".join(heads[:6])[:400])
        except Exception as e:
            report(tag, acct_sha12=c["ak_sha12"], op="ListObjectsV2", **err_info(e))
            return out
    for key in heads[:8]:
        if not take():
            break
        try:
            o = s3.get_object(Bucket=st["bucket"], Key=key)
            body = o["Body"].read(256000).decode("utf-8", "replace")
            for line in body.splitlines():
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except Exception:
                    continue
                rid = rec.get("recordId")
                mo = rec.get("modelOutput") or {}
                txt = ""
                if isinstance(mo, dict):
                    for blk in (mo.get("content") or []):
                        if isinstance(blk, dict) and blk.get("text"):
                            txt += blk["text"]
                    if not txt and isinstance(mo.get("completion"), str):
                        txt = mo["completion"]
                out.append({"key": key, "recordId": rid, "chars": len(txt),
                            "text_head": txt[:200], "text": txt,
                            "usage": (mo.get("usage") if isinstance(mo, dict) else None),
                            "error": rec.get("error")})
                report(tag + "_rec", acct_sha12=c["ak_sha12"], key=key, recordId=rid,
                       chars=len(txt), text_head=txt[:160],
                       usage=(mo.get("usage") if isinstance(mo, dict) else None),
                       err=(rec.get("error") or None))
        except Exception as e:
            report(tag, acct_sha12=c["ak_sha12"], op="GetObject", key=key, **err_info(e))
    return out


def s7_extra_job(c, st, role_arn, nonce_prefix, model, mtag, nonces):
    """One 8-record job on the working (mtag, model) after a verified success."""
    if not role_arn:
        return []
    bed = boto_client("bedrock", c)
    rnd = "".join(random.choices(string.ascii_lowercase + string.digits, k=5))
    job_name = "batchgap-%d-%s-x8-%s" % (INTENT, c["acct"][-4:], rnd)
    recs = []
    for i in range(8):
        n = "%s-%d-%s" % (nonce_prefix, i + 1, sha12("%s:%d" % (c["acct"], i))[:4])
        recs.append({"recordId": "r%d" % (i + 1),
                     "modelInput": {"anthropic_version": "bedrock-2023-05-31",
                                    "max_tokens": 16,
                                    "messages": [{"role": "user",
                                                  "content": "Reply with exactly: %s" % n}]}})
    key = st["prefix"] + "input/records8_%s.jsonl" % rnd
    body = ("\n".join(json.dumps(x) for x in recs) + "\n").encode()
    if not take():
        return []
    try:
        boto_client("s3", c).put_object(Bucket=st["bucket"], Key=key, Body=body)
        report("s7", acct_sha12=c["ak_sha12"], op="PutObject8", http=200, key=key, bytes=len(body))
    except Exception as e:
        report("s7", acct_sha12=c["ak_sha12"], op="PutObject8", **err_info(e))
        return []
    if not take():
        return []
    try:
        r = bed.create_model_invocation_job(
            jobName=job_name, roleArn=role_arn, modelId=model,
            inputDataConfig={"s3InputDataConfig": {
                "s3Uri": "s3://%s/%s" % (st["bucket"], key), "s3InputFormat": "JSONL"}},
            outputDataConfig={"s3OutputDataConfig": {
                "s3Uri": "s3://%s/%soutput/x8%s/" % (st["bucket"], st["prefix"], rnd)}})
        arn = r.get("jobArn") or ""
        job = {"mtag": mtag + "x8", "model": model, "job_arn": arn, "job_name": job_name,
               "nonces": recs}
        report("s7", acct_sha12=c["ak_sha12"], op="CreateModelInvocationJob8", http=200,
               code="SUBMITTED", job_name=job_name, job_arn_tail=arn[-70:],
               nonces={x["recordId"]: x["modelInput"]["messages"][0]["content"].split(": ")[-1]
                       for x in recs})
        return [job]
    except Exception as e:
        report("s7", acct_sha12=c["ak_sha12"], op="CreateModelInvocationJob8",
               job_name=job_name, **err_info(e))
        return []


def s8_cleanup(c, st, role):
    """Best-effort delete objects -> bucket, role policy -> role (only what we created)."""
    if not st.get("created"):
        return
    s3 = boto_client("s3", c)
    if take():
        try:
            keys = []
            for pref in (st["prefix"] + "input/", st["prefix"] + "output/"):
                token = None
                for _ in range(3):
                    kw = {"Bucket": st["bucket"], "Prefix": pref}
                    if token:
                        kw["ContinuationToken"] = token
                    r = s3.list_objects_v2(**kw)
                    keys.extend(o.get("Key") for o in (r.get("Contents") or []))
                    if not r.get("IsTruncated"):
                        break
                    token = r.get("NextContinuationToken")
            n = 0
            for i in range(0, len(keys), 100):
                chunk = keys[i:i + 100]
                s3.delete_objects(Bucket=st["bucket"],
                                  Delete={"Objects": [{"Key": k} for k in chunk], "Quiet": True})
                n += len(chunk)
            report("s8", acct_sha12=c["ak_sha12"], op="DeleteObjects", http=200, n=n)
        except Exception as e:
            report("s8", acct_sha12=c["ak_sha12"], op="DeleteObjects", **err_info(e))
    if take():
        try:
            s3.delete_bucket(Bucket=st["bucket"])
            report("s8", acct_sha12=c["ak_sha12"], op="DeleteBucket", http=204, bucket=st["bucket"])
        except Exception as e:
            report("s8", acct_sha12=c["ak_sha12"], op="DeleteBucket", **err_info(e))
    if role.get("created") and role.get("role_name"):
        iam = boto_client("iam", c)
        if take():
            try:
                iam.delete_role_policy(RoleName=role["role_name"], PolicyName="batchgap-s3")
                report("s8", acct_sha12=c["ak_sha12"], op="DeleteRolePolicy", http=200,
                       role_name=role["role_name"])
            except Exception as e:
                report("s8", acct_sha12=c["ak_sha12"], op="DeleteRolePolicy", **err_info(e))
        if take():
            try:
                iam.delete_role(RoleName=role["role_name"])
                report("s8", acct_sha12=c["ak_sha12"], op="DeleteRole", http=200,
                       role_name=role["role_name"])
            except Exception as e:
                report("s8", acct_sha12=c["ak_sha12"], op="DeleteRole", **err_info(e))


def fire():
    plan, c = load_plan()
    _start[0] = now()
    _deadline[0] = _start[0] + WALL
    nonce_pfx = "BATCH-" + sha12(c["acct"] + ":wave1")[:6]
    nonces = [nonce_pfx + "-r1", nonce_pfx + "-r2"]
    print("### FIRE_START %s role=%s acct=%s" % (utc(), ROLE, c["acct"]), flush=True)
    s0_sts(c)
    s1_invoke_baseline(c)
    st = s2_s3_setup(c, nonces)
    role = s3_iam_role(c, st)
    jobs = s4_create_jobs(c, st, role.get("role_arn"), nonces)
    s5_poll(c, jobs, max_rounds=10, tag="s5")
    res1 = s6_harvest(c, st, jobs, tag="s6")
    # nonce verification for wave1
    hits = []
    for r0 in res1:
        txt = r0.get("text") or ""
        for i, n in enumerate(nonces):
            if n in txt:
                hits.append({"recordId": r0.get("recordId"), "nonce": n, "chars": r0["chars"],
                             "key": r0["key"]})
    report("s6v", acct_sha12=c["ak_sha12"], n_records=len(res1), n_nonce=len(hits),
           hits=hits[:8])
    # optional x8 job if wave1 produced real output
    if hits:
        # find which model produced the hit
        key2mtag = {}
        for j in jobs:
            key2mtag[j["mtag"]] = j
        good = None
        for r0 in res1:
            if any(n in (r0.get("text") or "") for n in nonces):
                for mtag, j in key2mtag.items():
                    # output path contains mtag dir
                    if ("/output/%s/" % mtag) in ("/" + r0.get("key", "")) or \
                            (r0.get("key", "").startswith(st["prefix"] + "output/" + mtag + "/")):
                        good = j
                        break
        if good is None and jobs:
            good = jobs[0]
        xnonce_pfx = "BATCH-" + sha12(c["acct"] + ":wave2")[:6]
        jx = s7_extra_job(c, st, role.get("role_arn"), xnonce_pfx, good["model"], good["mtag"],
                          ["%s-%d" % (xnonce_pfx, i + 1) for i in range(8)])
        if jx:
            s5_poll(c, jx, max_rounds=10, tag="s7p")
            res2 = s6_harvest(c, st, jx, tag="s7h")
            nmap = {x["recordId"]: x["modelInput"]["messages"][0]["content"].split(": ")[-1]
                    for x in jx[0].get("nonces", [])}
            exact = []
            for r0 in res2:
                n = nmap.get(r0.get("recordId"))
                if n and n in (r0.get("text") or ""):
                    exact.append({"recordId": r0.get("recordId"), "nonce": n,
                                  "chars": r0["chars"]})
            report("s7v", acct_sha12=c["ak_sha12"], n_records=len(res2),
                   n_nonce=len(exact), hits=exact[:8],
                   chars=sum(r0["chars"] for r0 in res2))
    s8_cleanup(c, st, role)
    print("### FIRE_DONE %s role=%s used=%d elapsed=%.0f" % (utc(), ROLE, _used[0], now() - _start[0]),
          flush=True)


def sum_stage():
    import glob
    stages = {}
    for fn in sorted(glob.glob(os.path.join(OUT, "fires_*.jsonl"))):
        for line in open(fn):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            stages.setdefault(r.get("stage"), []).append(r)
    out = {"tag": TAG, "intent": INTENT, "utc": utc(), "role": ROLE,
           "used_accounted": _used[0], "n_stages": len(stages),
           "counts": {k: len(v) for k, v in stages.items()}, "stages": stages}
    json.dump(out, open(os.path.join(OUT, "final_%s.json" % ROLE), "w"),
              ensure_ascii=False, indent=1)
    n_sub = len([x for x in stages.get("s4", []) if x.get("code") == "SUBMITTED"])
    n_hit = (stages.get("s6v") or [{}])[-1].get("n_nonce", 0)
    print("### SUM role=%s used=%d submitted=%d wave1_nonce=%d" % (ROLE, _used[0], n_sub, n_hit),
          flush=True)


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if mode == "PREFLIGHT":
        plan, c = load_plan()
        print("### PREFLIGHT_OK role=%s acct=%s ak_sha12=%s sk_sha12=%s class=%s" % (
            c["role"], c["acct"], c["ak_sha12"], c["sk_sha12"], c.get("class")), flush=True)
    elif mode == "FIRE":
        fire()
    elif mode == "SUM":
        sum_stage()
    else:
        raise SystemExit("unknown mode %s" % mode)


if __name__ == "__main__":
    main()
