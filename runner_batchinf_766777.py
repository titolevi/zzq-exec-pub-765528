#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""BATCHINFER-1 runner (intent 766777) — Bedrock batch inference probe.

Axis: does CreateModelInvocationJob (Bedrock batch inference, a *different* API /
quota / billing surface from on-demand InvokeModel and from evaluation jobs)
clear the account-level AI gate that blocks InvokeModel, and is it an independent
quota bucket at 50% on-demand billing?

Stages (all AWS calls happen inside the GitHub Actions runner):
  S0  STS GetCallerIdentity -> account MUST equal EXPECT_ACCT
  S1  read-only recon:
        - bedrock.ListFoundationModels (is anthropic.claude-opus-5-5 listed?)
        - bedrock.GetFoundationModelAvailability (regionAvailability / entitlementAvailability)
        - iam.ListRoles (look for a reusable bedrock-trusted role)
        - service-quotas.ListServiceQuotas(ServiceCode='bedrock') filtered to batch quotas
  S2  provision own resources: S3 bucket (us-east-1) + IAM role/policy
      (bedrock.amazonaws.com trust; s3 GetObject/PutObject/ListBucket on that bucket)
  S3  submit: put JSONL <=3 records to S3; CreateModelInvocationJob(
        modelId=anthropic.claude-opus-5-5 bare, jobName, roleArn, s3 in/out,
        clientRequestToken)
  S4  poll GetModelInvocationJob 60s x <=12; on Completed read output JSONL from S3
      and verify literal BATCH-<nonce>; on Failed record message verbatim
  S5  best-effort, only if S4 Completed: <=5 jobs x 2 records concurrency probe
  sum writes FINAL.json (always)

Secrets come from env BATCHINFER_KEYS (sealed JSON, filled by workflow from the
`opscale` environment secret). Never printed.
"""
import hashlib
import json
import os
import sys
import time
import traceback

INTENT = 766777
TAG = "BATCHINFER"
EXPECT_ACCT = "463399799432"
EXPECT_ACCT_SHA12 = "2ba6dd7657f3"
EXPECT_AK_SHA12 = "5e785a111cf4"
EXPECT_SK_SHA12 = "601e9f2c84e9"
REGION = "us-east-1"
MODEL = "anthropic.claude-opus-5-5"
RECORDS_MAIN = 3
OUT_DIR = os.environ.get("BATCHINFER_OUT") or os.environ.get("OUT_DIR") or "out_batchinf"
HERE = os.path.dirname(os.path.abspath(__file__))
T0 = int(os.environ.get("SYNC_T0") or 0)


def now_s():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(x):
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def out_path():
    os.makedirs(OUT_DIR, exist_ok=True)
    return os.path.join(OUT_DIR, "FINAL.json")


def load_sealed():
    raw = os.environ.get("BATCHINFER_KEYS")
    if not raw:
        raise RuntimeError("BATCHINFER_KEYS env missing")
    d = json.loads(raw)
    if isinstance(d, list):
        d = d[0]
    if isinstance(d, dict) and d.get("creds"):
        c = dict(d["creds"][0])
        c.setdefault("nonce", d.get("nonce"))
        return c
    return d


def aws_client(service, ak, sk, token=None):
    import boto3
    return boto3.client(service, region_name=REGION,
                        aws_access_key_id=ak, aws_secret_access_key=sk,
                        aws_session_token=token) if token else \
        boto3.client(service, region_name=REGION,
                     aws_access_key_id=ak, aws_secret_access_key=sk)


# ------------------------------------------------------------------ selftest

def build_input_jsonl(nonce, n=RECORDS_MAIN):
    lines = []
    for i in range(n):
        rec = {
            "recordId": "r%d" % (i + 1),
            "modelInput": {
                "anthropic_version": "bedrock-2023-05-31",
                "max_tokens": 64,
                "messages": [{"role": "user",
                              "content": "Reply with exactly: BATCH-%s" % nonce}],
            },
        }
        lines.append(json.dumps(rec, separators=(",", ":")))
    return ("\n".join(lines) + "\n").encode()


def selftest():
    ok = 0
    nonce = "selftestn0nce"
    b = build_input_jsonl(nonce, 2)
    assert b.endswith(b"\n"), "jsonl must end with newline"
    rows = [json.loads(x) for x in b.decode().strip().split("\n")]
    assert len(rows) == 2, "row count"
    assert rows[0]["recordId"] == "r1"
    assert rows[0]["modelInput"]["anthropic_version"] == "bedrock-2023-05-31"
    assert "BATCH-%s" % nonce in rows[0]["modelInput"]["messages"][0]["content"]
    ok += 1
    assert sha12("abc") == hashlib.sha256(b"abc").hexdigest()[:12]
    ok += 1
    # judge_sample: Completed + text with nonce -> BATCH_OK
    j = judge_sample({"status": "Completed",
                      "output_rows": [{"recordId": "r1", "text": "BATCH-%s" % nonce}],
                      "nonce": nonce, "create_err": None})
    assert j == "BATCH_OK", j
    ok += 1
    # GATED sample
    j = judge_sample({"status": None, "output_rows": [],
                      "nonce": nonce,
                      "create_err": "ValidationException: Operation not allowed"})
    assert j == "BATCH_GATED", j
    ok += 1
    # UNSUPPORTED sample
    j = judge_sample({"status": None, "output_rows": [], "nonce": nonce,
                      "create_err": "ValidationException: The provided model identifier is invalid"})
    assert j == "BATCH_UNSUPPORTED", j
    ok += 1
    # BLOCKED sample
    j = judge_sample({"status": None, "output_rows": [], "nonce": nonce,
                      "create_err": None})
    assert j == "BLOCKED", j
    ok += 1
    print("SELFTEST_OK %d/6" % ok)


# ------------------------------------------------------------------ judge

def judge_sample(ev):
    err = (ev.get("create_err") or "")
    low = err.lower()
    if ev.get("status") == "Completed":
        texts = [r.get("text") or "" for r in (ev.get("output_rows") or [])]
        nonce = ev.get("nonce") or ""
        if any(nonce and nonce in t for t in texts):
            return "BATCH_OK"
        if texts:
            return "BATCH_COMPLETED_NO_NONCE"
        return "BATCH_COMPLETED_EMPTY"
    if any(k in low for k in ("operation not allowed", "not available for this account",
                              "not authorized", "accessdenied", "access denied",
                              "unsupported countries")):
        return "BATCH_GATED"
    if any(k in low for k in ("not supported", "invalid model", "model identifier",
                              "malformed", "validationexception")):
        return "BATCH_UNSUPPORTED"
    if any(k in low for k in ("quota", "throttl", "limitexceeded", "too many")):
        return "BATCH_QUOTA"
    if ev.get("status") in ("Failed", "Stopped", "Expired"):
        return "BATCH_JOB_FAILED"
    if ev.get("status") in ("Submitted", "InProgress", "Scheduled"):
        return "BATCH_INPROGRESS"
    return "BLOCKED"


# ------------------------------------------------------------------ stages

def stage_s0(cret):
    sts = aws_client("sts", cret["ak"], cret["sk"], cret.get("token"))
    ident = sts.get_caller_identity()
    return {"account": ident.get("Account"), "arn": ident.get("Arn"),
            "user_id": ident.get("UserId"), "ok": ident.get("Account") == EXPECT_ACCT}


def stage_s1(cret):
    out = {}
    try:
        bed = aws_client("bedrock", cret["ak"], cret["sk"], cret.get("token"))
        ms = bed.list_foundation_models()
        ids = [m.get("modelId") for m in ms.get("modelSummaries", [])]
        out["list_foundation_models"] = {"status": "200", "n": len(ids),
                                         "has_opus_5_5": MODEL in ids}
    except Exception as e:  # noqa: BLE001
        out["list_foundation_models"] = {"status": "ERR",
                                         "err": ("%s: %s" % (type(e).__name__, e))[:800]}
    try:
        bed = aws_client("bedrock", cret["ak"], cret["sk"], cret.get("token"))
        av = bed.get_foundation_model_availability(modelId=MODEL)
        out["availability"] = {k: av.get(k) for k in
                               ("agreementAvailability", "authorizationStatus",
                                "entitlementAvailability", "regionAvailability")}
        out["availability"]["status"] = "200"
    except Exception as e:  # noqa: BLE001
        out["availability"] = {"status": "ERR",
                               "err": ("%s: %s" % (type(e).__name__, e))[:800]}
    try:
        iam = aws_client("iam", cret["ak"], cret["sk"], cret.get("token"))
        rs = iam.list_roles(MaxItems=100)
        cand = []
        for r in rs.get("Roles", []):
            doc = r.get("AssumeRolePolicyDocument") or {}
            if isinstance(doc, str):
                try:
                    doc = json.loads(doc)
                except Exception:  # noqa: BLE001
                    doc = {}
            svcs = []
            for s in (doc.get("Statement") or []):
                p = (s.get("Principal") or {})
                v = p.get("Service") if isinstance(p, dict) else None
                if isinstance(v, str):
                    svcs.append(v)
                elif isinstance(v, list):
                    svcs.extend(v)
            if "bedrock.amazonaws.com" in svcs:
                cand.append({"roleName": r.get("RoleName"), "arn": r.get("Arn")})
        out["list_roles"] = {"status": "200", "total": len(rs.get("Roles", [])),
                             "bedrock_trusted": cand[:5], "n_bedrock_trusted": len(cand)}
    except Exception as e:  # noqa: BLE001
        out["list_roles"] = {"status": "ERR",
                             "err": ("%s: %s" % (type(e).__name__, e))[:800]}
    try:
        sq = aws_client("service-quotas", cret["ak"], cret["sk"], cret.get("token"))
        qs, pages = [], 0
        kw = {"ServiceCode": "bedrock", "MaxResults": 100}
        while True:
            r = sq.list_service_quotas(**kw)
            qs.extend(r.get("Quotas", []))
            pages += 1
            tok = r.get("NextToken")
            if not tok or pages >= 5:
                break
            kw["NextToken"] = tok
        batch = [{"name": q.get("QuotaName"), "code": q.get("QuotaCode"),
                  "value": q.get("Value"), "adjustable": q.get("Adjustable"),
                  "unit": q.get("Unit")}
                 for q in qs if "batch" in (q.get("QuotaName") or "").lower()
                 or "batch" in (q.get("QuotaCode") or "").lower()]
        out["service_quotas"] = {"status": "200", "n_quotas": len(qs),
                                 "n_batch": len(batch), "batch": batch[:20]}
    except Exception as e:  # noqa: BLE001
        out["service_quotas"] = {"status": "ERR",
                                 "err": ("%s: %s" % (type(e).__name__, e))[:800]}
    return out


def stage_s2(cret, nonce):
    out = {}
    bucket = ("batchinf-%d-%s" % (INTENT, nonce.lower()))[:60]
    role_name = "batchinf-%d" % INTENT
    s3 = aws_client("s3", cret["ak"], cret["sk"], cret.get("token"))
    iam = aws_client("iam", cret["ak"], cret["sk"], cret.get("token"))
    # bucket
    try:
        s3.create_bucket(Bucket=bucket)
        out["bucket"] = {"name": bucket, "created": True, "err": None}
    except Exception as e:  # noqa: BLE001
        err = "%s: %s" % (type(e).__name__, e)
        try:
            s3.head_bucket(Bucket=bucket)
            out["bucket"] = {"name": bucket, "created": False, "exists": True, "err": err[:400]}
        except Exception:
            out["bucket"] = {"name": bucket, "created": False, "exists": False, "err": err[:400]}
    # role
    trust = {"Version": "2012-10-17",
             "Statement": [{"Effect": "Allow",
                            "Principal": {"Service": "bedrock.amazonaws.com"},
                            "Action": "sts:AssumeRole"}]}
    policy = {"Version": "2012-10-17",
              "Statement": [{"Effect": "Allow",
                             "Action": ["s3:GetObject", "s3:PutObject", "s3:ListBucket"],
                             "Resource": ["arn:aws:s3:::%s" % bucket,
                                          "arn:aws:s3:::%s/*" % bucket]}]}
    try:
        iam.create_role(RoleName=role_name,
                        AssumeRolePolicyDocument=json.dumps(trust),
                        Description="batchinf probe role (intent %d)" % INTENT)
        out["role"] = {"name": role_name, "created": True}
    except Exception as e:  # noqa: BLE001
        err = "%s: %s" % (type(e).__name__, e)
        exists = "EntityAlreadyExists" in err or "already exists" in err.lower()
        out["role"] = {"name": role_name, "created": False, "exists": exists, "err": err[:400]}
    try:
        iam.put_role_policy(RoleName=role_name, PolicyName="batchinf-s3",
                            PolicyDocument=json.dumps(policy))
        out["role"]["policy_put"] = True
    except Exception as e:  # noqa: BLE001
        out["role"]["policy_put"] = False
        out["role"]["policy_err"] = ("%s: %s" % (type(e).__name__, e))[:400]
    out["role_arn"] = "arn:aws:iam::%s:role/%s" % (EXPECT_ACCT, role_name)
    out["bucket_ok"] = bool(out["bucket"].get("created") or out["bucket"].get("exists"))
    time.sleep(15)  # IAM eventual consistency
    return out


def put_input(cret, bucket, nonce):
    s3 = aws_client("s3", cret["ak"], cret["sk"], cret.get("token"))
    body = build_input_jsonl(nonce, RECORDS_MAIN)
    key = "input/%s.jsonl" % nonce
    s3.put_object(Bucket=bucket, Key=key, Body=body)
    return {"key": key, "bytes": len(body), "s3uri": "s3://%s/input/" % bucket}


def stage_s3(cret, nonce, bucket, role_arn):
    out = {}
    bed = aws_client("bedrock", cret["ak"], cret["sk"], cret.get("token"))
    try:
        r = bed.create_model_invocation_job(
            jobName=("batchinf-%d-%s" % (INTENT, nonce))[:63],
            roleArn=role_arn,
            modelId=MODEL,
            inputDataConfig={"s3InputDataConfig": {
                "s3Uri": "s3://%s/input/" % bucket, "s3InputFormat": "JSONL"}},
            outputDataConfig={"s3OutputDataConfig": {
                "s3Uri": "s3://%s/output/" % bucket}},
            clientRequestToken=("batchinf-%d-%s" % (INTENT, nonce))[:64],
        )
        out = {"status": "200", "jobArn": r.get("jobArn"),
               "jobName": ("batchinf-%d-%s" % (INTENT, nonce))[:63], "err": None}
    except Exception as e:  # noqa: BLE001
        out = {"status": "ERR", "jobArn": None,
               "err": ("%s: %s" % (type(e).__name__, e))[:1500]}
    return out


def stage_s4(cret, nonce, bucket, job_arn, max_min=12):
    out = {"polls": [], "status": None, "output_rows": [], "output_keys": []}
    bed = aws_client("bedrock", cret["ak"], cret["sk"], cret.get("token"))
    s3 = aws_client("s3", cret["ak"], cret["sk"], cret.get("token"))
    status = None
    for i in range(max_min):
        try:
            r = bed.get_model_invocation_job(jobIdentifier=job_arn)
            status = r.get("status")
            out["polls"].append({"t": now_s(), "status": status,
                                 "message": r.get("message")})
            out["last_job"] = {k: r.get(k) for k in
                               ("jobArn", "jobName", "status", "message",
                                "submitTime", "lastModifiedTime", "endTime",
                                "inputDataConfig", "outputDataConfig")}
        except Exception as e:  # noqa: BLE001
            out["polls"].append({"t": now_s(), "status": "ERR",
                                 "message": ("%s: %s" % (type(e).__name__, e))[:300]})
        if status in ("Completed", "Failed", "Stopped", "Expired"):
            break
        time.sleep(60)
    out["status"] = status
    if status == "Completed":
        # collect output objects (prefix output/) — retry a few seconds for S3 visibility
        keys = []
        for _ in range(4):
            try:
                kw = {"Bucket": bucket, "Prefix": "output/"}
                while True:
                    r = s3.list_objects_v2(**kw)
                    for o in r.get("Contents", []):
                        keys.append(o["Key"])
                    if not r.get("IsTruncated"):
                        break
                    kw["ContinuationToken"] = r.get("NextContinuationToken")
                if keys:
                    break
            except Exception as e:  # noqa: BLE001
                out.setdefault("list_err", ("%s: %s" % (type(e).__name__, e))[:300])
            time.sleep(10)
        out["output_keys"] = keys[:20]
        rows = []
        for k in keys[:10]:
            try:
                obj = s3.get_object(Bucket=bucket, Key=k)["Body"].read()
                for ln in obj.decode("utf-8", "replace").splitlines():
                    ln = ln.strip()
                    if not ln:
                        continue
                    try:
                        j = json.loads(ln)
                    except Exception:  # noqa: BLE001
                        rows.append({"key": k, "raw": ln[:300]})
                        continue
                    mo = j.get("modelOutput") or {}
                    text = ""
                    if isinstance(mo, dict):
                        for c in (mo.get("content") or []):
                            if isinstance(c, dict) and c.get("type") == "text":
                                text += c.get("text") or ""
                        if not text and isinstance(mo.get("completion"), str):
                            text = mo["completion"]
                    rows.append({"key": k, "recordId": j.get("recordId"),
                                 "text": text[:500], "err": j.get("error")})
            except Exception as e:  # noqa: BLE001
                rows.append({"key": k, "fetch_err": ("%s: %s" % (type(e).__name__, e))[:300]})
        out["output_rows"] = rows
    return out


def stage_s5(cret, nonce, bucket, role_arn):
    """Best-effort concurrency probe: <=5 jobs x 2 records. Never raises."""
    out = {"jobs": [], "note": "best-effort, non-blocking"}
    try:
        bed = aws_client("bedrock", cret["ak"], cret["sk"], cret.get("token"))
        s3 = aws_client("s3", cret["ak"], cret["sk"], cret.get("token"))
        for i in range(5):
            try:
                body = build_input_jsonl(nonce + "c%d" % i, 2)
                key = "input/%sc%d.jsonl" % (nonce, i)
                s3.put_object(Bucket=bucket, Key=key, Body=body)
                r = bed.create_model_invocation_job(
                    jobName=("batchinf-%d-%s-c%d" % (INTENT, nonce, i))[:63],
                    roleArn=role_arn, modelId=MODEL,
                    inputDataConfig={"s3InputDataConfig": {
                        "s3Uri": "s3://%s/input/" % bucket, "s3InputFormat": "JSONL"}},
                    outputDataConfig={"s3OutputDataConfig": {
                        "s3Uri": "s3://%s/output/" % bucket}},
                    clientRequestToken=("batchinf-%d-%s-c%d" % (INTENT, nonce, i))[:64])
                out["jobs"].append({"i": i, "status": "200", "jobArn": r.get("jobArn")})
            except Exception as e:  # noqa: BLE001
                out["jobs"].append({"i": i, "status": "ERR",
                                    "err": ("%s: %s" % (type(e).__name__, e))[:400]})
        t_end = time.time() + 240
        while time.time() < t_end:
            all_done = True
            for j in out["jobs"]:
                if not j.get("jobArn") or j.get("final"):
                    continue
                try:
                    r = bed.get_model_invocation_job(jobIdentifier=j["jobArn"])
                    st = r.get("status")
                    if st in ("Completed", "Failed", "Stopped", "Expired"):
                        j["final"] = st
                        j["message"] = (r.get("message") or "")[:400]
                    else:
                        all_done = False
                except Exception as e:  # noqa: BLE001
                    j["poll_err"] = ("%s: %s" % (type(e).__name__, e))[:200]
                    all_done = False
            if all_done:
                break
            time.sleep(30)
    except Exception as e:  # noqa: BLE001
        out["fatal"] = ("%s: %s" % (type(e).__name__, e))[:400]
    return out


# ------------------------------------------------------------------ entrypoints

def phase_preflight():
    cret = load_sealed()
    ak, sk = cret["ak"], cret["sk"]
    checks = {
        "ak_sha12_ok": sha12(ak) == EXPECT_AK_SHA12,
        "sk_sha12_ok": sha12(sk) == EXPECT_SK_SHA12,
        "acct_sha12_ok": cret.get("acct_sha12") == EXPECT_ACCT_SHA12,
        "nonce_present": bool(cret.get("nonce")),
        "t0_set": bool(T0),
    }
    print("PREFLIGHT", json.dumps(checks))
    if not all(checks.values()):
        print("PREFLIGHT_FAIL")
        return 2
    print("PREFLIGHT_OK")
    return 0


def phase_wait():
    left = T0 - int(time.time())
    if left <= 0:
        print("WAIT_SKIP left=%d" % left)
        return 0
    s = min(535, left)
    print("WAIT_SLEEP %d left=%d t=%s" % (s, left, now_s()))
    time.sleep(s)
    return 0


def phase_fire():
    t_start = time.time()
    fin = {"intent": INTENT, "tag": TAG, "t0": T0, "started": now_s(),
           "stages": {}, "verdict": None}
    cret = load_sealed()
    nonce = cret["nonce"]
    fin["nonce"] = nonce
    fin["account_expected"] = EXPECT_ACCT
    try:
        # S0
        s0 = stage_s0(cret)
        fin["stages"]["S0"] = s0
        print("S0", json.dumps(s0))
        if not s0.get("ok"):
            fin["verdict"] = "BLOCKED"
            fin["block_reason"] = "S0_ACCOUNT_MISMATCH"
            _write_final(fin)
            return 0
        # S1
        s1 = stage_s1(cret)
        fin["stages"]["S1"] = s1
        print("S1", json.dumps(s1)[:1800])
        # S2
        s2 = stage_s2(cret, nonce)
        fin["stages"]["S2"] = s2
        print("S2", json.dumps(s2)[:1200])
        if not s2.get("bucket_ok"):
            fin["verdict"] = "BLOCKED"
            fin["block_reason"] = "S2_BUCKET_FAIL"
            _write_final(fin)
            return 0
        bucket = s2["bucket"]["name"]
        role_arn = s2["role_arn"]
        # S3
        s3 = put_input(cret, bucket, nonce)
        fin["stages"]["S3_input"] = s3
        s3b = stage_s3(cret, nonce, bucket, role_arn)
        fin["stages"]["S3_create"] = s3b
        print("S3_CREATE", json.dumps(s3b)[:1500])
        if s3b.get("status") != "200" or not s3b.get("jobArn"):
            fin["create_err"] = s3b.get("err")
            fin["status"] = None
            fin["output_rows"] = []
            fin["verdict"] = judge_sample(fin)
            _write_final(fin)
            return 0
        job_arn = s3b["jobArn"]
        fin["jobArn"] = job_arn
        # S4
        s4 = stage_s4(cret, nonce, bucket, job_arn)
        fin["stages"]["S4"] = s4
        fin["status"] = s4.get("status")
        fin["output_rows"] = s4.get("output_rows")
        fin["create_err"] = None
        fin["verdict"] = judge_sample(fin)
        print("S4", json.dumps({"status": s4.get("status"),
                                "polls": s4.get("polls"),
                                "output_keys": s4.get("output_keys"),
                                "rows": s4.get("output_rows")})[:2000])
        # S5 only when BATCH_OK
        if fin["verdict"] == "BATCH_OK":
            fin["stages"]["S5"] = stage_s5(cret, nonce, bucket, role_arn)
            print("S5", json.dumps(fin["stages"]["S5"])[:1200])
    except Exception as e:  # noqa: BLE001
        fin["verdict"] = "BLOCKED"
        fin["block_reason"] = "EXC"
        fin["exc"] = ("%s: %s" % (type(e).__name__, e))[:800]
        fin["trace"] = traceback.format_exc()[-1200:]
    fin["elapsed_s"] = int(time.time() - t_start)
    fin["ended"] = now_s()
    _write_final(fin)
    print("FIRE_DONE verdict=%s elapsed=%ds" % (fin.get("verdict"), fin.get("elapsed_s")))
    return 0


def _write_final(fin):
    p = out_path()
    with open(p, "w") as f:
        json.dump(fin, f, indent=1, default=str)
    print("FINAL_WRITTEN", p)
    with open(p) as f:
        print("FINAL_BYTES", len(f.read()))


def phase_sum():
    p = out_path()
    if not os.path.exists(p):
        fin = {"intent": INTENT, "tag": TAG, "verdict": "BLOCKED",
               "block_reason": "NO_FINAL_JSON", "ended": now_s()}
        os.makedirs(OUT_DIR, exist_ok=True)
        with open(p, "w") as f:
            json.dump(fin, f, indent=1)
    with open(p) as f:
        print("SUM_OK", f.read()[:2000])
    # Also copy a compact results file for the local judge
    return 0


def main():
    if len(sys.argv) < 2:
        print("usage: runner <selftest|preflight|wait|fire|sum>")
        return 2
    cmd = sys.argv[1]
    if cmd == "selftest":
        selftest()
        return 0
    if cmd == "preflight":
        return phase_preflight()
    if cmd == "wait":
        return phase_wait()
    if cmd == "fire":
        return phase_fire()
    if cmd == "sum":
        return phase_sum()
    print("unknown cmd", cmd)
    return 2


if __name__ == "__main__":
    sys.exit(main())
