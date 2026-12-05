#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""One-shot residual cleaner for ASYNCINV2 (intent 767651).
Read-only ListBuckets -> ONLY bucket asyncinv-767303-b189d525:
per-object DeleteObject (cap 10; over cap => stop + deviance) -> DeleteBucket -> verify.
No other bucket is ever touched. No CreateAccessKey / no invoke / no enumeration beyond ListBuckets.
"""
import json
import os
import sys
import time

INTENT = 767651
TARGET = "asyncinv-767303-b189d525"
CAP = 10


def iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def selftest():
    assert TARGET == "asyncinv-767303-b189d525" and CAP == 10 and INTENT == 767651
    src = open(os.path.abspath(__file__), encoding="utf-8").read()
    for needle in ("list_buckets", "list_objects_v2", "delete_object", "delete_bucket", "head_bucket"):
        assert needle in src, needle
    assert "TARGET" in src and "asyncinv-767303-b189d525" in src
    assert "ASYNCINV2CLOSE_KEYS" in src
    print("SELFTEST_OK intent=%d target=%s cap=%d" % (INTENT, TARGET, CAP))


def main():
    try:
        keys = json.loads(os.environ["ASYNCINV2CLOSE_KEYS"])
    except Exception as e:
        print(json.dumps({"stage": "ASYNCINV2CLOSE", "intent": INTENT, "error": "env_parse: %s" % str(e)[:200]}))
        return 2
    c = keys["creds"][0]
    out = {"stage": "ASYNCINV2CLOSE", "intent": INTENT, "ts": iso(),
           "acct": c.get("acct"), "acct_sha12": c.get("acct_sha12"),
           "target": TARGET, "cap": CAP, "actions": []}
    try:
        import boto3
        out["boto3"] = boto3.__version__
    except Exception as e:
        out["error"] = "no_boto3: %s" % str(e)[:200]
        print(json.dumps(out))
        return 2
    sess = boto3.session.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                                 region_name="us-east-1")
    # S0 identity (read-only)
    try:
        ident = sess.client("sts").get_caller_identity()
        out["s0"] = {"account": ident.get("Account"), "arn": ident.get("Arn"), "ok": True,
                     "acct_match": ident.get("Account") == c.get("acct")}
    except Exception as e:
        out["s0"] = {"ok": False, "err": "%s: %s" % (type(e).__name__, str(e)[:300])}
        print(json.dumps(out))
        return 2
    s3 = sess.client("s3")
    # read-only ListBuckets
    try:
        lb = s3.list_buckets()
        names = [b["Name"] for b in lb.get("Buckets", [])]
        out["n_buckets"] = len(names)
        out["buckets_head"] = names[:20]
    except Exception as e:
        out["list_err"] = "%s: %s" % (type(e).__name__, str(e)[:300])
        out["result"] = "LIST_FAILED"
        print(json.dumps(out, ensure_ascii=False))
        return 2
    if TARGET not in names:
        out["result"] = "BUCKET_ABSENT"
        print(json.dumps(out, ensure_ascii=False))
        print("ASYNCINV2CLOSE_JSON=" + json.dumps(out, ensure_ascii=False, sort_keys=True))
        return 0
    # enumerate objects cap-aware
    objs = []
    token = None
    try:
        while True:
            kw = {"Bucket": TARGET, "MaxKeys": CAP + 1}
            if token:
                kw["ContinuationToken"] = token
            r = s3.list_objects_v2(**kw)
            for o in r.get("Contents", []):
                objs.append({"Key": o["Key"], "Size": o.get("Size")})
            if not r.get("IsTruncated") or len(objs) >= CAP:
                break
            token = r.get("NextContinuationToken")
    except Exception as e:
        out["list_objects_err"] = "%s: %s" % (type(e).__name__, str(e)[:300])
        out["result"] = "LIST_OBJECTS_FAILED"
        print(json.dumps(out, ensure_ascii=False))
        return 2
    out["n_objects"] = len(objs)
    out["objects"] = objs[:CAP]
    if len(objs) > CAP:
        out["result"] = "OBJECT_CAP_EXCEEDED_STOP"
        out["deviance"] = "objects>%d, nothing deleted" % CAP
        print(json.dumps(out, ensure_ascii=False))
        return 0
    # delete each object (0 expected)
    for o in objs:
        try:
            s3.delete_object(Bucket=TARGET, Key=o["Key"])
            out["actions"].append({"op": "DeleteObject", "key": o["Key"], "ok": True})
        except Exception as e:
            out["actions"].append({"op": "DeleteObject", "key": o["Key"], "ok": False,
                                   "err": "%s: %s" % (type(e).__name__, str(e)[:300])})
    # delete bucket
    try:
        s3.delete_bucket(Bucket=TARGET)
        out["actions"].append({"op": "DeleteBucket", "ok": True})
    except Exception as e:
        out["actions"].append({"op": "DeleteBucket", "ok": False,
                               "err": "%s: %s" % (type(e).__name__, str(e)[:400])})
    # verify
    try:
        s3.head_bucket(Bucket=TARGET)
        out["after"] = "STILL_EXISTS"
    except Exception as e:
        code = ""
        try:
            code = e.response.get("Error", {}).get("Code", "")
        except Exception:
            pass
        out["after"] = "GONE" if str(code) in ("404", "NoSuchBucket", "NotFound") else "ERR:%s" % str(code)
    out["result"] = "DONE"
    print(json.dumps(out, ensure_ascii=False, indent=1))
    print("ASYNCINV2CLOSE_JSON=" + json.dumps(out, ensure_ascii=False, sort_keys=True))
    return 0


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "selftest":
        selftest()
    else:
        sys.exit(main())
