#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-ASYNCLIVE-P00-2 (intent 786627) runner.

StartAsyncInvoke final test on live P00 account 895026715468:
  a) STS exact match
  b) baseline opus + fable (retention write-restore only if fable blocked)
  c) S3 bucket asyncp00-786627-<rand> (us-east-1) + probe object; if CreateBucket
     denied -> ListBuckets + probe PutObject into first owned bucket
  d) StartAsyncInvoke: opus-5-5 / fable-5-2 (plain+global) us-east-1 + us-west-2,
     plus one titan diagnostic control (non-P00, proves model-support gate is
     discriminating rather than an account-wide async disable)
  e) GetAsyncInvoke poll <=12 calls if any jobArn
  f) S3 output harvest if any job completed
  g) on-demand 10-concurrency barrier (same-moment reference; independence test
     when an async job is actually in flight)
  h) cleanup: probe objects / own bucket / retention restore + readback

All AWS calls run ONLY inside the GitHub Actions runner. Modes:
  PREFLIGHT  - validate secret, print sha12 pins (no network)
  FIRE       - full flow, writes out/summary.json + out/fires.jsonl
  SUM        - rebuild summary from fires (local only)
"""
import json
import os
import random
import string
import sys
import threading
import time

TAG = "ASYNCP00"
INTENT = 786627
ROLE = "B"
ACCT = "895026715468"
AK12 = "5b18f2a78ada"
SK12 = "21ba033a0349"
REGION = "us-east-1"
SECRET_NAME = "ASYNCP00_KEYS"
CAP = 100            # total AWS calls hard cap for this arm
WALL_GUARD = 3300    # seconds
MAX_POLL_CALLS = 12
POLL_ROUNDS = 6
POLL_SLEEP = 20
TERMINAL = {"COMPLETED", "FAILED"}

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)

_fires = []
_calls = 0
_t0 = time.time()


class BudgetError(Exception):
    pass


def el():
    return round(time.time() - _t0, 2)


def take():
    global _calls
    if _calls >= CAP:
        raise BudgetError("CAP")
    if time.time() - _t0 > WALL_GUARD:
        raise BudgetError("WALL")
    _calls += 1


def rnd(n):
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(n))


def fire(name, **kw):
    r = {"t": el(), "name": name, "role": ROLE}
    r.update(kw)
    _fires.append(r)
    line = json.dumps(r, ensure_ascii=False)
    if len(line) > 2000:
        line = line[:1997] + "..."
    with open(os.path.join(OUT, "fires.jsonl"), "a") as f:
        f.write(line + "\n")
    print(line)


def err_info(e):
    resp = getattr(e, "response", None) or {}
    code = (resp.get("Error") or {}).get("Code") or type(e).__name__
    msg = (resp.get("Error") or {}).get("Message") or str(e)
    status = (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode")
    return {"code": code, "msg": msg[:900], "http": status}


def classify(e):
    s = json.dumps(err_info(e)).lower()
    if "doesn't support async" in s or "does not support async" in s or "not support async" in s:
        return "MODEL_NOT_SUPPORT"
    if "data retention" in s or "retention mode" in s:
        return "RETENTION_GATE"
    if "operation not allowed" in s:
        return "TIER_A_GATE"
    if "not on allowlist" in s:
        return "ALLOWLIST"
    if "not authorized to perform this action" in s or "support case" in s:
        return "USECASE_GATE"
    if "explicit deny" in s:
        return "EXPLICIT_DENY"
    if "accessdenied" in s or "access denied" in s:
        return "ACCESS_DENIED"
    if "throttl" in s:
        return "THROTTLE_429"
    if "validationexception" in s:
        return "VALIDATION_OTHER"
    return "OTHER"


_cred = None


def cred():
    return _cred


def load_creds():
    global _cred
    raw = os.environ.get(SECRET_NAME, "").strip()
    if not raw:
        raise SystemExit("SECRET_MISSING")
    plan = json.loads(raw)
    c = next(x for x in plan["cands"] if x["role"] == ROLE)
    _cred = c
    return plan, c


def boto_client(svc, region=None):
    import boto3
    from botocore.config import Config
    c = cred()
    return boto3.client(
        svc, region_name=region or REGION,
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        config=Config(retries={"max_attempts": 0},
                      connect_timeout=10, read_timeout=90,
                      s3={"addressing_style": "virtual"}))


# ---------------------------------------------------------------- retention
def retention_raw(method, region=REGION, mode=None):
    """Raw SigV4 data-retention call (same shape as i785801)."""
    import requests
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials
    c = cred()
    url = "https://bedrock.%s.amazonaws.com/data-retention" % region
    data = json.dumps({"mode": mode}).encode() if mode is not None else None
    req = AWSRequest(method=method, url=url, data=data,
                     headers={"Content-Type": "application/json"})
    SigV4Auth(Credentials(c["ak"], c["sk"]), "bedrock", region).add_auth(req)
    take()
    t = time.time()
    r = requests.request(method, url, headers=dict(req.headers.items()),
                         data=data, timeout=30)
    try:
        body = r.json()
    except Exception:
        body = {"text": r.text[:400]}
    fire("retention", method=method, region=region, mode=mode,
         http=r.status_code, body=body, lat=round(time.time() - t, 2))
    return r.status_code, body


# ------------------------------------------------------------------ stages
def s0_sts():
    c = cred()
    sts = boto_client("sts")
    take()
    try:
        r = sts.get_caller_identity()
        ok = r.get("Account") == c["acct"] == ACCT
        fire("s0_sts", http=200, acct=r.get("Account"),
             arn=(r.get("Arn") or "")[:120], match=ok)
        return {"ok": ok, "acct": r.get("Account"), "arn": r.get("Arn")}
    except Exception as e:
        ei = err_info(e)
        fire("s0_sts", http=ei["http"], code=ei["code"], msg=ei["msg"][:300], match=False)
        return {"ok": False, **ei}


def _invoke(model, nonce, max_tokens=16):
    rt = boto_client("bedrock-runtime")
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                       "max_tokens": max_tokens,
                       "messages": [{"role": "user",
                                     "content": "Reply with exactly: %s" % nonce}]}).encode()
    take()
    t = time.time()
    try:
        r = rt.invoke_model(modelId=model, body=body,
                            accept="application/json", contentType="application/json")
        raw = r["body"].read(8192)
        txt = raw.decode("utf-8", "ignore")
        fire("invoke", http=200, modelId=model, chars=len(txt),
             nonce_ok=(nonce in txt), lat=round(time.time() - t, 2))
        return {"ok": True, "model": model, "http": 200, "chars": len(txt),
                "nonce_ok": nonce in txt}
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        fire("invoke", http=ei["http"], code=ei["code"], msg=ei["msg"][:400],
             modelId=model, cls=classify(e), lat=round(time.time() - t, 2))
        return {"ok": False, "model": model, "cls": classify(e), **ei}


def s1_baseline():
    # opus: global first, plain fallback only on profile-shaped error
    op = _invoke("global.anthropic.claude-opus-5-5", "BL-OP-" + rnd(6))
    if not op.get("ok") and op.get("cls") in ("VALIDATION_OTHER", "OTHER"):
        op2 = _invoke("anthropic.claude-opus-5-5", "BL-OP-" + rnd(6))
        op = op2 if op2.get("ok") else op
    # retention baseline (read-only) + fable
    rcode, rbody = retention_raw("GET")
    fb = _invoke("global.anthropic.claude-fable-5-2", "BL-FB-" + rnd(6), max_tokens=64)
    written = []
    if (not fb.get("ok")) and fb.get("cls") == "RETENTION_GATE":
        pcode, pbody = retention_raw("PUT", mode="provider_data_share")
        if pcode == 200:
            written.append(REGION)
            fb = _invoke("global.anthropic.claude-fable-5-2", "BL-FB-" + rnd(6), max_tokens=64)
    elif not fb.get("ok") and fb.get("cls") in ("VALIDATION_OTHER", "OTHER"):
        fb2 = _invoke("anthropic.claude-fable-5-2", "BL-FB-" + rnd(6))
        fb = fb2 if fb2.get("ok") else fb
    return {"opus": op, "fable": fb,
            "retention_baseline": {"http": rcode, "body": rbody},
            "written": written}


def s2_s3():
    c = cred()
    s3 = boto_client("s3", "us-east-1")
    bucket = ("asyncp00-%d-%s-%s" % (INTENT, c["acct"][-6:], rnd(6))).lower()
    rec = {"bucket": bucket, "create": None, "put": None, "listed": None,
           "own_bucket": False, "probe_bucket": None}
    take()
    try:
        s3.create_bucket(Bucket=bucket)
        rec["create"] = {"http": 200}
        rec["own_bucket"] = True
        fire("s2_createbucket", http=200, bucket=bucket)
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        rec["create"] = ei
        fire("s2_createbucket", http=ei["http"], code=ei["code"],
             msg=ei["msg"][:300], bucket=bucket)
    if rec["own_bucket"]:
        take()
        try:
            s3.put_object(Bucket=bucket, Key="probe/hello.txt", Body=b"ASYNCP00-786627 probe")
            rec["put"] = {"http": 200}
            fire("s2_putobject", http=200, bucket=bucket, key="probe/hello.txt")
        except Exception as e:
            ei = err_info(e)
            rec["put"] = ei
            fire("s2_putobject", http=ei["http"], code=ei["code"], msg=ei["msg"][:300])
        return rec
    # CreateBucket denied -> list owned buckets and probe put into the first one
    take()
    try:
        r = s3.list_buckets()
        names = [b["Name"] for b in r.get("Buckets", [])]
        rec["listed"] = names[:10]
        fire("s2_listbuckets", http=200, n=len(names), names=names[:10])
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        rec["listed"] = ei
        fire("s2_listbuckets", http=ei["http"], code=ei["code"], msg=ei["msg"][:300])
        return rec
    if rec["listed"]:
        probe_bucket = rec["listed"][0]
        key = "asyncp00-%d-probe/hello.txt" % INTENT
        take()
        try:
            s3.put_object(Bucket=probe_bucket, Key=key, Body=b"ASYNCP00-786627 probe")
            rec["probe_bucket"] = probe_bucket
            rec["probe_key"] = key
            rec["put"] = {"http": 200, "bucket": probe_bucket}
            fire("s2_putobject_other", http=200, bucket=probe_bucket, key=key)
        except Exception as e:
            if isinstance(e, BudgetError):
                raise
            ei = err_info(e)
            rec["put"] = ei
            fire("s2_putobject_other", http=ei["http"], code=ei["code"],
                 msg=ei["msg"][:300], bucket=probe_bucket, key=key)
    return rec


ASYNC_SHOTS = [
    ("us-east-1", "anthropic.claude-opus-5-5",          "e1_opus_plain"),
    ("us-east-1", "global.anthropic.claude-opus-5-5",   "e1_opus_global"),
    ("us-east-1", "anthropic.claude-fable-5-2",         "e1_fable_plain"),
    ("us-east-1", "global.anthropic.claude-fable-5-2",  "e1_fable_global"),
    ("us-west-2", "global.anthropic.claude-opus-5-5",   "w2_opus_global"),
    ("us-west-2", "anthropic.claude-fable-5-2",         "w2_fable_plain"),
    # diagnostic control (non-P00): proves whether the API itself is usable
    ("us-east-1", "amazon.titan-text-express-v1",       "e1_titan_control"),
]


def s3_async(bucket):
    jobs = []
    for reg, model, mtag in ASYNC_SHOTS:
        rt = boto_client("bedrock-runtime", reg)
        nonce = "ASYNCP00-%s-%s" % (mtag[:6], rnd(8))
        s3uri = "s3://%s/out/%s/" % (bucket, mtag)
        payload = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                   "messages": [{"role": "user",
                                 "content": "Reply with exactly: %s" % nonce}]}
        if mtag.endswith("control"):
            payload = {"inputText": "Reply with exactly: %s" % nonce,
                       "textGenerationConfig": {"maxTokenCount": 16}}
        take()
        t = time.time()
        try:
            r = rt.start_async_invoke(
                modelId=model,
                modelInput=payload,
                outputDataConfig={"s3OutputDataConfig": {"s3Uri": s3uri}},
                clientRequestToken=nonce)
            arn = r.get("invocationArn", "") or ""
            fire("s3_startasync", http=200, modelId=model, mtag=mtag, region=reg,
                 invocationArn=arn[:160], s3uri=s3uri, nonce=nonce,
                 lat=round(time.time() - t, 2))
            jobs.append({"ok": True, "arn": arn, "modelId": model, "nonce": nonce,
                         "s3uri": s3uri, "mtag": mtag, "region": reg})
        except Exception as e:
            if isinstance(e, BudgetError):
                raise
            ei = err_info(e)
            fire("s3_startasync", http=ei["http"], err=ei["code"], msg=ei["msg"][:700],
                 modelId=model, mtag=mtag, region=reg, cls=classify(e),
                 s3uri=s3uri, lat=round(time.time() - t, 2))
            jobs.append({"ok": False, "cls": classify(e), "err": ei,
                         "modelId": model, "mtag": mtag, "region": reg})
    return jobs


def s4_poll(jobs):
    pending = [j for j in jobs if j.get("ok") and j.get("arn")]
    if not pending:
        return []
    rt = boto_client("bedrock-runtime", "us-east-1")
    calls = 0
    for _ in range(POLL_ROUNDS):
        still = []
        for j in pending:
            if calls >= MAX_POLL_CALLS:
                break
            take()
            calls += 1
            try:
                r = rt.get_async_invoke(invocationArn=j["arn"])
                st = r.get("status")
                last = {"status": st, "failure": (r.get("failureMessage") or "")[:400]}
            except Exception as e:
                if isinstance(e, BudgetError):
                    raise
                last = {"status": "ERR", **err_info(e)}
            j["last"] = last
            if last.get("status") not in TERMINAL and not str(last.get("status")).startswith("ERR"):
                still.append(j)
        pending = still
        if not pending:
            break
        time.sleep(POLL_SLEEP)
    res = []
    for j in jobs:
        if not (j.get("ok") and j.get("arn")):
            continue
        last = j.get("last") or {"status": "NOT_POLLED"}
        fire("s4_getasync", arn=j["arn"][:160], mtag=j.get("mtag"),
             status=last.get("status"), failure=(last.get("failure") or "")[:300])
        res.append({"arn": j["arn"], "modelId": j.get("modelId"), "mtag": j.get("mtag"),
                    "status": last.get("status"),
                    "failure": (last.get("failure") or "")[:300]})
    return res


def s5_harvest(bucket, jobs):
    s3 = boto_client("s3", "us-east-1")
    take()
    try:
        r = s3.list_objects_v2(Bucket=bucket)
        keys = [o["Key"] for o in r.get("Contents", [])]
        fire("s5_list", http=200, n_keys=len(keys), keys=keys[:10])
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        fire("s5_list", http=ei["http"], code=ei["code"], msg=ei["msg"][:300])
        return {"n_keys": 0, "n_out": 0, "objs": []}
    nonces = [j["nonce"] for j in jobs if j.get("ok")]
    objs, n_out = [], 0
    cand = [k for k in keys if "probe/" not in k][:4]
    for k in cand:
        take()
        try:
            o = s3.get_object(Bucket=bucket, Key=k)
            raw = o["Body"].read(8192)
            txt = raw.decode("utf-8", "ignore")
            hit = any(n in txt for n in nonces)
            n_out += 1 if hit else 0
            fire("s5_get", http=200, key=k, bytes=len(raw), nonce_hit=hit, head=txt[:180])
            objs.append({"key": k, "bytes": len(raw), "nonce_hit": hit})
        except Exception as e:
            if isinstance(e, BudgetError):
                raise
            ei = err_info(e)
            fire("s5_get", http=ei["http"], code=ei["code"], msg=ei["msg"][:200], key=k)
    return {"n_keys": len(keys), "n_out": n_out, "objs": objs}


def s6_ondemand_barrier():
    """10-concurrency on-demand barrier: liveness reference; independence test
    only when an async job is actually in flight."""
    rt = boto_client("bedrock-runtime", "us-east-1")
    n = 10
    barrier = threading.Barrier(n, timeout=90)
    res = []
    lock = threading.Lock()

    def do(i):
        try:
            barrier.wait()
        except Exception:
            return
        nonce = "OND-%d-%s" % (i, rnd(4))
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                           "max_tokens": 8,
                           "messages": [{"role": "user",
                                         "content": "Reply with exactly: %s" % nonce}]}).encode()
        try:
            take()
        except BudgetError:
            with lock:
                res.append({"i": i, "code": "BUDGET"})
            return
        t = time.time()
        try:
            r = rt.invoke_model(modelId="global.anthropic.claude-opus-5-5", body=body,
                                accept="application/json", contentType="application/json")
            txt = r["body"].read(8192).decode("utf-8", "ignore")
            with lock:
                res.append({"i": i, "http": 200, "chars": len(txt),
                            "lat": round(time.time() - t, 2)})
        except Exception as e:
            ei = err_info(e)
            with lock:
                res.append({"i": i, "http": ei["http"], "code": ei["code"],
                            "lat": round(time.time() - t, 2)})

    ths = [threading.Thread(target=do, args=(i,)) for i in range(n)]
    for th in ths:
        th.start()
    for th in ths:
        th.join(120)
    n200 = sum(1 for r in res if r.get("http") == 200)
    n429 = sum(1 for r in res if r.get("http") == 429 or r.get("code") == "ThrottlingException")
    chars = sum(r.get("chars", 0) for r in res)
    fire("s6_barrier", n=len(res), n200=n200, n429=n429, chars=chars)
    return {"n": len(res), "n200": n200, "n429": n429, "chars": chars,
            "detail": res[:12]}


def s7_restore(written):
    out = {"restore_ok": True, "regions": []}
    for reg in written:
        try:
            rcode, rbody = retention_raw("GET", region=reg)
            out["regions"].append({"region": reg, "before": rbody.get("mode")})
            pcode, pbody = retention_raw("PUT", region=reg, mode="inherit")
            take()
            import requests as _rq
            from botocore.auth import SigV4Auth
            from botocore.awsrequest import AWSRequest
            from botocore.credentials import Credentials
            c = cred()
            url = "https://bedrock.%s.amazonaws.com/data-retention" % reg
            req = AWSRequest(method="GET", url=url)
            SigV4Auth(Credentials(c["ak"], c["sk"]), "bedrock", reg).add_auth(req)
            g = _rq.get(url, headers=dict(req.headers.items()), timeout=30)
            rb = g.json() if g.status_code == 200 else {"http": g.status_code}
            fire("s7_readback", region=reg, http=g.status_code, mode=rb.get("mode"))
            ok = (pcode == 200 and rb.get("mode") == "inherit")
            out["regions"][-1].update({"put": pcode, "readback": rb.get("mode"), "ok": ok})
            out["restore_ok"] = out["restore_ok"] and ok
        except BudgetError:
            raise
        except Exception as e:
            out["restore_ok"] = False
            out["regions"].append({"region": reg, "err": err_info(e)})
    return out


def s8_cleanup(rec):
    s3 = boto_client("s3", "us-east-1")
    rep = {"own_bucket_deleted": None, "probe_deleted": None, "head": None}
    if rec.get("own_bucket"):
        b = rec["bucket"]
        try:
            take()
            r = s3.list_objects_v2(Bucket=b)
            for o in r.get("Contents", []):
                take()
                s3.delete_object(Bucket=b, Key=o["Key"])
        except Exception as e:
            if isinstance(e, BudgetError):
                raise
            fire("s8_clean_obj", http=(err_info(e).get("http")), code=err_info(e)["code"])
        take()
        try:
            s3.delete_bucket(Bucket=b)
            rep["own_bucket_deleted"] = True
            fire("s8_deletebucket", http=200, bucket=b)
        except Exception as e:
            if isinstance(e, BudgetError):
                raise
            ei = err_info(e)
            rep["own_bucket_deleted"] = False
            fire("s8_deletebucket", http=ei["http"], code=ei["code"], msg=ei["msg"][:200])
    if rec.get("probe_bucket") and rec.get("probe_key"):
        take()
        try:
            s3.delete_object(Bucket=rec["probe_bucket"], Key=rec["probe_key"])
            rep["probe_deleted"] = True
            fire("s8_probe_del", http=200, bucket=rec["probe_bucket"], key=rec["probe_key"])
        except Exception as e:
            ei = err_info(e)
            rep["probe_deleted"] = False
            fire("s8_probe_del", http=ei["http"], code=ei["code"], msg=ei["msg"][:200])
    hb = rec.get("bucket")
    if hb:
        try:
            take()
            s3.head_bucket(Bucket=hb)
            rep["head"] = "200_still_there"
        except Exception as e:
            ei = err_info(e)
            rep["head"] = ei.get("http") or ei["code"]
    fire("s8_head", bucket=hb, head=rep["head"])
    return rep


def mode_preflight():
    plan, c = load_creds()
    import hashlib
    ak12 = hashlib.sha256(c["ak"].encode()).hexdigest()[:12]
    sk12 = hashlib.sha256(c["sk"].encode()).hexdigest()[:12]
    print("PREFLIGHT", TAG, INTENT, "cands=%d" % len(plan["cands"]),
          "acct=%s" % c["acct"], "ak12=%s" % ak12, "sk12=%s" % sk12,
          "pin_ok=%s" % (ak12 == AK12 and sk12 == SK12))
    return 0 if (ak12 == AK12 and sk12 == SK12) else 2


def mode_fire():
    load_creds()
    summary = {"tag": TAG, "intent": INTENT, "acct": ACCT,
               "t0_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "stages": {}}
    try:
        summary["stages"]["s0"] = s0_sts()
        summary["stages"]["s1"] = s1_baseline()
        s2rec = s2_s3()
        summary["stages"]["s2"] = s2rec
        bucket = s2rec["bucket"] if s2rec.get("own_bucket") else (
            s2rec.get("probe_bucket") or s2rec["bucket"])
        jobs = s3_async(bucket)
        summary["stages"]["s3"] = jobs
        summary["stages"]["s4"] = s4_poll(jobs)
        if any(j.get("ok") for j in jobs):
            summary["stages"]["s5"] = s5_harvest(bucket, jobs)
        summary["stages"]["s6"] = s6_ondemand_barrier()
        summary["stages"]["s7"] = s7_restore(summary["stages"]["s1"].get("written", []))
        summary["stages"]["s8"] = s8_cleanup(s2rec)
    except BudgetError as be:
        summary["budget_stop"] = str(be)
        fire("budget_stop", reason=str(be), calls=_calls)
    summary["calls"] = _calls
    summary["wall_s"] = round(time.time() - _t0, 1)

    st = summary["stages"]
    op = (st.get("s1") or {}).get("opus") or {}
    fb = (st.get("s1") or {}).get("fable") or {}
    jobs = st.get("s3") or []
    def agg(fam):
        sel = [j for j in jobs if fam in (j.get("mtag") or "")]
        if any(j.get("ok") for j in sel):
            return "JOBARN"
        cs = [j.get("cls") for j in sel if j.get("cls")]
        if cs and all(c == "MODEL_NOT_SUPPORT" for c in cs):
            return "MODEL_NOT_SUPPORT"
        return cs[0] if cs else "NOT_RUN"
    async_opus = agg("opus")
    async_fable = agg("fable")
    poll = st.get("s4") or []
    out_ok = any(x.get("status") == "COMPLETED" for x in poll) or (st.get("s5") or {}).get("n_out", 0) > 0
    inflight = any(str(x.get("status")) not in ("COMPLETED", "FAILED") for x in poll)
    s6 = st.get("s6") or {}
    indep = ("NA" if not poll else ("true" if s6.get("n429", 1) == 0 and s6.get("n200") == 10 else "false"))
    first_err = ""
    for j in jobs:
        if not j.get("ok"):
            first_err = j.get("cls") or (j.get("err") or {}).get("code") or "ERR"
            break
    verdict = "ASYNCP00_%s_%s_%s_%s_%s_%s_%s_%s" % (
        "1" if (st.get("s0") or {}).get("ok") else "0",
        ("200c%d" % op.get("chars")) if op.get("ok") else ("E_" + str(op.get("cls"))),
        ("200c%d" % fb.get("chars")) if fb.get("ok") else ("E_" + str(fb.get("cls"))),
        async_opus, async_fable,
        "1" if out_ok else "0", indep, first_err or "NA")
    summary["verdict"] = verdict
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
    print("VERDICT", verdict)
    print("CALLS", _calls, "WALL", summary["wall_s"])
    return 0


def mode_sum():
    fires = [json.loads(x) for x in open(os.path.join(OUT, "fires.jsonl"))]
    print("n_fires=%d calls~=%d" % (len(fires), len([f for f in fires if f["name"] != "budget_stop"])))
    for f in fires:
        print(json.dumps(f, ensure_ascii=False)[:300])
    return 0


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE"
    if mode == "PREFLIGHT":
        sys.exit(mode_preflight())
    elif mode == "FIRE":
        sys.exit(mode_fire())
    elif mode == "SUM":
        sys.exit(mode_sum())
    else:
        sys.exit("unknown mode " + mode)
