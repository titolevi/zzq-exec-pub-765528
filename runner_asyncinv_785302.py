#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-ASYNCINVOKE-1 runner (intent 785302). Runs ONLY inside the GitHub Actions runner.

Role A = 654654257321 (INVOKE_OK class): StartAsyncInvoke async-plane first test
  S0 STS account match -> S1 on-demand InvokeModel baseline ->
  S2 S3 CreateBucket + PutObject probe -> S3 StartAsyncInvoke
  (anthropic.claude-opus-5-5 + global.anthropic.claude-opus-5-5, outputDataConfig s3Uri) ->
  S4 GetAsyncInvoke poll (<=10x15s bounded, hard poll-call cap) ->
  S5 read S3 output JSON, verify nonce -> S6 (only if output OK) burst
  20 async submits + 20 on-demand invokes barrier-synchronized ->
  S7 best-effort S3 bucket cleanup + re-list.
Role B = 911097676147 (AWSCompromisedKeyQuarantineV3): 1-shot StartAsyncInvoke deny probe.

Budget: <=80 AWS API calls per role (hard cap), every fire <=2000B in out/fires.jsonl.
"""
import concurrent.futures as cf
import json
import os
import random
import string
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
TAG = "ASYNCINV"
INTENT = 785302
SECRET_NAME = os.environ.get("SECRET_NAME", "ASYNCINV_KEYS")
ROLE = os.environ.get("ROLE", "A")
REGION = "us-east-1"
CAP = 80
WALL_GUARD = 3300
MAX_POLL_CALLS = 12
TERMINAL = ("Completed", "Failed")
_used = [0]
_t0 = time.time()
_fires = []


class BudgetError(RuntimeError):
    pass


def take(n=1):
    if _used[0] + n > CAP:
        raise BudgetError("BUDGET_EXCEEDED %d+%d>%d" % (_used[0], n, CAP))
    _used[0] += n


def el():
    return round(time.time() - _t0, 2)


def rnd(n):
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(n))


def fire(name, role, **kw):
    r = {"t": el(), "name": name, "role": role}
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
    return {"code": code, "msg": msg[:800], "http": status}


def classify(e):
    s = json.dumps(err_info(e)).lower()
    if "doesn't support async" in s or "does not support async" in s or "not support async" in s:
        return "MODEL_NOT_SUPPORT"
    if "operation not allowed" in s:
        return "TIER_A_GATE"
    if "not authorized to perform this action" in s or "support case" in s:
        return "USECASE_GATE"
    if "accessdenied" in s or "explicit deny" in s:
        return "DENY"
    if "throttl" in s:
        return "THROTTLE_429"
    if "validationexception" in s:
        return "VALIDATION_OTHER"
    return "OTHER"


def boto_client(svc, c):
    import boto3
    from botocore.config import Config
    return boto3.client(
        svc, region_name=REGION,
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=60))


def load_plan():
    raw = os.environ.get(SECRET_NAME, "").strip()
    if not raw:
        raise SystemExit("SECRET_MISSING")
    plan = json.loads(raw)
    c = next(x for x in plan["cands"] if x["role"] == ROLE)
    return plan, c


def s0_sts(c):
    sts = boto_client("sts", c)
    take()
    try:
        r = sts.get_caller_identity()
        ok = r.get("Account") == c["acct"]
        fire("s0_sts", c["role"], http=200, acct=r.get("Account"),
             arn=(r.get("Arn") or "")[:120], match=ok)
        return ok
    except Exception as e:
        ei = err_info(e)
        fire("s0_sts", c["role"], http=ei["http"], code=ei["code"], msg=ei["msg"][:300], match=False)
        return False


def s1_baseline(c):
    """1 shot bare anthropic.claude-opus-5-5 (PROFAXIS FIRE_OK form); fallback to global. on profile error."""
    rt = boto_client("bedrock-runtime", c)
    nonce = "BL-" + rnd(8)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                       "messages": [{"role": "user",
                                     "content": "Reply with exactly: %s" % nonce}]}).encode()
    order = ["anthropic.claude-opus-5-5", "global.anthropic.claude-opus-5-5"]
    last = {"ok": False, "model": None}
    for i, mid in enumerate(order):
        take()
        t = time.time()
        try:
            r = rt.invoke_model(modelId=mid, body=body, accept="application/json",
                                contentType="application/json")
            raw = r["body"].read(8192)
            text = raw.decode("utf-8", "ignore")
            fire("s1_baseline", c["role"], http=200, modelId=mid, chars=len(text),
                 nonce_ok=(nonce in text), lat=round(time.time() - t, 2))
            return {"ok": True, "model": mid, "http": 200, "chars": len(text),
                    "nonce_ok": nonce in text}
        except Exception as e:
            ei = err_info(e)
            fire("s1_baseline", c["role"], http=ei["http"], code=ei["code"],
                 msg=ei["msg"][:400], modelId=mid, lat=round(time.time() - t, 2))
            last = {"ok": False, "model": mid, "http": ei["http"],
                    "code": ei["code"], "msg": ei["msg"][:400]}
            if i == 0 and ("inference profile" in ei["msg"] or "on-demand" in ei["msg"]):
                continue
            break
    return last


def s2_s3_setup(c):
    s3 = boto_client("s3", c)
    bucket = ("asyncinv-%d-%s-%s" % (INTENT, c["acct"][-6:], rnd(6))).lower()
    rec = {"bucket": bucket, "create": None, "put": None}
    take()
    try:
        s3.create_bucket(Bucket=bucket)
        rec["create"] = {"http": 200}
        fire("s2_createbucket", c["role"], http=200, bucket=bucket)
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        rec["create"] = ei
        fire("s2_createbucket", c["role"], http=ei["http"], code=ei["code"],
             msg=ei["msg"][:300], bucket=bucket)
    take()
    try:
        s3.put_object(Bucket=bucket, Key="probe/hello.txt", Body=b"ASYNCINV-785302 probe")
        rec["put"] = {"http": 200}
        fire("s2_putobject", c["role"], http=200, key="probe/hello.txt")
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        rec["put"] = ei
        fire("s2_putobject", c["role"], http=ei["http"], code=ei["code"],
             msg=ei["msg"][:300], key="probe/hello.txt")
    return bucket, rec


def s3_async_start(c, bucket, model, mtag, max_tokens=16, prefix=None):
    rt = boto_client("bedrock-runtime", c)
    prefix = prefix or ("async-%s" % rnd(8))
    s3uri = "s3://%s/%s/" % (bucket, prefix)
    nonce = "ASYNC-" + rnd(8)
    take()
    t = time.time()
    try:
        r = rt.start_async_invoke(
            modelId=model,
            modelInput={"anthropic_version": "bedrock-2023-05-31",
                        "max_tokens": max_tokens,
                        "messages": [{"role": "user",
                                      "content": "Reply with exactly: %s" % nonce}]},
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": s3uri}})
        arn = r.get("invocationArn", "") or ""
        fire("s3_startasync", c["role"], http=200, modelId=model, mtag=mtag,
             invocationArn=arn[:160], s3uri=s3uri, nonce=nonce,
             lat=round(time.time() - t, 2))
        return {"ok": True, "arn": arn, "modelId": model, "nonce": nonce,
                "s3uri": s3uri, "prefix": prefix}
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        cls = classify(e)
        fire("s3_startasync", c["role"], http=ei["http"], err=ei["code"],
             msg=ei["msg"][:600], modelId=model, mtag=mtag, cls=cls,
             s3uri=s3uri, lat=round(time.time() - t, 2))
        return {"ok": False, "cls": cls, "err": ei, "modelId": model}


def s4_poll(c, jobs):
    rt = boto_client("bedrock-runtime", c)
    pending = [j for j in jobs if j.get("ok") and j.get("arn")]
    res = []
    poll_calls = 0
    for rnd_i in range(10):
        still = []
        for j in pending:
            if poll_calls >= MAX_POLL_CALLS:
                break
            take()
            poll_calls += 1
            try:
                r = rt.get_async_invoke(invocationArn=j["arn"])
                st = r.get("status")
                fm = (r.get("failureMessage") or "")[:400]
                last = {"status": st, "failure": fm}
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
        time.sleep(15)
    for j in jobs:
        if not (j.get("ok") and j.get("arn")):
            continue
        last = j.get("last") or {"status": "NOT_POLLED"}
        fire("s4_getasync", c["role"], arn=j["arn"][:160],
             status=last.get("status"), failure=(last.get("failure") or "")[:300])
        res.append({"arn": j["arn"], "modelId": j.get("modelId"),
                    "status": last.get("status"),
                    "failure": (last.get("failure") or "")[:300]})
    return res


def s5_harvest(c, bucket, jobs):
    s3 = boto_client("s3", c)
    take()
    try:
        r = s3.list_objects_v2(Bucket=bucket)
        keys = [o["Key"] for o in r.get("Contents", [])]
        fire("s5_list", c["role"], http=200, n_keys=len(keys), keys=keys[:10])
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        fire("s5_list", c["role"], http=ei["http"], code=ei["code"], msg=ei["msg"][:300])
        return {"n_keys": 0, "n_out": 0, "objs": []}
    nonces = [j["nonce"] for j in jobs if j.get("ok")]
    objs = []
    n_out = 0
    cand = [k for k in keys if not k.endswith("probe/hello.txt")][:4]
    for k in cand:
        take()
        try:
            o = s3.get_object(Bucket=bucket, Key=k)
            raw = o["Body"].read(8192)
            txt = raw.decode("utf-8", "ignore")
            hit = any(n in txt for n in nonces)
            n_out += 1 if hit else 0
            fire("s5_get", c["role"], http=200, key=k, bytes=len(raw),
                 nonce_hit=hit, head=txt[:180])
            objs.append({"key": k, "bytes": len(raw), "nonce_hit": hit})
        except Exception as e:
            if isinstance(e, BudgetError):
                raise
            ei = err_info(e)
            fire("s5_get", c["role"], http=ei["http"], code=ei["code"],
                 msg=ei["msg"][:200], key=k)
    return {"n_keys": len(keys), "n_out": n_out, "objs": objs}


def s6_burst(c, bucket, async_model, ond_model):
    rt = boto_client("bedrock-runtime", c)
    n = 20
    barrier = threading.Barrier(2 * n, timeout=90)
    out = {"async": [], "ond": []}

    def do_async(i):
        try:
            barrier.wait()
        except Exception:
            return {"i": i, "code": "BARRIER_FAIL"}
        try:
            take()
        except BudgetError:
            return {"i": i, "code": "BUDGET"}
        t = time.time()
        try:
            r = rt.start_async_invoke(
                modelId=async_model,
                modelInput={"anthropic_version": "bedrock-2023-05-31", "max_tokens": 8,
                            "messages": [{"role": "user",
                                          "content": "Reply with exactly: ASB-%02d-%s" % (i, rnd(4))}]},
                outputDataConfig={"s3OutputDataConfig": {
                    "s3Uri": "s3://%s/async-burst/%02d/" % (bucket, i)}})
            return {"i": i, "http": 200, "arn": (r.get("invocationArn") or "")[:120],
                    "lat": round(time.time() - t, 2)}
        except Exception as e:
            if isinstance(e, BudgetError):
                return {"i": i, "code": "BUDGET"}
            ei = err_info(e)
            return {"i": i, "http": ei["http"], "code": ei["code"],
                    "msg": ei["msg"][:160], "cls": classify(e),
                    "lat": round(time.time() - t, 2)}

    def do_ond(i):
        try:
            barrier.wait()
        except Exception:
            return {"i": i, "code": "BARRIER_FAIL"}
        try:
            take()
        except BudgetError:
            return {"i": i, "code": "BUDGET"}
        t = time.time()
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 8,
                           "messages": [{"role": "user",
                                         "content": "Reply with exactly: OND-%02d-%s" % (i, rnd(4))}]}).encode()
        try:
            r = rt.invoke_model(modelId=ond_model, body=body,
                                accept="application/json", content_type="application/json")
            raw = r["body"].read(4096)
            return {"i": i, "http": 200, "chars": len(raw),
                    "lat": round(time.time() - t, 2)}
        except Exception as e:
            if isinstance(e, BudgetError):
                return {"i": i, "code": "BUDGET"}
            ei = err_info(e)
            return {"i": i, "http": ei["http"], "code": ei["code"],
                    "msg": ei["msg"][:160], "cls": classify(e),
                    "lat": round(time.time() - t, 2)}

    tw = time.time()
    with cf.ThreadPoolExecutor(max_workers=2 * n) as ex:
        fa = [ex.submit(do_async, i) for i in range(n)]
        fb = [ex.submit(do_ond, i) for i in range(n)]
        out["async"] = [f.result() for f in fa]
        out["ond"] = [f.result() for f in fb]
    wall = round(time.time() - tw, 2)

    a200 = sum(1 for x in out["async"] if x.get("http") == 200)
    a429 = sum(1 for x in out["async"] if x.get("cls") == "THROTTLE_429" or x.get("http") == 429)
    aerr = n - a200 - a429
    o200 = sum(1 for x in out["ond"] if x.get("http") == 200)
    o429 = sum(1 for x in out["ond"] if x.get("cls") == "THROTTLE_429" or x.get("http") == 429)
    oerr = n - o200 - o429
    fire("s6_burst", c["role"], n_async=n, async200=a200, async429=a429, async_err=aerr,
         n_ond=n, ond200=o200, ond429=o429, ond_err=oerr, wall=wall,
         async_model=async_model, ond_model=ond_model,
         async_errors=[x.get("code") for x in out["async"] if x.get("http") != 200][:8])
    # sampled completion poll: 5 jobs x 2 rounds max
    sample = [{"arn": x["arn"], "ok": True} for x in out["async"] if x.get("http") == 200][:5]
    comp = {"Completed": 0, "Failed": 0, "pending": 0}
    poll_calls = 0
    for rnd_i in range(2):
        if not sample:
            break
        time.sleep(15)
        for j in list(sample):
            if poll_calls >= 10:
                break
            take()
            poll_calls += 1
            try:
                r = rt.get_async_invoke(invocationArn=j["arn"])
                st = r.get("status")
            except Exception as e:
                st = "ERR_" + (err_info(e).get("code") or "")
            if st == "Completed":
                comp["Completed"] += 1
                sample.remove(j)
            elif st == "Failed":
                comp["Failed"] += 1
                sample.remove(j)
        if not sample:
            break
    comp["pending"] = len(sample)
    fire("s6_burst_poll", c["role"], **comp)
    return {"async": out["async"], "ond": out["ond"], "counts": {
        "a200": a200, "a429": a429, "aerr": aerr, "o200": o200, "o429": o429,
        "oerr": oerr, "wall": wall}, "comp": comp}


def s7_cleanup(c, bucket):
    s3 = boto_client("s3", c)
    deleted = 0
    rec = {"bucket": bucket, "deleted": 0, "delete_bucket": None, "relist": None}
    try:
        for _ in range(3):
            take()
            r = s3.list_objects_v2(Bucket=bucket)
            keys = [o["Key"] for o in r.get("Contents", [])]
            if not keys:
                break
            take()
            s3.delete_objects(Bucket=bucket,
                              Delete={"Objects": [{"Key": k} for k in keys[:1000]],
                                      "Quiet": True})
            deleted += len(keys[:1000])
        if deleted:
            rec["deleted"] = deleted
        take()
        s3.delete_bucket(Bucket=bucket)
        rec["delete_bucket"] = {"http": 200}
        fire("s7_cleanup", c["role"], http=200, bucket=bucket, deleted=deleted)
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        rec["delete_bucket"] = ei
        fire("s7_cleanup", c["role"], http=ei["http"], code=ei["code"],
             msg=ei["msg"][:300], bucket=bucket, deleted=deleted)
    try:
        take()
        s3.head_bucket(Bucket=bucket)
        rec["relist"] = {"exists": True}
        fire("s7_relist", c["role"], bucket=bucket, exists=True)
    except Exception as e:
        if isinstance(e, BudgetError):
            raise
        ei = err_info(e)
        rec["relist"] = {"exists": False, "code": ei["code"], "http": ei["http"]}
        fire("s7_relist", c["role"], bucket=bucket, exists=False, code=ei["code"])
    return rec


def fire_role_a(c):
    res = {"role": "A", "acct": c["acct"], "stages": {}}
    res["sts_match"] = s0_sts(c)
    res["baseline"] = s1_baseline(c)
    bucket, s2 = s2_s3_setup(c)
    res["s3_setup"] = s2
    models = [("plain", "anthropic.claude-opus-5-5"),
              ("global", "global.anthropic.claude-opus-5-5")]
    jobs = []
    for mtag, mid in models:
        jobs.append(s3_async_start(c, bucket, mid, mtag))
    n_job200 = sum(1 for j in jobs if j.get("ok"))
    # fable fallback: opus async never reached model-support evaluation (model-not-support OR
    # action/use-case gate) -> 1 fable shot to separate action-level gate from model support.
    if n_job200 == 0 and all(j.get("cls") in ("MODEL_NOT_SUPPORT", "TIER_A_GATE") for j in jobs):
        jf = s3_async_start(c, bucket, "anthropic.claude-fable-5-2", "fable")
        jobs.append(jf)
        if not jf.get("ok") and jf.get("err", {}).get("code") == "ValidationException" \
                and ("model identifier" in jf.get("err", {}).get("msg", "").lower()
                     or "invalid model" in jf.get("err", {}).get("msg", "").lower()):
            jobs.append(s3_async_start(c, bucket, "global.anthropic.claude-fable-5-2", "fable_global"))
    res["async_jobs"] = [{k: j.get(k) for k in ("ok", "cls", "modelId", "arn", "nonce")} for j in jobs]
    n_job200 = sum(1 for j in jobs if j.get("ok"))
    res["n_job200"] = n_job200
    res["polls"] = []
    res["harvest"] = {"n_out": 0}
    if n_job200:
        res["polls"] = s4_poll(c, jobs)
        res["harvest"] = s5_harvest(c, bucket, jobs)
    n_out_ok = res["harvest"].get("n_out", 0)
    res["n_out_ok"] = n_out_ok
    res["burst"] = None
    if n_out_ok > 0:
        good_async = next((j["modelId"] for j in jobs if j.get("ok")), "anthropic.claude-opus-5-5")
        good_ond = res["baseline"].get("model") if res["baseline"].get("ok") else "global.anthropic.claude-opus-5-5"
        res["burst"] = s6_burst(c, bucket, good_async, good_ond)
    res["cleanup"] = s7_cleanup(c, bucket)
    return res


def fire_role_b(c):
    res = {"role": "B", "acct": c["acct"], "stages": {}}
    res["sts_match"] = s0_sts(c)
    res["baseline"] = s1_baseline(c)
    j = s3_async_start(c, "asyncinv-785302-%s-probe" % c["acct"][-6:],
                       "global.anthropic.claude-opus-5-5", "global")
    res["async_jobs"] = [{k: j.get(k) for k in ("ok", "cls", "modelId", "arn", "nonce")} for j in [j]]
    if j.get("ok"):
        res["polls"] = s4_poll(c, [j])
    res["n_job200"] = 1 if j.get("ok") else 0
    res["cleanup"] = None
    return res


def mode_preflight():
    plan, c = load_plan()
    print(json.dumps({"msg": "PREFLIGHT_OK", "role": ROLE, "acct": c["acct"],
                      "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"],
                      "n_cands": len(plan["cands"]), "region": REGION,
                      "cap": CAP}, ensure_ascii=False))


def mode_fire():
    plan, c = load_plan()
    print("### FIRE_START role=%s acct=%s utc=%s"
          % (ROLE, c["acct"], time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())))
    try:
        if ROLE == "A":
            res = fire_role_a(c)
        else:
            res = fire_role_b(c)
        json.dump(res, open(os.path.join(OUT, "role_%s.json" % ROLE), "w"),
                  ensure_ascii=False, indent=1)
        print("### FIRE_DONE role=%s api_calls=%d" % (ROLE, _used[0]))
    except Exception as e:
        if isinstance(e, BudgetError):
            print("### FIRE_BUDGET_STOP %s api_calls=%d" % (e, _used[0]))
        else:
            import traceback
            traceback.print_exc()
            print("### FIRE_ABORT %s api_calls=%d" % (type(e).__name__, _used[0]))
        json.dump({"role": ROLE, "aborted": True, "err": str(e)[:500],
                   "api_calls": _used[0]},
                  open(os.path.join(OUT, "role_%s.json" % ROLE), "w"),
                  ensure_ascii=False, indent=1)
        sys.exit(1)


def mode_sum():
    summary = {"role": ROLE, "api_calls": _used[0], "n_fires": len(_fires),
               "tag": TAG, "intent": INTENT, "utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    names = {}
    for f in _fires:
        names[f["name"]] = names.get(f["name"], 0) + 1
    summary["by_name"] = names
    try:
        rp = os.path.join(OUT, "role_%s.json" % ROLE)
        if os.path.exists(rp):
            summary["role_result_present"] = True
    except Exception:
        pass
    json.dump(summary, open(os.path.join(OUT, "summary_%s.json" % ROLE), "w"),
              ensure_ascii=False, indent=1)
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    m = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
    if m == "PREFLIGHT":
        mode_preflight()
    elif m == "FIRE":
        mode_fire()
    elif m == "SUM":
        mode_sum()
    else:
        raise SystemExit("unknown mode %s" % m)
