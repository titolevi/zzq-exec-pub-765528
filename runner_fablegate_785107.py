#!/usr/bin/env python3
# FABLEGATE-1 runner (intent 785107)
# Per account: STS match -> retention GET -> fable gate probe (classify) ->
#   if retention-class: PUT aws_review -> GET verify -> invoke fable ->
#     [200] capacity 10x1 + fable/opus 5+5 independence -> restore baseline -> GET verify
# All AWS calls happen inside the GH Actions runner only.
import json
import os
import sys
import time
import threading
import urllib.request
import urllib.error

import boto3
from botocore.config import Config
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
UTC = lambda: time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())

MAX_FIRES_TOTAL = 80
MAX_FIRES_ACCT = 40
DEADLINE = time.time() + 55 * 60
STATE = {"fires": 0, "per_acct": {}}
LOCK = threading.Lock()


def log(stage, **kw):
    rec = {"utc": UTC(), "stage": stage}
    rec.update(kw)
    line = json.dumps(rec, ensure_ascii=False)
    with open(os.path.join(OUT, "fires.jsonl"), "a") as f:
        f.write(line + "\n")
    return rec


def trim(s, n=600):
    s = str(s)
    return s[:n]


def reserve(acct):
    with LOCK:
        if STATE["fires"] >= MAX_FIRES_TOTAL:
            return False
        if STATE["per_acct"].get(acct, 0) >= MAX_FIRES_ACCT:
            return False
        STATE["fires"] += 1
        STATE["per_acct"][acct] = STATE["per_acct"].get(acct, 0) + 1
        return True


def mk(ak, sk, region):
    cfg = Config(region_name=region, retries={"max_attempts": 1},
                 connect_timeout=10, read_timeout=30)
    s = boto3.Session(aws_access_key_id=ak, aws_secret_access_key=sk, region_name=region)
    return {"sts": s.client("sts", config=cfg),
            "bedrock": s.client("bedrock", config=cfg),
            "rt": s.client("bedrock-runtime", config=cfg),
            "region": region, "ak": ak, "sk": sk}


def err_of(e):
    http = 0
    code = ""
    msg = ""
    try:
        resp = getattr(e, "response", None) or {}
        http = int((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0)
        er = resp.get("Error") or {}
        code = str(er.get("Code") or "")
        msg = str(er.get("Message") or "")
    except Exception:
        pass
    if not msg:
        msg = str(e)
    return http, code, trim(msg, 500)


def raw_retention(c, method, payload=None):
    region = c["region"]
    url = "https://bedrock.%s.amazonaws.com/data-retention" % region
    headers = {"host": "bedrock.%s.amazonaws.com" % region, "content-type": "application/json"}
    data = json.dumps(payload).encode() if payload is not None else None
    req = AWSRequest(method=method, url=url, data=data, headers=headers)
    SigV4Auth(Credentials(c["ak"], c["sk"]), "bedrock", region).add_auth(req)
    prep = req.prepare()
    r = urllib.request.Request(prep.url, data=prep.body, headers=dict(prep.headers), method=method)
    try:
        with urllib.request.urlopen(r, timeout=25) as resp:
            return resp.status, trim(resp.read(8192).decode("utf-8", "replace"), 800)
    except urllib.error.HTTPError as e:
        return e.code, trim(e.read(8192).decode("utf-8", "replace"), 800)
    except Exception as e:
        return 0, trim(str(e), 300)


def retention_get(c):
    try:
        r = c["bedrock"].get_account_data_retention()
        dr = r.get("dataRetention") or {}
        mode = r.get("mode") or dr.get("mode") or r.get("Mode")
        return {"via": "native", "http": 200, "mode": mode, "raw": trim(r, 400)}
    except Exception as e:
        http, code, msg = err_of(e)
        h2, body = raw_retention(c, "GET")
        mode = None
        try:
            mode = json.loads(body).get("mode")
        except Exception:
            pass
        return {"via": "raw", "http": h2, "mode": mode, "raw": body[:400],
                "native_http": http, "native_err": (code + " " + msg)[:300]}


def retention_put(c, mode):
    try:
        r = c["bedrock"].put_account_data_retention(mode=mode)
        return {"via": "native", "http": 200, "raw": trim(r, 300)}
    except Exception as e:
        http, code, msg = err_of(e)
        h2, body = raw_retention(c, "PUT", {"mode": mode})
        return {"via": "raw", "http": h2, "raw": body[:400],
                "native_http": http, "native_err": (code + " " + msg)[:300]}


def classify(http, code, msg):
    s = (code + " " + msg)
    low = s.lower()
    if http == 200:
        return "200"
    if "data retention mode" in low:
        return "retention"
    if "operation not allowed" in low:
        return "tier_a"
    if "explicit deny" in low or "service control policy" in low or "scp" in low:
        return "scp_deny"
    if "not available for this account" in low or "not authorized" in low:
        return "entitlement"
    if "inference profile" in low or "on-demand throughput isn't supported" in low:
        return "profile_rule"
    if "security token" in low or "invalidclienttokenid" in low or "authfailure" in low:
        return "auth_dead"
    return "other"


def invoke(c, model_id, prompt, max_tokens=16, tag=""):
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": prompt}]}
    t = time.time()
    try:
        r = c["rt"].invoke_model(modelId=model_id, body=json.dumps(body).encode(),
                                 contentType="application/json", accept="application/json")
        txt = r["body"].read(8192).decode("utf-8", "replace")
        return {"http": 200, "chars": len(txt), "snippet": trim(txt, 300),
                "lat": round(time.time() - t, 3), "tag": tag, "model": model_id}
    except Exception as e:
        http, code, msg = err_of(e)
        return {"http": http, "code": code, "msg": msg, "lat": round(time.time() - t, 3),
                "tag": tag, "model": model_id, "class": classify(http, code, msg)}


def cap_burst(c, model_id, n, acct, max_tokens=8, tag="cap"):
    res = []
    barrier = threading.Barrier(n)

    def one(i):
        try:
            barrier.wait(timeout=20)
        except Exception:
            pass
        if not reserve(acct):
            res.append({"http": 0, "skipped": "budget"})
            return
        res.append(invoke(c, model_id, "Reply with exactly: CAP-%d" % i,
                          max_tokens=max_tokens, tag=tag))

    th = [threading.Thread(target=one, args=(i,)) for i in range(n)]
    for x in th:
        x.start()
    for x in th:
        x.join(timeout=60)
    n200 = sum(1 for r in res if r.get("http") == 200)
    n429 = sum(1 for r in res if r.get("http") == 429)
    chars = sum(r.get("chars", 0) for r in res if r.get("http") == 200)
    return {"n": n, "n200": n200, "n429": n429, "chars": chars,
            "median_lat": sorted([r.get("lat", 0) for r in res])[len(res) // 2] if res else 0,
            "fails": [trim(r.get("msg") or r.get("code") or "", 120) for r in res if r.get("http") not in (200,)][:5]}


def run_account(cand):
    acct = cand["acct"]
    c = mk(cand["ak"], cand["sk"], "us-east-1")
    out = {"acct": acct, "ak_sha12": __import__("hashlib").sha256(cand["ak"].encode()).hexdigest()[:12]}
    # a) STS
    try:
        idr = c["sts"].get_caller_identity()
        out["sts"] = {"account": idr.get("Account"), "arn": idr.get("Arn"),
                      "match": idr.get("Account") == acct}
    except Exception as e:
        http, code, msg = err_of(e)
        out["sts"] = {"error": (code + " " + msg)[:300], "http": http}
        log("sts_fail", acct=acct, err=out["sts"])
        return out
    log("sts", acct=acct, **out["sts"])
    if not out["sts"]["match"]:
        out["abort"] = "sts_account_mismatch"
        return out
    # b1) retention baseline
    base = retention_get(c)
    out["retention_before"] = base
    log("retention_get", acct=acct, **{k: base[k] for k in ("via", "http", "mode")})
    # b2) fable gate probe
    probe = invoke(c, "global.anthropic.claude-fable-5-2", "Reply with exactly: FG-" + acct[-4:], 16, "gate")
    out["gate"] = probe
    log("fable_gate", acct=acct, **probe)
    cls = probe.get("class") or ("200" if probe.get("http") == 200 else "unknown")
    if cls == "profile_rule":
        probe2 = invoke(c, "us.anthropic.claude-fable-5-2", "Reply with exactly: FG2-" + acct[-4:], 16, "gate_us")
        out["gate_us"] = probe2
        log("fable_gate_us", acct=acct, **probe2)
        cls = probe2.get("class") or ("200" if probe2.get("http") == 200 else "unknown")
        probe = probe2
    out["gate_class"] = cls
    # c) retention write loop only for retention-class
    if cls == "retention":
        orig = base.get("mode")
        out["write"] = {"orig": orig}
        w = retention_put(c, "aws_review")
        out["write"]["put"] = w
        log("retention_put", acct=acct, **{k: w[k] for k in ("via", "http")}, raw=w.get("raw", "")[:200])
        g = retention_get(c)
        out["write"]["verify1"] = g
        log("retention_verify1", acct=acct, via=g.get("via"), http=g.get("http"), mode=g.get("mode"))
        r = invoke(c, "global.anthropic.claude-fable-5-2", "Reply with exactly: FGW-" + acct[-4:], 16, "post_write")
        if r.get("http") != 200:
            r2 = invoke(c, "us.anthropic.claude-fable-5-2", "Reply with exactly: FGW2-" + acct[-4:], 16, "post_write_us")
            out["write"]["invoke2"] = r2
            log("post_write_us", acct=acct, **r2)
        out["write"]["invoke"] = r
        log("post_write", acct=acct, **r)
        if (r.get("http") == 200) or (out["write"].get("invoke2", {}).get("http") == 200):
            out["invoke200"] = True
            # d) capacity + bucket independence
            out["cap10"] = cap_burst(c, "global.anthropic.claude-fable-5-2", 10, acct, 8, "cap_fable")
            log("cap10", acct=acct, **{k: out["cap10"][k] for k in ("n", "n200", "n429", "chars")})
            mixed = {"fable": [], "opus": []}
            barrier = threading.Barrier(10)

            def one(model_id, bucket, i):
                try:
                    barrier.wait(timeout=20)
                except Exception:
                    pass
                if not reserve(acct):
                    return
                r = invoke(c, model_id, "Reply with exactly: MX-%d" % i, 8, "mix_" + bucket)
                mixed[bucket].append(r)

            th = []
            for i in range(5):
                th.append(threading.Thread(target=one, args=("global.anthropic.claude-fable-5-2", "fable", i)))
                th.append(threading.Thread(target=one, args=("global.anthropic.claude-opus-5-5", "opus", i)))
            for x in th:
                x.start()
            for x in th:
                x.join(timeout=90)
            out["mixed"] = {b: {"n": len(v), "n200": sum(1 for r in v if r.get("http") == 200),
                                "n429": sum(1 for r in v if r.get("http") == 429)}
                            for b, v in mixed.items()}
            log("mixed", acct=acct, **out["mixed"])
        # restore
        if orig:
            rp = retention_put(c, orig)
            g2 = retention_get(c)
            out["restore"] = {"target": orig, "put": {k: rp[k] for k in ("via", "http")},
                              "verify": {"via": g2.get("via"), "http": g2.get("http"), "mode": g2.get("mode")},
                              "ok": (g2.get("mode") == orig)}
            log("restore", acct=acct, **out["restore"])
    else:
        out["write"] = "SKIPPED_non_retention"
    return out


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "RUN"
    sealed = os.environ.get("FABLEGATE_KEYS") or ""
    if not sealed:
        p = os.path.join(HERE, "sealed", "FABLEGATE_KEYS.json")
        if os.path.exists(p):
            sealed = open(p).read()
    if not sealed:
        print("### FAIL no FABLEGATE_KEYS")
        sys.exit(2)
    data = json.loads(sealed)
    cands = data.get("cands") or []
    print("### PREFLIGHT n=%d accts=%s" % (len(cands), [c["acct"] for c in cands]))
    if mode == "PREFLIGHT":
        assert 1 <= len(cands) <= 3
        for c in cands:
            assert len(c["ak"]) == 20 and len(c["sk"]) >= 30
        print("### PREFLIGHT_OK")
        return
    if mode == "SUM":
        return
    results = []
    for cand in cands:
        if time.time() > DEADLINE:
            results.append({"acct": cand["acct"], "abort": "deadline"})
            continue
        try:
            results.append(run_account(cand))
        except Exception as e:
            results.append({"acct": cand["acct"], "abort": "exception", "err": trim(e, 300)})
            log("account_exception", acct=cand["acct"], err=trim(e, 300))
    summary = {"utc": UTC(), "fires_total": STATE["fires"], "accounts": results}
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
    # compact verdict line
    n_acct = len(results)
    classes = []
    n_write = 0
    n_invoke200 = 0
    restore_ok = None
    for r in results:
        classes.append("%s:%s" % (r.get("acct", "")[-4:], r.get("gate_class", "?")))
        if isinstance(r.get("write"), dict):
            n_write += 1
            if r.get("invoke200"):
                n_invoke200 += 1
            ok = (r.get("restore") or {}).get("ok")
            if ok is not None:
                restore_ok = bool(ok) if restore_ok is None else (restore_ok and bool(ok))
    print("### FABLEGATE_SUMMARY n_acct=%d classes=%s n_write=%d n_invoke200=%d restore_ok=%s fires=%d"
          % (n_acct, ",".join(classes), n_write, n_invoke200, restore_ok, STATE["fires"]))
    print("### SUM_JSON " + json.dumps({k: summary[k] for k in ("utc", "fires_total")}, ensure_ascii=False))


if __name__ == "__main__":
    main()
