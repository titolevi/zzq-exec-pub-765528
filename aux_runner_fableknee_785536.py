#!/usr/bin/env python3
# FABLEKNEE-1 attempt3 (aux): corrected ladder stop rule (stop only at first 429;
# retention-flap treated as non-capacity) -> measure L200 knee within remaining budget.
# Runs ONLY inside GitHub Actions runner. Retention write in us-east-1 + mandatory restore.
import hashlib
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "FABLEKNEE_AUX"
INTENT = 785536
PIN = {"acct": "912753426912", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
FABLE_G = "global.anthropic.claude-fable-5-2"
CAP = 230
WALL_GUARD = 1800
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
FIRES = os.path.join(OUT, "fires_aux.jsonl")
S = {"tag": TAG, "intent": INTENT, "utc_start": None, "utc_end": None,
     "sts": None, "ret_baseline": None, "write": None, "readback": None,
     "probe": None, "ladder": [], "restore": None, "n_fired": 0, "cap": CAP}
T0 = time.time()
N = {"f": 0}
LOCK = threading.Lock()


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def emit(o):
    print(json.dumps(o, ensure_ascii=False)[:1900], flush=True)


def append_fire(row):
    with LOCK:
        with open(FIRES, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False)[:7900] + "\n")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def err_info(e):
    out = {"code": None, "msg": repr(e)[:500], "http": None}
    if hasattr(e, "response"):
        try:
            out["code"] = e.response["Error"]["Code"]
            out["msg"] = (e.response["Error"].get("Message") or "")[:600]
            out["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        except Exception:
            pass
    if isinstance(e, urllib.error.HTTPError):
        out["http"] = e.code
        out["code"] = "HTTP_%d" % e.code
        try:
            out["msg"] = e.read()[:600].decode("utf-8", "replace")
        except Exception:
            pass
    return out


def classify(ei):
    low = ((ei.get("msg") or "") + " " + (ei.get("code") or "")).lower()
    if "data retention mode" in low:
        return "retention"
    if "operation not allowed" in low:
        return "tier_a"
    if "explicit deny" in low or "organizational" in low:
        return "scp_deny"
    if "throttl" in low or "too many requests" in low or "rate exceeded" in low:
        return "throttle"
    if "security token" in low or "invalidclienttokenid" in low:
        return "auth_dead"
    return "other"


def load_creds():
    sp = os.path.join(HERE, "sealed", "FABLEKNEE_KEYS.json")
    if not os.path.exists(sp):
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        payload = os.environ.get("FABLEKNEE_KEYS")
        if not payload:
            sys.exit("sealed missing")
        open(sp, "w").write(payload)
    sec = json.load(open(sp))
    assert sec["acct"] == PIN["acct"]
    assert sha12(sec["ak"]) == PIN["ak_sha12"] and sha12(sec["sk"]) == PIN["sk_sha12"]
    assert not sec["ak"].endswith(("PN6P", "P9NY", "YUSR"))
    return sec


SEC = None


def reserve():
    with LOCK:
        if N["f"] + 1 > CAP:
            raise RuntimeError("CAP %d" % CAP)
        if time.time() - T0 > WALL_GUARD:
            raise RuntimeError("WALL")
        N["f"] += 1


def boto3_client(service, region, read_timeout=200):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 1, "mode": "standard"},
                 connect_timeout=8, read_timeout=read_timeout)
    return boto3.client(service, region_name=region,
                        aws_access_key_id=SEC["ak"],
                        aws_secret_access_key=SEC["sk"], config=cfg)


def mk_nonce(tag, i):
    return "%s-%s" % (tag, hashlib.sha256(("%s|%s|%d" % (tag, i, int(time.time())))
                                          .encode()).hexdigest()[:8])


def rt_shot(stage, region, model_id, max_tokens, nonce, idx=0):
    try:
        reserve()
    except RuntimeError as e:
        return {"stage": stage, "code": "SKIP", "class": "cap", "chars": 0,
                "err": {"msg": str(e)}, "lat": 0}
    t = time.time()
    try:
        rt = boto3_client("bedrock-runtime", region, read_timeout=200)
        body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                "messages": [{"role": "user", "content": "Reply with exactly: %s" % nonce}]}
        r = rt.invoke_model(modelId=model_id, body=json.dumps(body),
                            accept="application/json", contentType="application/json")
        j = json.loads(r["body"].read(8192))
        txt = "".join(b.get("text", "") for b in (j.get("content") or [])
                      if isinstance(b, dict))
        usage = j.get("usage") or {}
        rec = {"stage": stage, "region": region, "model": model_id, "code": "200",
               "lat": round(time.time() - t, 3), "chars": len(txt), "usage": usage,
               "prefix_ok": bool(nonce in txt), "stop": j.get("stop_reason")}
        append_fire(rec)
        emit({"stage": stage, "region": region, "code": "200", "lat": rec["lat"],
              "chars": rec["chars"], "out": usage.get("output_tokens")})
        return rec
    except Exception as e:
        ei = err_info(e)
        cls = classify(ei)
        code = "429" if (cls == "throttle" or ei.get("http") == 429) else (ei.get("code") or "EXC")
        rec = {"stage": stage, "region": region, "model": model_id, "code": code,
               "class": cls, "http": ei.get("http"), "lat": round(time.time() - t, 3),
               "chars": 0, "err": ei}
        append_fire(rec)
        emit({"stage": stage, "region": region, "code": code, "cls": cls,
              "lat": rec["lat"], "err": (ei.get("msg") or "")[:160]})
        return rec


def sigv4_call(region, method, path, body):
    import botocore.auth
    import botocore.awsrequest
    import botocore.credentials
    url = "https://bedrock.%s.amazonaws.com%s" % (region, path)
    cred = botocore.credentials.Credentials(SEC["ak"], SEC["sk"])
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = botocore.awsrequest.AWSRequest(method=method, url=url, data=body, headers=headers)
    botocore.auth.SigV4Auth(cred, "bedrock", region).add_auth(req)
    p = req.prepare()
    try:
        r = urllib.request.urlopen(
            urllib.request.Request(url, data=p.body, headers=dict(p.headers),
                                   method=method), timeout=40)
        code, txt = r.status, r.read(65536).decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        code, txt = e.code, e.read(65536).decode("utf-8", "replace")
    except Exception as e:
        return {"http": 0, "err": str(e)[:300]}
    j = None
    try:
        j = json.loads(txt)
    except Exception:
        pass
    return {"http": code, "json": j, "text": txt}


def ret_get(region, stage):
    reserve()
    r = sigv4_call(region, "GET", "/data-retention", None)
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "http": r.get("http"),
           "mode": j.get("mode"), "updatedAt": j.get("updatedAt")}
    append_fire({"kind": "retention", "method": "GET", **rec})
    emit(rec)
    return rec


def ret_put(region, mode, stage):
    reserve()
    r = sigv4_call(region, "PUT", "/data-retention", json.dumps({"mode": mode}).encode())
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "http": r.get("http"),
           "mode_written": mode, "resp_mode": j.get("mode"),
           "raw": (r.get("text") or r.get("err") or "")[:300]}
    append_fire({"kind": "retention", "method": "PUT", **rec})
    emit(rec)
    return rec


def run_wave(wave, n, region, max_tokens=8):
    results = [None] * n
    barrier = threading.Barrier(n)

    def w(i):
        try:
            barrier.wait(timeout=60)
        except Exception:
            pass
        results[i] = rt_shot(wave, region, FABLE_G, max_tokens, mk_nonce(wave, i), i)

    ths = [threading.Thread(target=w, args=(i,)) for i in range(n)]
    t = time.time()
    for th in ths:
        th.start()
    for th in ths:
        th.join(600)
    wall = time.time() - t
    done = [r for r in results if r]
    tot = {"n": len(done),
           "n200": sum(1 for r in done if r.get("code") == "200"),
           "n429": sum(1 for r in done if r.get("code") == "429"),
           "n_other": sum(1 for r in done if r.get("code") not in ("200", "429")),
           "n_retention_flap": sum(1 for r in done if r.get("class") == "retention"),
           "chars": sum(int(r.get("chars") or 0) for r in done),
           "out_tok": sum(int(((r.get("usage") or {}).get("output_tokens")) or 0)
                          for r in done),
           "wall": round(wall, 3)}
    rec = {"wave": wave, "total": tot, "utc": now()}
    emit({"wave": wave, **tot})
    S["ladder"].append(rec)
    return rec


def do_restore():
    out = {"utc": now(), "per_region": {}, "restore_ok": True}
    for r in REGIONS:
        cur = ret_get(r, "f_restore_read")
        tries = 0
        while cur.get("http") == 200 and cur.get("mode") != "inherit" and tries < 2:
            ret_put(r, "inherit", "f_restore_put")
            cur = ret_get(r, "f_restore_verify")
            tries += 1
        ok = cur.get("http") == 200 and cur.get("mode") == "inherit"
        out["per_region"][r] = {"final_mode": cur.get("mode"),
                                "final_http": cur.get("http"), "tries": tries, "ok": ok}
        if not ok:
            out["restore_ok"] = False
    S["restore"] = out
    return out


def main():
    global SEC
    S["utc_start"] = now()
    SEC = load_creds()
    try:
        reserve()
        ident = boto3_client("sts", "us-east-1").get_caller_identity()
        S["sts"] = {"acct": ident.get("Account"), "match": ident.get("Account") == PIN["acct"]}
        emit({"sts": S["sts"]})
        if not S["sts"]["match"]:
            return
        # 1) confirm restore from attempt2 is stuck (expect inherit)
        S["ret_baseline"] = ret_get("us-east-1", "a_ret_baseline")
        # 2) unlock us-east-1 (region-level retention) + settle for propagation
        S["write"] = ret_put("us-east-1", "provider_data_share", "a_write")
        S["readback"] = ret_get("us-east-1", "a_readback")
        time.sleep(90)
        # 3) fable probe (expect 200 after settle)
        S["probe"] = rt_shot("a_probe", "us-east-1", FABLE_G, 16, mk_nonce("FKA", 0))
        # 4) L200 ladder wave (stop rule: report 429 if any; retention-flap separate)
        if S["probe"].get("code") == "200":
            run_wave("L200", 200, "us-east-1", max_tokens=8)
        else:
            emit({"skip": "probe not 200", "cls": S["probe"].get("class")})
    finally:
        try:
            do_restore()
        except Exception as e:
            S["restore"] = {"restore_ok": False, "err": err_info(e)}
        S["utc_end"] = now()
        S["n_fired"] = N["f"]
        json.dump(S, open(os.path.join(OUT, "summary3.json"), "w"),
                  ensure_ascii=False, indent=1)
        emit({"done": True, "n_fired": N["f"],
              "restore_ok": (S.get("restore") or {}).get("restore_ok")})


if __name__ == "__main__":
    main()
