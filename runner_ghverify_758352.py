#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""GHVERIFY-1 runner (intent 758352) — convert fresh population to channels.

S0 STS (1 shot) ->
S1 InvokeModel anthropic.claude-opus-5-5 / anthropic.claude-fable-5-2 (2 shots each,
   region = region_hint or us-east-1) ->
S2 conditional cross-region fanout (only if any S1 http==200):
   4 regions [us-east-1,us-west-2,eu-west-1,eu-central-1] x 2 models x 3 rounds = 24 fires,
   12 threads; measure per-region 429%; acceptance: >=10 concurrent fires without 429 ->
   CROSSREGION_AMP_n.
S3 ABSK mantle face (3 bearers) x bedrock-mantle.us-east-1.api.aws:
   GET /v1/models ; POST /anthropic/v1/messages x {anthropic.claude-opus-5-5,
   anthropic.claude-fable-5} ; POST /openai/v1/chat/completions x same ids.

Modes: preflight | fire | sum | selftest
Secret: env GHVERIFY_KEYS = JSON {"ak","sk","region_hint","absk":[3]}
"""
import json
import os
import sys
import threading
import time
import traceback
import urllib.request
import urllib.error

INTENT = 758352
TAG = "GHVERIFY"
SECRET_ENV = "GHVERIFY_KEYS"
OUT_DIR = os.environ.get("OUT_DIR", "out_ghverify")
PROMPT = "What is 17*23? Reply with just the number."
MAXTOK = 64
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
MANTLE_MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5"]
MANTLE_BASE = "https://bedrock-mantle.us-east-1.api.aws"
S2_REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
S2_THREADS = 12
S2_ROUNDS = 3

_lock = threading.Lock()
FIRES_AWS = []
FIRES_MANTLE = []


def now():
    return time.time()


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts or now()))


def sha12(s):
    import hashlib
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def emit(name, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, name), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def drop_aws(rec):
    with _lock:
        FIRES_AWS.append(rec)
        emit("fires_aws.jsonl", rec)


def drop_mantle(rec):
    with _lock:
        FIRES_MANTLE.append(rec)
        emit("fires_mantle.jsonl", rec)


def load_payload():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise SystemExit("missing %s" % SECRET_ENV)
    p = json.loads(raw)
    if not p.get("ak") or not p.get("sk"):
        raise SystemExit("payload missing ak/sk")
    return p


def _boto():
    import boto3
    from botocore.config import Config
    return boto3, Config


def client(svc, region, ak, sk, read_to=60):
    boto3, Config = _boto()
    return boto3.client(svc, region_name=region, aws_access_key_id=ak, aws_secret_access_key=sk,
                        config=Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=read_to))


def err_code(e):
    try:
        return str(getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__)
    except Exception:
        return type(e).__name__


def err_of(e):
    try:
        msg = str(getattr(e, "response", {}).get("Error", {}).get("Message") or str(e))
        return msg[:300]
    except Exception:
        return str(e)[:200]


def _text_of(js):
    """Extract answer text from anthropic / openai / generic json shapes."""
    if not isinstance(js, dict):
        return ""
    try:
        c = js.get("content")
        if isinstance(c, list):
            out = ""
            for it in c:
                if isinstance(it, dict) and isinstance(it.get("text"), str):
                    out += it["text"]
            if out:
                return out
        if isinstance(c, str) and c:
            return c
        ch = js.get("choices")
        if isinstance(ch, list) and ch:
            m = ch[0].get("message") if isinstance(ch[0], dict) else None
            if isinstance(m, dict) and isinstance(m.get("content"), str):
                return m["content"]
        for k in ("completion", "text", "output_text"):
            if isinstance(js.get(k), str):
                return js[k]
    except Exception:
        pass
    return ""


def _read_stream_body(rb):
    """Read invoke_model response body (may be StreamingBody or bytes)."""
    try:
        return rb.read()
    except Exception:
        return rb if isinstance(rb, bytes) else b""


def invoke_fire(c, region, model, stage, sub):
    t0 = now()
    rec = {"stage": stage, "ts": iso(), "plane": "invoke", "region": region, "model": model, "sub": sub,
           "ak_sha12": c.get("ak_sha12"), "status": None, "chars": 0}
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
            "messages": [{"role": "user", "content": PROMPT}]}
    try:
        rt = client("bedrock-runtime", region, c["ak"], c["sk"], read_to=60)
        resp = rt.invoke_model(modelId=model, body=json.dumps(body).encode())
        raw = _read_stream_body(resp.get("body"))
        js = {}
        try:
            js = json.loads(raw.decode("utf-8", "ignore"))
        except Exception:
            pass
        text = _text_of(js)
        meta = resp.get("ResponseMetadata") or {}
        rec.update({"status": 200, "http": 200, "chars": len(text), "text_head": text[:160],
                    "reqid": meta.get("RequestId"), "lat_s": round(now() - t0, 3)})
        try:
            rec["input_tokens"] = (js.get("usage") or {}).get("input_tokens")
            rec["output_tokens"] = (js.get("usage") or {}).get("output_tokens")
        except Exception:
            pass
    except Exception as e:
        rec.update({"http": None, "status": None, "code": err_code(e), "error": err_of(e),
                    "lat_s": round(now() - t0, 3)})
        # capture http status from botocore if present
        try:
            m = getattr(e, "response", {}).get("ResponseMetadata", {})
            rec["http_status"] = m.get("HTTPStatusCode")
        except Exception:
            pass
    drop_aws(rec)
    print("### %s invoke %s %s http=%s status=%s chars=%s code=%s lat=%s err=%s" % (
        stage, region, model, rec.get("http"), rec.get("http_status"), rec.get("chars"),
        rec.get("code"), rec.get("lat_s"), (rec.get("error") or "")[:90]))
    return rec


def sts_fire(c):
    rec = {"stage": "S0", "ts": iso(), "plane": "sts"}
    t0 = now()
    try:
        sts = client("sts", "us-east-1", c["ak"], c["sk"], read_to=20)
        ident = sts.get_caller_identity() or {}
        acct = str(ident.get("Account") or "")
        rec.update({"http": 200, "ok": True, "account": acct,
                    "acct_sha12": sha12(acct) if acct else None,
                    "arn": str(ident.get("Arn") or "")[:160], "lat_s": round(now() - t0, 3)})
    except Exception as e:
        rec.update({"http": None, "ok": False, "code": err_code(e), "error": err_of(e),
                    "lat_s": round(now() - t0, 3)})
        try:
            rec["http_status"] = getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
        except Exception:
            pass
    drop_aws(rec)
    print("### S0 sts ok=%s acct=%s code=%s err=%s" % (rec.get("ok"), rec.get("account"), rec.get("code"), (rec.get("error") or "")[:90]))
    return rec


# ---------------------------------------------------------------- mantle
def _http(method, url, headers=None, body=None, timeout=60):
    t0 = now()
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(url, data=data, method=method)
    r.add_header("User-Agent", "ghverify-758352/1.0")
    if data is not None:
        r.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        r.add_header(k, v)
    try:
        with urllib.request.urlopen(r, timeout=timeout) as resp:
            b = resp.read()
            return {"http": resp.status, "body": b.decode("utf-8", "ignore"),
                    "reqid": resp.headers.get("x-amzn-RequestId") or resp.headers.get("x-request-id"),
                    "lat_s": round(now() - t0, 3)}
    except urllib.error.HTTPError as e:
        b = e.read().decode("utf-8", "ignore")
        return {"http": e.code, "body": b,
                "reqid": e.headers.get("x-amzn-RequestId") or e.headers.get("x-request-id"),
                "lat_s": round(now() - t0, 3)}
    except Exception as e:
        return {"http": None, "body": "", "error": str(e)[:200], "lat_s": round(now() - t0, 3)}


def mantle_fire(bearer, method, path, stage, sub, model=None, body=None, extra=None):
    url = MANTLE_BASE + path
    h = {"Authorization": "Bearer " + bearer}
    if extra:
        h.update(extra)
    r = _http(method, url, headers=h, body=body, timeout=60)
    js = {}
    try:
        js = json.loads(r.get("body") or "")
    except Exception:
        pass
    text = _text_of(js)
    rec = {"stage": stage, "ts": iso(), "plane": "mantle", "path": path, "sub": sub, "model": model,
           "bearer_sha12": sha12(bearer), "auth": "bearer", "http": r.get("http"),
           "chars": len(text), "text_head": text[:160], "reqid": r.get("reqid"),
           "lat_s": r.get("lat_s"), "body_head": (r.get("body") or "")[:300], "error": r.get("error")}
    if isinstance(js, dict):
        e = js.get("error")
        if isinstance(e, dict):
            rec["code"] = e.get("type") or e.get("code")
            rec["err_msg"] = str(e.get("message") or "")[:300]
        elif isinstance(e, str):
            rec["code"] = e[:80]
        if path == "/v1/models":
            ids = []
            for arrname in ("data", "models"):
                arr = js.get(arrname)
                if isinstance(arr, list):
                    for it in arr:
                        if isinstance(it, dict):
                            v = it.get("id") or it.get("modelId") or it.get("model")
                        elif isinstance(it, str):
                            v = it
                        else:
                            v = None
                        if v:
                            ids.append(v)
            rec["n_models"] = len(ids)
            rec["has_opus"] = any("opus" in x for x in ids)
            rec["has_fable"] = any("fable" in x for x in ids)
            rec["models_head"] = ids[:8]
    drop_mantle(rec)
    print("### %s mantle %s %s http=%s chars=%s code=%s lat=%s err=%s" % (
        stage, path, model or "", rec.get("http"), rec.get("chars"), rec.get("code"),
        rec.get("lat_s"), (rec.get("err_msg") or rec.get("error") or "")[:90]))
    return rec


def s3_absk(p):
    out = []
    for i, bearer in enumerate(p.get("absk") or []):
        sub = "absk%d" % (i + 1)
        out.append(mantle_fire(bearer, "GET", "/v1/models", "S3", sub + ":models"))
        for m in MANTLE_MODELS:
            body = {"model": m, "max_tokens": MAXTOK,
                    "messages": [{"role": "user", "content": PROMPT}]}
            out.append(mantle_fire(bearer, "POST", "/anthropic/v1/messages", "S3a",
                                   sub + ":msg", model=m, body=body,
                                   extra={"anthropic-version": "2023-06-01"}))
            out.append(mantle_fire(bearer, "POST", "/openai/v1/chat/completions", "S3b",
                                   sub + ":oai", model=m, body=body))
    return out


# ---------------------------------------------------------------- modes
def mode_preflight():
    p = load_payload()
    aks = p.get("ak") or ""
    print("PREFLIGHT intent=%d ak_prefix=%s ak_sha12=%s ak_tail=%s sk_len=%d region_hint=%s absk_n=%d" % (
        INTENT, aks[:4], sha12(aks), aks[-3:], len(p.get("sk") or ""),
        p.get("region_hint") or "us-east-1", len(p.get("absk") or [])))
    for i, b in enumerate(p.get("absk") or []):
        print("  absk%d len=%d prefix=%s sha12=%s" % (i + 1, len(b), b[:8], sha12(b)))
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "runenv.json"), "w") as f:
        json.dump({"intent": INTENT, "tag": TAG, "ts": iso(),
                   "ak_sha12": sha12(p.get("ak")), "ak_prefix": (p.get("ak") or "")[:4],
                   "absk_sha12": [sha12(b) for b in (p.get("absk") or [])],
                   "absk_lens": [len(b) for b in (p.get("absk") or [])],
                   "gh_run_id": os.environ.get("GITHUB_RUN_ID"),
                   "gh_sha": os.environ.get("GITHUB_SHA")}, f, indent=1)
    print("PREFLIGHT_OK")


def mode_fire():
    p = load_payload()
    c = {"ak": p["ak"], "sk": p["sk"], "ak_sha12": sha12(p["ak"])}
    region0 = p.get("region_hint") or "us-east-1"
    s0 = sts_fire(c)
    s1 = []
    for m in MODELS:
        for shot in (1, 2):
            s1.append(invoke_fire(c, region0, m, "S1", "shot%d" % shot))
            time.sleep(1)
    s1_200 = [r for r in s1 if r.get("http") == 200 and (r.get("chars") or 0) > 0]
    # S2 conditional
    s2 = []
    if s1_200:
        print("### S2 GATE OPEN s1_200=%d -> cross-region fanout" % len(s1_200))
        cells = [(rg, m) for rg in S2_REGIONS for m in MODELS]
        plan = []
        for rnd in range(S2_ROUNDS):
            for (rg, m) in cells:
                plan.append((rg, m, "rnd%d" % (rnd + 1)))
        work = plan[:]
        wl = threading.Lock()

        def worker():
            while True:
                with wl:
                    if not work:
                        return
                    item = work.pop(0)
                rg, m, sub = item
                invoke_fire(c, rg, m, "S2", sub)

        ths = [threading.Thread(target=worker, daemon=True) for _ in range(S2_THREADS)]
        for t in ths:
            t.start()
        for t in ths:
            t.join(timeout=240)
        s2 = [r for r in FIRES_AWS if r.get("stage") == "S2"]
    else:
        print("### S2 GATE CLOSED (no S1 200) -> skip cross-region fanout")
    # S3 ABSK mantle
    s3 = s3_absk(p)
    final = {
        "intent": INTENT, "tag": TAG, "ts": iso(),
        "s0": s0,
        "s1_n": len(s1), "s1_200": len(s1_200),
        "s1_rows": s1,
        "s2_ran": bool(s1_200), "s2_n": len(s2),
        "s2_429": sum(1 for r in s2 if r.get("http_status") == 429 or r.get("code") == "ThrottlingException"),
        "s2_200": sum(1 for r in s2 if r.get("http") == 200 and (r.get("chars") or 0) > 0),
        "s2_regions": S2_REGIONS,
        "s3_n": len(s3),
        "s3_models_200": sum(1 for r in s3 if r.get("path") == "/v1/models" and r.get("http") == 200),
        "s3_msg_200": sum(1 for r in s3 if r.get("stage") == "S3a" and r.get("http") == 200 and (r.get("chars") or 0) > 0),
        "s3_oai_200": sum(1 for r in s3 if r.get("stage") == "S3b" and r.get("http") == 200 and (r.get("chars") or 0) > 0),
        "absk_sha12": [sha12(b) for b in (p.get("absk") or [])],
        "ak_sha12": sha12(p.get("ak")),
    }
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    print("FINAL " + json.dumps({k: final[k] for k in ("s1_200", "s2_n", "s2_429", "s2_200",
                                                       "s3_n", "s3_models_200", "s3_msg_200", "s3_oai_200")}))


def mode_sum():
    rows_aws = []
    rows_m = []
    for name, sink in (("fires_aws.jsonl", rows_aws), ("fires_mantle.jsonl", rows_m)):
        p = os.path.join(OUT_DIR, name)
        if os.path.exists(p):
            for ln in open(p):
                ln = ln.strip()
                if ln:
                    try:
                        sink.append(json.loads(ln))
                    except Exception:
                        pass
    print("SUM aws_rows=%d mantle_rows=%d" % (len(rows_aws), len(rows_m)))


def mode_selftest():
    # static only — shapes + parser
    assert MAXTOK > 0 and PROMPT
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": MAXTOK,
            "messages": [{"role": "user", "content": PROMPT}]}
    assert json.loads(json.dumps(body))["messages"][0]["content"] == PROMPT
    assert _text_of({"content": [{"type": "text", "text": "391"}]}) == "391"
    assert _text_of({"choices": [{"message": {"content": "391"}}]}) == "391"
    assert _text_of({"completion": "391"}) == "391"
    assert sha12("abc") and len(sha12("abc")) == 12
    print("SELFTEST_OK 7/7")


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    try:
        if mode == "preflight":
            mode_preflight()
        elif mode == "fire":
            mode_fire()
        elif mode == "sum":
            mode_sum()
        elif mode == "selftest":
            mode_selftest()
        else:
            raise SystemExit("unknown mode %s" % mode)
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        sys.exit(1)
