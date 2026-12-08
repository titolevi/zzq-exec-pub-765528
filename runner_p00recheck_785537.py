#!/usr/bin/env python3
# B2-P00-RECHECK-2 runner: single-account 654654257321 current-state recheck.
# ALL AWS calls happen here (GH Actions runner) only. No CreateAccessKey, no ABSK mint.
# Budget: <=60 aws shots. Zero config writes except fable-retention write-restore (only if class==retention).
import os, sys, json, time, base64, hashlib, threading, traceback, re
from datetime import datetime, timezone

import boto3
import botocore
from botocore.config import Config

TAG = "P00RECHECK2"
INTENT = 785537
ACCT_EXPECT = "654654257321"
REGION = "us-east-1"
OPUS_G = "global.anthropic.claude-opus-5-5"
OPUS_BARE = "anthropic.claude-opus-5-5"
FABLE_G = "global.anthropic.claude-fable-5-2"
FABLE_U = "us.anthropic.claude-fable-5-2"
MANTLE_URL = "https://bedrock-mantle.us-east-1.api.aws"
RET_URL = "https://bedrock.us-east-1.amazonaws.com/data-retention"
SHOT_BUDGET = 60
NONCE = "P2R-" + hashlib.sha256(("%s-%d" % (TAG, INTENT)).encode()).hexdigest()[:8]

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("OUT_DIR") or os.path.join(HERE, "out_p00recheck_785537")
os.makedirs(OUT, exist_ok=True)

STATE = {"shots": 0, "lock": threading.Lock()}
FIRES = []
ACCOUNTS = []


def utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def clip(v, lim=1200):
    s = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, default=str)
    return s[:lim]


def reserve(n=1):
    with STATE["lock"]:
        if STATE["shots"] + n > SHOT_BUDGET:
            raise RuntimeError("SHOT_BUDGET_EXCEEDED at %d" % STATE["shots"])
        STATE["shots"] += n
        return STATE["shots"]


def emit(rec):
    rec = dict(rec)
    rec.setdefault("ts", utc())
    FIRES.append(rec)
    with open(os.path.join(OUT, "fires.jsonl"), "a") as f:
        f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")
    print(json.dumps(rec, ensure_ascii=False, default=str)[:1800], flush=True)


def err_info(e):
    if isinstance(e, botocore.exceptions.ClientError):
        er = e.response.get("Error", {})
        return {"code": er.get("Code", ""), "msg": str(er.get("Message", ""))[:400],
                "http": e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0}
    if isinstance(e, botocore.exceptions.EndpointConnectionError):
        return {"code": "ENDPOINT", "msg": str(e)[:300], "http": 0}
    return {"code": type(e).__name__, "msg": str(e)[:300], "http": 0}


def classify(ei):
    low = ((ei.get("msg") or "") + " " + (ei.get("code") or "")).lower()
    if "data retention mode" in low:
        return "retention"
    if "operation not allowed" in low:
        return "tier_a"
    if "explicit deny" in low or "organizational" in low or "scp" in low:
        return "scp_deny"
    if "not available for this model" in low or "entitlement" in low or "not authorized" in low:
        return "entitlement"
    if "inference profile" in low or "on-demand" in low:
        return "profile_rule"
    if "security token" in low or "invalidclienttokenid" in low:
        return "auth_dead"
    if "throttl" in low or "too many" in low:
        return "throttled"
    return "other"


def cfg(read_timeout=60):
    return Config(retries={"max_attempts": 1}, connect_timeout=10, read_timeout=read_timeout)


def load_plan():
    raw = os.environ.get("P00RECHECK_KEYS")
    if raw:
        doc = json.loads(raw)
    else:
        doc = json.load(open(os.path.join(HERE, "sealed", "P00RECHECK_KEYS.json")))
    keys = doc.get("keys") or []
    if not keys:
        raise RuntimeError("PLAN_EMPTY")
    k = keys[0]
    return {"acct": str(k.get("acct") or ACCT_EXPECT), "ak": k["ak"], "sk": k["sk"],
            "key_pool_id": k.get("key_pool_id"), "ak_sha12": k.get("ak_sha12"),
            "sk_sha12": k.get("sk_sha12")}


def preflight(plan):
    rec = {"stage": "preflight", "acct": plan["acct"], "key_pool_id": plan["key_pool_id"]}
    checks = {}
    checks["ak_prefix_akia"] = plan["ak"].startswith("AKIA")
    checks["ak_len"] = len(plan["ak"]) == 20
    checks["sk_len"] = len(plan["sk"]) == 40
    checks["ak_sha12_match"] = sha12(plan["ak"]) == "0a012a6a2e58"
    checks["sk_sha12_match"] = sha12(plan["sk"]) == "08db72313670"
    checks["no_fake"] = "EXAMPLE" not in plan["ak"] and plan["sk"].upper() != "FAKE"
    rec["checks"] = checks
    rec["ok"] = all(checks.values())
    emit(rec)
    return rec


def sts_check(plan):
    reserve()
    try:
        st = boto3.client("sts", region_name=REGION, aws_access_key_id=plan["ak"],
                          aws_secret_access_key=plan["sk"], config=cfg(30))
        r = st.get_caller_identity()
        rec = {"stage": "sts", "http": 200, "account": r.get("Account"),
               "arn": r.get("Arn"), "acct_match": r.get("Account") == plan["acct"]}
        emit(rec)
        return rec
    except Exception as e:
        ei = err_info(e)
        rec = {"stage": "sts", "err": ei, "class": classify(ei)}
        emit(rec)
        return rec


def rt_invoke(plan, model_id, prompt, max_tokens, stage, region=REGION):
    reserve()
    t = time.time()
    try:
        rt = boto3.client("bedrock-runtime", region_name=region,
                          aws_access_key_id=plan["ak"], aws_secret_access_key=plan["sk"],
                          config=cfg(120))
        body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                "messages": [{"role": "user", "content": prompt}]}
        r = rt.invoke_model(modelId=model_id, body=json.dumps(body))
        txt = r["body"].read().decode("utf-8", "replace")
        j = json.loads(txt)
        content = "".join(c.get("text", "") for c in (j.get("content") or [])
                          if isinstance(c, dict))
        rec = {"stage": stage, "model": model_id, "http": 200, "lat_ms": int((time.time() - t) * 1000),
               "chars": len(content), "nonce_ok": NONCE in content, "stop": j.get("stop_reason"),
               "usage": j.get("usage"), "thinking": (j.get("usage") or {}).get("output_tokens_details", {}),
               "service_tier": j.get("service_tier"), "head": content[:160]}
        emit(rec)
        return rec
    except Exception as e:
        ei = err_info(e)
        rec = {"stage": stage, "model": model_id, "lat_ms": int((time.time() - t) * 1000),
               "err": ei, "class": classify(ei)}
        emit(rec)
        return rec


def _sigv4(plan, method, url, body):
    import botocore.auth, botocore.awsrequest, botocore.credentials
    import urllib.request, urllib.error
    cred = botocore.credentials.Credentials(plan["ak"], plan["sk"])
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = botocore.awsrequest.AWSRequest(method=method, url=url, data=body, headers=headers)
    botocore.auth.SigV4Auth(cred, "bedrock", REGION).add_auth(req)
    p = req.prepare()
    try:
        r = urllib.request.urlopen(urllib.request.Request(url, data=p.body, headers=dict(p.headers),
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


def retention_get(plan, stage):
    reserve()
    r = _sigv4(plan, "GET", RET_URL, None)
    j = r.get("json") or {}
    rec = {"stage": stage, "http": r.get("http"), "mode": j.get("mode"),
           "updatedAt": j.get("updatedAt"), "raw": (r.get("text") or r.get("err") or "")[:500]}
    emit(rec)
    return rec


def retention_put(plan, mode, stage):
    reserve()
    r = _sigv4(plan, "PUT", RET_URL, json.dumps({"mode": mode}).encode())
    j = r.get("json") or {}
    rec = {"stage": stage, "mode_written": mode, "http": r.get("http"),
           "resp_mode": j.get("mode"), "err_code": j.get("code") or j.get("__type") or "",
           "raw": (r.get("text") or r.get("err") or "")[:600]}
    emit(rec)
    return rec


def http_json(req, timeout=40):
    import urllib.request, urllib.error
    try:
        r = urllib.request.urlopen(req, timeout=timeout)
        return {"http": r.status, "text": r.read(65536).decode("utf-8", "replace")}
    except urllib.error.HTTPError as e:
        return {"http": e.code, "text": e.read(65536).decode("utf-8", "replace")}
    except Exception as e:
        return {"http": 0, "text": str(e)[:300]}


def mint_bearer(plan):
    import urllib.request
    from botocore.credentials import Credentials
    try:
        from aws_bedrock_token_generator import provide_token
    except Exception:
        from aws_bedrock_token_generator.token import provide_token
    tok = provide_token(region=REGION, credentials=Credentials(plan["ak"], plan["sk"]))
    rec = {"stage": "mantle_mint", "ok": bool(tok), "bearer_len": len(tok or ""),
           "prefix": (tok or "")[:22] + "..."}
    emit(rec)
    return tok


def mantle_models(bearer):
    import urllib.request
    reserve()
    req = urllib.request.Request(MANTLE_URL + "/v1/models",
                                 headers={"Authorization": "Bearer " + bearer})
    r = http_json(req)
    n = None; has_opus = None
    try:
        j = json.loads(r.get("text") or "{}")
        arr = j.get("data") or j.get("models") or []
        n = len(arr)
        ids = [ (m.get("id") or m.get("model") or "") if isinstance(m, dict) else str(m) for m in arr ]
        has_opus = any("claude-opus-5-5" in x for x in ids)
    except Exception:
        pass
    rec = {"stage": "mantle_models", "http": r.get("http"), "n_models": n,
           "has_opus_5_5": has_opus, "head": (r.get("text") or "")[:300]}
    emit(rec)
    return rec


def mantle_msg(bearer, model="anthropic.claude-opus-5-5", max_tokens=16):
    import urllib.request
    reserve()
    body = {"anthropic_version": "bedrock-2023-05-31", "model": model,
            "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": "Reply with exactly: " + NONCE}]}
    req = urllib.request.Request(MANTLE_URL + "/anthropic/v1/messages",
                                 data=json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + bearer,
                                          "Content-Type": "application/json"}, method="POST")
    t = time.time()
    r = http_json(req)
    content = ""; usage = None
    try:
        j = json.loads(r.get("text") or "{}")
        content = "".join(c.get("text", "") for c in (j.get("content") or []) if isinstance(c, dict))
        usage = j.get("usage")
    except Exception:
        pass
    rec = {"stage": "mantle_msg", "model": model, "http": r.get("http"),
           "chars": len(content), "nonce_ok": NONCE in content,
           "lat_ms": int((time.time() - t) * 1000), "usage": usage,
           "head": (content or r.get("text") or "")[:240]}
    emit(rec)
    return rec


def capacity_round(plan, n, model_id, max_tokens, stage):
    """n concurrent RT invokes, barrier-synced."""
    import urllib.request  # noqa
    results = [None] * n
    barrier = threading.Barrier(n)

    def one(i):
        try:
            barrier.wait(timeout=30)
        except Exception:
            pass
        p = "Reply with exactly: %s-%02d" % (NONCE, i)
        results[i] = rt_invoke(plan, model_id, p, max_tokens, "%s_%02d" % (stage, i))

    th = [threading.Thread(target=one, args=(i,)) for i in range(n)]
    t0 = time.time()
    [t.start() for t in th]
    [t.join(timeout=240) for t in th]
    wall = time.time() - t0
    ok = [r for r in results if r and r.get("http") == 200]
    n429 = sum(1 for r in results if r and (r.get("err") or {}).get("http") == 429)
    lats = sorted([r.get("lat_ms") for r in ok if r.get("lat_ms")])
    rec = {"stage": stage + "_summary", "n": n, "n200": len(ok), "n429": n429,
           "chars": sum(r.get("chars") or 0 for r in ok),
           "median_lat_ms": lats[len(lats) // 2] if lats else None,
           "wall_s": round(wall, 3)}
    emit(rec)
    return rec


def op_baseline(plan):
    reserve()
    try:
        ag = boto3.client("bedrock-agent-runtime", region_name=REGION,
                          aws_access_key_id=plan["ak"], aws_secret_access_key=plan["sk"],
                          config=cfg(240))
        instr = ("Optimize the following text. Keep every line, preserve meaning, and return the "
                 "optimized text only. Task marker P2ROP-" + NONCE + ". ")
        body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
                "incididunt ut labore et dolore magna aliqua. ")
        need = 16000 - len(instr)
        text = instr + (body * (need // len(body) + 1))[:need]
        r = ag.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=OPUS_BARE)
        pieces = []
        for ev in (r or {}).get("optimizedPrompt") or []:
            tb = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                  .get("textPrompt") or {}).get("text") or ""
            if tb:
                pieces.append(tb)
        t = "".join(pieces)
        rec = {"stage": "op_baseline", "http": 200, "chars": len(t),
               "via": "textPrompt", "marker": ("P2ROP-" in t), "head": t[:120],
               "op_farm_candidate": len(t) > 0}
        emit(rec)
        return rec
    except Exception as e:
        ei = err_info(e)
        rec = {"stage": "op_baseline", "err": ei, "class": classify(ei)}
        emit(rec)
        return rec


def fable_gate(plan):
    r = rt_invoke(plan, FABLE_G, "Reply with exactly: " + NONCE, 16, "fable_gate_global")
    if r.get("class") == "profile_rule":
        r = rt_invoke(plan, FABLE_U, "Reply with exactly: " + NONCE, 16, "fable_gate_us")
    return r


def fire():
    plan = load_plan()
    pf = preflight(plan)
    if not pf["ok"]:
        return {"verdict_stub": "PREFLIGHT_FAIL", "preflight": pf}
    sts = sts_check(plan)
    A = {"acct": plan["acct"], "key_pool_id": plan["key_pool_id"],
         "ak_sha12": sha12(plan["ak"]), "sk_sha12": sha12(plan["sk"]), "sts": sts}
    ACCOUNTS.append(A)
    if not (sts.get("http") == 200 and sts.get("acct_match")):
        A["status"] = "STS_FAIL_" + str(sts.get("class") or "mismatch")
        return A
    # b) opus InvokeModel current state (1 shot)
    im = rt_invoke(plan, OPUS_G, "Reply with exactly: " + NONCE, 16, "opus_invoke")
    A["opus_invoke"] = im
    live = bool(im.get("http") == 200 and im.get("nonce_ok"))
    A["p00_live"] = live
    if not live:
        A["status"] = "INVOKE_DOWNGRADED"
        # still classify fable gate (independent of live)
        fg = fable_gate(plan)
        A["fable_gate"] = fg
        A["fable_class"] = fg.get("class") or ("200" if fg.get("http") == 200 else "other")
        return A
    A["status"] = "P00_LIVE"
    # c) mantle dual-face
    bearer = mint_bearer(plan)
    if bearer:
        A["mantle_models"] = mantle_models(bearer)
        A["mantle_msg"] = mantle_msg(bearer)
    else:
        A["mantle_models"] = {"http": 0, "err": "MINT_FAILED"}
    # c) capacity 10 concurrent RT
    A["capacity_opus"] = capacity_round(plan, 10, OPUS_G, 16, "cap_opus")
    # c) OP baseline
    A["op_baseline"] = op_baseline(plan)
    # d) fable gate
    fg = fable_gate(plan)
    A["fable_gate"] = fg
    fcls = fg.get("class") or ("200" if fg.get("http") == 200 else "other")
    A["fable_class"] = fcls
    if fcls == "retention":
        base = retention_get(plan, "retention_baseline")
        A["retention_baseline"] = base
        orig = base.get("mode") if base.get("mode") in ("inherit", "provider_data_share", "disabled", "aws_review", "default") else "inherit"
        A["retention_restore_target"] = orig
        w = retention_put(plan, "provider_data_share", "retention_write")
        A["retention_write"] = w
        rb = retention_get(plan, "retention_readback")
        A["retention_readback"] = rb
        fg2 = fable_gate(plan)
        A["fable_gate_after_write"] = fg2
        if fg2.get("http") == 200:
            A["fable_class"] = "fable200"
            A["capacity_fable"] = capacity_round(plan, 10, FABLE_G, 16, "cap_fable")
        # restore always
        rs = retention_put(plan, orig, "retention_restore")
        A["retention_restore"] = rs
        rv = retention_get(plan, "retention_restore_verify")
        A["retention_verify"] = rv
        A["restore_ok"] = bool(rv.get("mode") == orig)
    elif fcls == "200":
        A["capacity_fable"] = capacity_round(plan, 10, FABLE_G, 16, "cap_fable")
    return A


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE"
    t0 = time.time()
    if mode == "PREFLIGHT":
        try:
            plan = load_plan()
            pf = preflight(plan)
            with open(os.path.join(OUT, "preflight.json"), "w") as f:
                json.dump(pf, f, indent=1)
            print("PREFLIGHT_OK=%s" % pf["ok"])
            if not pf["ok"]:
                sys.exit(2)
        except Exception as e:
            print("PREFLIGHT_EXC %s" % str(e)[:300])
            sys.exit(2)
        return
    res = {}
    try:
        res = fire()
    except Exception as e:
        res = {"status": "RUNNER_EXC", "err": str(e)[:500], "tb": traceback.format_exc()[-1200:]}
    summary = {"tag": TAG, "intent": INTENT, "acct": ACCT_EXPECT, "nonce": NONCE,
               "run_utc": utc(), "wall_s": round(time.time() - t0, 1),
               "n_shots": STATE["shots"], "accounts": ACCOUNTS, "result": res}
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1, default=str)
    with open(os.path.join(OUT, "accounts.jsonl"), "w") as f:
        for a in ACCOUNTS:
            f.write(json.dumps(a, ensure_ascii=False, default=str) + "\n")
    print("SUMMARY_OK shots=%d wall=%.1fs -> %s" % (STATE["shots"], time.time() - t0, OUT))


if __name__ == "__main__":
    main()
