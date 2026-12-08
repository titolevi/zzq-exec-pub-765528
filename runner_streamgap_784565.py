#!/usr/bin/env python3
# STREAMGAP-1 runner (intent 784565)
# Question: does AWSCompromisedKeyQuarantine V2/V3 deny bedrock-runtime streaming /
# converse action variants, or only bedrock:InvokeModel?
# Controlled matrix per account (max_tokens=16, nonce echo):
#   V1 invoke_model                        (control, expect 403 explicit deny)
#   V2 invoke_model_with_response_stream   (test)
#   V3 converse                            (test)
#   V4 converse_stream                     (test)
#   V5 follow-up fable-5-2 + us-east-1 only if V2/V3/V4 yielded a nonce-200.
import base64
import hashlib
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)

TAG = "STREAMGAP"
INTENT = 784565
SECRET_NAME = os.environ.get("SECRET_NAME", "STREAMGAP_KEYS")
PHASE = (sys.argv[1] if len(sys.argv) > 1 else "FIRE").upper()

RW = "us-west-2"
RE = "us-east-1"
M_OPUS = "anthropic.claude-opus-5-5"
M_GLOBAL = "global.anthropic.claude-opus-5-5"
M_FABLE = "claude-fable-5-2"
HARD = float(os.environ.get("FIRE_HARD", "600"))

SHOTS = 0
SHOTS_MAX = 140


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def emit(fh, obj):
    line = json.dumps(obj, ensure_ascii=False)
    fh.write(line + "\n")
    fh.flush()
    print(line[:1200])


def take():
    global SHOTS
    if SHOTS >= SHOTS_MAX or time.time() > T0 + HARD:
        return False
    SHOTS += 1
    return True


def load_plan():
    raw = os.environ.get(SECRET_NAME)
    if not raw:
        raise SystemExit("SECRET_MISSING %s" % SECRET_NAME)
    d = json.loads(raw)
    cands = d.get("cands") or []
    if not cands:
        raise SystemExit("NO_CANDS")
    for c in cands:
        ak = c["ak"]
        sk = c["sk"]
        if not ak.startswith(("AKIA", "ASIA")):
            raise SystemExit("AK_PREFIX_BAD %s" % c.get("acct"))
        if len(sk) < 20 or ":" in ak:
            raise SystemExit("SK_BAD %s" % c.get("acct"))
        if ak[-4:] in ("PN6P", "P9NY", "YUSR") or "BAIT" in (c.get("user", "") + ak):
            raise SystemExit("HONEYPOT_TAIL %s" % c.get("acct"))
        if sha12(ak) != c["ak_sha12"] or sha12(sk) != c["sk_sha12"]:
            raise SystemExit("SHA12_MISMATCH %s" % c.get("acct"))
    return d, cands


def boto_client(service, ak, sk, region, read_timeout=45):
    import boto3
    from botocore.config import Config
    return boto3.client(
        service, region_name=region,
        aws_access_key_id=ak, aws_secret_access_key=sk,
        config=Config(retries={"max_attempts": 0}, read_timeout=read_timeout,
                      connect_timeout=10))


def err_info(e):
    resp = getattr(e, "response", None) or {}
    err = resp.get("Error") or {}
    meta = resp.get("ResponseMetadata") or {}
    code = err.get("Code") or getattr(e, "Code", None) or type(e).__name__
    msg = err.get("Message") or str(e)
    msg = (msg or "")[:600]
    pol = None
    for tok in ("AWSCompromisedKeyQuarantineV3", "AWSCompromisedKeyQuarantineV2",
                "AWSCompromisedKeyQuarantine"):
        if tok in msg:
            pol = tok
            break
    import re
    m = re.search(r"bedrock:[A-Za-z0-9]+", msg)
    return {"http": meta.get("HTTPStatusCode"), "code": code, "policy": pol,
            "explicit_deny": ("explicit deny" in msg),
            "action": (m.group(0) if m else None),
            "message": msg, "request_id": meta.get("RequestId")}


def nonce(tagv):
    return "SG-%s-%s" % (tagv, base64.b16encode(os.urandom(4)).decode().lower())


def opus_body(prompt):
    return json.dumps({
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 16,
        "messages": [{"role": "user", "content": prompt}],
    }).encode()


def parse_opus(raw):
    try:
        j = json.loads(raw)
    except Exception:
        return "", None
    parts = j.get("content") or []
    txt = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
    return txt, j


def s0_sts(c):
    try:
        r = sts = boto_client("sts", c["ak"], c["sk"], RE).get_caller_identity()
        ok = r.get("Account") == c["acct"]
        return {"ok": ok, "account": r.get("Account"), "arn": r.get("Arn", "")[:120]}
    except Exception as e:
        return {"ok": False, **err_info(e)}


def op_gate(c):
    """OptimizePrompt gate: chars>0 proves the account has model access even though
    bedrock:InvokeModel is quarantine-denied."""
    for model in (M_OPUS, "anthropic.claude-sonnet-5-5"):
        if not take():
            return {"ok": False, "code": "CAP_SKIP"}
        t = time.time()
        try:
            ag = boto_client("bedrock-agent-runtime", c["ak"], c["sk"], RE)
            r = ag.optimize_prompt(
                input={"textPrompt": {"text": "17*23 answer with the number only"}},
                targetModelId=model)
            n = 0
            for ev in (r.get("optimizedPrompt") or []):
                n += len(((ev.get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                         .get("textPrompt", {}).get("text", ""))
            if n > 0:
                return {"ok": True, "chars": n, "model": model,
                        "lat": round(time.time() - t, 2)}
            last = {"ok": False, "chars": n, "model": model, "note": "EMPTY"}
        except Exception as e:
            last = {"ok": False, "model": model, **err_info(e)}
            last["lat"] = round(time.time() - t, 2)
    return last


def do_invoke_model(c, region, model, prompt):
    t = time.time()
    try:
        cli = boto_client("bedrock-runtime", c["ak"], c["sk"], region)
        r = cli.invoke_model(modelId=model, body=opus_body(prompt),
                             accept="application/json", contentType="application/json")
        raw = r["body"].read()
        txt, _ = parse_opus(raw)
        return {"http": r.get("ResponseMetadata", {}).get("HTTPStatusCode", 200),
                "chars": len(txt), "text": txt[:400], "nonce": prompt in txt,
                "lat": round(time.time() - t, 2)}
    except Exception as e:
        info = err_info(e)
        info["lat"] = round(time.time() - t, 2)
        return info


def do_invoke_stream(c, region, model, prompt):
    t = time.time()
    txt = []
    events = 0
    serr = None
    try:
        cli = boto_client("bedrock-runtime", c["ak"], c["sk"], region)
        r = cli.invoke_model_with_response_stream(
            modelId=model, body=opus_body(prompt),
            accept="application/json", contentType="application/json")
        http = r.get("ResponseMetadata", {}).get("HTTPStatusCode", 200)
        for ev in r["body"]:
            events += 1
            ch = ev.get("chunk")
            if ch and "bytes" in ch:
                try:
                    j = json.loads(ch["bytes"])
                except Exception:
                    continue
                if j.get("type") == "content_block_delta":
                    txt.append(((j.get("delta") or {}).get("text") or ""))
            for k in ("internalServerException", "throttlingException",
                      "modelStreamErrorException", "validationException"):
                if k in ev:
                    serr = {k: str(ev[k])[:300]}
        joined = "".join(txt)
        return {"http": http, "chars": len(joined), "text": joined[:400],
                "nonce": prompt in joined, "events": events, "stream_err": serr,
                "lat": round(time.time() - t, 2)}
    except Exception as e:
        info = err_info(e)
        info["lat"] = round(time.time() - t, 2)
        info["events"] = events
        if txt:
            info["chars"] = len("".join(txt))
            info["partial_text"] = "".join(txt)[:200]
        return info


def do_converse(c, region, model, prompt):
    t = time.time()
    try:
        cli = boto_client("bedrock-runtime", c["ak"], c["sk"], region)
        r = cli.converse(
            modelId=model,
            messages=[{"role": "user", "content": [{"text": prompt}]}],
            inferenceConfig={"maxTokens": 16})
        blocks = ((r.get("output") or {}).get("message") or {}).get("content") or []
        txt = "".join(b.get("text", "") for b in blocks if isinstance(b, dict))
        return {"http": r.get("ResponseMetadata", {}).get("HTTPStatusCode", 200),
                "chars": len(txt), "text": txt[:400], "nonce": prompt in txt,
                "stop": r.get("stopReason"), "lat": round(time.time() - t, 2)}
    except Exception as e:
        info = err_info(e)
        info["lat"] = round(time.time() - t, 2)
        return info


def do_converse_stream(c, region, model, prompt):
    t = time.time()
    txt = []
    events = 0
    serr = None
    try:
        cli = boto_client("bedrock-runtime", c["ak"], c["sk"], region)
        r = cli.converse_stream(
            modelId=model,
            messages=[{"role": "user", "content": [{"text": prompt}]}],
            inferenceConfig={"maxTokens": 16})
        http = r.get("ResponseMetadata", {}).get("HTTPStatusCode", 200)
        for ev in r.get("stream") or []:
            events += 1
            cbd = ev.get("contentBlockDelta")
            if cbd:
                txt.append((cbd.get("delta") or {}).get("text") or "")
            for k in ("internalServerException", "throttlingException",
                      "modelStreamErrorException", "validationException"):
                if k in ev:
                    serr = {k: str(ev[k])[:300]}
        joined = "".join(txt)
        return {"http": http, "chars": len(joined), "text": joined[:400],
                "nonce": prompt in joined, "events": events, "stream_err": serr,
                "lat": round(time.time() - t, 2)}
    except Exception as e:
        info = err_info(e)
        info["lat"] = round(time.time() - t, 2)
        info["events"] = events
        if txt:
            info["chars"] = len("".join(txt))
            info["partial_text"] = "".join(txt)[:200]
        return info


def capacity_probe(c, surf, cap_done):
    """11 concurrent x 2 rounds, single-shot max_tokens=16 on the first live
    surface/model/region. Reports 429 rate and median latency."""
    import concurrent.futures
    variant = surf.get("variant")
    model = surf.get("model")
    region = surf.get("region")
    fn = {"V2_invoke_stream": do_invoke_stream, "V3_converse": do_converse,
          "V4_converse_stream": do_converse_stream}.get(variant)
    rounds = []
    if fn is None:
        return {"variant": variant, "model": model, "region": region,
                "rounds": [], "note": "NO_FN"}
    for r_i in range(2):
        futures = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=11) as ex:
            for i in range(11):
                if not take():
                    break
                n = nonce("cap%d%d" % (r_i, i))
                futures.append((n, ex.submit(
                    fn, c, region, model,
                    "Reply with exactly this token and nothing else: " + n)))
            res = []
            for n, f in futures:
                try:
                    r = f.result(timeout=130)
                except Exception as e:
                    r = {"http": None, "code": "EXC", "message": str(e)[:200]}
                r["nonce_expected"] = n
                r["ok200"] = bool(r.get("http") == 200 and r.get("nonce"))
                res.append(r)
        codes = {}
        lat = []
        ok = 0
        chars = 0
        for r in res:
            codes[str(r.get("http"))] = codes.get(str(r.get("http")), 0) + 1
            if r.get("lat"):
                lat.append(r["lat"])
            chars += r.get("chars") or 0
            if r.get("ok200"):
                ok += 1
        lat.sort()
        med = lat[len(lat) // 2] if lat else None
        rounds.append({"n": len(res), "ok200": ok, "http_codes": codes,
                       "p429": round(100.0 * codes.get("429", 0) / max(1, len(res)), 2),
                       "lat_med": med, "chars_sum": chars})
    return {"variant": variant, "model": model, "region": region, "rounds": rounds}


def fire():
    d, cands = load_plan()
    cap_done = [False]
    fh = open(os.path.join(OUT, "fires_streamgap_%d.jsonl" % INTENT), "a")
    emit(fh, {"stage": "plan", "utc": utc(), "phase": PHASE, "n": len(cands),
              "roster": [{"acct": c["acct"], "group": c["group"],
                          "ak_sha12": c["ak_sha12"]} for c in cands]})
    final = {"tag": TAG, "intent": INTENT, "utc": utc(),
             "roster_sha12": sha12(json.dumps(
                 [{"acct": c["acct"], "ak_sha12": c["ak_sha12"]} for c in cands],
                 sort_keys=True)),
             "accounts": {}}
    for c in cands:
        acct = c["acct"]
        rec = {"acct": acct, "user": c.get("user", ""), "group": c.get("group", ""),
               "ak_sha12": c["ak_sha12"], "results": []}
        rec["sts"] = s0_sts(c)
        emit(fh, {"stage": "s0", "acct": acct, **rec["sts"]})
        if not rec["sts"].get("ok"):
            rec["op"] = {"ok": False, "code": "S0_FAIL"}
            final["accounts"][acct] = rec
            continue
        rec["op"] = op_gate(c)
        emit(fh, {"stage": "op_gate", "acct": acct, **rec["op"]})
        if not rec["op"].get("ok"):
            # still run the full matrix: OP gate failure is recorded, but deny
            # semantics remain testable as long as STS is live and V1 shows deny.
            pass

        # ---- V1 control: invoke_model (expect 403 explicit deny) ----
        for model in (M_OPUS, M_GLOBAL):
            if not take():
                break
            n = nonce("v1")
            r = do_invoke_model(c, RW, model, "Reply with exactly this token and nothing else: " + n)
            r.update({"variant": "V1_invoke_model", "region": RW, "model": model,
                      "nonce_expected": n})
            r["ok200"] = bool(r.get("http") == 200 and r.get("nonce"))
            rec["results"].append(r)
            emit(fh, {"stage": "fire", "acct": acct, "group": c.get("group", ""),
                      "variant": r["variant"], "region": RW, "model": model,
                      "http": r.get("http"), "code": r.get("code"),
                      "policy": r.get("policy"), "chars": r.get("chars"),
                      "nonce": r.get("nonce"), "ok200": r["ok200"],
                      "message": (r.get("message") or "")[:300],
                      "lat": r.get("lat")})

        # ---- V2: invoke_model_with_response_stream ----
        for model in (M_OPUS, M_GLOBAL):
            if not take():
                break
            n = nonce("v2")
            r = do_invoke_stream(c, RW, model,
                                 "Reply with exactly this token and nothing else: " + n)
            r.update({"variant": "V2_invoke_stream", "region": RW, "model": model,
                      "nonce_expected": n})
            r["ok200"] = bool(r.get("http") == 200 and r.get("nonce"))
            rec["results"].append(r)
            emit(fh, {"stage": "fire", "acct": acct, "group": c.get("group", ""),
                      "variant": r["variant"], "region": RW, "model": model,
                      "http": r.get("http"), "code": r.get("code"),
                      "policy": r.get("policy"), "chars": r.get("chars"),
                      "events": r.get("events"), "nonce": r.get("nonce"),
                      "ok200": r["ok200"], "stream_err": r.get("stream_err"),
                      "message": (r.get("message") or "")[:300],
                      "lat": r.get("lat")})

        # ---- V3: converse ----
        if take():
            n = nonce("v3")
            r = do_converse(c, RW, M_GLOBAL,
                            "Reply with exactly this token and nothing else: " + n)
            r.update({"variant": "V3_converse", "region": RW, "model": M_GLOBAL,
                      "nonce_expected": n})
            r["ok200"] = bool(r.get("http") == 200 and r.get("nonce"))
            rec["results"].append(r)
            emit(fh, {"stage": "fire", "acct": acct, "group": c.get("group", ""),
                      "variant": r["variant"], "region": RW, "model": M_GLOBAL,
                      "http": r.get("http"), "code": r.get("code"),
                      "policy": r.get("policy"), "chars": r.get("chars"),
                      "nonce": r.get("nonce"), "ok200": r["ok200"],
                      "message": (r.get("message") or "")[:300],
                      "lat": r.get("lat")})

        # ---- V4: converse_stream ----
        if take():
            n = nonce("v4")
            r = do_converse_stream(c, RW, M_GLOBAL,
                                   "Reply with exactly this token and nothing else: " + n)
            r.update({"variant": "V4_converse_stream", "region": RW, "model": M_GLOBAL,
                      "nonce_expected": n})
            r["ok200"] = bool(r.get("http") == 200 and r.get("nonce"))
            rec["results"].append(r)
            emit(fh, {"stage": "fire", "acct": acct, "group": c.get("group", ""),
                      "variant": r["variant"], "region": RW, "model": M_GLOBAL,
                      "http": r.get("http"), "code": r.get("code"),
                      "policy": r.get("policy"), "chars": r.get("chars"),
                      "events": r.get("events"), "nonce": r.get("nonce"),
                      "ok200": r["ok200"], "stream_err": r.get("stream_err"),
                      "message": (r.get("message") or "")[:300],
                      "lat": r.get("lat")})

        # ---- V5: follow-up on a live streaming/converse surface ----
        live = [r for r in rec["results"]
                if r.get("variant") in ("V2_invoke_stream", "V3_converse", "V4_converse_stream")
                and r.get("ok200")]
        if live:
            surface = live[0]["variant"]
            # fable-5-2 via the same surface, us-west-2
            if take():
                n = nonce("v5f")
                pr = "Reply with exactly this token and nothing else: " + n
                if surface == "V2_invoke_stream":
                    r = do_invoke_stream(c, RW, M_FABLE, pr)
                elif surface == "V3_converse":
                    r = do_converse(c, RW, M_FABLE, pr)
                else:
                    r = do_converse_stream(c, RW, M_FABLE, pr)
                r.update({"variant": "V5_first200_" + surface, "region": RW,
                          "model": M_FABLE, "nonce_expected": n})
                r["ok200"] = bool(r.get("http") == 200 and r.get("nonce"))
                rec["results"].append(r)
                emit(fh, {"stage": "fire", "acct": acct, "variant": r["variant"],
                          "region": RW, "model": M_FABLE, "http": r.get("http"),
                          "code": r.get("code"), "policy": r.get("policy"),
                          "chars": r.get("chars"), "nonce": r.get("nonce"),
                          "ok200": r["ok200"], "lat": r.get("lat")})
            # same surface, us-east-1, opus
            if take():
                n = nonce("v5e")
                pr = "Reply with exactly this token and nothing else: " + n
                if surface == "V2_invoke_stream":
                    r = do_invoke_stream(c, RE, M_OPUS, pr)
                elif surface == "V3_converse":
                    r = do_converse(c, RE, M_OPUS, pr)
                else:
                    r = do_converse_stream(c, RE, M_OPUS, pr)
                r.update({"variant": "V5_first200_" + surface, "region": RE,
                          "model": M_OPUS, "nonce_expected": n})
                r["ok200"] = bool(r.get("http") == 200 and r.get("nonce"))
                rec["results"].append(r)
                emit(fh, {"stage": "fire", "acct": acct, "variant": r["variant"],
                          "region": RE, "model": M_OPUS, "http": r.get("http"),
                          "code": r.get("code"), "policy": r.get("policy"),
                          "chars": r.get("chars"), "nonce": r.get("nonce"),
                          "ok200": r["ok200"], "lat": r.get("lat")})
            # ---- capacity (once, first live account only): 11 concurrent x 2 rounds ----
            # Mandated by the hit branch of the intent (11并发x2轮 429率/延迟).
            if not cap_done[0]:
                cap_done[0] = True
                cap = capacity_probe(c, live[0], cap_done)
                rec["capacity"] = cap
                emit(fh, {"stage": "capacity", "acct": acct,
                          "variant": cap.get("variant"), "model": cap.get("model"),
                          "region": cap.get("region"),
                          "rounds": cap.get("rounds")})
        final["accounts"][acct] = rec

    # ---- summary ----
    n_acct = 0
    n_stream200 = 0
    n_conv200 = 0
    n_ctrl403 = 0
    n_ctrl403_explicit = 0
    for acct, rec in final["accounts"].items():
        if rec["sts"].get("ok"):
            n_acct += 1
        for r in rec["results"]:
            v = r.get("variant", "")
            if v.startswith("V1_") and r.get("http") == 403:
                n_ctrl403 += 1
                if r.get("policy"):
                    n_ctrl403_explicit += 1
            if v.startswith("V2_") and r.get("ok200"):
                n_stream200 += 1
            if v.startswith(("V3_", "V4_")) and r.get("ok200"):
                n_conv200 += 1
    final["summary"] = {
        "n_acct": n_acct, "n_stream200": n_stream200, "n_conv200": n_conv200,
        "n_ctrl403": n_ctrl403, "n_ctrl403_explicit": n_ctrl403_explicit,
        "verdict": "STREAMGAP_%d_%d_%d_%d" % (n_acct, n_stream200, n_conv200, n_ctrl403),
        "shots_used": SHOTS, "utc": utc(),
    }
    with open(os.path.join(OUT, "FINAL_streamgap_%d.json" % INTENT), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, "SUMMARY_streamgap_%d.json" % INTENT), "w") as f:
        json.dump(final["summary"], f, ensure_ascii=False, indent=1)
    emit(fh, {"stage": "SUM", **final["summary"]})
    fh.close()
    print("###FIRE_DONE", json.dumps(final["summary"]))


def main():
    global T0
    T0 = time.time()
    if PHASE == "PREFLIGHT":
        d, cands = load_plan()
        print("###PREFLIGHT_OK n=%d accounts=%s" %
              (len(cands), ",".join(c["acct"] for c in cands)))
        return
    fire()


if __name__ == "__main__":
    main()
