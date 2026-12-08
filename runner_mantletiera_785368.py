#!/usr/bin/env python3
# B2-MANTLE-TIERA-1 runner (intent 785368). FIRE mode. Hard cap <=40 shots, wall <=780s.
# Per account: STS pin -> RT IM (SigV4 door) -> OP baseline (agent door) ->
#   mint 12h region-bound bearer (token-generator) -> mantle GET /v1/models (mantle door)
#   -> mantle POST opus-5-5 -> (control deepseek.v3.1 only if opus not 200)
#   -> capacity 5 concurrent x1 if opus 200.
# Zero config writes, no CreateAccessKey, no ABSK mint.
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)

REGION = "us-east-1"
REGION2 = "us-west-2"
OPUS = "anthropic.claude-opus-5-5"
MANTLE_MSG = "https://bedrock-mantle.us-east-1.api.aws/anthropic/v1/messages"
MANTLE_CAT = "https://bedrock-mantle.us-east-1.api.aws/v1/models"
MANTLE_CHAT = "https://bedrock-mantle.us-east-1.api.aws/v1/chat/completions"
MAX_SHOTS = 40
DEADLINE = time.time() + 780

SHOT = [0]


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def nonce(tag):
    return "MT-" + hashlib.sha256(("%s-%s-%s" % (tag, time.time(), os.getpid())).encode()).hexdigest()[:8]


def emit(o):
    o["utc"] = now()
    with open(os.path.join(OUT, "fires.jsonl"), "a") as f:
        f.write(json.dumps(o, ensure_ascii=False) + "\n")
    print(json.dumps(o, ensure_ascii=False)[:700], flush=True)


def shot(stage, **kw):
    SHOT[0] += 1
    kw["stage"] = stage
    kw["n"] = SHOT[0]
    emit(kw)
    return kw


def budget_ok():
    return SHOT[0] < MAX_SHOTS and time.time() < DEADLINE


def http_json(method, url, headers, body=None, timeout=45, max_read=524288):
    data = None
    h = dict(headers)
    if body is not None:
        data = json.dumps(body).encode()
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(max_read).decode("utf-8", "ignore")
            return r.status, raw, round(time.time() - t0, 3)
    except urllib.error.HTTPError as e:
        raw = e.read(65536).decode("utf-8", "ignore")
        return e.code, raw, round(time.time() - t0, 3)
    except Exception as e:
        return -1, "%s: %s" % (type(e).__name__, str(e)[:300]), round(time.time() - t0, 3)


# --- OptimizePrompt EventStream parser (fixed; same canonical chain as rateaxis2) ---
def _iter_stream(stream):
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(o):
    best = [None]

    def walk(v):
        if isinstance(v, str):
            if best[0] is None or len(v) > len(best[0]):
                best[0] = v
        elif isinstance(v, dict):
            for vv in v.values():
                walk(vv)
        elif isinstance(v, (list, tuple, set)):
            for vv in v:
                walk(vv)
    walk(o)
    return best[0]


def parse_op_resp(resp):
    """returns (chars, events, text, raw_heads)"""
    chars, events, parts, raws = 0, 0, [], []
    stream = resp.get("optimizedPrompt") if isinstance(resp, dict) else resp
    try:
        for ev in _iter_stream(stream):
            events += 1
            if isinstance(ev, dict):
                errkeys = [k for k in ev.keys() if k.endswith("Exception")]
                if errkeys:
                    return chars, events, "".join(parts), "ERR_EVENT:" + ",".join(errkeys)
                ev2 = ev.get("optimizedPromptEvent")
                if isinstance(ev2, dict):
                    tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
                    t = tp.get("text")
                    if isinstance(t, str) and t:
                        chars += len(t)
                        parts.append(t)
                        continue
                t2 = _longest_str(ev)
                if isinstance(t2, str) and len(t2) >= 20:
                    chars += len(t2)
                    parts.append(t2)
            if len(raws) < 3:
                raws.append(repr(ev)[:300])
    except Exception as e:
        return chars, events, "".join(parts), "STREAM_ERR:%s|%s" % (repr(e)[:200], "".join(raws)[:400])
    if events == 0 and isinstance(resp, dict):
        t = _longest_str(resp)
        if isinstance(t, str) and len(t) >= 20:
            chars, parts = len(t), [t]
    return chars, events, "".join(parts), "".join(raws)[:600]


def classify(code, raw):
    if code == 200:
        return "200"
    if code == 400 and "Operation not allowed" in raw:
        return "400_ONA"
    if code in (401, 403):
        try:
            j = json.loads(raw)
            t = json.dumps(j.get("error") or j, ensure_ascii=False)
        except Exception:
            t = raw
        if "not available for this account" in t or "permission_error" in t or "entitlement" in t.lower():
            return "403_entitlement"
        return "40x_bearer_reject"
    return "other_%s" % code


def load_creds():
    sp = os.path.join(HERE, "sealed", "MANTLETIERA_KEYS.json")
    if not os.path.exists(sp):
        env_name = os.environ.get("SECRET_NAME", "MANTLETIERA_KEYS")
        payload = os.environ.get(env_name) or os.environ.get("MANTLETIERA_KEYS")
        if not payload:
            sys.exit("sealed missing and env secret absent")
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        with open(sp, "w") as f:
            f.write(payload)
        print("### sealed_from_env bytes=%d" % len(payload))
    d = json.load(open(sp))
    return d["creds"] if isinstance(d, dict) and "creds" in d else d


def capacity(token):
    from concurrent.futures import ThreadPoolExecutor

    def one(i):
        n = nonce("cap-%d" % i)
        code, raw, lat = http_json("POST", MANTLE_MSG,
                                   {"Authorization": "Bearer " + token},
                                   {"anthropic_version": "bedrock-2023-05-31", "model": OPUS,
                                    "max_tokens": 8,
                                    "messages": [{"role": "user",
                                                  "content": "Reply with exactly: " + n}]})
        return {"i": i, "http": code, "raw": raw[:120], "lat": lat}

    with ThreadPoolExecutor(max_workers=5) as ex:
        rs = list(ex.map(one, range(5)))
    for r in rs:
        shot("capacity", **r)
    n200 = sum(1 for r in rs if r["http"] == 200)
    return {"n": len(rs), "n200": n200}


def run_account(c):
    acct = c["acct"]
    res = {"acct": acct, "kp_id": c["kp_id"], "ak_sha12": c["ak_sha12"], "steps": {}}
    import boto3
    from botocore.config import Config
    from botocore.exceptions import ClientError

    cfg = Config(retries={"max_attempts": 1}, connect_timeout=8, read_timeout=45)
    kw = dict(region_name=REGION, aws_access_key_id=c["ak"],
              aws_secret_access_key=c["sk"], config=cfg)

    # a) STS exact pin
    try:
        got = boto3.client("sts", **kw).get_caller_identity().get("Account")
        res["sts"] = {"account": got, "match": got == acct}
        shot("sts", acct=acct, account=got, match=got == acct)
        if got != acct:
            res["abort"] = "ACCT_MISMATCH"
            return res
    except Exception as e:
        res["sts"] = {"error": "%s: %s" % (type(e).__name__, str(e)[:300])}
        shot("sts_err", acct=acct, err=res["sts"]["error"])
        res["abort"] = "STS_ERROR"
        return res

    # c0) RT InvokeModel SigV4 — current RT-door state (three-door comparison)
    n = nonce("rt-" + acct)
    rt_body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 8,
               "messages": [{"role": "user", "content": "Reply with exactly: " + n}]}
    try:
        rt = boto3.client("bedrock-runtime", **kw)
        r = rt.invoke_model(modelId="global." + OPUS, body=json.dumps(rt_body),
                            contentType="application/json", accept="application/json")
        raw = r["body"].read().decode("utf-8", "ignore")
        res["rt_im"] = {"http": 200, "raw": raw[:400]}
        shot("rt_im", acct=acct, http=200, raw=raw[:300])
    except ClientError as e:
        code = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        ec = e.response.get("Error", {})
        res["rt_im"] = {"http": code, "err_code": ec.get("Code"),
                        "err_msg": (ec.get("Message") or "")[:400]}
        shot("rt_im", acct=acct, http=code, err_code=ec.get("Code"),
             err_msg=(ec.get("Message") or "")[:300])
    except Exception as e:
        res["rt_im"] = {"http": -1, "err": "%s: %s" % (type(e).__name__, str(e)[:300])}
        shot("rt_im", acct=acct, http=-1, err=res["rt_im"]["err"])

    # b) OP baseline (agent door) — 16K textPrompt, targetModelId opus-5-5
    marker = "MT-%s-%s" % (acct[-6:], hashlib.sha256((acct + now()).encode()).hexdigest()[:8])
    op_body = ((marker + " ") + ("x" * 15800))[:16000]
    op_res = None
    for reg in (REGION, REGION2):
        if not budget_ok():
            break
        try:
            ar = boto3.client("bedrock-agent-runtime", **dict(kw, region_name=reg))
            r = ar.optimize_prompt(input={"textPrompt": {"text": op_body}},
                                   targetModelId=OPUS)
            chars, events, text, raw = parse_op_resp(r)
            op_res = {"region": reg, "http": 200, "chars": chars, "events": events,
                      "head": text[:60]}
            shot("op_baseline", acct=acct, region=reg, http=200, chars=chars,
                 events=events, head=text[:40])
            if chars > 0:
                break
        except ClientError as e:
            code = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
            ec = e.response.get("Error", {})
            op_res = {"region": reg, "http": code, "err_code": ec.get("Code"),
                      "err_msg": (ec.get("Message") or "")[:400]}
            shot("op_baseline", acct=acct, region=reg, http=code, err_code=ec.get("Code"),
                 err_msg=(ec.get("Message") or "")[:300])
        except Exception as e:
            op_res = {"region": reg, "http": -1, "err": str(e)[:400]}
            shot("op_baseline", acct=acct, region=reg, http=-1, err=str(e)[:250])
    res["op_baseline"] = op_res

    # c) mint 12h region-bound bearer (token-generator; CSSC known 403 -> not used)
    try:
        from aws_bedrock_token_generator import BedrockTokenGenerator
        from botocore.credentials import Credentials
        token = BedrockTokenGenerator().get_token(Credentials(c["ak"], c["sk"]), REGION)
        res["mint"] = {"ok": True, "form": "bedrock-api-key- len=%d" % len(token),
                       "len": len(token), "region": REGION, "sha12": hashlib.sha256(token.encode()).hexdigest()[:12]}
        shot("mint", acct=acct, ok=True, form=res["mint"]["form"])
    except Exception as e:
        res["mint"] = {"ok": False, "err": "%s: %s" % (type(e).__name__, str(e)[:300])}
        shot("mint", acct=acct, ok=False, err=res["mint"]["err"])
        res["mantle_opus"] = {"class": "MINT_DENIED"}
        return res

    H = {"Authorization": "Bearer " + token}

    # d) mantle catalog
    code, raw, lat = http_json("GET", MANTLE_CAT, H)
    n_models, has_opus, has_fable, ids_head = None, False, False, []
    try:
        j = json.loads(raw)
        data = j.get("data") or j.get("models") or []
        ids = [m.get("id") for m in data if isinstance(m, dict)]
        n_models = len(ids)
        has_opus = any("claude-opus-5-5" in (i or "") for i in ids)
        has_fable = any("fable-5-2" in (i or "") for i in ids)
        ids_head = [i for i in ids if "opus-5-5" in (i or "")][:3]
    except Exception:
        pass
    res["catalog"] = {"http": code, "n_models": n_models, "has_opus_5_5": has_opus,
                      "has_fable_5_2": has_fable, "opus_ids": ids_head,
                      "raw_head": raw[:300], "lat": lat}
    shot("catalog", acct=acct, http=code, n_models=n_models, has_opus=has_opus,
         has_fable=has_fable, raw=raw[:200])

    # e) mantle POST opus-5-5
    n = nonce("mt-" + acct)
    code, raw, lat = http_json("POST", MANTLE_MSG, H,
                               {"anthropic_version": "bedrock-2023-05-31", "model": OPUS,
                                "max_tokens": 8,
                                "messages": [{"role": "user",
                                              "content": "Reply with exactly: " + n}]})
    cls = classify(code, raw)
    res["mantle_opus"] = {"http": code, "class": cls, "raw_head": raw[:600],
                          "nonce": n, "lat": lat,
                          "nonce_ok": bool(code == 200 and n in raw)}
    shot("mantle_opus", acct=acct, http=code, cls=cls, raw=raw[:400])

    # e2) control probe: same bearer, non-Anthropic model, only when opus not 200.
    # Proves bearer/auth works on mantle (isolates model-entitlement gate). NOT a KPI channel.
    if code != 200 and isinstance(code, int) and code > 0 and budget_ok():
        cn = nonce("ctl-" + acct)
        c2, raw2, lat2 = http_json("POST", MANTLE_CHAT, H,
                                   {"model": "deepseek.v3.1", "max_tokens": 8,
                                    "messages": [{"role": "user",
                                                  "content": "Reply with exactly: " + cn}]})
        res["control_deepseek"] = {"http": c2, "raw_head": raw2[:300], "lat": lat2,
                                   "note": "CONTROL_ONLY_NOT_KPI"}
        shot("control_deepseek", acct=acct, http=c2, raw=raw2[:200])

    # f) capacity if opus 200
    if code == 200 and budget_ok():
        res["capacity"] = capacity(token)

    return res


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "fire"
    if mode != "fire":
        print("### UNKNOWN_MODE")
        sys.exit(2)
    creds = load_creds()
    out = {"intent": 785368, "tag": "MANTLETIERA", "mode": "fire", "utc": now(),
           "n_acct": len(creds), "accounts": []}
    for c in creds:
        out["accounts"].append(run_account(c))
        if not budget_ok():
            break
    out["shots"] = SHOT[0]
    out["wall_guard_s"] = 780
    json.dump(out, open(os.path.join(OUT, "summary.json"), "w"),
              ensure_ascii=False, indent=1)
    print("### DONE shots=%d" % SHOT[0])


if __name__ == "__main__":
    main()
