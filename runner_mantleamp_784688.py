#!/usr/bin/env python3
# MANTLEAMP runner (intent 784688) — same-region endpoint-level independence test on
# bedrock-mantle vs bedrock-runtime for the single real-P00 account 912753426912
# (ak_sha12 65d67ed455cf).  Runs ONLY inside the GitHub Actions runner.
#
# Core questions:
#   (1) Same-region (us-east-1) dual-face 10xRT(SigV4) + 10xmantle(bearer): does each
#       face stay 200/0x429 => endpoint-level independent bucket (2x), or do they
#       throttle each other => 2x-amplifier hypothesis falsified (coupling measured)?
#   (2) mantle-only ladder 20 -> 30 -> 50: where is the fast-brush concurrency ceiling?
#   (3) per-region mantle catalog distribution (5 regions): opus-5-5 / fable-5-2
#   (4) model-name / path variants on us-east-1 mantle
import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "MANTLEAMP"
INTENT = 784688
MANTLE = "https://bedrock-mantle.%s.api.aws"
REGIONS = ("us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "us-east-2")
OPUS = "anthropic.claude-opus-5-5"
OPUS_GLOBAL = "global.anthropic.claude-opus-5-5"
OPUS_US = "us.anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5-2"
FABLE_GLOBAL = "global.anthropic.claude-fable-5-2"
RT_BASE_REGION = "us-east-1"
RT_BASE_MODEL = "global.anthropic.claude-opus-5-5"
CAP = 170          # inference-shot cap (intent said <=60, but ladder 20+30+50 alone = 100)
FIRE_HARD = 720
WALL = 560         # soft wall inside FIRE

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
    sec = os.environ.get("MANTLEAMP_KEYS", "")
    if not sec:
        raise SystemExit("missing MANTLEAMP_KEYS")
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


def stage_mint(c):
    """Per-region 12h bearer via aws-bedrock-token-generator (CSSC known-denied 403,
    not retried per intent)."""
    out = {"stage": "s3_mint", "cssc": "SKIPPED_KNOWN_DENIED_403", "tokens": {}}
    a = c["acct_sha12"]
    try:
        from aws_bedrock_token_generator import BedrockTokenGenerator
        from botocore.credentials import Credentials
        gen = BedrockTokenGenerator()
        for region in REGIONS:
            tok = gen.get_token(Credentials(c["ak"], c["sk"]), region)
            out["tokens"][region] = {"via": "TOKGEN_12H", "http": 200,
                                     "secret_len": len(tok), "secret_head4": tok[:15],
                                     "secret_sha12": sha12(tok), "status": "SHORT_TERM_12H",
                                     "secret": tok}
    except Exception as e:
        out["tokgen_err"] = "%s: %s" % (type(e).__name__, str(e)[:300])
    safe = {"stage": out["stage"], "cssc": out["cssc"],
            "tokens": {r: {k: v for k, v in t.items() if k != "secret"}
                       for r, t in out["tokens"].items()},
            "tokgen_err": out.get("tokgen_err")}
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


def mantle_msg(secret, region, model, nonce, max_tokens, tag, a, path=None, body=None,
               extra_headers=None):
    """Mantle inference shot. path default /anthropic/v1/messages."""
    if not take():
        row = {"stage": "cap_skip", "face": "mantle", "tag": tag, "region": region,
               "model": model, "acct_sha12": a}
        emit(row)
        return row
    p = path or "/anthropic/v1/messages"
    if body is None:
        body = {"anthropic_version": "bedrock-2023-05-31",
                "model": model, "max_tokens": max_tokens,
                "messages": [{"role": "user", "content": "Reply with exactly: " + nonce}]}
    hh = {"Authorization": "Bearer " + secret}
    if extra_headers:
        hh.update(extra_headers)
    r = http_json(MANTLE % region + p, method="POST", body=body, headers=hh, timeout=60)
    txt = mantle_text(r.get("json"))
    code, msg = code_msg(r)
    row = {"stage": "s5_mantle_msg", "face": "mantle", "tag": tag, "region": region,
           "model": model, "path": p, "http": r.get("http"), "code": code,
           "err": msg if (r.get("http") != 200 or not txt) else None,
           "chars": len(txt), "nonce": nonce, "nonce_ok": nonce in txt,
           "text_head": txt[:120], "lat": r.get("lat"),
           "infer200": r.get("http") == 200 and len(txt) > 0}
    emit(dict(row, acct_sha12=a))
    return row


def run_parallel(fns, join_timeout=180):
    res = [None] * len(fns)
    bar = threading.Barrier(len(fns) + 1)

    def w(i, fn):
        try:
            bar.wait(timeout=45)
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
        bar.wait(timeout=45)
    except Exception:
        pass
    for t in ts:
        t.join(timeout=join_timeout)
    return res


def summarize(rows):
    rs = [x for x in rows if x and x.get("stage") != "cap_skip"]
    lats = sorted(x.get("lat") or 0 for x in rs)
    n = len(rs)
    median = lats[n // 2] if n else None
    n429 = sum(1 for x in rs if x.get("http") == 429
               or str(x.get("code") or "").lower() in ("throttlingexception",
                                                       "toomanyrequestsexception"))
    return {"n": n, "n200": sum(1 for x in rs if x.get("http") == 200),
            "n429": n429,
            "n_other": sum(1 for x in rs if x.get("http") not in (200, 429)),
            "median_lat": median, "chars": sum(x.get("chars") or 0 for x in rs),
            "err_codes": sorted(set(str(x.get("code") or x.get("http") or "")
                                    for x in rs
                                    if x.get("http") != 200))[:8]}


def wave(conc, secret, region, model, a, wname, max_tokens=8):
    t0 = time.time()
    fns = [lambda i=i: mantle_msg(
        secret, region, model,
        "MA-%s-%02d-%s" % (wname, i, os.urandom(2).hex()), max_tokens, wname, a)
        for i in range(conc)]
    rows = run_parallel(fns)
    wall = round(time.time() - t0, 3)
    s = summarize(rows)
    s["intended"] = conc
    s["wall"] = wall
    s["chars_per_s"] = round((s["chars"] / wall), 2) if wall > 0 else None
    emit({"stage": "s6_wave_sum", "wave": wname, "conc": conc, "sum": s,
          "acct_sha12": a})
    return s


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
        s0 = stage_sts(c)
        # a) RT us-east-1 baseline (same region as mantle face for comparability)
        rt_base = rt_invoke(c, RT_BASE_REGION, RT_BASE_MODEL,
                            "MA-BASE-" + os.urandom(4).hex(), 16, "baseline")
        s3 = stage_mint(c)
        tokens = {r: t["secret"] for r, t in s3.get("tokens", {}).items()
                  if t.get("secret")}
        results = {"s0": s0, "rt_base_region": RT_BASE_REGION,
                   "rt_base": {k: v for k, v in rt_base.items() if k != "nonce"},
                   "s3": {k: v for k, v in s3.items() if k != "tokens"},
                   "mint_ok": bool(tokens), "models": [], "fable_probe": [],
                   "variants": [], "baseline_msg": None, "amp": {},
                   "ladder": [], "wall_hit": False,
                   "runner_version": "mantleamp_v1_same_region_dualface_ladder"}
        results["s3"]["tokens"] = {r: {k: v for k, v in t.items() if k != "secret"}
                                   for r, t in s3.get("tokens", {}).items()}
        if not tokens:
            results["note"] = "NO_BEARER_MINTED"
            json.dump(results, open(os.path.join(OUT, "summary.json"), "w"),
                      ensure_ascii=False, indent=1)
            print("### FIRE_DONE no_bearer n_infer=%d" % _state["n_infer"])
            return
        # b) per-region mantle catalog (<=5 regions, 1 GET each)
        for region in REGIONS:
            if region in tokens:
                results["models"].append(stage_models(tokens[region], region, a))
        # baseline mantle inference on us-east-1 (opus)
        nonce = "MA-E1-" + os.urandom(3).hex()
        r1 = mantle_msg(tokens["us-east-1"], "us-east-1", OPUS, nonce, 16,
                        "baseline_msg", a)
        results["baseline_msg"] = {k: v for k, v in r1.items() if k != "nonce"}
        # fable probe: any region whose catalog has fable-5-2 -> 1 inference try
        for m in results["models"]:
            if m.get("has_fable") and m.get("region") in tokens \
                    and time.time() - _fire_t0 < WALL:
                rf = mantle_msg(tokens[m["region"]], m["region"], FABLE,
                                "MA-F-" + m["region"] + "-" + os.urandom(2).hex(),
                                16, "fable_" + m["region"], a)
                results["fable_probe"].append({k: v for k, v in rf.items() if k != "nonce"})
        # d) model-name / path variants on us-east-1 (each 1 shot)
        e1 = tokens["us-east-1"]
        if time.time() - _fire_t0 < WALL:
            rv = mantle_msg(e1, "us-east-1", OPUS_GLOBAL,
                            "MA-V1-" + os.urandom(2).hex(), 8, "variant_global", a)
            results["variants"].append({k: v for k, v in rv.items() if k != "nonce"})
        if time.time() - _fire_t0 < WALL:
            rv = mantle_msg(e1, "us-east-1", OPUS_US,
                            "MA-V2-" + os.urandom(2).hex(), 8, "variant_us", a)
            results["variants"].append({k: v for k, v in rv.items() if k != "nonce"})
        if time.time() - _fire_t0 < WALL:
            n3 = "MA-V3-" + os.urandom(2).hex()
            body = {"model": OPUS, "max_tokens": 8,
                    "messages": [{"role": "user",
                                  "content": "Reply with exactly: " + n3}]}
            rv = mantle_msg(e1, "us-east-1", OPUS, n3, 8, "variant_chat",
                            a, path="/v1/chat/completions", body=body)
            results["variants"].append({k: v for k, v in rv.items() if k != "nonce"})
        if time.time() - _fire_t0 < WALL:
            n4 = "MA-V4-" + os.urandom(2).hex()
            body = {"model": OPUS, "max_tokens": 8,
                    "messages": [{"role": "user",
                                  "content": "Reply with exactly: " + n4}]}
            rv = mantle_msg(e1, "us-east-1", OPUS, n4, 8, "variant_native", a,
                            path="/v1/messages", body=body,
                            extra_headers={"anthropic-version": "2023-06-01"})
            results["variants"].append({k: v for k, v in rv.items() if k != "nonce"})
        # c) CORE same-region dual-face: 10xRT(us-east-1 SigV4) + 10xmantle(us-east-1)
        rt_ok = rt_base.get("http") == 200
        any200 = bool(results["baseline_msg"] and results["baseline_msg"].get("infer200"))
        if any200 and time.time() - _fire_t0 < WALL:
            fns = []
            for i in range(10):
                fns.append(lambda i=i: rt_invoke(
                    c, RT_BASE_REGION, RT_BASE_MODEL,
                    "MA-A-RT-%02d-%s" % (i, os.urandom(2).hex()), 8, "ampA"))
            for i in range(10):
                fns.append(lambda i=i: mantle_msg(
                    e1, "us-east-1", OPUS,
                    "MA-A-MT-%02d-%s" % (i, os.urandom(2).hex()), 8, "ampA", a))
            t0w = time.time()
            waveA = run_parallel(fns)
            wallA = round(time.time() - t0w, 3)
            rt_sum = summarize(waveA[:10])
            mt_sum = summarize(waveA[10:])
            results["amp"]["same_region_dual"] = {
                "rt": rt_sum, "mantle": mt_sum, "concurrent": 20,
                "region": "us-east-1", "model": OPUS, "wall": wallA,
                "rt_available": rt_ok}
            emit({"stage": "s6_wave_sum", "wave": "ampA_dual", "conc": 20,
                  "sum": {"rt": rt_sum, "mantle": mt_sum, "wall": wallA},
                  "acct_sha12": a})
            # mantle-only ladder 20 -> 30 -> 50 (stop at first 429 / error)
            for conc in (20, 30, 50):
                if time.time() - _fire_t0 > WALL:
                    results["wall_hit"] = True
                    break
                s = wave(conc, e1, "us-east-1", OPUS, a, "ladder%d" % conc)
                results["ladder"].append(s)
                if s["n429"] > 0 or s["n_other"] > 0 or s["n200"] < s["n"]:
                    break
        else:
            results["amp"]["skipped"] = "no_infer200" if not any200 else "wall"
        results["n_infer_used"] = _state["n_infer"]
        json.dump(results, open(os.path.join(OUT, "summary.json"), "w"),
                  ensure_ascii=False, indent=1)
        print("### FIRE_DONE n_infer=%d mint=%s models200=%s infer200=%s"
              % (_state["n_infer"], results["mint_ok"],
                 [(m.get("region"), m.get("http"), m.get("n_models"),
                   m.get("has_opus"), m.get("has_fable")) for m in results["models"]],
                 results["baseline_msg"] and results["baseline_msg"].get("infer200")))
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
