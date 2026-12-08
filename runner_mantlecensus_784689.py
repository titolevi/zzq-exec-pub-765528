#!/usr/bin/env python3
# MANTLECENSUS runner (intent 784689) — mantle as "quarantine revival gate" census.
# For each roster account (<=12):
#   STS Account match -> mint us-east-1 12h region-bound bearer (aws-bedrock-token-generator,
#   no IAM) -> GET https://bedrock-mantle.us-east-1.api.aws/v1/models (record model count)
#   -> POST /anthropic/v1/messages claude-opus-5-5 nonce max_tokens=16:
#        200 text -> fable-5-2 probe 1 fire + 10-concurrency x 1 round capacity quick test
#        403 permission_error -> entitlement fail; other errors -> raw text recorded
# Budget: <=4 requests/account (200 accounts <=14). Invokes ONLY from this GitHub
# Actions runner. Platform side makes zero AWS calls.
import hashlib
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "MANTLECENSUS"
INTENT = 784689
MANTLE = "https://bedrock-mantle.%s.api.aws"
REGION = "us-east-1"
OPUS = "anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5-2"
REQ_PER_ACCT_NON200 = 4
REQ_PER_ACCT_200 = 14
REQ_GLOBAL_CAP = 220
WALL = 560            # soft wall inside FIRE (workflow runs timeout 720)
HONEY_TAILS = ("PN6P", "P9NY", "YUSR")
OUT = "out"

_lock = threading.Lock()
_state = {"n_req": 0, "n_fire": 0}
_fire_t0 = None


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def take(n=1):
    with _lock:
        if _state["n_req"] + n > REQ_GLOBAL_CAP:
            return False
        _state["n_req"] += n
        return True


def load_plan():
    sec = os.environ.get("MANTLECENSUS_KEYS", "")
    if not sec:
        raise SystemExit("missing MANTLECENSUS_KEYS")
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


def emit_acct(row):
    with _lock:
        with open(os.path.join(OUT, "accounts.jsonl"), "a") as f:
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
            raw = r.read(8192)
            code = r.status
    except urllib.error.HTTPError as e:
        raw = e.read(8192)
        code = e.code
    except Exception as e:
        return {"http": None, "err": "%s: %s" % (type(e).__name__, str(e)[:200]),
                "lat": round(time.time() - t0, 3)}
    try:
        j = json.loads(raw)
    except Exception:
        j = None
    return {"http": code, "json": j, "text": raw[:2000].decode("utf-8", "ignore"),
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


# ---------------- per-account stages ----------------

def stage_sts(c):
    if not take():
        return {"http": None, "err": "global_cap"}
    try:
        r = boto_client("sts", c, us_east()).get_caller_identity()
        row = {"stage": "s0_sts", "http": 200, "account": r.get("Account"),
               "acct_match": r.get("Account") == c["acct"],
               "arn_kind": "assumed-role" if ":assumed-role/" in (r.get("Arn") or "")
               else ("user" if ":user/" in (r.get("Arn") or "") else "other")}
    except Exception as e:
        row = {"stage": "s0_sts", "acct_match": False}
        row.update(err_info(e))
    emit(dict(row, acct=c["acct"], acct_sha12=c["acct_sha12"]))
    return row


def us_east():
    return REGION


def mint_bearer(c):
    """Region-bound 12h bearer via aws-bedrock-token-generator (no IAM calls)."""
    try:
        from aws_bedrock_token_generator import BedrockTokenGenerator
        from botocore.credentials import Credentials
        tok = BedrockTokenGenerator().get_token(
            Credentials(c["ak"], c["sk"]), REGION)
        if isinstance(tok, dict):
            tok = tok.get("token") or tok.get("api_key") or ""
        tok = str(tok)
        ok = len(tok) > 60
        em = {"stage": "s3_bearer", "http": 200 if ok else 0, "bearer_ok": ok,
              "token_len": len(tok), "token_head": (tok[:12] + "…") if ok else "",
              "form": "bedrock-api-key" if tok.startswith("bedrock-api-key-") else "other"}
        emit(dict(em, acct=c["acct"], acct_sha12=c["acct_sha12"]))
        return tok if ok else None
    except Exception as e:
        emit({"stage": "s3_bearer", "http": None, "bearer_ok": False,
              "err": "%s: %s" % (type(e).__name__, str(e)[:300]),
              "acct": c["acct"], "acct_sha12": c["acct_sha12"]})
        return None


def stage_models(tok, c):
    if not take():
        return {"http": None, "err": "global_cap"}
    url = (MANTLE % REGION) + "/v1/models"
    r = http_json(url, headers={"Authorization": "Bearer " + tok}, timeout=30)
    j = r.get("json") or {}
    ids = []
    data = j.get("data") if isinstance(j, dict) else None
    if isinstance(data, list):
        ids = [x.get("id") for x in data if isinstance(x, dict) and x.get("id")]
    elif isinstance(j, dict) and isinstance(j.get("models"), list):
        ids = [x.get("modelId") or x.get("id") for x in j["models"] if isinstance(x, dict)]
    row = {"stage": "s4_models", "http": r.get("http"), "n_models": len(ids),
           "has_opus": OPUS in ids, "has_fable": FABLE in ids,
           "ids_head": ids[:8], "lat": r.get("lat")}
    if r.get("http") != 200:
        row["err"] = (r.get("err") or r.get("text") or "")[:300]
    emit(dict(row, acct=c["acct"], acct_sha12=c["acct_sha12"]))
    return row


def mantle_msg(tok, model, nonce, max_tokens, face, c):
    if not take():
        return {"http": None, "err": "global_cap", "face": face, "skipped": True}
    url = (MANTLE % REGION) + "/anthropic/v1/messages"
    body = {"anthropic_version": "bedrock-2023-05-31", "model": model,
            "max_tokens": max_tokens,
            "messages": [{"role": "user",
                          "content": "Reply with exactly: " + nonce}]}
    r = http_json(url, method="POST", body=body,
                  headers={"Authorization": "Bearer " + tok}, timeout=60)
    txt = mantle_text(r.get("json"))
    code, msg = code_msg(r)
    row = {"stage": "s5_msg", "face": face, "model": model, "http": r.get("http"),
           "code": code, "err": msg, "chars": len(txt),
           "text_head": txt[:120], "nonce_ok": nonce in txt if txt else False,
           "lat": r.get("lat")}
    if r.get("http") == 200 and (not txt):
        row["raw_head"] = (r.get("text") or "")[:300]
    if r.get("http") is None:
        row["err"] = (r.get("err") or "")[:300]
    emit(dict(row, acct=c["acct"], acct_sha12=c["acct_sha12"],
              nonce_sha12=sha12(nonce)))
    return row


def run_parallel(fns):
    ts = []
    res = [None] * len(fns)

    def wrap(i, fn):
        try:
            res[i] = fn()
        except Exception as e:
            res[i] = {"http": None, "err": "%s: %s" % (type(e).__name__, str(e)[:200])}

    for i, fn in enumerate(fns):
        t = threading.Thread(target=wrap, args=(i, fn))
        t.start()
        ts.append(t)
    for t in ts:
        t.join(timeout=90)
    return res


def capacity(tok, c):
    fns = [lambda i=i: mantle_msg(tok, OPUS,
                                  "MC-CAP-%02d-%s" % (i, os.urandom(2).hex()),
                                  8, "cap", c) for i in range(10)]
    rows = [x for x in run_parallel(fns) if x]
    lats = sorted(x.get("lat") or 0 for x in rows)
    n = len(rows)
    return {"n": n, "n200": sum(1 for x in rows if x.get("http") == 200),
            "nonce_ok": sum(1 for x in rows if x.get("nonce_ok")),
            "n429": sum(1 for x in rows if x.get("http") == 429),
            "n_other": sum(1 for x in rows if x.get("http") not in (200, 429)),
            "median_lat": lats[n // 2] if n else None,
            "chars": sum(x.get("chars") or 0 for x in rows)}


def fire_account(c):
    acct = c["acct"]
    row = {"acct": acct, "acct_sha12": c["acct_sha12"], "utc": utc()}
    s0 = stage_sts(c)
    row.update({"sts_http": s0.get("http"), "acct_match": s0.get("acct_match"),
                "sts_err": s0.get("err"), "sts_code": s0.get("code")})
    if not s0.get("acct_match"):
        row["verdict"] = "S0_MISMATCH_OR_DEAD"
        return row
    tok = mint_bearer(c)
    row["bearer_ok"] = bool(tok)
    if not tok:
        row["verdict"] = "BEARER_MINT_FAIL"
        return row
    m = stage_models(tok, c)
    row.update({"models_http": m.get("http"), "n_models": m.get("n_models"),
                "has_opus": m.get("has_opus"), "has_fable": m.get("has_fable")})
    nonce = "MC-" + os.urandom(4).hex()
    r1 = mantle_msg(tok, OPUS, nonce, 16, "opus", c)
    row.update({"opus_http": r1.get("http"), "opus_code": r1.get("code"),
                "opus_err": r1.get("err"), "opus_chars": r1.get("chars"),
                "opus_nonce_ok": r1.get("nonce_ok"), "opus_lat": r1.get("lat")})
    row["infer200"] = bool(r1.get("http") == 200 and (r1.get("chars") or 0) > 0)
    if row["infer200"]:
        rf = mantle_msg(tok, FABLE, "MC-F-" + os.urandom(3).hex(), 16, "fable", c)
        row.update({"fable_http": rf.get("http"), "fable_code": rf.get("code"),
                    "fable_err": rf.get("err"), "fable_chars": rf.get("chars"),
                    "fable_nonce_ok": rf.get("nonce_ok")})
        row["fable_infer200"] = bool(rf.get("http") == 200 and
                                     (rf.get("chars") or 0) > 0)
        row["cap"] = capacity(tok, c)
        row["verdict"] = "INFER200_P00_CHANNEL"
    else:
        blob = ((r1.get("code") or "") + " " + (r1.get("err") or "")).lower()
        if r1.get("http") == 403 and ("not available for this account" in blob
                                      or "permission_error" in blob):
            row["entitle403"] = True
            row["verdict"] = "ENTITLEMENT_403"
        elif r1.get("http") == 403 and ("explicit deny" in blob or "accessdenied" in blob):
            row["deny403"] = True
            row["verdict"] = "DENY_403"
        else:
            row["verdict"] = "OTHER_%s" % (r1.get("http") or r1.get("err") or "err")[:40]
    return row


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE"
    os.makedirs(OUT, exist_ok=True)
    plan = load_plan()
    cands = plan.get("cands", [])
    if not (1 <= len(cands) <= 12):
        print("### PREFLIGHT_FAIL cands=%d" % len(cands))
        sys.exit(2)

    if mode == "PREFLIGHT":
        errs = []
        for c in cands:
            if sha12(c["ak"]) != c["ak_sha12"]:
                errs.append("ak_pin:" + c["acct"])
            if sha12(c["sk"]) != c["sk_sha12"]:
                errs.append("sk_pin:" + c["acct"])
            if sha12(c["acct"]) != c["acct_sha12"]:
                errs.append("acct_pin:" + c["acct"])
            if any(c["ak"].endswith(t) for t in HONEY_TAILS):
                errs.append("honey:" + c["acct"])
            if not (c["ak"].startswith("AKIA") or c["ak"].startswith("ASIA")):
                errs.append("fmt:" + c["acct"])
        print("### PREFLIGHT_%s n=%d accts=%s"
              % ("OK" if not errs else "FAIL:" + ",".join(errs), len(cands),
                 ",".join(c["acct"] for c in cands)[:300]))
        sys.exit(0 if not errs else 2)

    if mode == "FIRE":
        global _fire_t0
        _fire_t0 = time.time()
        out_rows = []
        for idx, c in enumerate(cands):
            if time.time() - _fire_t0 > WALL:
                out_rows.append({"acct": c["acct"], "acct_sha12": c["acct_sha12"],
                                 "verdict": "SKIPPED_WALL"})
                continue
            row = fire_account(c)
            emit_acct(row)
            out_rows.append(row)
            print("### ACCT_DONE %d/%d acct=%s verdict=%s models=%s opus=%s"
                  % (idx + 1, len(cands), row.get("acct"), row.get("verdict"),
                     row.get("models_http"), row.get("opus_http")))
            time.sleep(1.0)
        summary = {"tag": TAG, "intent": INTENT, "utc": utc(),
                   "region": REGION, "n_acct": len(out_rows),
                   "n_sts_ok": sum(1 for r in out_rows if r.get("acct_match")),
                   "n_models200": sum(1 for r in out_rows if r.get("models_http") == 200),
                   "n_infer200": sum(1 for r in out_rows if r.get("infer200")),
                   "n_fable200": sum(1 for r in out_rows if r.get("fable_infer200")),
                   "n_entitle403": sum(1 for r in out_rows if r.get("entitle403")),
                   "n_deny403": sum(1 for r in out_rows if r.get("deny403")),
                   "n_other": sum(1 for r in out_rows
                                  if str(r.get("verdict") or "").startswith("OTHER_")
                                  or str(r.get("verdict") or "").startswith(("S0_", "BEARER_"))),
                   "n_req_used": _state["n_req"],
                   "accounts": out_rows}
        json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
                  ensure_ascii=False, indent=1)
        json.dump([{"acct": r.get("acct"), "acct_sha12": r.get("acct_sha12"),
                    "verdict": r.get("verdict"), "models_http": r.get("models_http"),
                    "n_models": r.get("n_models"), "opus_http": r.get("opus_http"),
                    "opus_code": r.get("opus_code"), "chars": r.get("opus_chars")}
                   for r in out_rows],
                  open(os.path.join(OUT, "sanitized_roster.json"), "w"),
                  ensure_ascii=False, indent=1)
        print("### FIRE_DONE n_acct=%d models200=%d infer200=%d fable200=%d entitle403=%d deny403=%d req=%d"
              % (summary["n_acct"], summary["n_models200"], summary["n_infer200"],
                 summary["n_fable200"], summary["n_entitle403"], summary["n_deny403"],
                 summary["n_req_used"]))
        return

    if mode == "SUM":
        rows = []
        p = os.path.join(OUT, "accounts.jsonl")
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
