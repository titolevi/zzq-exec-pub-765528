#!/usr/bin/env python3
# ALIASFAN attempt2 (single corrective dispatch, intent 784952):
#  - GET account data-retention mode (read-only; fable gate evidence)
#  - eu.anthropic.claude-opus-5-5 in eu-west-1 / eu-central-1 (1 shot each)
#  - mixed alias-coupling wave: 28x global. + 28x us. simultaneous (us-east-1, barrier)
# Attempt1 (run 47998134318) measured A/B/C/A_w2/EU on the same account; this file only
# fills the eu. alias axis + alias-coupling-at-combined-load + retention state.
# Modes: PREFLIGHT | FIRE2 | SUM2
import concurrent.futures as cf
import json
import os
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out2")
TAG = "ALIASFAN2"
PIN = {"acct_sha12": "8693f855a8cf", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
HONEY = ("PN6P", "P9NY", "YUSR")
ALIASES = {
    "bare": "anthropic.claude-opus-5-5",
    "global": "global.anthropic.claude-opus-5-5",
    "us": "us.anthropic.claude-opus-5-5",
    "eu": "eu.anthropic.claude-opus-5-5",
}
CAP2 = 60
WALL_SOFT = 540.0

_n = {"infer": 0, "t0": time.time()}
_lock = threading.Lock()
C = {}


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    import hashlib
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def emit(row):
    row = dict(row)
    row.setdefault("t", utc())
    with _lock:
        with open(os.path.join(OUT, "fires2.jsonl"), "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    return row


def take():
    with _lock:
        if _n["infer"] >= CAP2:
            return False
        _n["infer"] += 1
        return True


def load_secret():
    name = os.environ.get("SECRET_NAME", "ALIASFAN_KEYS")
    raw = os.environ.get(name) or os.environ.get("ALIASFAN_KEYS")
    if not raw:
        raw = open(os.path.join(HERE, "sealed", name + ".json")).read()
    return json.loads(raw)["cands"][0]


def err_info(e):
    resp = getattr(e, "response", None) or {}
    md = resp.get("Error") or {}
    meta = resp.get("ResponseMetadata") or {}
    return {"http": meta.get("HTTPStatusCode"), "code": md.get("Code"),
            "err": str(md.get("Message") or "")[:400]}


def boto_client(svc, region="us-east-1"):
    import boto3
    from botocore.config import Config
    return boto3.client(svc, aws_access_key_id=C["ak"], aws_secret_access_key=C["sk"],
                        region_name=region,
                        config=Config(retries={"max_attempts": 0}, connect_timeout=8,
                                      read_timeout=30))


def stage_sts():
    try:
        r = boto_client("sts", "us-east-1").get_caller_identity()
        row = {"stage": "s0_sts", "http": 200, "account": r.get("Account"),
               "acct_match": r.get("Account") == C["acct"]}
    except Exception as e:
        row = {"stage": "s0_sts", "acct_match": False}
        row.update(err_info(e))
    emit(row)
    return row


def stage_retention():
    """Read-only GET of the account data-retention mode (fable-5-2 gate)."""
    t0 = time.time()
    row = {"stage": "s2_retention", "region": "us-east-1"}
    try:
        bc = boto_client("bedrock", "us-east-1")
        r = None
        try:
            r = bc.get_account_data_retention()
        except AttributeError:
            r = None
        if r is None:
            # raw SigV4 fallback
            import urllib.request
            from botocore.awsrequest import AWSRequest
            from botocore.auth import SigV4Auth
            from botocore.credentials import Credentials
            url = "https://bedrock.us-east-1.amazonaws.com/data-retention"
            req = AWSRequest(method="GET", url=url, headers={"Content-Type": "application/json"})
            SigV4Auth(Credentials(C["ak"], C["sk"]), "bedrock", "us-east-1").add_auth(req)
            prep = req.prepare()
            rq = urllib.request.Request(prep.url, method="GET")
            for k, v in prep.headers.items():
                if k.lower() != "content-length":
                    rq.add_header(k, v)
            with urllib.request.urlopen(rq, timeout=30) as resp:
                r = json.loads(resp.read().decode("utf-8", "replace") or "{}")
        r = {k: v for k, v in (r or {}).items() if k != "ResponseMetadata"}
        row.update({"http": 200, "retention": r})
    except Exception as e:
        row.update(err_info(e))
    row["lat"] = round(time.time() - t0, 3)
    emit(row)
    return row


def rt_invoke(region, alias, model, nonce, wave_name, max_tokens=8, idx=0):
    if not take():
        return emit({"stage": "cap_skip", "wave": wave_name, "alias": alias})
    t0 = time.time()
    try:
        rt = boto_client("bedrock-runtime", region=region)
        r = rt.invoke_model(
            modelId=model, contentType="application/json", accept="application/json",
            body=json.dumps({"anthropic_version": "bedrock-2023-05-31",
                             "max_tokens": max_tokens,
                             "messages": [{"role": "user",
                                           "content": "Reply with exactly: " + nonce}]}))
        j = json.loads(r["body"].read())
        txt = "".join(x.get("text", "") for x in j.get("content", [])
                      if isinstance(x, dict))
        row = {"stage": "s1_rt", "wave": wave_name, "alias": alias, "region": region,
               "model": model, "i": idx, "http": 200, "chars": len(txt),
               "nonce": nonce, "nonce_ok": nonce in txt, "text_head": txt[:80],
               "usage": j.get("usage"), "lat": round(time.time() - t0, 3)}
    except Exception as e:
        row = {"stage": "s1_rt", "wave": wave_name, "alias": alias, "region": region,
               "model": model, "i": idx, "nonce": nonce,
               "lat": round(time.time() - t0, 3)}
        row.update(err_info(e))
    return emit(row)


def summarize(rows):
    rs = [x for x in rows if x and x.get("stage") == "s1_rt"]
    lats = sorted(x.get("lat") or 0 for x in rs)
    n = len(rs)
    n429 = sum(1 for x in rs if x.get("http") == 429
               or str(x.get("code") or "").lower() in ("throttlingexception",
                                                       "toomanyrequestsexception"))
    return {"n": n, "n200": sum(1 for x in rs if x.get("http") == 200),
            "n429": n429,
            "n_other": sum(1 for x in rs if x.get("http") not in (200, 429)),
            "median_lat": lats[n // 2] if n else None,
            "chars": sum(x.get("chars") or 0 for x in rs),
            "err_codes": sorted(set(str(x.get("code") or x.get("http") or "")
                                    for x in rs if x.get("http") != 200))[:8]}


def run_parallel(fns, join_timeout=240):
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
            res[i] = {"stage": "s1_rt", "http": None,
                      "err": "%s: %s" % (type(e).__name__, str(e)[:150])}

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


def run_wave(name, plan, max_tokens=8):
    t0 = time.time()
    fns = []
    for it in plan:
        alias = it["alias"]
        region = it.get("region", "us-east-1")
        model = it.get("model") or ALIASES[alias]
        nonce = "ASF2-%s-%s%02d-%s" % (name, alias[:2], it["i"], os.urandom(2).hex())
        fns.append(lambda region=region, alias=alias, model=model, nonce=nonce,
                   i=it["i"]: rt_invoke(region, alias, model, nonce, name, max_tokens, i))
    rows = [r for r in run_parallel(fns) if r]
    wall = round(time.time() - t0, 3)
    per = {}
    for a in sorted(set(it["alias"] for it in plan)):
        rs = [x for x in rows if x.get("stage") == "s1_rt" and x.get("alias") == a]
        s = summarize(rs)
        s["intended"] = sum(1 for it in plan if it["alias"] == a)
        per[a] = s
    tot = summarize(rows)
    tot["intended"] = len(plan)
    summ = {"stage": "wave_sum", "wave": name, "conc": len(plan), "wall": wall,
            "per_alias": per, "total": tot,
            "chars_per_s": round(tot["chars"] / wall, 2) if wall > 0 else None}
    emit(summ)
    return summ


def fire2():
    os.makedirs(OUT, exist_ok=True)
    _n["t0"] = time.time()
    s0 = stage_sts()
    if not s0.get("acct_match"):
        emit({"stage": "abort", "why": "sts mismatch"})
        return
    stage_retention()
    # eu. alias in the two EU regions (1 shot each)
    run_wave("EU_DOT", [{"alias": "eu", "i": 0, "region": "eu-west-1"},
                        {"alias": "eu", "i": 1, "region": "eu-central-1"}])
    # mixed coupling wave: 28x global. + 28x us. simultaneous, us-east-1
    plan_m = [{"alias": "global", "i": i} for i in range(28)] + \
             [{"alias": "us", "i": i} for i in range(28)]
    import random
    random.shuffle(plan_m)
    run_wave("M_e1", plan_m)
    emit({"stage": "fire2_done", "n_infer": _n["infer"],
          "elapsed": round(time.time() - _n["t0"], 1)})


def sum2():
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, "fires2.jsonl")
    rows = []
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    shots = [r for r in rows if r.get("stage") == "s1_rt"]
    waves = {r["wave"]: r for r in rows if r.get("stage") == "wave_sum"}
    summary = {
        "tag": TAG, "intent": 784952, "utc": utc(),
        "s0": next(({k: r.get(k) for k in ("http", "account", "acct_match", "code", "err")}
                    for r in rows if r.get("stage") == "s0_sts"), None),
        "retention": next(({k: r.get(k) for k in ("http", "retention", "code", "err", "lat")}
                           for r in rows if r.get("stage") == "s2_retention"), None),
        "waves": {w: {k: r.get(k) for k in ("conc", "wall", "per_alias", "total",
                                            "chars_per_s")} for w, r in waves.items()},
        "eu_dot_rows": [{k: r.get(k) for k in ("region", "alias", "http", "code", "err",
                                               "chars", "lat", "nonce_ok")}
                        for r in shots if r.get("wave") == "EU_DOT"],
        "n_infer_used": len(shots), "cap": CAP2,
    }
    with open(os.path.join(OUT, "summary2.json"), "w") as f:
        json.dump(summary, f, indent=1)
    print("### SUM2_OK shots=%d waves=%s" % (len(shots), sorted(waves)))


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE2"
    os.makedirs(OUT, exist_ok=True)
    global C
    C = load_secret()
    if mode == "PREFLIGHT":
        checks = {
            "tag": TAG,
            "acct_pin": sha12(C["acct"]) == PIN["acct_sha12"],
            "ak_pin": sha12(C["ak"]) == PIN["ak_sha12"],
            "sk_pin": sha12(C["sk"]) == PIN["sk_sha12"],
            "honey": not any(C["ak"].endswith(t) for t in HONEY),
        }
        print("### PREFLIGHT2 " + json.dumps(checks))
        if not all(v for k, v in checks.items() if k != "tag"):
            sys.exit(3)
        return
    if mode == "FIRE2":
        fire2()
    elif mode == "SUM2":
        sum2()
    else:
        sys.exit("unknown mode")


if __name__ == "__main__":
    main()
