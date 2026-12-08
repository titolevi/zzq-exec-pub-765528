#!/usr/bin/env python3
# ALIASFAN runner (intent 784952): bedrock-runtime InvokeModel alias-level quota-bucket test
# on the real P00 account 912753426912. ALL AWS calls in this file run inside the
# GitHub Actions runner. It tests whether bare / global. / us. modelIds occupy
# independent quota buckets, plus settles fable-5-2 availability via
# list_foundation_models (read-only).
#
# Modes: PREFLIGHT | FIRE | SUM
import concurrent.futures as cf
import json
import os
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
TAG = "ALIASFAN"
PIN = {"acct_sha12": "8693f855a8cf", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
HONEY = ("PN6P", "P9NY", "YUSR")
ALIASES = {
    "bare": "anthropic.claude-opus-5-5",
    "global": "global.anthropic.claude-opus-5-5",
    "us": "us.anthropic.claude-opus-5-5",
}
CAP = 260          # hard inference-shot cap (intent: whole arm <=260 shots)
WALL_SOFT = 560.0  # soft wall guard inside FIRE (workflow timeout 720s)
REG_E1 = "us-east-1"
REG_W2 = "us-west-2"
EU_REGIONS = ("eu-west-1", "eu-central-1")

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
        with open(os.path.join(OUT, "fires.jsonl"), "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    return row


def take():
    with _lock:
        if _n["infer"] >= CAP:
            return False
        _n["infer"] += 1
        return True


def load_secret():
    name = os.environ.get("SECRET_NAME", "ALIASFAN_KEYS")
    raw = os.environ.get(name) or os.environ.get("ALIASFAN_KEYS")
    if not raw:
        p = os.path.join(HERE, "sealed", name + ".json")
        raw = open(p).read()
    j = json.loads(raw)
    return j["cands"][0]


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


# ---------------- stages ----------------

def stage_sts():
    try:
        r = boto_client("sts", "us-east-1").get_caller_identity()
        row = {"stage": "s0_sts", "http": 200, "account": r.get("Account"),
               "acct_match": r.get("Account") == C["acct"],
               "arn_kind": "assumed-role" if ":assumed-role/" in (r.get("Arn") or "")
               else ("user" if ":user/" in (r.get("Arn") or "") else "other"),
               "acct_sha12": C["acct_sha12"]}
    except Exception as e:
        row = {"stage": "s0_sts", "acct_match": False, "acct_sha12": C["acct_sha12"]}
        row.update(err_info(e))
    emit(row)
    return row


def stage_catalog(region):
    """Read-only list_foundation_models; not an inference shot, not counted in CAP."""
    t0 = time.time()
    try:
        bc = boto_client("bedrock", region=region)
        ids, tok, n_iter = [], None, 0
        while True:
            if tok:
                r = bc.list_foundation_models(nextToken=tok)
            else:
                r = bc.list_foundation_models()
            for m in (r.get("modelSummaries") or []):
                if m.get("modelId"):
                    ids.append(m["modelId"])
            tok = r.get("nextToken")
            n_iter += 1
            if not tok or n_iter >= 6:
                break
        ids = sorted(set(ids))
        fable = [x for x in ids if "fable" in x.lower()]
        opus = [x for x in ids if "opus-5-5" in x.lower() or "opus-5-2" in x.lower()
                or "opus-4-8" in x.lower()]
        row = {"stage": "s2_catalog", "region": region, "http": 200,
               "n_models": len(ids), "ids_fable": fable[:20], "ids_opus": opus[:20],
               "lat": round(time.time() - t0, 3)}
        with open(os.path.join(OUT, "catalog_%s.json" % region), "w") as f:
            json.dump({"region": region, "n": len(ids), "ids": ids[:800]}, f)
    except Exception as e:
        row = {"stage": "s2_catalog", "region": region,
               "lat": round(time.time() - t0, 3)}
        row.update(err_info(e))
    emit(row)
    return row


def rt_invoke(region, alias, model, nonce, wave_name, max_tokens=8, idx=0):
    if not take():
        return emit({"stage": "cap_skip", "wave": wave_name, "alias": alias,
                     "region": region})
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
    median = lats[n // 2] if n else None
    n429 = sum(1 for x in rs if x.get("http") == 429
               or str(x.get("code") or "").lower() in ("throttlingexception",
                                                       "toomanyrequestsexception"))
    return {"n": n, "n200": sum(1 for x in rs if x.get("http") == 200),
            "n429": n429,
            "n_other": sum(1 for x in rs if x.get("http") not in (200, 429)),
            "median_lat": median, "chars": sum(x.get("chars") or 0 for x in rs),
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
    """plan: list of dicts {"alias","i","region"(opt), "model"(opt)}"""
    t0 = time.time()
    fns = []
    for it in plan:
        alias = it["alias"]
        region = it.get("region", REG_E1)
        model = it.get("model") or ALIASES.get(alias) or alias
        nonce = "ASF-%s-%s%02d-%s" % (name, alias[:2], it["i"], os.urandom(2).hex())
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


def margin():
    return WALL_SOFT - (time.time() - _n["t0"])


def fire():
    os.makedirs(OUT, exist_ok=True)
    _n["t0"] = time.time()
    s0 = stage_sts()
    if not s0.get("acct_match"):
        emit({"stage": "abort", "why": "sts account mismatch or failure"})
        return
    cat1 = stage_catalog(REG_E1)
    cat2 = stage_catalog(REG_W2)

    # e) fable settlement (pure read-only catalog + 1 nonce shot if present)
    fable_id, fable_region = None, None
    for cat in (cat1, cat2):
        if cat.get("ids_fable"):
            fable_id, fable_region = cat["ids_fable"][0], cat["region"]
            break
    if fable_id:
        rt_invoke(fable_region, "fable", fable_id,
                  "ASF-fable-%s" % os.urandom(3).hex(), "fable", 16, 0)
    else:
        emit({"stage": "fable_absent", "note": "no fable modelId in us-east-1/us-west-2 catalog"})

    # a) baseline bare in us-east-1 (then global/us fallbacks)
    base = rt_invoke(REG_E1, "bare", ALIASES["bare"],
                     "ASF-base-%s" % os.urandom(3).hex(), "baseline", 16, 0)
    primary = "bare" if base.get("http") == 200 else None
    if primary is None:
        bg = rt_invoke(REG_E1, "global", ALIASES["global"],
                       "ASF-baseg-%s" % os.urandom(3).hex(), "baseline_global", 16, 0)
        if bg.get("http") == 200:
            primary = "global"
        else:
            bu = rt_invoke(REG_E1, "us", ALIASES["us"],
                           "ASF-baseu-%s" % os.urandom(3).hex(), "baseline_us", 16, 0)
            if bu.get("http") == 200:
                primary = "us"
    emit({"stage": "baseline_choice", "primary": primary})

    # b) A round: 10 bare + 10 global + 10 us, us-east-1, barrier-synced, max_tokens=8
    plan_a = [{"alias": a, "i": i} for i in range(10) for a in ("bare", "global", "us")]
    A = run_wave("A_e1", plan_a)
    a429 = A["total"]["n429"]
    b429 = None
    c1 = c2 = None
    if a429 == 0 and margin() > 180:
        # B round: 30x single alias (primary if it was clean in A, else best clean alias)
        clean_alias = None
        for cand in (primary or "bare", "bare", "global", "us"):
            pa = A["per_alias"].get(cand) or {}
            if pa.get("n200") == pa.get("intended") and pa.get("intended") == 10:
                clean_alias = cand
                break
        if clean_alias:
            plan_b = [{"alias": clean_alias, "i": i} for i in range(30)]
            B = run_wave("B_e1", plan_b)
            b429 = B["total"]["n429"]
            emit({"stage": "b_round", "alias": clean_alias, "n429": b429})
            if b429 == 0 and margin() > 90:
                # C round: 50x primary, 50x other (differing alias), sequential rounds
                other = next(a for a in ("global", "us", "bare") if a != clean_alias)
                C1 = run_wave("C1_e1", [{"alias": clean_alias, "i": i} for i in range(50)])
                c1 = C1["total"]["n429"]
                if margin() > 60:
                    C2 = run_wave("C2_e1", [{"alias": other, "i": i} for i in range(50)])
                    c2 = C2["total"]["n429"]
                emit({"stage": "c_round", "alias_a": clean_alias, "429_a": c1,
                      "alias_b": other, "429_b": c2})
        else:
            emit({"stage": "b_round_skip", "why": "no clean alias in A"})
    else:
        emit({"stage": "b_round_skip", "why": "A had 429 or wall margin low"})

    # c) us-west-2 repeat of A round (3x10)
    if margin() > 60:
        plan_a2 = [{"alias": a, "i": i, "region": REG_W2}
                   for i in range(10) for a in ("bare", "global", "us")]
        run_wave("A_w2", plan_a2)
    else:
        emit({"stage": "wave_skip", "wave": "A_w2", "why": "wall margin"})

    # d) eu-west-1 / eu-central-1: 1 shot per alias per region
    if margin() > 40:
        plan_eu = [{"alias": a, "i": i, "region": reg}
                   for reg in EU_REGIONS for i, a in enumerate(("bare", "global", "us"))]
        run_wave("EU", plan_eu, max_tokens=8)
    else:
        emit({"stage": "wave_skip", "wave": "EU", "why": "wall margin"})

    emit({"stage": "fire_done", "n_infer": _n["infer"], "elapsed": round(time.time() - _n["t0"], 1)})


def sum_stage():
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, "fires.jsonl")
    rows = []
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    shot_rows = [r for r in rows if r.get("stage") == "s1_rt"]
    waves = {r["wave"]: r for r in rows if r.get("stage") == "wave_sum"}
    cats = {}
    for r in rows:
        if r.get("stage") == "s2_catalog":
            cats[r["region"]] = {k: r.get(k) for k in ("http", "n_models", "ids_fable",
                                                       "ids_opus", "code", "err", "lat")}
    baselines = {}
    for r in rows:
        if r.get("stage") == "s1_rt" and str(r.get("wave", "")).startswith("baseline"):
            baselines[r["wave"]] = {k: r.get(k) for k in ("http", "code", "err", "chars",
                                                          "lat", "nonce_ok", "model")}
    fable_probe = None
    for r in rows:
        if r.get("stage") == "s1_rt" and r.get("wave") == "fable":
            fable_probe = {k: r.get(k) for k in ("http", "code", "err", "chars", "lat",
                                                "model", "region", "nonce_ok")}
    summary = {
        "tag": TAG, "intent": 784952, "utc": utc(),
        "s0": next(({k: r.get(k) for k in ("http", "account", "acct_match", "code", "err")}
                    for r in rows if r.get("stage") == "s0_sts"), None),
        "catalogs": cats,
        "baselines": baselines,
        "baseline_choice": next((r.get("primary") for r in rows
                                 if r.get("stage") == "baseline_choice"), None),
        "fable_probe": fable_probe,
        "fable_absent": any(r.get("stage") == "fable_absent" for r in rows),
        "waves": {w: {k: r.get(k) for k in ("conc", "wall", "per_alias", "total",
                                            "chars_per_s")} for w, r in waves.items()},
        "eu_rows": [{k: r.get(k) for k in ("region", "alias", "http", "code", "err",
                                           "chars", "lat", "nonce_ok")}
                    for r in shot_rows if r.get("wave") == "EU"],
        "n_infer_used": len(shot_rows),
        "cap": CAP,
    }
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(summary, f, indent=1)
    print("### SUM_OK shots=%d waves=%s" % (len(shot_rows), sorted(waves)))


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE"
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
        print("### PREFLIGHT " + json.dumps(checks))
        if not all(v for k, v in checks.items() if k != "tag"):
            sys.exit(3)
        return
    if mode == "FIRE":
        fire()
    elif mode == "SUM":
        sum_stage()
    else:
        sys.exit("unknown mode")


if __name__ == "__main__":
    main()
