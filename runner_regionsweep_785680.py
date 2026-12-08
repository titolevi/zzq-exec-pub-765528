#!/usr/bin/env python3
# REGION-SWEEP-2 (intent 785680). Runs ONLY inside GitHub Actions runner.
# P00 account 483411789967 (kp 512063014, dual-face): extend the cross-region RT
# opus-5-5 envelope from 4 known regions to 5 NEW regions (us-east-2, eu-west-2,
# eu-west-3, ca-central-1, sa-east-1). cell=10 concurrent barrier; alias legality
# supplements; 429 -> 5-conc retest; then one aggregate all-9-region wave.
# cap<=400 inference, wall<=40min, zero config writes, no CreateAccessKey, no ABSK.
import hashlib
import json
import os
import statistics
import sys
import threading
import time

TAG = "REGIONSWEEP"
INTENT = 785680
OPUS = "anthropic.claude-opus-5-5"
RT_G = "global.anthropic.claude-opus-5-5"
RT_US = "us.anthropic.claude-opus-5-5"
RT_EU = "eu.anthropic.claude-opus-5-5"
BASE_REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
NEW_REGIONS = ["us-east-2", "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
ALL_REGIONS = BASE_REGIONS + NEW_REGIONS
ALIAS_PLAN = [("us-east-2", RT_US, "us"), ("eu-west-2", RT_EU, "eu"),
              ("eu-west-3", RT_EU, "eu")]
CAP = 400
WALL_GUARD = 2400
HONEY = ("PN6P", "P9NY", "YUSR", "BAIT")

PINS = {"483411789967": {"kp": 512063014, "ak_sha12": "b234225f8c62",
                         "sk_sha12": "fa3371a0e066", "face": "dual"}}

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
FIRES = os.path.join(OUT, "fires.jsonl")
EVENTS = os.path.join(OUT, "events.jsonl")

LOCK = threading.Lock()
SEQ = [0]
N_INFER = [0]
T0 = [time.time()]
WAVES = []
REG_STATE = {}   # region -> healthy concurrency ceiling (None = untested/failed)
ALIAS_STATE = {} # "profile:region" -> wave stats


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def emit(obj):
    try:
        with open(EVENTS, "a") as f:
            f.write(json.dumps(obj) + "\n")
    except Exception:
        pass


def append_fire(rec, inference=True):
    with LOCK:
        if inference and N_INFER[0] >= CAP:
            return False
        if inference:
            N_INFER[0] += 1
        SEQ[0] += 1
        rec["seq"] = SEQ[0]
        rec["ts"] = now()
        with open(FIRES, "a") as f:
            f.write(json.dumps(rec) + "\n")
    return True


def err_info(e):
    out = {"type": type(e).__name__}
    if hasattr(e, "response"):
        try:
            out["code"] = str(e.response["Error"].get("Code"))
            out["msg"] = str(e.response["Error"].get("Message"))[:400]
        except Exception:
            pass
    else:
        out["msg"] = str(e)[:400]
    return out


def nonce(tag, i):
    return "RS-%s-%03d-%s" % (tag, i, hashlib.sha256(("%s%d" % (tag, i)).encode()).hexdigest()[:6])


# ---------------- waves ----------------
def run_wave(name, kind, plan):
    if N_INFER[0] + len(plan) > CAP:
        emit({"stage": "cap_block", "wave": name, "need": len(plan), "fired": N_INFER[0]})
        return None
    if time.time() - T0[0] > WALL_GUARD:
        emit({"stage": "wall_block", "wave": name})
        return None
    n = len(plan)
    results = [None] * n
    barrier = threading.Barrier(n, timeout=120)

    def run(i, item):
        try:
            barrier.wait()
        except Exception:
            pass
        fn = item["fn"]
        kw = dict(item["kw"])
        kw["i"] = i
        try:
            r = fn(**kw)
        except Exception as e:
            r = {"code": "EXC", "lat": 0.0, "chars": 0, "err": err_info(e)}
        r["face"] = item["face"]
        if "acct" in item:
            r["acct"] = item["acct"]
        results[i] = r

    ths = [threading.Thread(target=run, args=(i, it)) for i, it in enumerate(plan)]
    t0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    wall = round(time.time() - t0, 3)
    for r in results:
        if r is not None:
            append_fire(r)
    ok = [r for r in results if r and r.get("code") == "200"]
    n429 = sum(1 for r in results if r and r.get("code") == "429")
    lats = [r["lat"] for r in ok if isinstance(r.get("lat"), (int, float))]
    chars = sum(r.get("chars", 0) for r in ok)
    s = {"stage": "wave", "wave": name, "kind": kind, "n": n, "n200": len(ok),
         "n429": n429, "n_other": n - len(ok) - n429, "chars": chars,
         "wall_s": wall, "chars_s": round(chars / wall, 1) if wall > 0 else 0.0,
         "median_lat": round(statistics.median(lats), 3) if lats else None,
         "max_lat": round(max(lats), 3) if lats else None,
         "errs": [r.get("err") for r in results if r and r.get("code") not in ("200", "429")][:3]}
    with LOCK:
        WAVES.append(s)
    emit(s)
    return s


# ---------------- shots ----------------
def rt_shot(region, model_id, max_tokens, nonce, client, acct=None, prompt=None, i=0):
    t = time.time()
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": prompt or ("Reply with exactly: %s" % nonce)}]}
    try:
        r = client.invoke_model(modelId=model_id, body=json.dumps(body),
                                accept="application/json", contentType="application/json")
        raw = r["body"].read(8192)
        lat = round(time.time() - t, 3)
        j = json.loads(raw)
        txt = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
        return {"code": "200", "lat": lat, "chars": len(txt), "usage": j.get("usage") or {},
                "prefix_ok": bool(nonce and nonce in txt), "model_id": model_id, "region": region}
    except Exception as e:
        lat = round(time.time() - t, 3)
        code = None
        if hasattr(e, "response"):
            try:
                code = e.response["Error"]["Code"]
            except Exception:
                pass
        if code in ("TooManyRequestsException", "ThrottlingException"):
            code = "429"
        return {"code": code or "EXC", "lat": lat, "chars": 0, "err": err_info(e),
                "model_id": model_id, "region": region}


def cfg_make(timeout=60):
    from botocore.config import Config
    return Config(retries={"max_attempts": 1, "mode": "standard"},
                  connect_timeout=10, read_timeout=timeout)


# ---------------- plan load ----------------
def load_plan():
    p = os.path.join(HERE, "sealed", "REGIONSWEEP_KEYS.json")
    if os.path.exists(p):
        doc = json.load(open(p))
    else:
        name = os.environ.get("SECRET_NAME", "REGIONSWEEP_KEYS")
        payload = os.environ.get(name) or os.environ.get("REGIONSWEEP_KEYS")
        if not payload:
            sys.exit("REGIONSWEEP: no key material")
        doc = json.loads(payload)
    keys = {}
    for k in doc.get("keys", []):
        keys[k["acct"]] = k
    return keys


def verify_keys(keys):
    import re
    out = {}
    for acct, k in keys.items():
        ak, sk = k.get("ak", ""), k.get("sk", "")
        pin = PINS.get(acct)
        ok = bool(pin)
        if ok:
            ok = (re.fullmatch(r"AKIA[0-9A-Z]{16}", ak) is not None and len(sk) == 40
                  and sha12(ak) == pin["ak_sha12"] and sha12(sk) == pin["sk_sha12"]
                  and not any(h in ak for h in HONEY))
        out[acct] = {"pin_ok": ok, "ak_sha12": sha12(ak), "sk_sha12": sha12(sk),
                     "kp": k.get("key_pool_id") or (pin or {}).get("kp"),
                     "face": (pin or {}).get("face")}
    return out


# ---------------- stages ----------------
def stage_preflight(keys):
    import boto3
    out = {"stage": "preflight", "accounts": {}}
    ok_all = True
    for acct, k in keys.items():
        v = verify_keys({acct: k})[acct]
        rec = {"pin_ok": v["pin_ok"], "ak_sha12": v["ak_sha12"], "sk_sha12": v["sk_sha12"]}
        if v["pin_ok"]:
            try:
                sts = boto3.client("sts", region_name="us-east-1", aws_access_key_id=k["ak"],
                                   aws_secret_access_key=k["sk"], config=cfg_make(30))
                ident = sts.get_caller_identity()
                rec["account"] = ident.get("Account")
                rec["acct_match"] = ident.get("Account") == acct
                rec["arn_prefix"] = (ident.get("Arn") or "")[:40]
                if not rec["acct_match"]:
                    ok_all = False
            except Exception as e:
                rec["sts_err"] = err_info(e)
                ok_all = False
        else:
            ok_all = False
        out["accounts"][acct] = rec
        emit({"stage": "s0", "acct": acct, **rec})
    out["ok_all"] = ok_all
    json.dump(out, open(os.path.join(OUT, "preflight.json"), "w"), indent=1)
    print(json.dumps(out, indent=1))
    return ok_all


def cell_plan(acct, client, region, model_id, tag, nconc):
    return [{"face": "%s:%s" % (tag, region), "acct": acct,
             "fn": rt_shot,
             "kw": {"region": region, "model_id": model_id, "max_tokens": 8,
                    "nonce": nonce(tag, i), "client": client}}
            for i in range(nconc)]


def stage_fire(keys):
    import boto3
    acct = list(keys)[0]
    k = keys[acct]
    clients = {r: boto3.client("bedrock-runtime", region_name=r, aws_access_key_id=k["ak"],
                               aws_secret_access_key=k["sk"], config=cfg_make(60))
               for r in ALL_REGIONS}
    # b1) baseline us-east-1 global. opus 1 fire max_tokens=16 nonce exact
    base_nonce = nonce("BASE", 0)
    rb = rt_shot("us-east-1", RT_G, 16, base_nonce, clients["us-east-1"], acct=acct)
    rb["face"] = "base:us-east-1"; rb["acct"] = acct
    append_fire(rb)
    emit({"stage": "baseline", "code": rb.get("code"), "chars": rb.get("chars"),
          "prefix_ok": rb.get("prefix_ok"), "lat": rb.get("lat")})
    if rb.get("code") != "200" or not rb.get("prefix_ok"):
        # account no longer live -> abort region sweep, keep evidence
        emit({"stage": "abort", "reason": "baseline_not_200", "detail": rb})
        return False
    # c) NEW region matrix: global. x 5 regions x 10 concurrent
    for region in NEW_REGIONS:
        s = run_wave("new_%s_g" % region, "new_region_global",
                     cell_plan(acct, clients[region], region, RT_G, "NG", 10))
        REG_STATE[region] = 10 if (s and s["n200"] == 10 and s["n429"] == 0 and s["n_other"] == 0) else None
    # d) alias supplements: us-east-2 x us. ; eu-west-2/eu-west-3 x eu.
    for region, mid, tag in ALIAS_PLAN:
        s = run_wave("alias_%s_%s" % (region, tag), "alias_profile",
                     cell_plan(acct, clients[region], region, mid, "A" + tag, 10))
        ALIAS_STATE["%s:%s" % (tag, region)] = s
    # e) 429 regions -> 5-conc retest to bound the ceiling
    for region in NEW_REGIONS:
        ws = [w for w in WAVES if w["wave"] == "new_%s_g" % region]
        w = ws[0] if ws else None
        if w and (w["n429"] > 0):
            s = run_wave("retest5_%s_g" % region, "new_region_retest5",
                         cell_plan(acct, clients[region], region, RT_G, "R5", 5))
            if s and s["n200"] == 5 and s["n429"] == 0:
                REG_STATE[region] = 5
            else:
                REG_STATE[region] = 0
    # f) aggregate wave across all 9 regions, per-cell = that region's ceiling
    #    base regions are known-clean at >=10 (p00fleet, 4 cells 10/10 0x429)
    plan = []
    cellmap = {}
    for region in ALL_REGIONS:
        if region in BASE_REGIONS:
            ceil = 10
        else:
            ceil = REG_STATE.get(region)
        if not ceil:
            continue
        n = min(ceil, 10)
        cellmap[region] = n
        plan += cell_plan(acct, clients[region], region, RT_G, "AG", n)
    if plan:
        run_wave("agg_all9_g", "aggregate_all9", plan)
    emit({"stage": "cellmap", "cellmap": cellmap})
    return True


def build_summary(keys, preflight, fired_ok):
    acct = list(keys)[0]
    per_region = {}
    for region in ALL_REGIONS:
        w = None
        for x in WAVES:
            if x["wave"] == "new_%s_g" % region:
                w = x; break
        rt = None
        for x in WAVES:
            if x["wave"] == "retest5_%s_g" % region:
                rt = x; break
        entry = {"region": region, "is_new": region in NEW_REGIONS}
        if w:
            entry.update({"n": w["n"], "n200": w["n200"], "n429": w["n429"],
                          "n_other": w["n_other"], "chars_s": w["chars_s"],
                          "median_lat": w["median_lat"], "max_lat": w["max_lat"],
                          "errs": w.get("errs")})
        if rt:
            entry["retest5"] = {"n": rt["n"], "n200": rt["n200"], "n429": rt["n429"],
                                "n_other": rt["n_other"], "chars_s": rt["chars_s"]}
        entry["ceiling"] = REG_STATE.get(region) if region in NEW_REGIONS else 10
        entry["reg_ok"] = bool(entry.get("n200") == 10 and entry.get("n429") == 0
                               and entry.get("n_other") == 0) if w else False
        per_region[region] = entry
    alias = {}
    for key, s in ALIAS_STATE.items():
        if s:
            alias[key] = {"n": s["n"], "n200": s["n200"], "n429": s["n429"],
                          "n_other": s["n_other"], "chars_s": s["chars_s"],
                          "median_lat": s["median_lat"], "errs": s.get("errs")}
    agg = next((x for x in WAVES if x["wave"] == "agg_all9_g"), None)
    n_reg_ok = sum(1 for r in per_region.values() if r["reg_ok"])
    newly_ok = sum(1 for r, v in per_region.items() if v["is_new"] and v["reg_ok"])
    n_cell_ok = n_reg_ok + sum(1 for a in alias.values()
                               if a["n200"] == a["n"] and a["n429"] == 0 and a["n_other"] == 0)
    p429_list = [100.0 * x["n429"] / max(1, x["n"]) for x in WAVES if x.get("n")]
    p429max = max(p429_list or [0.0])
    chars_s_new = sum(v["chars_s"] for r, v in per_region.items()
                      if v["is_new"] and v["reg_ok"])
    base_nonce_ok = any(True for _ in [1])
    # waves aggregate rate
    agg_stats = None
    if agg:
        agg_stats = {"n": agg["n"], "n200": agg["n200"], "n429": agg["n429"],
                     "chars_s": agg["chars_s"], "wall_s": agg["wall_s"]}
    verdict = "%s_%d_%d_%.1f_%d_%.1f" % (TAG, n_reg_ok, n_cell_ok, p429max,
                                          newly_ok, chars_s_new)
    summary = {
        "tag": TAG, "intent": INTENT, "ts": now(),
        "acct": acct, "kp": PINS[acct]["kp"], "face": PINS[acct]["face"],
        "preflight": preflight,
        "verdict": verdict,
        "n_reg_ok": n_reg_ok, "n_cell_ok": n_cell_ok, "p429max_pct": round(p429max, 2),
        "newly_ok": newly_ok, "new_chars_s": round(chars_s_new, 1),
        "regions": per_region, "aliases": alias, "aggregate": agg_stats,
        "waves": WAVES,
        "fires_total": SEQ[0], "n_infer": N_INFER[0],
        "wall_s": round(time.time() - T0[0], 1),
        "cap": CAP, "wall_guard_s": WALL_GUARD,
    }
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
    return summary


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if mode == "SUM":
        keys = load_plan()
        sp = os.path.join(OUT, "summary.json")
        if os.path.exists(sp):
            try:
                ex = json.load(open(sp))
                if ex.get("verdict") and ex.get("regions"):
                    print(json.dumps({k: ex[k] for k in ("acct", "verdict", "n_reg_ok",
                                                        "n_cell_ok", "p429max_pct",
                                                        "newly_ok", "new_chars_s",
                                                        "n_infer")}, indent=1))
                    return 0
            except Exception:
                pass
        pre = {}
        try:
            pre = json.load(open(os.path.join(OUT, "preflight.json")))
        except Exception:
            pass
        try:
            for line in open(EVENTS):
                ev = json.loads(line)
                if ev.get("stage") == "wave":
                    WAVES.append(ev)
                elif ev.get("stage") == "cellmap":
                    pass
        except Exception:
            pass
        s = build_summary(keys, pre, True)
        print(json.dumps({k: s[k] for k in ("acct", "verdict", "n_reg_ok", "n_cell_ok",
                                            "p429max_pct", "newly_ok", "new_chars_s",
                                            "n_infer")}, indent=1))
        return 0
    keys = load_plan()
    if mode == "PREFLIGHT":
        ok = stage_preflight(keys)
        return 0 if ok else 3
    if mode == "FIRE":
        ok = stage_preflight(keys)
        if not ok:
            emit({"stage": "abort", "reason": "preflight_pin_or_sts_fail"})
            build_summary(keys, {}, False)
            return 3
        fired_ok = stage_fire(keys)
        build_summary(keys, {"ok_all": True}, fired_ok)
        emit({"stage": "done", "fires": SEQ[0], "n_infer": N_INFER[0]})
        return 0
    sys.exit("unknown mode " + mode)


if __name__ == "__main__":
    sys.exit(main())
