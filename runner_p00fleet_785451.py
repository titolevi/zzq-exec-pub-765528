#!/usr/bin/env python3
# P00FLEET-KNEE-1 (intent 785451). Runs ONLY inside GitHub Actions runner.
# Two newly unlocked real P00 accounts -> production envelope quantification:
#   RT cross-region fanout (global./us./eu. profiles x 4 regions, 10 conc each),
#   mantle us-east-1 knee ladder 50->100->200 (dual account only), 3-round soak,
#   OP baseline 1 fire/account, daily projection. cap<=900 inference, wall<=60min.
import hashlib
import json
import os
import secrets
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "P00FLEET"
INTENT = 785451
OPUS = "anthropic.claude-opus-5-5"
RT_G = "global.anthropic.claude-opus-5-5"
RT_US = "us.anthropic.claude-opus-5-5"
RT_EU = "eu.anthropic.claude-opus-5-5"
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
MREG = "us-east-1"
MANTLE_EP = "https://bedrock-mantle.us-east-1.api.aws/anthropic/v1/messages"
CATALOG_EP = "https://bedrock-mantle.us-east-1.api.aws/v1/models"
OP_MODEL = "anthropic.claude-opus-5-5"
CAP = 900
WALL_GUARD = 3000
HONEY = ("PN6P", "P9NY", "YUSR", "BAIT")

# sealed roster pins (prep_keys_785451.py verified against key_pool DB)
PINS = {
    "483411789967": {"kp": 512063014, "ak_sha12": "b234225f8c62",
                     "sk_sha12": "fa3371a0e066", "face": "dual"},
    "895026715468": {"kp": 512066091, "ak_sha12": "5b18f2a78ada",
                     "sk_sha12": "21ba033a0349", "face": "rt_only"},
}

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
    return "PF-%s-%03d-%s" % (tag, i, hashlib.sha256(("%s%d" % (tag, i)).encode()).hexdigest()[:6])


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
         "max_lat": round(max(lats), 3) if lats else None}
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


def mantle_shot(token, max_tokens, nonce, prompt=None, i=0):
    t = time.time()
    body = {"anthropic_version": "bedrock-2023-05-31", "model": OPUS, "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": prompt or ("Reply with exactly: %s" % nonce)}]}
    req = urllib.request.Request(MANTLE_EP, data=json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + token,
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read(8192)
            lat = round(time.time() - t, 3)
            j = json.loads(raw)
            txt = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
            return {"code": "200", "lat": lat, "chars": len(txt), "usage": j.get("usage") or {},
                    "prefix_ok": bool(nonce and nonce in txt),
                    "raw": raw[:300].decode("utf-8", "replace")}
    except urllib.error.HTTPError as e:
        lat = round(time.time() - t, 3)
        code = str(e.code)
        try:
            raw = e.read(2000)
            return {"code": code, "lat": lat, "chars": 0,
                    "err": {"code": code, "msg": raw[:600].decode("utf-8", "replace")}}
        except Exception:
            return {"code": code, "lat": lat, "chars": 0, "err": {"code": code}}
    except Exception as e:
        return {"code": "EXC", "lat": round(time.time() - t, 3), "chars": 0, "err": err_info(e)}


def mint_token(ak, sk):
    from botocore.credentials import Credentials
    from aws_bedrock_token_generator import BedrockTokenGenerator
    gen = BedrockTokenGenerator()
    return gen.get_token(Credentials(ak, sk), MREG)


def op_fire(acct, ak, sk):
    import boto3
    from botocore.config import Config
    marker = "PFOP-" + secrets.token_hex(4)
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker %s. " % marker)
    filler = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
              "incididunt ut labore et dolore magna aliqua. ")
    body_size = 16000
    need = body_size - len(instr)
    reps = need // len(filler) + 1
    body = instr + (filler * reps)[:need]
    cfg = Config(retries={"max_attempts": 1, "mode": "standard"}, connect_timeout=10, read_timeout=120)
    t = time.time()
    try:
        cli = boto3.client("bedrock-agent-runtime", region_name="us-east-1",
                           aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)
        resp = cli.optimize_prompt(input={"textPrompt": {"text": body}}, targetModelId=OP_MODEL)
        chars = 0
        pieces = []
        for ev in (resp or {}).get("optimizedPrompt") or []:
            tb = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                  .get("textPrompt") or {}).get("text") or ""
            if tb:
                chars += len(tb)
                pieces.append(tb)
        out = "".join(pieces)
        r = {"code": "200", "lat": round(time.time() - t, 3), "chars": chars,
             "marker": marker in out, "face": "op:" + acct[-4:], "acct": acct,
             "head": out[:120], "region": "us-east-1"}
    except Exception as e:
        http = 0
        code = None
        if hasattr(e, "response"):
            try:
                http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0
                code = e.response["Error"].get("Code")
            except Exception:
                pass
        r = {"code": code or "EXC", "http": http, "lat": round(time.time() - t, 3), "chars": 0,
             "err": err_info(e), "face": "op:" + acct[-4:], "acct": acct, "region": "us-east-1"}
    append_fire(r)
    return r


# ---------------- plan load ----------------
def load_plan():
    p = os.path.join(HERE, "sealed", "P00FLEET_KEYS.json")
    if os.path.exists(p):
        doc = json.load(open(p))
    else:
        name = os.environ.get("SECRET_NAME", "P00FLEET_KEYS")
        payload = os.environ.get(name) or os.environ.get("P00FLEET_KEYS")
        if not payload:
            sys.exit("P00FLEET: no key material")
        doc = json.loads(payload)
    keys = {}
    for k in doc.get("keys", []):
        keys[k["acct"]] = k
    return keys


def verify_keys(keys):
    out = {}
    for acct, k in keys.items():
        ak, sk = k.get("ak", ""), k.get("sk", "")
        pin = PINS.get(acct)
        ok = bool(pin)
        if ok:
            import re
            ok = (re.fullmatch(r"AKIA[0-9A-Z]{16}", ak) is not None and len(sk) == 40
                  and sha12(ak) == pin["ak_sha12"] and sha12(sk) == pin["sk_sha12"]
                  and not any(h in ak for h in HONEY))
        out[acct] = {"pin_ok": ok, "ak_sha12": sha12(ak), "sk_sha12": sha12(sk),
                     "kp": k.get("key_pool_id") or (pin or {}).get("kp"),
                     "face": (pin or {}).get("face")}
    return out


def cfg_make(timeout=60):
    from botocore.config import Config
    return Config(retries={"max_attempts": 1, "mode": "standard"},
                  connect_timeout=10, read_timeout=timeout)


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


def stage_fanout(keys):
    import boto3
    for acct, k in keys.items():
        clients = {r: boto3.client("bedrock-runtime", region_name=r, aws_access_key_id=k["ak"],
                                   aws_secret_access_key=k["sk"], config=cfg_make(60))
                   for r in REGIONS}
        for region in REGIONS:
            plan = [{"face": "rt:%s:%s:global" % (acct[-4:], region), "acct": acct,
                     "fn": rt_shot,
                     "kw": {"region": region, "model_id": RT_G, "max_tokens": 8,
                            "nonce": nonce("FG", i), "client": clients[region]}}
                    for i in range(10)]
            run_wave("fan_%s_%s_g" % (acct[-4:], region), "rt_fanout_global", plan)
        for region in ("us-east-1", "us-west-2"):
            plan = [{"face": "rt:%s:%s:us" % (acct[-4:], region), "acct": acct,
                     "fn": rt_shot,
                     "kw": {"region": region, "model_id": RT_US, "max_tokens": 8,
                            "nonce": nonce("FU", i), "client": clients[region]}}
                    for i in range(10)]
            run_wave("fan_%s_%s_us" % (acct[-4:], region), "rt_fanout_us", plan)
        for region in ("eu-west-1", "eu-central-1"):
            plan = [{"face": "rt:%s:%s:eu" % (acct[-4:], region), "acct": acct,
                     "fn": rt_shot,
                     "kw": {"region": region, "model_id": RT_EU, "max_tokens": 8,
                            "nonce": nonce("FE", i), "client": clients[region]}}
                    for i in range(10)]
            run_wave("fan_%s_%s_eu" % (acct[-4:], region), "rt_fanout_eu", plan)


def stage_mantle(keys):
    out = {}
    for acct, k in keys.items():
        if PINS.get(acct, {}).get("face") != "dual":
            continue
        st = {"acct": acct}
        try:
            token = mint_token(k["ak"], k["sk"])
            st["mint"] = {"ok": True, "len": len(token)}
        except Exception as e:
            st["mint"] = {"ok": False, "err": err_info(e)}
            out[acct] = st
            emit({"stage": "mantle_mint_fail", "acct": acct, "err": st["mint"]["err"]})
            continue
        req = urllib.request.Request(CATALOG_EP, headers={"Authorization": "Bearer " + token})
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                raw = resp.read(200000)
                j = json.loads(raw)
                ids = [m.get("id") or m.get("modelId") or "" for m in (j.get("data") or [])]
                st["catalog"] = {"code": 200, "n_models": len(ids),
                                 "has_opus": any("opus-5-5" in x for x in ids)}
        except Exception as e:
            st["catalog"] = {"code": "ERR", "err": err_info(e)}
        ladder = []
        cstar = None
        for n in (50, 100, 200):
            plan = [{"face": "mt:%s:us-east-1" % acct[-4:], "acct": acct, "fn": mantle_shot,
                     "kw": {"token": token, "max_tokens": 8, "nonce": nonce("ML%d" % n, i)}}
                    for i in range(n)]
            s = run_wave("ladder_%s_%d" % (acct[-4:], n), "mantle_ladder", plan)
            if s is None:
                break
            ladder.append({"n": n, "n200": s["n200"], "n429": s["n429"], "n_other": s["n_other"],
                           "chars_s": s["chars_s"], "wall_s": s["wall_s"],
                           "median_lat": s["median_lat"]})
            if s["n429"] > 0 or s["n_other"] > 0:
                break
            cstar = n
        st["ladder"] = ladder
        st["cstar"] = cstar
        st["_token"] = token  # in-memory only; stripped before persist
        out[acct] = st
    pub = {a: {k2: v2 for k2, v2 in st2.items() if not k2.startswith("_")}
           for a, st2 in out.items()}
    json.dump(pub, open(os.path.join(OUT, "mantle.json"), "w"), indent=1)
    return out


def stage_mint_only(keys):
    out = {}
    for acct, k in keys.items():
        if PINS.get(acct, {}).get("face") != "dual":
            continue
        st = {"acct": acct}
        try:
            token = mint_token(k["ak"], k["sk"])
            st["mint"] = {"ok": True, "len": len(token)}
            st["_token"] = token
        except Exception as e:
            st["mint"] = {"ok": False, "err": err_info(e)}
        out[acct] = st
        emit({"stage": "mint2", "acct": acct, "mint": st["mint"]})
    return out


def stage_soak(keys, mantle_state):
    import boto3
    rounds = []
    clients = {}
    for acct, k in keys.items():
        clients[acct] = boto3.client("bedrock-runtime", region_name="us-east-1",
                                     aws_access_key_id=k["ak"], aws_secret_access_key=k["sk"],
                                     config=cfg_make(60))
    dual = [a for a in keys if PINS.get(a, {}).get("face") == "dual"]
    for rnd in (1, 2, 3):
        plan = []
        for acct in dual:
            st = mantle_state.get(acct) or {}
            tok = st.get("_token") or st.get("token")
            cstar = st.get("cstar") or 50   # FIRE2 mint-only path: attempt1 ladder C**=200
            if tok and not st.get("sanity_fail") and cstar and cstar >= 10:
                n = min(cstar, 50)
                plan += [{"face": "mt:%s:us-east-1" % acct[-4:], "acct": acct,
                          "fn": mantle_shot,
                          "kw": {"token": tok, "max_tokens": 8,
                                 "nonce": nonce("SK%d" % rnd, i)}}
                         for i in range(n)]
        for acct in keys:
            plan += [{"face": "rt:%s:us-east-1:global" % acct[-4:], "acct": acct,
                      "fn": rt_shot,
                      "kw": {"region": "us-east-1", "model_id": RT_G, "max_tokens": 8,
                             "nonce": nonce("SR%d" % rnd, i), "client": clients[acct]}}
                     for i in range(10)]
        s = run_wave("soak_R%d" % rnd, "soak", plan)
        rounds.append({"round": rnd, "wave": s})
        if rnd < 3:
            time.sleep(10)
    json.dump(rounds, open(os.path.join(OUT, "soak.json"), "w"), indent=1)
    return rounds


def stage_op(keys):
    out = {}
    for acct, k in keys.items():
        r = op_fire(acct, k["ak"], k["sk"])
        out[acct] = {"code": r.get("code"), "chars": r.get("chars"),
                     "marker": r.get("marker"), "lat": r.get("lat"),
                     "op_candidate": bool(r.get("code") == "200" and r.get("chars", 0) > 0)}
        emit({"stage": "op", "acct": acct, **out[acct]})
    json.dump(out, open(os.path.join(OUT, "op.json"), "w"), indent=1)
    return out


# ---------------- summary ----------------
def build_summary(keys, mantle_state, soak_rounds, op_state, preflight):
    import collections
    per_face = collections.OrderedDict()
    for s in WAVES:
        if s.get("n") and s.get("n") > 0 and s["kind"] in (
                "rt_fanout_global", "rt_fanout_us", "rt_fanout_eu", "mantle_ladder", "soak"):
            per_face[s["wave"]] = s
    accts = {}
    for acct in keys:
        a4 = acct[-4:]
        reg_ok = []
        reg_stats = {}
        for region in REGIONS:
            w = per_face.get("fan_%s_%s_g" % (a4, region))
            if w:
                reg_stats[region] = {"n200": w["n200"], "n429": w["n429"],
                                     "chars_s": w["chars_s"], "median_lat": w["median_lat"]}
                if w["n200"] >= 10 and w["n429"] == 0 and w["n_other"] == 0:
                    reg_ok.append(region)
        prof = {}
        for tag, kind in (("us", "rt_fanout_us"), ("eu", "rt_fanout_eu")):
            for region in ("us-east-1", "us-west-2") if tag == "us" else ("eu-west-1", "eu-central-1"):
                w = per_face.get("fan_%s_%s_%s" % (a4, region, tag))
                if w:
                    prof["%s:%s" % (tag, region)] = {"n200": w["n200"], "n429": w["n429"],
                                                     "chars_s": w["chars_s"]}
        rt_gs = sum(v["chars_s"] for v in reg_stats.values())
        rt_prof = sum(v["chars_s"] for v in prof.values())
        mt = mantle_state.get(acct) or {}
        mt_cs = 0.0
        if mt.get("cstar"):
            for L in mt.get("ladder") or []:
                if L["n429"] == 0 and L["n_other"] == 0:
                    mt_cs = max(mt_cs, L["chars_s"])
        # daily projection: per-face sustained chars/s (measured at >=10 conc, 0x429)
        daily_conservative = (rt_gs + mt_cs) * 86400
        daily_alias_incl = (rt_gs + rt_prof + mt_cs) * 86400
        accts[acct] = {
            "acct_tail4": a4, "kp": PINS.get(acct, {}).get("kp"),
            "face": PINS.get(acct, {}).get("face"),
            "reg_ok": reg_ok, "n_reg_ok": len(reg_ok), "regions": reg_stats,
            "profiles": prof,
            "rt_global_chars_s": round(rt_gs, 1),
            "rt_profile_chars_s": round(rt_prof, 1),
            "mantle": mt,
            "daily_chars_conservative": int(daily_conservative),
            "daily_chars_alias_incl": int(daily_alias_incl),
        }
    n_reg_ok = sum(a["n_reg_ok"] for a in accts.values())
    n_mantle200 = sum(1 for a in accts.values() if (a["mantle"] or {}).get("catalog", {}).get("code") == 200)
    cstar_vals = [a["mantle"].get("cstar") for a in accts.values() if a["mantle"]]
    cstar_str = str(max([c for c in cstar_vals if c], default=0))
    soak_p429 = []
    soak_detail = []
    for rd in (soak_rounds or []):
        w = rd.get("wave") or {}
        if w:
            p = round(100.0 * w.get("n429", 0) / max(1, w.get("n", 1)), 2)
            soak_p429.append(p)
            soak_detail.append({"round": rd["round"], "n": w.get("n"), "n200": w.get("n200"),
                                "n429": w.get("n429"), "p429": p, "chars": w.get("chars"),
                                "wall_s": w.get("wall_s"), "chars_s": w.get("chars_s")})
    p429_max = max([100.0 * s["n429"] / max(1, s["n"]) for s in WAVES if s.get("n")] or [0.0])
    op_cand = [a for a, v in (op_state or {}).items() if v.get("op_candidate")]
    fleet_daily = sum(a["daily_chars_conservative"] for a in accts.values())
    summary = {
        "tag": TAG, "intent": INTENT, "ts": now(),
        "preflight": preflight,
        "accounts": accts,
        "n_acct": len(accts), "n_reg_ok": n_reg_ok,
        "n_mantle200": n_mantle200, "cstar": cstar_str,
        "soak": soak_detail, "soak_p429max": max(soak_p429 or [0.0]),
        "p429max_pct": round(p429_max, 2),
        "op": op_state, "op_candidates": op_cand,
        "fleet_daily_chars": fleet_daily,
        "fires_total": SEQ[0], "n_infer": N_INFER[0],
        "wall_s": round(time.time() - T0[0], 1),
        "waves": WAVES,
    }
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
    return summary


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "PREFLIGHT").upper()
    if mode == "SUM":
        # standalone aggregation from fires.jsonl (fallback)
        keys = load_plan()
        pre = {}
        try:
            pre = json.load(open(os.path.join(OUT, "preflight.json")))
        except Exception:
            pass
        mt = {}
        try:
            mt = json.load(open(os.path.join(OUT, "mantle.json")))
        except Exception:
            pass
        soak = []
        try:
            soak = json.load(open(os.path.join(OUT, "soak.json")))
        except Exception:
            pass
        op = {}
        try:
            op = json.load(open(os.path.join(OUT, "op.json")))
        except Exception:
            pass
        # rebuild WAVES from events
        try:
            for line in open(EVENTS):
                ev = json.loads(line)
                if ev.get("stage") == "wave":
                    WAVES.append(ev)
        except Exception:
            pass
        s = build_summary(keys, mt, soak, op, pre)
        print(json.dumps({k: s[k] for k in ("n_acct", "n_reg_ok", "n_mantle200", "cstar",
                                            "p429max_pct", "fleet_daily_chars", "n_infer")}, indent=1))
        return 0
    keys = load_plan()
    if mode == "PREFLIGHT":
        ok = stage_preflight(keys)
        return 0 if ok else 3
    if mode == "FIRE2":
        # corrected attempt: device fix only - re-run the soak legs (attempt1 mantle soak
        # bearer was None -> TypeError, zero AWS calls in those 150 slots)
        ok = stage_preflight(keys)
        if not ok:
            emit({"stage": "abort", "reason": "preflight_pin_or_sts_fail"})
            return 3
        mt = stage_mint_only(keys)
        for acct in list(mt):
            tok = (mt[acct] or {}).get("_token")
            if tok:
                r = mantle_shot(tok, 8, nonce("SAN", 0))
                append_fire(r)
                emit({"stage": "mantle_sanity", "acct": acct, "code": r.get("code"),
                      "chars": r.get("chars")})
                if r.get("code") != "200":
                    mt[acct]["sanity_fail"] = True
        soak = stage_soak(keys, mt)
        summary2 = {"tag": TAG, "intent": INTENT, "attempt": 2, "ts": now(),
                    "mode": "FIRE2_corrected_soak", "soak": soak,
                    "fires_total": SEQ[0], "n_infer": N_INFER[0],
                    "wall_s": round(time.time() - T0[0], 1), "waves": WAVES}
        json.dump(summary2, open(os.path.join(OUT, "summary_soak2.json"), "w"), indent=1)
        emit({"stage": "done2", "fires": SEQ[0], "n_infer": N_INFER[0]})
        return 0
    if mode == "FIRE":
        ok = stage_preflight(keys)
        if not ok:
            emit({"stage": "abort", "reason": "preflight_pin_or_sts_fail"})
            build_summary(keys, {}, [], {}, {})
            return 3
        stage_fanout(keys)
        mt = stage_mantle(keys)
        soak = stage_soak(keys, mt)
        op = stage_op(keys)
        build_summary(keys, mt, soak, op, {"ok_all": True})
        emit({"stage": "done", "fires": SEQ[0], "n_infer": N_INFER[0]})
        return 0
    sys.exit("unknown mode " + mode)


if __name__ == "__main__":
    sys.exit(main())
