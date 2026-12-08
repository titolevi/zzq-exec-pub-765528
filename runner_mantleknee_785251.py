#!/usr/bin/env python3
# MANTLEKNEE-1 (intent 785251). Runs ONLY inside GitHub Actions runner.
# mantle us-east-1 quantitative 429 knee + real-workload TPM curve + Service Quotas
# read-only anchor + RT×mantle coupling + global./us. alias independence.
# cap<=1200 inference shots, wall<=60min, responses<=8KB persisted per shot.
import hashlib
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "MANTLEKNEE"
INTENT = 785251
MANTLE_EP = "https://bedrock-mantle.us-east-1.api.aws/anthropic/v1/messages"
CATALOG = "https://bedrock-mantle.us-east-1.api.aws/v1/models"
OPUS = "anthropic.claude-opus-5-5"
RT_MODEL_G = "global.anthropic.claude-opus-5-5"
RT_MODEL_US = "us.anthropic.claude-opus-5-5"
REGION = "us-east-1"
CAP = 1200
WALL_GUARD = 3180  # wf timeout 3300; stop new waves past this
PIN = {"acct": "912753426912", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
HONEY = ("PN6P", "P9NY", "YUSR")
LONG_PROMPT = ("Write an exhaustive technical essay of at least 700 words on the history of cloud "
               "computing: mainframes, virtualization, IaaS, PaaS, serverless, containers, and AI "
               "infrastructure. Do not stop early. Do not use bullet lists. Write full paragraphs.")
REP_PROMPT = ("Repeat the following line 60 times, one repetition per line, verbatim: "
              "'The quick brown fox jumps over the lazy dog and keeps running through the green "
              "fields of the cloud datacenter.'")

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
FIRES = os.path.join(OUT, "fires.jsonl")
os.makedirs(OUT, exist_ok=True)
T0 = time.time()
N_INFER = {"fired": 0}
LOCK = threading.Lock()


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def emit(obj):
    print("### " + json.dumps(obj, ensure_ascii=False)[:1800], flush=True)


def err_info(e):
    s = repr(e)[:300]
    code = getattr(e, "response", {}).get("Error", {}).get("Code") if hasattr(e, "response") else None
    if isinstance(e, urllib.error.HTTPError):
        code = "HTTP_%s" % e.code
        try:
            s = e.read()[:400].decode("utf-8", "replace")
        except Exception:
            pass
    return {"code": code, "msg": s}


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def load_creds():
    c = json.load(open(os.path.join(HERE, "sealed", "MANTLEKNEE_KEYS.json")))
    ok = (c.get("acct") == PIN["acct"] and sha12(c.get("ak", "")) == PIN["ak_sha12"]
          and sha12(c.get("sk", "")) == PIN["sk_sha12"]
          and not any(c.get("ak", "").endswith(t) for t in HONEY))
    emit({"stage": "seal_check", "ok": ok, "ak_head": (c.get("ak") or "")[:8]})
    if not ok:
        sys.exit("seal pin mismatch")
    return c


def append_fire(row):
    row["t"] = now()
    with LOCK:
        N_INFER["fired"] += 1
        with open(FIRES, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


# ---------------- wave runner ----------------
def run_wave(wave, kind, plan, join_timeout=600):
    if not plan:
        return None
    if N_INFER["fired"] + len(plan) > CAP:
        emit({"stage": "wave_skip", "wave": wave, "why": "cap", "used": N_INFER["fired"],
              "want": len(plan)})
        return None
    if time.time() - T0 > WALL_GUARD:
        emit({"stage": "wave_skip", "wave": wave, "why": "wall_guard"})
        return None
    n = len(plan)
    bar = threading.Barrier(n + 1)
    rows = [None] * n
    ths = []

    def worker(idx, item):
        try:
            bar.wait(timeout=120)
        except Exception:
            rows[idx] = {"i": idx, "face": item.get("face"), "code": "BARRIER_FAIL",
                         "err": "barrier timeout", "chars": 0, "lat": 0.0}
            return
        fn = item["fn"]
        kw = dict(item["kw"])
        try:
            r = fn(**kw)
        except Exception as e:
            r = {"code": "RUNNER_EXC", "err": err_info(e), "chars": 0, "lat": 0.0}
        r["i"] = idx
        r["face"] = item.get("face")
        rows[idx] = r
        append_fire(r)

    w0 = time.time()
    for i, item in enumerate(plan):
        th = threading.Thread(target=worker, args=(i, item), daemon=True)
        th.start()
        ths.append(th)
    bar.wait(timeout=180)
    for th in ths:
        th.join(timeout=join_timeout)
    wall = round(time.time() - w0, 3)
    done = [r for r in rows if r is not None]
    for i, r in enumerate(rows):
        if r is None:
            rows[i] = {"i": i, "face": plan[i].get("face"), "code": "JOIN_TIMEOUT",
                       "chars": 0, "lat": 0.0}
    s = summarize(wave, kind, plan, done, wall)
    emit({k: s[k] for k in ("stage", "wave", "n", "intended", "n200", "n429", "n_other",
                            "wall", "p429", "chars", "chars_per_s", "median_lat")})
    if "per_face" in s:
        emit({"stage": "per_face", "wave": wave, "per_face": s["per_face"]})
    return s


def summarize(wave, kind, plan, rows, wall):
    tot = {"n": len(rows), "intended": len(plan), "n200": 0, "n429": 0, "n_other": 0,
           "chars": 0, "out_tok": 0, "prefix_ok": 0, "err_codes": {}, "lat": []}
    per_face = {}
    lats = []
    for r in rows:
        code = str(r.get("code"))
        f = r.get("face") or "?"
        pf = per_face.setdefault(f, {"n": 0, "n200": 0, "n429": 0, "n_other": 0,
                                     "chars": 0, "out_tok": 0, "lat": []})
        pf["n"] += 1
        if str(r.get("code")) == "200":
            tot["n200"] += 1
            pf["n200"] += 1
            if r.get("prefix_ok"):
                tot["prefix_ok"] += 1
        elif str(r.get("code")) == "429":
            tot["n429"] += 1
            pf["n429"] += 1
        else:
            tot["n_other"] += 1
            pf["n_other"] += 1
            k = str(r.get("code"))
            tot["err_codes"][k] = tot["err_codes"].get(k, 0) + 1
        ch = int(r.get("chars") or 0)
        tot["chars"] += ch
        pf["chars"] += ch
        ot = int((r.get("usage") or {}).get("output_tokens") or 0)
        tot["out_tok"] += ot
        pf["out_tok"] += ot
        lat = float(r.get("lat") or 0.0)
        if lat > 0:
            lats.append(lat)
            pf["lat"].append(lat)
    for f, pf in per_face.items():
        pf["median_lat"] = round(statistics.median(pf["lat"]), 3) if pf["lat"] else None
        pf["chars_per_s"] = round(pf["chars"] / wall, 2) if wall else 0
        pf["out_tok_per_s"] = round(pf["out_tok"] / wall, 2) if wall else 0
        pf.pop("lat", None)
    return {"stage": "wave", "wave": wave, "kind": kind, "conc": len(plan), "wall": wall,
            "total": {"n": tot["n"], "intended": tot["intended"], "n200": tot["n200"],
                      "n429": tot["n429"], "n_other": tot["n_other"],
                      "chars": tot["chars"], "out_tok": tot["out_tok"],
                      "prefix_ok": tot["prefix_ok"], "err_codes": tot["err_codes"],
                      "median_lat": round(statistics.median(lats), 3) if lats else None,
                      "max_lat": round(max(lats), 3) if lats else None,
                      "chars_per_s": round(tot["chars"] / wall, 2) if wall else 0,
                      "out_tok_per_s": round(tot["out_tok"] / wall, 2) if wall else 0,
                      "p429": round(tot["n429"] / max(1, tot["n"]), 4)},
            # flat aliases for emit()
            "n": tot["n"], "intended": tot["intended"], "n200": tot["n200"],
            "n429": tot["n429"], "n_other": tot["n_other"], "chars": tot["chars"],
            "chars_per_s": round(tot["chars"] / wall, 2) if wall else 0,
            "p429": round(tot["n429"] / max(1, tot["n"]), 4),
            "median_lat": round(statistics.median(lats), 3) if lats else None,
            "per_face": per_face}


# ---------------- shots ----------------
def rt_shot(region, model_id, max_tokens, nonce, client, prompt=None, i=0):
    t = time.time()
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": prompt or
                          ("Reply with exactly: %s" % nonce)}]}
    try:
        r = client.invoke_model(modelId=model_id, body=json.dumps(body),
                                accept="application/json", contentType="application/json")
        raw = r["body"].read(8192)
        lat = round(time.time() - t, 3)
        j = json.loads(raw)
        txt = "".join(b.get("text", "") for b in (j.get("content") or [])
                      if isinstance(b, dict))
        return {"code": "200", "lat": lat, "chars": len(txt),
                "usage": j.get("usage") or {},
                "prefix_ok": bool(nonce and nonce in txt)}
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
        return {"code": code or "EXC", "lat": lat, "chars": 0,
                "err": err_info(e)}


def mantle_shot(token, max_tokens, nonce, prompt=None, extra=None):
    t = time.time()
    body = {"anthropic_version": "bedrock-2023-05-31", "model": OPUS,
            "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": prompt or
                          ("Reply with exactly: %s" % nonce)}]}
    if extra:
        body.update(extra)
    req = urllib.request.Request(MANTLE_EP, data=json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + token,
                                          "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read(8192)
            lat = round(time.time() - t, 3)
            j = json.loads(raw)
            txt = "".join(b.get("text", "") for b in (j.get("content") or [])
                          if isinstance(b, dict))
            return {"code": "200", "lat": round(lat, 3), "chars": len(txt),
                    "usage": j.get("usage") or {},
                    "prefix_ok": bool(nonce and nonce in txt),
                    "raw": raw[:300].decode("utf-8", "replace")}
    except urllib.error.HTTPError as e:
        lat = round(time.time() - t, 3)
        code = str(e.code)
        if e.code == 429:
            code = "429"
        try:
            raw = e.read(2000)
            return {"code": code, "lat": lat, "chars": 0,
                    "err": {"code": code,
                            "msg": raw[:600].decode("utf-8", "replace")}}
        except Exception:
            return {"code": code, "lat": lat, "chars": 0, "err": {"code": code}}
    except Exception as e:
        return {"code": "EXC", "lat": round(time.time() - t, 3), "chars": 0,
                "err": err_info(e)}


def nonce(tag, i):
    return "MK-%s-%03d-%s" % (tag, i, hashlib.sha256(("%s%d" % (tag, i)).encode())
                              .hexdigest()[:6])


def mantle_plan(wave, n, max_tokens=8, prompt=None, token=None, extra=None):
    return [{"face": "mantle:us-east-1", "fn": mantle_shot,
             "kw": {"token": token, "max_tokens": max_tokens,
                    "nonce": nonce(wave, i), "prompt": prompt, "extra": extra}}
            for i in range(n)]


# ---------------- stages ----------------
def stage_preflight(c):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 1, "mode": "standard"},
                 connect_timeout=8, read_timeout=30)
    out = {"stage": "preflight"}
    try:
        sts = boto3.client("sts", region_name=REGION, aws_access_key_id=c["ak"],
                           aws_secret_access_key=c["sk"], config=cfg)
        ident = sts.get_caller_identity()
        acct = ident.get("Account")
        out["s0"] = {"account": acct, "acct_match": acct == PIN["acct"],
                     "arn_prefix": (ident.get("Arn") or "")[:40]}
        emit({"stage": "s0", "account": acct, "match": out["s0"]["acct_match"]})
        if acct != PIN["acct"]:
            emit({"stage": "abort", "why": "acct_mismatch"})
            json.dump(out, open(os.path.join(OUT, "preflight.json"), "w"))
            sys.exit(3)
    except Exception as e:
        out["s0_err"] = err_info(e)
        emit({"stage": "s0_fail", "err": out["s0_err"]})
        json.dump(out, open(os.path.join(OUT, "preflight.json"), "w"))
        sys.exit(3)
    # mint 12h region-bound bearer (CSSC known 403 -> not retried)
    try:
        from aws_bedrock_token_generator import BedrockTokenGenerator
        from botocore.credentials import Credentials
        gen = BedrockTokenGenerator()
        tok = gen.get_token(Credentials(c["ak"], c["sk"]), REGION)
        out["token"] = {"form": "bedrock-api-key- len=%d" % len(tok),
                        "len": len(tok), "region": REGION}
        emit({"stage": "token", "form": out["token"]["form"]})
    except Exception as e:
        out["token_err"] = err_info(e)
        emit({"stage": "token_fail", "err": out["token_err"]})
        json.dump(out, open(os.path.join(OUT, "preflight.json"), "w"))
        sys.exit(3)
    # catalog 1 read
    try:
        req = urllib.request.Request(CATALOG, headers={"Authorization": "Bearer " + tok})
        with urllib.request.urlopen(req, timeout=30) as r:
            j = json.loads(r.read(65536))
        ids = [m.get("id") for m in (j.get("data") or j.get("models") or [])]
        out["catalog"] = {"n": len(ids), "has_opus": OPUS in ids,
                          "ids_head": ids[:6]}
    except Exception as e:
        out["catalog_err"] = err_info(e)
    json.dump(out, open(os.path.join(OUT, "preflight.json"), "w"))
    return out, tok


def stage_quotas(c):
    # Service Quotas read-only anchor, <=4 calls total.
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=8, read_timeout=30)
    res = {"stage": "quotas", "calls": 0, "quotas": [], "errors": []}
    try:
        sq = boto3.client("service-quotas", region_name=REGION,
                          aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                          config=cfg)
        tok = None
        for _pg in range(2):
            if res["calls"] >= 2:
                break
            kw = {"ServiceCode": "bedrock", "MaxResults": 100}
            if tok:
                kw["NextToken"] = tok
            j = sq.list_service_quotas(**kw)
            res["calls"] += 1
            for q in j.get("Quotas") or []:
                res["quotas"].append({"code": q.get("QuotaCode"),
                                      "name": (q.get("QuotaName") or "")[:120],
                                      "value": q.get("Value"), "unit": q.get("Unit")})
            tok = j.get("NextToken")
            if not tok:
                break
        res["n_total"] = len(res["quotas"])
        interesting = [q for q in res["quotas"]
                       if any(k in (q["name"] or "").lower()
                              for k in ("invoke", "token", "request", "opus",
                                        "anthropic", "on-demand", "per minute"))]
        res["interesting_n"] = len(interesting)
        res["interesting"] = interesting[:60]
        # one targeted get_service_quota for on-demand InvokeModel RPM if discoverable
        cand = [q for q in interesting if "requests per minute" in (q["name"] or "").lower()
                and ("invokemodel" in (q["name"] or "").lower()
                     or "invoke model" in (q["name"] or "").lower())]
        if cand and res["calls"] < 4:
            try:
                q = cand[0]
                g = sq.get_service_quota(ServiceCode="bedrock", QuotaCode=q["code"])
                res["calls"] += 1
                res["targeted"] = {"code": q["code"], "name": q["name"],
                                   "value": (g.get("Quota") or {}).get("Value")}
            except Exception as e:
                res["errors"].append({"what": "get_service_quota", "err": err_info(e)})
    except Exception as e:
        res["errors"].append({"what": "list_service_quotas", "err": err_info(e)})
    emit({"stage": "quotas", "calls": res["calls"], "n_total": res.get("n_total", 0),
          "interesting_n": res.get("interesting_n", 0),
          "top": (res.get("interesting") or [])[:8]})
    return res


def stage_ladder(tok):
    ladder = []
    w = run_wave("L300", "ladder", mantle_plan("L300", 300, token=tok), join_timeout=700)
    if w is None:
        return ladder, "cap_or_wall"
    ladder.append(w)
    if w["total"]["n429"] > 0 or w["total"]["n_other"] > 0:
        # bracket 250 to pin the knee below 300
        w2 = run_wave("L250", "bracket", mantle_plan("L250", 250, token=tok),
                      join_timeout=700)
        if w2:
            ladder.append(w2)
        return ladder, "knee_below_300"
    w = run_wave("L450", "ladder", mantle_plan("L450", 450, token=tok), join_timeout=900)
    if w is None:
        return ladder, "cap_or_wall"
    ladder.append(w)
    if w["total"]["n429"] > 0 or w["total"]["n_other"] > 0:
        emit({"stage": "bracket_skip", "why": "budget ladder<=760 & global<=1200 "
              "(300+450+375=1125 leaves <150 for TPM); knee recorded in (300,450]",
              "knee_range": [300, 450]})
        return ladder, "knee_300_450"
    return ladder, "above_450"


def stage_tpm(tok):
    steps = []
    first429 = None
    for conc in (10, 30, 60):
        w = run_wave("T%d" % conc, "tpm",
                     mantle_plan("T%d" % conc, conc, max_tokens=1024,
                                 prompt=LONG_PROMPT, token=tok), join_timeout=900)
        if w is None:
            break
        steps.append(w)
        if w["total"]["n429"] > 0 or w["total"]["n_other"] > 0:
            first429 = conc
            break
    w = run_wave("T256_50", "tpm",
                 mantle_plan("T256_50", 50, max_tokens=256,
                             prompt=LONG_PROMPT, token=tok), join_timeout=600)
    if w:
        steps.append(w)
    return steps, first429


def stage_coupling(tok):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=8, read_timeout=30)
    clients = []
    for _ in range(50):
        try:
            clients.append(boto3.client("bedrock-runtime", region_name=REGION,
                                        aws_access_key_id=SEC["ak"],
                                        aws_secret_access_key=SEC["sk"], config=cfg))
        except Exception:
            clients.append(None)
    plan = []
    for i in range(50):
        plan.append({"face": "rt:us-east-1", "fn": rt_shot,
                     "kw": {"region": REGION, "model_id": RT_MODEL_G,
                            "max_tokens": 8, "nonce": nonce("E1RT", i),
                            "client": clients[i]}})
    plan += mantle_plan("E1MT", 50, token=tok)
    return run_wave("E1_COUPLE", "couple", plan, join_timeout=700)


def stage_alias(tok):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=8, read_timeout=30)
    clients = []
    for _ in range(200):
        try:
            clients.append(boto3.client("bedrock-runtime", region_name=REGION,
                                        aws_access_key_id=SEC["ak"],
                                        aws_secret_access_key=SEC["sk"], config=cfg))
        except Exception:
            clients.append(None)
    plan = []
    for i in range(100):
        plan.append({"face": "rt:global", "fn": rt_shot,
                     "kw": {"region": REGION, "model_id": RT_MODEL_G,
                            "max_tokens": 8, "nonce": nonce("E2G", i),
                            "client": clients[i]}})
    for i in range(100):
        plan.append({"face": "rt:us", "fn": rt_shot,
                     "kw": {"region": REGION, "model_id": RT_MODEL_US,
                            "max_tokens": 8, "nonce": nonce("E2U", i),
                            "client": clients[100 + i]}})
    w = run_wave("E2_ALIAS200", "alias", plan, join_timeout=900)
    w2 = None
    if w is not None and w["total"]["n429"] == 0 and w["total"]["n_other"] == 0:
        if N_INFER["fired"] + 200 <= CAP and time.time() - T0 <= WALL_GUARD - 120:
            plan2 = [{"face": "rt:global200", "fn": rt_shot,
                      "kw": {"region": REGION, "model_id": RT_MODEL_G,
                             "max_tokens": 8, "nonce": nonce("E2B", i),
                             "client": clients[i]}} for i in range(200)]
            w2 = run_wave("E2B_GLOBAL200", "alias_single", plan2, join_timeout=900)
        else:
            emit({"stage": "e2b_skip", "why": "budget/wall", "used": N_INFER["fired"]})
    return w, w2


def stage_e2b(tok):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=8, read_timeout=30)
    clients = []
    for _ in range(200):
        try:
            clients.append(boto3.client("bedrock-runtime", region_name=REGION,
                                        aws_access_key_id=SEC["ak"],
                                        aws_secret_access_key=SEC["sk"], config=cfg))
        except Exception:
            clients.append(None)
    plan = [{"face": "rt:global200", "fn": rt_shot,
             "kw": {"region": REGION, "model_id": RT_MODEL_G,
                    "max_tokens": 8, "nonce": nonce("E2B", i), "client": clients[i]}}
            for i in range(200)]
    return run_wave("E2B_GLOBAL200", "alias_single", plan, join_timeout=900)


def stage_tpm_text(tok):
    # probe whether thinking can be disabled so output budget yields real text
    w1 = run_wave("P_TX1", "tpm_text",
                  mantle_plan("P_TX1", 1, 1024, REP_PROMPT, tok,
                              extra={"thinking": {"type": "disabled"}}), join_timeout=180)
    mode = "unknown"
    if w1 and w1["total"]["n200"] == 1 and w1["total"]["chars"] > 0:
        mode = "disabled"
    elif w1 and w1["total"]["n200"] == 1:
        mode = "disabled_but_no_text"
    elif w1:
        mode = "param_rejected"
    ev = {"p1": w1}
    if mode == "param_rejected":
        w2 = run_wave("P_TX2", "tpm_text",
                      mantle_plan("P_TX2", 1, 1024, REP_PROMPT, tok), join_timeout=180)
        ev["p2"] = w2
        if w2 and w2["total"]["n200"] == 1 and w2["total"]["chars"] > 0:
            mode = "plain_repetition"
        elif w2 and w2["total"]["n200"] == 1:
            mode = "plain_no_text"
        else:
            mode = "plain_rejected"
    steps = []
    if mode in ("disabled", "plain_repetition"):
        extra = {"thinking": {"type": "disabled"}} if mode == "disabled" else None
        for conc in (10, 30, 60):
            w = run_wave("TX%d" % conc, "tpm_text",
                         mantle_plan("TX%d" % conc, conc, 1024, REP_PROMPT, tok,
                                     extra=extra), join_timeout=900)
            if w is None:
                break
            steps.append(w)
            if (w["total"]["n429"] > 0 or w["total"]["n_other"] > 0
                    or w["total"]["chars"] == 0):
                break
    else:
        # fallback: 64-token text probe at 50 conc (text-mode ceiling)
        w = run_wave("TX64_50", "tpm_text",
                     mantle_plan("TX64_50", 50, 64, REP_PROMPT, tok), join_timeout=600)
        if w:
            steps.append(w)
    return {"mode": mode, "events": ev, "steps": steps}


def fire():
    global SEC
    c = load_creds()
    SEC = c
    pre, tok = stage_preflight(c)
    quotas = stage_quotas(c)
    ladder, ladder_state = stage_ladder(tok)
    tpm, tpm_first429 = stage_tpm(tok)
    couple = stage_coupling(tok)
    e2, e2b = stage_alias(tok)
    summary = {"tag": TAG, "intent": INTENT, "utc_t0": T0, "utc_end": time.time(),
               "preflight": pre, "quotas": quotas, "ladder": ladder,
               "ladder_state": ladder_state, "tpm": tpm,
               "tpm_first429_conc": tpm_first429, "couple": couple,
               "alias": e2, "alias_single": e2b,
               "n_infer_used": N_INFER["fired"], "cap": CAP}
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
              ensure_ascii=False, indent=1)
    emit({"stage": "fire_done", "n_infer_used": N_INFER["fired"],
          "wall": round(time.time() - T0, 1)})


def fire2():
    # attempt2 corrective: E2b single-alias 200 + text-mode TPM curve
    global SEC
    c = load_creds()
    SEC = c
    pre, tok = stage_preflight(c)
    e2b = stage_e2b(tok)
    tpm_text = stage_tpm_text(tok)
    summary = {"tag": TAG, "intent": INTENT, "phase": "FIRE2",
               "utc_t0": T0, "utc_end": time.time(),
               "preflight": pre, "alias_single": e2b, "tpm_text": tpm_text,
               "n_infer_used": N_INFER["fired"], "cap": CAP}
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
              ensure_ascii=False, indent=1)
    emit({"stage": "fire2_done", "n_infer_used": N_INFER["fired"],
          "wall": round(time.time() - T0, 1), "tpm_text_mode": tpm_text["mode"]})


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE"
    if mode == "FIRE":
        sp = os.path.join(HERE, "sealed", "MANTLEKNEE_KEYS.json")
        if not os.path.exists(sp):
            os.makedirs(os.path.dirname(sp), exist_ok=True)
            env_name = os.environ.get("SECRET_NAME", "MANTLEKNEE_KEYS")
            payload = os.environ.get(env_name) or os.environ.get("MANTLEKNEE_KEYS")
            if not payload:
                sys.exit("sealed missing and env secret absent")
            open(sp, "w").write(payload)
            os.chmod(sp, 0o600)
            emit({"stage": "sealed_from_env", "bytes": len(payload)})
        fire()
    elif mode == "FIRE2":
        sp = os.path.join(HERE, "sealed", "MANTLEKNEE_KEYS.json")
        if not os.path.exists(sp):
            os.makedirs(os.path.dirname(sp), exist_ok=True)
            env_name = os.environ.get("SECRET_NAME", "MANTLEKNEE_KEYS")
            payload = os.environ.get(env_name) or os.environ.get("MANTLEKNEE_KEYS")
            if not payload:
                sys.exit("sealed missing and env secret absent")
            open(sp, "w").write(payload)
            os.chmod(sp, 0o600)
            emit({"stage": "sealed_from_env", "bytes": len(payload)})
        fire2()
    else:
        sys.exit("unknown mode")


if __name__ == "__main__":
    SEC = None
    main()
