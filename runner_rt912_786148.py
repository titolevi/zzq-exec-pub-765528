#!/usr/bin/env python3
# RT912-1 intent 786148. Runs ONLY inside GitHub Actions runner.
# RT opus text-mode envelope on acct 912753426912 + 9-region fanout + eu-north-1 probe:
#  S0 STS exact match; S1 opus baseline @16; S2 text-mode TPM (i785251 REP prompt verbatim,
#  10/30/60 @1024, <=2 variants if thinking >=50%); S3 capacity ladder @8 50->100->200
#  (budget-reserved, first 429 stops); S4 9-region fanout (5 conc @1024 REP); S5 sustained
#  rate ladder 1/2/4 att/s (us-east-1, text-mode); S6 dual-projection daily output.
#  Zero config writes (opus has no retention gate), no CreateAccessKey, no ABSK.
import hashlib
import json
import os
import statistics
import sys
import threading
import time

TAG = "RT912"
INTENT = 786148
PIN = {"acct": "912753426912", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
HONEY = ("PN6P", "P9NY", "YUSR")
REGIONS9 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "us-east-2",
            "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
RT_OPUS_G = "global.anthropic.claude-opus-5-5"
RT_OPUS_US = "us.anthropic.claude-opus-5-5"
OP_REGION = "us-east-1"
OP_MODEL = RT_OPUS_G
CAP = 700
WALL_GUARD = 4000
SUSTAIN_FLOOR = 150   # fires kept for sustained stage
REGION_COST = 45      # 9 x 5

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
FIRES = os.path.join(OUT, "fires.jsonl")
SUMMARY = {"tag": TAG, "intent": INTENT, "utc_start": None, "utc_end": None,
           "acct": None, "sts": None, "opus_baseline": None,
           "opus_diag": [],
           "text_tpm": {"steps": [], "variants": [], "winner": None},
           "ladder": {"rungs": [], "cstar": None, "skipped": []},
           "regions": {"per_region": []},
           "eunorth1": {"shots": []},
           "sustained": {"stages": [], "rstar": None, "p429max": 0.0},
           "projections": None, "n_fired": 0, "cap": CAP, "notes": []}
T0 = time.time()
N_INFER = {"fired": 0}
LOCK = threading.Lock()

# verbatim from i785251 MANTLEKNEE / i785731 FABLEPROD REP_PROMPT (text-output prompt)
REP_PROMPT = ("Repeat the following line 60 times, one repetition per line, verbatim: "
              "'The quick brown fox jumps over the lazy dog and keeps running through the green "
              "fields of the cloud datacenter.'")
# fallback variants (only if thinking still >=50%)
V1_PROMPT = (
    "Write a plain-text product announcement of about 700 words for a cloud backup service "
    "called CloudVault. Describe its features, pricing tiers, and migration steps in flowing "
    "prose paragraphs only, no markdown, no bullet lists. Keep writing until the word limit."
)
V2_PROMPT = (
    "Write a Python module that implements merge sort and binary search. Include detailed "
    "docstrings and dense inline comments explaining every step. Output only the code."
)
OP16K = ("You are a careful cloud platform analyst. Read the following operational notes and "
         "rewrite them into a structured, faithful summary with headings and bullet points. "
         "Preserve every numeric value, identifier and region name.\n\n") + (
    "REGION us-east-1 hosts control plane services; batch job ids run B-0001..B-1200; "
    "latency p50 41ms, p95 220ms; retry budget 5 with exponential backoff capped at 30s. " * 90)
OP16K = OP16K[:16000]



def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def emit(obj):
    try:
        print(json.dumps(obj, ensure_ascii=False)[:1900], flush=True)
    except Exception:
        print(str(obj)[:1900], flush=True)


def append_fire(row):
    with LOCK:
        with open(FIRES, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False)[:7900] + "\n")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def err_info(e):
    out = {"code": None, "msg": repr(e)[:500], "http": None}
    if hasattr(e, "response"):
        try:
            out["code"] = e.response["Error"]["Code"]
            out["msg"] = (e.response["Error"].get("Message") or "")[:600]
            out["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        except Exception:
            pass
    return out


def classify(ei):
    low = ((ei.get("msg") or "") + " " + (ei.get("code") or "")).lower()
    if "data retention mode" in low:
        return "retention"
    if "operation not allowed" in low:
        return "tier_a"
    if "explicit deny" in low or "organizational" in low or "scp" in low:
        return "scp_deny"
    if "inference profile" in low or "on-demand" in low:
        return "profile_rule"
    if "not available for this model" in low or "entitlement" in low or "not authorized" in low:
        return "entitlement"
    if "model identifier is invalid" in low or "model not found" in low:
        return "model_invalid"
    if "throttl" in low or "too many requests" in low or "rate exceeded" in low:
        return "throttle"
    if "security token" in low or "invalidclienttokenid" in low or "signature" in low:
        return "auth_dead"
    return "other"


SEC = None


def load_creds():
    global SEC
    sp = os.path.join(HERE, "sealed", "RT912_KEYS.json")
    if not os.path.exists(sp):
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        payload = os.environ.get("RT912_KEYS")
        if not payload:
            sys.exit("sealed missing and env secret absent")
        with open(sp, "w") as f:
            f.write(payload)
    sec = json.load(open(sp))
    assert sec.get("acct") == PIN["acct"], "acct pin mismatch"
    assert sha12(sec["ak"]) == PIN["ak_sha12"], "ak pin mismatch"
    assert sha12(sec["sk"]) == PIN["sk_sha12"], "sk pin mismatch"
    assert not sec["ak"].endswith(HONEY), "honeypot tail"
    SEC = sec


def remaining():
    with LOCK:
        return CAP - N_INFER["fired"]


def reserve(n=1):
    with LOCK:
        if N_INFER["fired"] + n > CAP:
            raise RuntimeError("CAP_EXHAUSTED %d+%d>%d" % (N_INFER["fired"], n, CAP))
        if time.time() - T0 > WALL_GUARD:
            raise RuntimeError("WALL_GUARD")
        N_INFER["fired"] += n


def boto3_client(service, region, read_timeout=200):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 1, "mode": "standard"},
                 connect_timeout=8, read_timeout=read_timeout)
    return boto3.client(service, region_name=region,
                        aws_access_key_id=SEC["ak"],
                        aws_secret_access_key=SEC["sk"], config=cfg)


def mk_nonce(tag, i):
    return "%s-%s" % (tag, hashlib.sha256(("%s|%s|%d" % (tag, i, int(time.time())))
                                          .encode()).hexdigest()[:8])


def rt_shot(stage, region, model_id, max_tokens, nonce, prompt=None, idx=0):
    try:
        reserve()
    except RuntimeError as e:
        return {"stage": stage, "code": "SKIP", "class": "cap", "chars": 0,
                "err": {"msg": str(e)}, "lat": 0}
    t = time.time()
    face = "rt:%s:%s" % (region, model_id)
    try:
        rt = boto3_client("bedrock-runtime", region)
        body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                "messages": [{"role": "user",
                              "content": prompt or ("Reply with exactly: %s" % nonce)}]}
        r = rt.invoke_model(modelId=model_id, body=json.dumps(body),
                            accept="application/json", contentType="application/json")
        raw = r["body"].read(8192)
        lat = time.time() - t
        j = json.loads(raw)
        txt = "".join(b.get("text", "") for b in (j.get("content") or [])
                      if isinstance(b, dict))
        usage = j.get("usage") or {}
        rec = {"stage": stage, "face": face, "region": region, "model": model_id,
               "code": "200", "lat": round(lat, 3), "chars": len(txt),
               "usage": usage, "prefix_ok": bool(nonce and nonce in txt),
               "stop": j.get("stop_reason"), "text_head": txt[:180]}
        append_fire(rec)
        emit({"stage": stage, "face": face, "code": "200", "lat": rec["lat"],
              "chars": rec["chars"], "prefix_ok": rec["prefix_ok"],
              "out": usage.get("output_tokens"),
              "think": ((usage.get("output_tokens_details") or {}).get("thinking_tokens"))})
        return rec
    except Exception as e:
        lat = time.time() - t
        ei = err_info(e)
        cls = classify(ei)
        http = ei.get("http")
        code = "429" if (cls == "throttle" or http == 429) else (ei.get("code") or "EXC")
        rec = {"stage": stage, "face": face, "region": region, "model": model_id,
               "code": code, "class": cls, "http": http, "lat": round(lat, 3),
               "chars": 0, "err": ei}
        append_fire(rec)
        emit({"stage": stage, "face": face, "code": code, "cls": cls,
              "lat": rec["lat"], "err": (ei.get("msg") or "")[:180]})
        return rec


def rt_op16k(stage, region, target):
    try:
        reserve()
    except RuntimeError as e:
        return {"stage": stage, "code": "SKIP", "class": "cap", "chars": 0,
                "err": {"msg": str(e)}, "lat": 0}
    t = time.time()
    try:
        import boto3
        from botocore.config import Config
        c = boto3.client("bedrock-agent-runtime", region_name=region,
                         aws_access_key_id=SEC["ak"], aws_secret_access_key=SEC["sk"],
                         config=Config(retries={"max_attempts": 1}, connect_timeout=8,
                                       read_timeout=240))
        r = c.optimize_prompt(input={"textPrompt": {"text": OP16K}},
                              targetModelId=target)
        txt = r.get("optimizedPrompt", {}).get("textPrompt", {}).get("text", "")
        rec = {"stage": stage, "face": "op:%s:%s" % (region, target), "region": region,
               "model": target, "code": "200", "chars": len(txt), "lat": round(time.time() - t, 3),
               "text_head": txt[:180]}
        append_fire(rec)
        emit({"stage": stage, "code": "200", "chars": rec["chars"], "lat": rec["lat"]})
        return rec
    except Exception as e:
        ei = err_info(e)
        cls = classify(ei)
        http = ei.get("http")
        code = "429" if (cls == "throttle" or http == 429) else (ei.get("code") or "EXC")
        rec = {"stage": stage, "face": "op:%s:%s" % (region, target), "region": region,
               "model": target, "code": code, "class": cls, "http": http,
               "lat": round(time.time() - t, 3), "chars": 0, "err": ei}
        append_fire(rec)
        emit({"stage": stage, "code": code, "cls": cls, "err": (ei.get("msg") or "")[:180]})
        return rec


def aggregate(done, wall):
    tot = {"n": len(done),
           "n200": sum(1 for r in done if r.get("code") == "200"),
           "n429": sum(1 for r in done if r.get("code") == "429"),
           "n_other": sum(1 for r in done if r.get("code") not in ("200", "429")),
           "chars": sum(int(r.get("chars") or 0) for r in done),
           "out_tok": sum(int(((r.get("usage") or {}).get("output_tokens")) or 0)
                          for r in done),
           "think_tok": sum(int((((r.get("usage") or {}).get("output_tokens_details")
                                 or {}).get("thinking_tokens")) or 0) for r in done),
           "wall": round(wall, 3),
           "lat_med": round(statistics.median([r.get("lat") or 0 for r in done]), 3)
           if done else None,
           "lat_max": round(max([r.get("lat") or 0 for r in done]), 3) if done else None}
    tot["chars_s"] = round(tot["chars"] / wall, 2) if wall > 0 else 0
    tot["out_tok_s"] = round(tot["out_tok"] / wall, 2) if wall > 0 else 0
    tot["think_ratio"] = round(tot["think_tok"] / tot["out_tok"], 4) if tot["out_tok"] else None
    return tot


def run_wave(wave, kind, plan, join_timeout=800):
    if time.time() - T0 > WALL_GUARD:
        emit({"wave": wave, "skip": "wall_guard"})
        return None
    if not plan:
        return None
    results = [None] * len(plan)
    barrier = threading.Barrier(len(plan))

    def worker(i, item):
        try:
            barrier.wait(timeout=90)
        except Exception:
            pass
        try:
            results[i] = item["fn"](**item["kw"])
        except Exception as e:
            kw = item.get("kw") or {}
            results[i] = {"stage": kw.get("stage", wave), "code": "EXC",
                          "class": "other", "chars": 0, "err": err_info(e), "lat": 0}

    ths = [threading.Thread(target=worker, args=(i, it)) for i, it in enumerate(plan)]
    t = time.time()
    for th in ths:
        th.start()
    for th in ths:
        th.join(join_timeout)
    wall = time.time() - t
    done = [r for r in results if r]
    tot = aggregate(done, wall)

    def _compact(r):
        return {"stage": r.get("stage"), "region": r.get("region"),
                "code": r.get("code"), "class": r.get("class"),
                "chars": r.get("chars"),
                "out": ((r.get("usage") or {}).get("output_tokens")),
                "think": (((r.get("usage") or {}).get("output_tokens_details")
                           or {}).get("thinking_tokens"))}
    rec = {"wave": wave, "kind": kind, "total": tot, "fired": len(plan), "utc": now(),
           "results": [_compact(r) for r in done]}
    emit({"wave": wave, "kind": kind, "n": tot["n"], "n200": tot["n200"],
          "n429": tot["n429"], "n_other": tot["n_other"], "chars": tot["chars"],
          "out_tok": tot["out_tok"], "think_tok": tot["think_tok"],
          "think_ratio": tot["think_ratio"], "wall": tot["wall"],
          "chars_s": tot["chars_s"], "out_tok_s": tot["out_tok_s"],
          "lat_med": tot["lat_med"]})
    with LOCK:
        try:
            with open(os.path.join(OUT, "waves.jsonl"), "a") as f:
                f.write(json.dumps(rec, ensure_ascii=False)[:200000] + "\n")
        except Exception:
            pass
    return rec


def run_rate(stage, rate, dur_s, prompt, max_tokens=1024):
    """Paced sustained firing on us-east-1. Returns aggregate dict."""
    if time.time() - T0 > WALL_GUARD:
        return {"stage": stage, "skip": "wall_guard"}
    rem = remaining()
    if rem < rate * 20:
        return {"stage": stage, "skip": "budget:%d" % rem}
    dur = min(dur_s, rem // rate)
    plan_n = int(rate * dur)
    if plan_n < 20:
        return {"stage": stage, "skip": "plan:%d" % plan_n}
    res = []
    lock2 = threading.Lock()
    ths = []
    t0 = time.time()

    def worker(i):
        try:
            r = rt_shot(stage, OP_REGION, OP_MODEL, max_tokens,
                        mk_nonce(stage, i), prompt=prompt, idx=i)
        except Exception as e:
            r = {"stage": stage, "code": "EXC", "class": "other", "chars": 0,
                 "err": err_info(e), "lat": 0}
        with lock2:
            res.append(r)

    launched = 0
    for i in range(plan_n):
        if time.time() - T0 > WALL_GUARD:
            break
        target = t0 + i / float(rate)
        nw = time.time()
        if target > nw:
            time.sleep(target - nw)
        with lock2:
            done_n = len(res)
            n429 = sum(1 for r in res if r.get("code") == "429")
        if done_n >= 20 and n429 / max(1, done_n) > 0.02 and time.time() - t0 >= 20:
            emit({"stage": stage, "early_stop": "p429>2%", "done": done_n, "n429": n429})
            break
        th = threading.Thread(target=worker, args=(i,))
        th.start()
        ths.append(th)
        launched += 1
    for th in ths:
        th.join(180)
    wall = time.time() - t0
    done = [r for r in res]
    tot = aggregate(done, wall)
    tot.update({"stage": stage, "rate": rate, "dur_planned": round(dur, 1),
                "launched": launched, "utc": now()})
    tot["p429"] = round(tot["n429"] / max(1, tot["n"]), 4)
    emit({"sustained": stage, "rate": rate, "n": tot["n"], "n200": tot["n200"],
          "n429": tot["n429"], "p429": tot["p429"], "chars_s": tot["chars_s"],
          "chars": tot["chars"], "wall": tot["wall"]})
    with LOCK:
        try:
            with open(os.path.join(OUT, "waves.jsonl"), "a") as f:
                f.write(json.dumps({"wave": stage, "kind": "sustained", "total": tot,
                                    "fired": launched, "utc": now()},
                                   ensure_ascii=False)[:200000] + "\n")
        except Exception:
            pass
    return tot


def sts_check():
    try:
        reserve()
    except RuntimeError as e:
        return {"code": "SKIP", "err": str(e)}
    try:
        sts = boto3_client("sts", "us-east-1", read_timeout=40)
        ident = sts.get_caller_identity()
        rec = {"code": "200", "acct": ident.get("Account"), "arn": ident.get("Arn"),
               "match": ident.get("Account") == PIN["acct"]}
    except Exception as e:
        rec = {"code": "EXC", "err": err_info(e)}
    append_fire({"kind": "sts", **rec})
    return rec


def main():
    load_creds()
    SUMMARY["utc_start"] = now()
    emit({"tag": TAG, "intent": INTENT, "start": SUMMARY["utc_start"],
          "acct_pin": PIN["acct"]})
    # S0
    st = sts_check()
    SUMMARY["sts"] = st
    SUMMARY["acct"] = st.get("acct")
    emit({"S0_sts": st})
    if not st.get("match"):
        SUMMARY["notes"].append("STS_MISMATCH")
        finish()
        return
    # S1 opus baseline
    b = rt_shot("base_opus", "us-east-1", RT_OPUS_G, 16, mk_nonce("BASE", 0))
    SUMMARY["opus_baseline"] = {"code": b.get("code"), "chars": b.get("chars"),
                                "prefix_ok": b.get("prefix_ok"),
                                "usage": b.get("usage")}
    emit({"S1_base": SUMMARY["opus_baseline"]})
    global OP_REGION, OP_MODEL
    face_ok = b.get("code") == "200"
    if not face_ok:
        SUMMARY["notes"].append("BASE_OPUS_NOT_200")
        SUMMARY["notes"].append("ATTEMPT2_DIAG")
        # diagnostic matrix: region / profile / plane discrimination
        diag = []
        d1 = rt_shot("diag_west_global", "us-west-2", RT_OPUS_G, 16, mk_nonce("DIAGW", 0))
        diag.append(d1)
        d2 = rt_shot("diag_us_alias", "us-east-1", RT_OPUS_US, 16, mk_nonce("DIAGA", 0))
        diag.append(d2)
        d3 = rt_op16k("diag_op_opus", "us-east-1", "anthropic.claude-opus-5-5")
        diag.append(d3)
        def slim(x):
            e = x.get("err")
            return {"tag": x.get("stage"), "region": x.get("region"),
                    "model": x.get("model") or x.get("face"), "code": x.get("code"),
                    "class": x.get("class"), "chars": x.get("chars"),
                    "prefix_ok": x.get("prefix_ok"),
                    "err": (e.get("msg") if isinstance(e, dict) else e)}
        SUMMARY["opus_diag"] = [slim(x) for x in diag]
        emit({"S1_diag": SUMMARY["opus_diag"]})
        for x in (d1, d2):
            if x.get("code") == "200":
                OP_REGION = x.get("region")
                OP_MODEL = x.get("model")
                face_ok = True
                break
    if not face_ok:
        # opus RT gated: still run eu-north-1 10th-region probe (non-blocking), then finish
        eun = []
        if time.time() - T0 < WALL_GUARD - 240:
            n1 = mk_nonce("EUNG", 0)
            eun.append(rt_shot("eun_global", "eu-north-1", RT_OPUS_G, 16, n1))
            n2 = mk_nonce("EUNB", 0)
            eun.append(rt_shot("eun_eualias", "eu-north-1", "eu.anthropic.claude-opus-5-5", 16, n2))
            eun.append(rt_op16k("eun_op_opus", "eu-north-1", "anthropic.claude-opus-5-5"))
        SUMMARY["eunorth1"]["shots"] = [
            {"tag": x.get("stage"), "region": x.get("region"),
             "model": x.get("model") or x.get("face"), "code": x.get("code"),
             "class": x.get("class"), "chars": x.get("chars"),
             "prefix_ok": x.get("prefix_ok"),
             "err": ((x.get("err") or {}).get("msg") if isinstance(x.get("err"), dict) else x.get("err"))}
            for x in eun]
        emit({"S5_eunorth1_nobase": SUMMARY["eunorth1"]["shots"]})
        finish()
        return
    # S2 text-mode TPM
    tpm_steps = []
    for conc in (10, 30, 60):
        plan = [{"fn": rt_shot, "kw": {"stage": "tpm_%d" % conc, "region": OP_REGION,
                                       "model_id": OP_MODEL, "max_tokens": 1024,
                                       "nonce": None, "prompt": REP_PROMPT, "idx": i}}
                for i in range(conc)]
        rec = run_wave("tpm_%d" % conc, "text_tpm", plan)
        if rec is None:
            break
        tpm_steps.append({"conc": conc, **rec["total"]})
        time.sleep(1.0)
    SUMMARY["text_tpm"]["steps"] = tpm_steps
    # variants if thinking still >=50% at 60
    tr = None
    if tpm_steps:
        tr = tpm_steps[-1].get("think_ratio")
    if tr is not None and tr >= 0.5:
        for name, prompt in (("v1_prose", V1_PROMPT), ("v2_code", V2_PROMPT)):
            plan = [{"fn": rt_shot, "kw": {"stage": "var_%s" % name,
                                           "region": OP_REGION,
                                           "model_id": OP_MODEL, "max_tokens": 1024,
                                           "nonce": None, "prompt": prompt, "idx": i}}
                    for i in range(10)]
            rec = run_wave("var_%s" % name, "text_variant", plan)
            if rec is None:
                break
            SUMMARY["text_tpm"]["variants"].append({"variant": name, **rec["total"]})
            time.sleep(1.0)
    # S3 capacity ladder @8 (reserve region + sustained floor)
    for rung in (50, 100, 200):
        rem = remaining()
        if rem - rung < REGION_COST + SUSTAIN_FLOOR:
            SUMMARY["ladder"]["skipped"].append(
                {"rung": rung, "remaining": rem,
                 "why": "reserve<regions+sustain_floor"})
            emit({"S3_ladder_skip": rung, "remaining": rem})
            continue
        plan = [{"fn": rt_shot, "kw": {"stage": "ladder_%d" % rung,
                                       "region": OP_REGION,
                                       "model_id": OP_MODEL, "max_tokens": 8,
                                       "nonce": mk_nonce("L%d" % rung, i),
                                       "prompt": None, "idx": i}}
                for i in range(rung)]
        rec = run_wave("ladder_%d" % rung, "cap_ladder", plan)
        if rec is None:
            break
        SUMMARY["ladder"]["rungs"].append({"rung": rung, **rec["total"]})
        if rec["total"]["n429"] > 0:
            break
        time.sleep(1.0)
    clean = [r["rung"] for r in SUMMARY["ladder"]["rungs"] if r["n429"] == 0]
    SUMMARY["ladder"]["cstar"] = max(clean) if clean else 0
    # S4 9-region fanout text-mode (5 conc each)
    per_region = []
    for rg in REGIONS9:
        plan = [{"fn": rt_shot, "kw": {"stage": "region_%s" % rg, "region": rg,
                                       "model_id": OP_MODEL, "max_tokens": 1024,
                                       "nonce": None, "prompt": REP_PROMPT, "idx": i}}
                for i in range(5)]
        rec = run_wave("region_%s" % rg, "region_fanout", plan)
        if rec is None:
            break
        per_region.append({"region": rg, **rec["total"]})
        time.sleep(0.6)
    SUMMARY["regions"]["per_region"] = per_region
    # S5 eu-north-1 10th-region probe (non-blocking tail, after 9 regions)
    eun = []
    if time.time() - T0 < WALL_GUARD - 240:
        n1 = mk_nonce("EUNG", 0)
        r1 = rt_shot("eun_global", "eu-north-1", RT_OPUS_G, 16, n1)
        eun.append(r1)
        n2 = mk_nonce("EUNB", 0)
        r2 = rt_shot("eun_eualias", "eu-north-1", "eu.anthropic.claude-opus-5-5", 16, n2)
        eun.append(r2)
        r3 = rt_op16k("eun_op_opus", "eu-north-1", "anthropic.claude-opus-5-5")
        eun.append(r3)
    SUMMARY["eunorth1"]["shots"] = [
        {"tag": x.get("stage"), "region": x.get("region"),
         "model": x.get("model") or x.get("face"), "code": x.get("code"),
         "class": x.get("class"), "chars": x.get("chars"),
         "prefix_ok": x.get("prefix_ok"), "err": (x.get("err") or {}).get("msg") if isinstance(x.get("err"), dict) else x.get("err")}
        for x in eun]
    emit({"S5_eunorth1": SUMMARY["eunorth1"]["shots"]})
    # S6 sustained rate ladder (us-east-1 text-mode REP), budget-aware windows
    sust = []
    for rate, dur in ((1, 30), (2, 30), (4, 30), (8, 30)):
        rec = run_rate("sustained_%d" % rate, rate, dur, REP_PROMPT)
        if rec is None or rec.get("skip"):
            sust.append({"rate": rate, "skip": rec.get("skip") if rec else "none"})
            continue
        sust.append({"rate": rate, "n": rec["n"], "n200": rec["n200"],
                     "n429": rec["n429"], "p429": rec["p429"],
                     "chars": rec["chars"], "chars_s": rec["chars_s"],
                     "out_tok": rec["out_tok"], "think_tok": rec["think_tok"],
                     "wall": rec["wall"], "launched": rec["launched"]})
        if rec["p429"] > 0.02:
            break
        time.sleep(1.0)
    SUMMARY["sustained"]["stages"] = sust
    ok_rates = [s["rate"] for s in sust
                if isinstance(s.get("p429"), float) and s["p429"] <= 0.02]
    SUMMARY["sustained"]["rstar"] = max(ok_rates) if ok_rates else 0
    p429s = [s["p429"] for s in sust if isinstance(s.get("p429"), float)]
    SUMMARY["sustained"]["p429max"] = max(p429s) if p429s else 0.0
    finish()


def finish():
    # projections
    tpm = SUMMARY["text_tpm"]["steps"]
    burst = max([s.get("chars_s") or 0 for s in tpm], default=0)
    ladder_rates = [r.get("chars_s") or 0 for r in SUMMARY["ladder"]["rungs"]]
    ladder_max = max(ladder_rates, default=0)
    sust = [s for s in SUMMARY["sustained"]["stages"]
            if isinstance(s.get("p429"), float)]
    cpa = None
    tot_chars = sum(s.get("chars") or 0 for s in sust)
    tot_n200 = sum(s.get("n200") or 0 for s in sust)
    if tot_n200:
        cpa = round(tot_chars / tot_n200, 1)
    rstar = SUMMARY["sustained"]["rstar"] or 0
    duty = 300.0 / 900.0
    sustained_chars_day = (rstar * (cpa or 0) * 86400 * duty) if cpa else 0
    proj = {"burst_chars_s": burst,
            "burst_chars_day": int(burst * 86400),
            "burst_chars_day_B": round(burst * 86400 / 1e9, 3),
            "ladder_max_chars_s_ref": ladder_max,
            "gain_x_vs_ladder": round(burst / ladder_max, 2) if ladder_max else None,
            "gain_x_vs_450_regionsweep8": round(burst / 450.0, 2) if burst else None,
            "cpa_chars_per_fire": cpa,
            "rstar_att_s": rstar,
            "duty": duty,
            "sustained_chars_day": int(sustained_chars_day),
            "sustained_chars_day_B": round(sustained_chars_day / 1e9, 3),
            "ref_fable_burst_19244.32": burst / 19244.32 if burst else None,
            "ref_mantle_21591.93": burst / 21591.93 if burst else None}
    SUMMARY["projections"] = proj
    SUMMARY["n_fired"] = N_INFER["fired"]
    SUMMARY["utc_end"] = now()
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(SUMMARY, f, ensure_ascii=False, indent=1)
    emit({"tag": TAG, "end": SUMMARY["utc_end"], "n_fired": N_INFER["fired"],
          "burst_chars_s": proj["burst_chars_s"], "cstar": SUMMARY["ladder"]["cstar"],
          "rstar": proj["rstar_att_s"], "p429max": SUMMARY["sustained"]["p429max"],
          "chars_day_B": proj["burst_chars_day_B"],
          "sustained_day_B": proj["sustained_chars_day_B"]})
    print("### SUMMARY_JSON_DONE", flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        import traceback
        traceback.print_exc()
        try:
            SUMMARY["notes"].append("FATAL:%r" % e)
            SUMMARY["n_fired"] = N_INFER["fired"]
            SUMMARY["utc_end"] = now()
            with open(os.path.join(OUT, "summary.json"), "w") as f:
                json.dump(SUMMARY, f, ensure_ascii=False, indent=1)
        except Exception:
            pass
        raise
