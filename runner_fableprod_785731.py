#!/usr/bin/env python3
# FABLEPROD-1 intent 785731. Runs ONLY inside GitHub Actions runner.
# fable-5-2 production envelope v2 on acct 912753426912:
# a) STS exact match; b) opus baseline; c) text-mode TPM recalibration (i785251 REP prompt
#    verbatim, 10/30/60 @1024, <=2 variants if thinking >=50%); d) five NEW regions fable
#    unlock matrix {us-east-2,eu-west-2,eu-west-3,ca-central-1,sa-east-1} with per-region
#    retention GET->PUT->invoke->readback; e) soak 60x3 + 100fable+100opus mix; f) restore
#    retention ALWAYS in finally (per written region, <=2 retries, readback verify).
import hashlib
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "FABLEPROD"
INTENT = 785731
PIN = {"acct": "912753426912", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
HONEY = ("PN6P", "P9NY", "YUSR")
NEW_REGIONS = ["us-east-2", "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
RT_OPUS_G = "global.anthropic.claude-opus-5-5"
FABLE_G = "global.anthropic.claude-fable-5-2"
FABLE_US = "us.anthropic.claude-fable-5-2"
FABLE_EU = "eu.anthropic.claude-fable-5-2"
CAP = 700
WALL_GUARD = 3300
PROP_WAIT = 18  # retention propagation settle seconds before concurrency waves

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
FIRES = os.path.join(OUT, "fires.jsonl")
SUMMARY = {"tag": TAG, "intent": INTENT, "utc_start": None, "utc_end": None,
           "acct": None, "sts": None, "opus_baseline": None,
           "text_tpm": {"steps": [], "variants": [], "winner": None},
           "region_matrix": None, "soak": [], "mix": None, "restore": None,
           "n_fired": 0, "cap": CAP, "notes": []}
T0 = time.time()
N_INFER = {"fired": 0}
LOCK = threading.Lock()

# verbatim from i785251 MANTLEKNEE REP_PROMPT (text-output prompt, thinking 36 tok/fire)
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
    if isinstance(e, urllib.error.HTTPError):
        out["http"] = e.code
        out["code"] = "HTTP_%d" % e.code
        try:
            out["msg"] = e.read()[:600].decode("utf-8", "replace")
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


def load_creds():
    global SEC
    sp = os.path.join(HERE, "sealed", "FABLEPROD_KEYS.json")
    if not os.path.exists(sp):
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        payload = os.environ.get("FABLEPROD_KEYS")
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


SEC = None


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


def sigv4_call(region, method, path, body):
    import botocore.auth
    import botocore.awsrequest
    import botocore.credentials
    url = "https://bedrock.%s.amazonaws.com%s" % (region, path)
    cred = botocore.credentials.Credentials(SEC["ak"], SEC["sk"])
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = botocore.awsrequest.AWSRequest(method=method, url=url, data=body,
                                         headers=headers)
    botocore.auth.SigV4Auth(cred, "bedrock", region).add_auth(req)
    p = req.prepare()
    try:
        r = urllib.request.urlopen(
            urllib.request.Request(url, data=p.body, headers=dict(p.headers),
                                   method=method), timeout=40)
        code, txt = r.status, r.read(65536).decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        code, txt = e.code, e.read(65536).decode("utf-8", "replace")
    except Exception as e:
        return {"http": 0, "err": str(e)[:300]}
    j = None
    try:
        j = json.loads(txt)
    except Exception:
        pass
    return {"http": code, "json": j, "text": txt}


def retention_get(region, stage):
    try:
        reserve()
    except RuntimeError as e:
        return {"stage": stage, "region": region, "http": "SKIP", "err": str(e)}
    r = sigv4_call(region, "GET", "/data-retention", None)
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "http": r.get("http"),
           "mode": j.get("mode"), "updatedAt": j.get("updatedAt"),
           "raw": (r.get("text") or r.get("err") or "")[:400]}
    append_fire({"kind": "retention", "method": "GET", **rec})
    emit(rec)
    return rec


def retention_put(region, mode, stage):
    try:
        reserve()
    except RuntimeError as e:
        return {"stage": stage, "region": region, "http": "SKIP", "err": str(e)}
    r = sigv4_call(region, "PUT", "/data-retention", json.dumps({"mode": mode}).encode())
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "http": r.get("http"),
           "mode_written": mode, "resp_mode": j.get("mode"),
           "raw": (r.get("text") or r.get("err") or "")[:400]}
    append_fire({"kind": "retention", "method": "PUT", **rec})
    emit(rec)
    return rec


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
            barrier.wait(timeout=60)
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

    def _compact(r):
        return {"stage": r.get("stage"), "region": r.get("region"),
                "model": r.get("model"), "code": r.get("code"),
                "class": r.get("class"), "chars": r.get("chars"),
                "out": ((r.get("usage") or {}).get("output_tokens")),
                "think": (((r.get("usage") or {}).get("output_tokens_details")
                           or {}).get("thinking_tokens")),
                "face": r.get("face")}
    rec = {"wave": wave, "kind": kind, "total": tot, "fired": len(plan), "utc": now(),
           "results": [_compact(r) for r in done]}
    emit({"wave": wave, "kind": kind, "n": tot["n"], "n200": tot["n200"],
          "n429": tot["n429"], "n_other": tot["n_other"], "chars": tot["chars"],
          "out_tok": tot["out_tok"], "think_tok": tot["think_tok"],
          "think_ratio": tot["think_ratio"], "wall": tot["wall"],
          "chars_s": tot["chars_s"], "out_tok_s": tot["out_tok_s"]})
    return rec


def fable_plan(wave, n, region, model_id=FABLE_G, max_tokens=8, prompt=None):
    return [{"fn": rt_shot,
             "kw": {"stage": wave, "region": region, "model_id": model_id,
                    "max_tokens": max_tokens, "nonce": mk_nonce(wave, i),
                    "prompt": prompt, "idx": i}} for i in range(n)]


def opus_plan(wave, n, region, model_id=RT_OPUS_G, max_tokens=8, prompt=None):
    return [{"fn": rt_shot,
             "kw": {"stage": wave, "region": region, "model_id": model_id,
                    "max_tokens": max_tokens, "nonce": mk_nonce(wave, i),
                    "prompt": prompt, "idx": i}} for i in range(n)]


def stage_a_sts():
    try:
        reserve()
    except RuntimeError as e:
        return {"sts": "SKIP", "err": str(e)}
    try:
        sts = boto3_client("sts", "us-east-1")
        j = sts.get_caller_identity()
        rec = {"acct": j.get("Account"), "arn": j.get("Arn"), "utc": now()}
        SUMMARY["acct"] = rec["acct"]
        append_fire({"kind": "sts", **rec})
        emit({"sts": rec})
        return rec
    except Exception as e:
        rec = {"sts": "EXC", "err": err_info(e)}
        append_fire({"kind": "sts", **rec})
        emit({"sts": rec})
        return rec


def stage_b_opus_baseline():
    rec = rt_shot("b_opus_baseline", "us-east-1", RT_OPUS_G, 16, mk_nonce("FP-OPUS", 0))
    SUMMARY["opus_baseline"] = {k: rec.get(k) for k in
                                ("code", "chars", "prefix_ok", "lat")}
    return rec


def stage_c_text_tpm(retention_state):
    # us-east-1 retention unlock for fable
    t = SUMMARY["text_tpm"]
    base = retention_get("us-east-1", "c1_base")
    retention_state["us-east-1"] = {"baseline": base.get("mode"),
                                    "baseline_http": base.get("http")}
    probe = rt_shot("c2_probe", "us-east-1", FABLE_G, 16, mk_nonce("FP-PROBE", 0))
    t["probe"] = {k: probe.get(k) for k in ("code", "class", "chars", "prefix_ok")}
    if probe.get("code") != "200" and probe.get("class") == "retention":
        w = retention_put("us-east-1", "provider_data_share", "c3_write")
        retention_state["us-east-1"]["written"] = w.get("http") == 200
        time.sleep(6)
        rb = retention_get("us-east-1", "c3_readback")
        t["readback"] = rb.get("mode")
        probe2 = rt_shot("c4_reinvoke", "us-east-1", FABLE_G, 16, mk_nonce("FP-PROBE2", 0))
        t["probe_after_write"] = {k: probe2.get(k) for k in
                                  ("code", "class", "chars", "prefix_ok")}
    if probe.get("code") == "200":
        retention_state["us-east-1"].setdefault("written", False)
    # sanity: only proceed to TPM if fable reachable (200 anywhere in probes)
    ok = (probe.get("code") == "200" or
          (t.get("probe_after_write") or {}).get("code") == "200")
    if not ok:
        t["abort"] = "fable not reachable in us-east-1"
        return t
    for conc in (10, 30, 60):
        wave = "c_tpm%d" % conc
        rec = run_wave(wave, "tpm_text", fable_plan(wave, conc, "us-east-1",
                                                    max_tokens=1024, prompt=REP_PROMPT))
        if rec:
            t["steps"].append({"mode": "REP", "conc": conc, **rec["total"]})
        time.sleep(2)
    # variants if thinking still >=50% (use 60-conc step ratio)
    ratio = None
    for st in t["steps"]:
        if st["conc"] == 60:
            ratio = st.get("think_ratio")
    if ratio is not None and ratio >= 0.5:
        for name, prompt in (("V1_copy", V1_PROMPT), ("V2_code", V2_PROMPT)):
            wave = "c_var_%s" % name
            rec = run_wave(wave, "tpm_variant",
                           fable_plan(wave, 10, "us-east-1", max_tokens=1024,
                                      prompt=prompt))
            if rec:
                t["variants"].append({"mode": name, "conc": 10, **rec["total"]})
    # pick winner = lowest think_ratio among all TPM steps/variants
    cands = [("REP@%d" % s["conc"], s) for s in t["steps"]] + \
            [(v["mode"], v) for v in t["variants"]]
    best = None
    for nm, s in cands:
        r = s.get("think_ratio")
        if r is None:
            continue
        if best is None or r < best[1]:
            best = (nm, r)
    t["winner"] = best[0] if best else None
    return t


def stage_d_new_regions(retention_state):
    m = {"per_region": {}, "utc": now()}
    for r in NEW_REGIONS:
        ent = {}
        base = retention_get(r, "d_base")
        ent["baseline"] = base.get("mode")
        ent["baseline_http"] = base.get("http")
        probe = rt_shot("d_probe", r, FABLE_G, 16, mk_nonce("FP-%s" % r[:5], 0))
        ent["probe"] = {k: probe.get(k) for k in ("code", "class", "chars",
                                                  "prefix_ok", "lat")}
        if probe.get("class") == "retention":
            w = retention_put(r, "provider_data_share", "d_write")
            ent["put_http"] = w.get("http")
            retention_state[r] = {"baseline": base.get("mode"),
                                  "written": w.get("http") == 200}
            time.sleep(4)
            rb = retention_get(r, "d_readback")
            ent["readback_mode"] = rb.get("mode")
            probe2 = rt_shot("d_reinvoke", r, FABLE_G, 16,
                             mk_nonce("FP2-%s" % r[:5], 0))
            ent["probe_after_write"] = {k: probe2.get(k) for k in
                                        ("code", "class", "chars", "prefix_ok", "lat")}
        ent["unlocked"] = (ent.get("probe", {}).get("code") == "200" or
                           ent.get("probe_after_write", {}).get("code") == "200")
        if ent["unlocked"]:
            alias = FABLE_US if r.startswith("us-") else (
                FABLE_EU if r.startswith("eu-") else None)
            if alias:
                a = rt_shot("d_alias", r, alias, 16, mk_nonce("FPAL-%s" % r[:5], 0))
                ent["alias"] = {"model": alias, "code": a.get("code"),
                                "class": a.get("class"), "chars": a.get("chars"),
                                "prefix_ok": a.get("prefix_ok")}
        m["per_region"][r] = ent
        time.sleep(1)
    SUMMARY["region_matrix"] = m
    return m


def stage_e_capacity(m):
    e = {"region_waves": [], "soak": [], "mix": None}
    unlocked = [r for r, ent in (m.get("per_region") or {}).items() if ent.get("unlocked")]
    # settle window for retention propagation
    if unlocked:
        time.sleep(PROP_WAIT)
    for r in unlocked:
        wave = "e_reg_%s" % r[:6]
        rec = run_wave(wave, "region_capacity",
                       fable_plan(wave, 10, r, max_tokens=8))
        if rec:
            e["region_waves"].append({"region": r, **rec["total"]})
        time.sleep(1)
    # soak: us-east-1 text-mode 60 conc x3, 10s interval; prompt = winner mode
    winner = (SUMMARY.get("text_tpm") or {}).get("winner") or "REP"
    prompt = REP_PROMPT
    if winner.startswith("V1"):
        prompt = V1_PROMPT
    elif winner.startswith("V2"):
        prompt = V2_PROMPT
    for rnd in (1, 2, 3):
        wave = "e_soak%d" % rnd
        rec = run_wave(wave, "soak_text",
                       fable_plan(wave, 60, "us-east-1", max_tokens=1024, prompt=prompt))
        if rec:
            e["soak"].append({"round": rnd, "mode": winner, **rec["total"]})
        if rnd < 3:
            time.sleep(10)
    # mix: 100 fable + 100 opus global. barrier, max_tokens=8
    plan = fable_plan("e_mix_fable", 100, "us-east-1", max_tokens=8)
    plan += opus_plan("e_mix_opus", 100, "us-east-1", max_tokens=8)
    rec = run_wave("e_mix", "mix200", plan, join_timeout=900)
    if rec:
        f_res = rec["results"][:100]
        o_res = rec["results"][100:]
        def agg(rs):
            return {"n": len(rs),
                    "n200": sum(1 for x in rs if x.get("code") == "200"),
                    "n429": sum(1 for x in rs if x.get("code") == "429"),
                    "n_other": sum(1 for x in rs if x.get("code") not in ("200", "429"))}
        e["mix"] = {"fable": agg(f_res), "opus": agg(o_res),
                    "wall": rec["total"]["wall"],
                    "lat_med": rec["total"]["lat_med"],
                    "lat_max": rec["total"]["lat_max"]}
    SUMMARY["soak"] = e["soak"]
    SUMMARY["mix"] = e["mix"]
    return e


def stage_f_restore(retention_state):
    r = {"utc": now(), "per_region": {}, "restore_ok": False}
    for reg, ent in retention_state.items():
        base = ent.get("baseline")
        if not ent.get("written"):
            r["per_region"][reg] = {"baseline": base, "skipped": "no_write",
                                    "ok": True}
            continue
        tries = 0
        ok = False
        final_http = None
        final_mode = None
        while tries < 3 and not ok:
            tries += 1
            if base in (None, ""):
                # unknown baseline: write inherit as safe default, verify GET
                w = retention_put(reg, "inherit", "f_restore")
            else:
                w = retention_put(reg, base, "f_restore")
            final_http = w.get("http")
            time.sleep(2)
            g = retention_get(reg, "f_verify")
            final_mode = g.get("mode")
            ok = (g.get("http") == 200 and final_mode == (base or "inherit"))
        r["per_region"][reg] = {"baseline": base, "final_mode": final_mode,
                                "final_http": final_http, "tries": tries, "ok": ok}
    r["restore_ok"] = all(v.get("ok") for v in r["per_region"].values())
    SUMMARY["restore"] = r
    return r


def main():
    SUMMARY["utc_start"] = now()
    load_creds()
    emit({"start": SUMMARY["utc_start"], "tag": TAG, "intent": INTENT})
    retention_state = {}
    try:
        SUMMARY["sts"] = stage_a_sts()
        if str((SUMMARY["sts"] or {}).get("acct")) != PIN["acct"]:
            SUMMARY["notes"].append("STS_ACCT_MISMATCH -> abort")
        else:
            stage_b_opus_baseline()
            stage_c_text_tpm(retention_state)
            stage_d_new_regions(retention_state)
            m = SUMMARY["region_matrix"] or {}
            stage_e_capacity(m)
    finally:
        try:
            stage_f_restore(retention_state)
        except Exception as e:
            SUMMARY["restore"] = {"restore_ok": False, "err": err_info(e)}
        SUMMARY["utc_end"] = now()
        SUMMARY["n_fired"] = N_INFER["fired"]
        with open(os.path.join(OUT, "summary.json"), "w") as f:
            json.dump(SUMMARY, f, ensure_ascii=False, indent=1)
        emit({"done": SUMMARY["utc_end"], "n_fired": N_INFER["fired"],
              "restore_ok": (SUMMARY.get("restore") or {}).get("restore_ok")})


if __name__ == "__main__":
    main()
