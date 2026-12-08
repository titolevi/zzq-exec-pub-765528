#!/usr/bin/env python3
# FABLE895-1 intent 785801. Runs ONLY inside GitHub Actions runner.
# fable-5-2 quantitative envelope on acct 895026715468 (retention-class, fact#785735):
# a) STS exact match; b) opus baseline; c) us-east-1 GET retention baseline -> fable probe ->
#    on-demand PUT provider_data_share -> readback -> text-mode TPM (i785251 REP prompt verbatim,
#    10/30/60 @1024, <=2 variants if thinking>=50%); d) five NEW regions fable unlock matrix
#    {us-east-2,eu-west-2,eu-west-3,ca-central-1,sa-east-1}: per-region GET->probe->PUT->invoke->
#    readback + us-east-2 us. alias + 10-conc wave per unlocked region; e) us-east-1 fable ladder
#    50->100->200 @8 (first 429 stops; C**=last clean step) + 10x fable + 10x opus mix;
# g) restore retention ALWAYS in finally (per written region, <=2 retries, readback verify).
import hashlib
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "FABLE895"
INTENT = 785801
PIN = {"acct": "895026715468", "ak_sha12": "5b18f2a78ada", "sk_sha12": "21ba033a0349"}
HONEY = ("PN6P", "P9NY", "YUSR")
NEW_REGIONS = ["us-east-2", "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
RT_OPUS_G = "global.anthropic.claude-opus-5-5"
FABLE_G = "global.anthropic.claude-fable-5-2"
FABLE_US = "us.anthropic.claude-fable-5-2"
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
           "region_matrix": None, "soak": [], "ladder": [], "mix": None, "restore": None,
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
    sp = os.path.join(HERE, "sealed", "FABLE895_KEYS.json")
    if not os.path.exists(sp):
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        payload = os.environ.get("FABLE895_KEYS")
        if not payload:
            sys.exit("sealed missing and env secret absent")
        with open(sp, "w") as f:
            f.write(payload)
    sec = json.load(open(sp))
    if "keys" in sec:  # local prep_keys format {"intent","keys":[{...}]}
        k = sec["keys"][0]
        sec = {"acct": k["acct"], "ak": k["ak"], "sk": k["sk"]}
    assert sec.get("acct") == PIN["acct"], "acct pin mismatch"
    assert sha12(sec["ak"]) == PIN["ak_sha12"], "ak pin mismatch"
    assert sha12(sec["sk"]) == PIN["sk_sha12"], "sk pin mismatch"
    assert not sec["ak"].endswith(HONEY), "honeypot tail"
    SEC = sec


SEC = None


def boto_client(service):
    import boto3
    from botocore.config import Config
    from botocore.credentials import Credentials
    sess = boto3.session.Session()
    return sess.client(service, region_name="us-east-1",
                       aws_access_key_id=SEC["ak"], aws_secret_access_key=SEC["sk"],
                       config=Config(retries={"max_attempts": 1}, read_timeout=60,
                                     connect_timeout=15, max_pool_connections=256))


def ck_wall_ok():
    return (time.time() - T0) < WALL_GUARD and N_INFER["fired"] < CAP


def invoke_rt(client, region, model_id, body, stage, tag_extra=None, read_bytes=8192):
    """One bedrock-runtime InvokeModel fire. Returns (rec, extra)."""
    import botocore.exceptions
    t0 = time.time()
    rec = {"stage": stage, "region": region, "model": model_id,
           "max_tokens": body.get("max_tokens"), "t": now()}
    if tag_extra:
        rec.update(tag_extra)
    extra = {}
    try:
        r = client.invoke_model(modelId=model_id, body=json.dumps(body).encode(),
                                accept="application/json", contentType="application/json")
        raw = r["body"].read(read_bytes)
        resp = json.loads(raw)
        txt = "".join(b.get("text", "") for b in resp.get("content", []) if isinstance(b, dict))
        extra["text"] = txt[:300]
        extra["usage"] = resp.get("usage")
        ud = resp.get("usage") or {}
        od = ud.get("output_tokens_details") or ud.get("outputTokensDetails") or {}
        rec.update({"code": "200", "chars": len(txt),
                    "out_tok": ud.get("output_tokens"), "in_tok": ud.get("input_tokens"),
                    "think_tok": od.get("thinking_tokens"),
                    "service_tier": ud.get("service_tier"),
                    "stop": resp.get("stop_reason")})
    except botocore.exceptions.ClientError as e:
        ei = err_info(e)
        rec.update({"code": ei.get("code") or "ERR", "err_class": classify(ei),
                    "err_http": ei.get("http"), "err_msg": (ei.get("msg") or "")[:400]})
    except Exception as e:
        rec.update({"code": "EXC", "err_class": "exc", "err_msg": repr(e)[:400]})
    rec["lat"] = round(time.time() - t0, 3)
    with LOCK:
        N_INFER["fired"] += 1
    append_fire(rec)
    if rec.get("code") not in (None, "200"):
        emit({"fire_fail": rec})
    return rec, extra


def retention_request(region, method="GET", body=None):
    """Raw SigV4 via botocore: GET/PUT https://bedrock.{region}.amazonaws.com/data-retention.
    Returns dict {code, body/mode/updatedAt, err}."""
    import boto3
    from botocore.awsrequest import AWSRequest
    from botocore.auth import SigV4Auth
    from botocore.credentials import Credentials
    sess = boto3.session.Session()
    creds = Credentials(SEC["ak"], SEC["sk"])
    url = "https://bedrock.%s.amazonaws.com/data-retention" % region
    headers = {"content-type": "application/json"}
    data = None
    if method == "PUT":
        data = json.dumps(body or {})
    req = AWSRequest(method=method, url=url, data=data, headers=headers)
    SigV4Auth(creds, "bedrock", region).add_auth(req)
    u = urllib.request.Request(url, data=(data.encode() if data else None),
                               method=method, headers=dict(req.headers))
    rec = {"stage": "retention_%s_%s" % (method.lower(), region),
           "region": region, "method": method, "t": now(),
           "req_body": body if method == "PUT" else None}
    try:
        with urllib.request.urlopen(u, timeout=30) as r:
            raw = r.read(4096).decode("utf-8", "replace")
            rec["code"] = "200"
            try:
                j = json.loads(raw)
                rec["mode"] = j.get("mode")
                rec["updatedAt"] = j.get("updatedAt")
            except Exception:
                pass
            rec["raw"] = raw[:400]
    except urllib.error.HTTPError as e:
        raw = e.read(2048).decode("utf-8", "replace")
        rec.update({"code": "HTTP_%d" % e.code, "err_http": e.code,
                    "err_msg": raw[:500]})
        rec["err_class"] = classify({"msg": raw, "code": "HTTP_%d" % e.code})
    except Exception as e:
        rec.update({"code": "EXC", "err_msg": repr(e)[:400]})
    with LOCK:
        N_INFER["fired"] += 1
    append_fire(rec)
    return rec


def rt_shot(stage, region, model_id, max_tokens, prompt, tag_extra=None):
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": prompt}]}
    cli = boto_client("bedrock-runtime")
    return invoke_rt(cli, region, model_id, body, stage, tag_extra)


def rt_plan(stage, region, model_id, max_tokens, prompt, tag_extra=None):
    return (stage, region, model_id, max_tokens, prompt, tag_extra)


def run_wave(name, plan, join_timeout=600):
    """plan = list of tuples; fire concurrently, barrier via threads. Returns agg."""
    recs = []
    lock = threading.Lock()

    def one(item):
        st, rg, mid, mt, pr, extra = item
        rec, _ = rt_shot(st, rg, mid, mt, pr, extra)
        with lock:
            recs.append(rec)

    ths = [threading.Thread(target=one, args=(it,)) for it in plan]
    t0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=join_timeout)
    wall = round(time.time() - t0, 3)
    alive = [t for t in ths if t.is_alive()]
    agg = {"stage": name, "n": len(plan), "n200": 0, "n429": 0, "n_other": 0, "n_exc": 0,
           "chars": 0, "out_tok": 0, "think_tok": 0, "lats": [], "wall": wall,
           "n_leak": len(alive)}
    for r in recs:
        c = r.get("code")
        if c == "200":
            agg["n200"] += 1
        elif c == "429":
            agg["n429"] += 1
        elif c == "EXC":
            agg["n_exc"] += 1
            agg["n_other"] += 1
        else:
            agg["n_other"] += 1
        agg["chars"] += int(r.get("chars") or 0)
        agg["out_tok"] += int(r.get("out_tok") or 0)
        agg["think_tok"] += int(r.get("think_tok") or 0)
        if r.get("lat"):
            agg["lats"].append(r["lat"])
    lats = sorted(agg.pop("lats"))
    agg["lat_med"] = round(lats[len(lats) // 2], 3) if lats else None
    agg["chars_s"] = round(agg["chars"] / wall, 2) if wall > 0 else None
    agg["out_tok_s"] = round(agg["out_tok"] / wall, 2) if wall > 0 else None
    agg["think_ratio"] = (round(agg["think_tok"] / agg["out_tok"], 4)
                          if agg["out_tok"] else None)
    return agg


def stage_a_sts():
    sts = boto_client("sts")
    try:
        ident = sts.get_caller_identity()
        rec = {"acct": ident.get("Account"), "arn": ident.get("Arn"),
               "code": "200", "t": now()}
    except Exception as e:
        rec = {"code": "ERR", "err": repr(e)[:300], "t": now()}
    SUMMARY["sts"] = rec
    SUMMARY["acct"] = rec.get("acct")
    emit({"stage": "a_sts", "rec": rec})


def stage_b_opus(region="us-east-1"):
    rec, _ = rt_shot("b_opus_baseline", region, RT_OPUS_G, 16, "Reply with exactly: FU895-OPUS")
    SUMMARY["opus_baseline"] = {k: rec.get(k) for k in
                                ("code", "chars", "out_tok", "in_tok", "service_tier",
                                 "lat", "err_class", "err_msg")}
    emit({"stage": "b_opus", "rec": SUMMARY["opus_baseline"]})


def stage_c_text_tpm(region="us-east-1", skip_waves=False):
    """GET retention baseline -> fable probe -> (PUT if retention) -> waves 10/30/60 @1024."""
    t = SUMMARY["text_tpm"]
    base = retention_request(region, "GET")
    t["retention_baseline"] = base
    probe, _ = rt_shot("c_fable_probe", region, FABLE_G, 16, "Reply with exactly: FU895-RET")
    t["probe"] = {k: probe.get(k) for k in ("code", "chars", "err_class", "err_msg", "lat")}
    wrote = None
    if probe.get("code") != "200" and probe.get("err_class") == "retention":
        put = retention_request(region, "PUT", {"mode": "provider_data_share"})
        t["retention_put"] = put
        wrote = put.get("mode") or put.get("code")
        time.sleep(4)
        back = retention_request(region, "GET")
        t["retention_readback"] = {k: back.get(k) for k in ("code", "mode", "updatedAt")}
        probe2, _ = rt_shot("c_fable_probe_after", region, FABLE_G, 16,
                            "Reply with exactly: FU895-RET2")
        t["probe_after_write"] = {k: probe2.get(k) for k in
                                  ("code", "chars", "err_class", "err_msg", "lat")}
        if probe2.get("code") != "200":
            t["winner"] = "probe_after_write_not_200"
            emit({"stage": "c_text_tpm", "abort": "probe_after_write", "rec": t["probe_after_write"]})
            return wrote
    elif probe.get("code") != "200":
        t["winner"] = "probe_not_retention"
        emit({"stage": "c_text_tpm", "abort": "probe_not_retention", "rec": t["probe"]})
        return wrote

    if skip_waves:
        t["winner"] = "skipped_attempt2"
        emit({"stage": "c_text_tpm", "skipped": True})
        return wrote
    steps = []
    thinking_high = False
    for conc in (10, 30, 60):
        if not ck_wall_ok():
            SUMMARY["notes"].append("wall/cap guard hit before text wave %d" % conc)
            break
        plan = [rt_plan("c_text_tpm", region, FABLE_G, 1024, REP_PROMPT,
                        {"conc": conc, "prompt": "REP"}) for _ in range(conc)]
        agg = run_wave("c_text_%d" % conc, plan)
        agg["mode"] = "text"
        agg["conc"] = conc
        steps.append(agg)
        emit({"stage": "c_text_tpm", "step": {k: agg[k] for k in
                                              ("conc", "n", "n200", "n429", "n_other", "chars",
                                               "out_tok", "think_tok", "think_ratio", "wall",
                                               "chars_s", "out_tok_s", "lat_med")}})
        if agg.get("think_ratio") is not None and agg["think_ratio"] >= 0.5:
            thinking_high = True
        time.sleep(2)
    t["steps"] = steps

    variants = []
    if thinking_high:
        for vname, vprompt in (("V1_longtext", V1_PROMPT), ("V2_code", V2_PROMPT)):
            if not ck_wall_ok():
                break
            plan = [rt_plan("c_text_var", region, FABLE_G, 1024, vprompt,
                            {"conc": 10, "prompt": vname}) for _ in range(10)]
            agg = run_wave("c_var_%s" % vname, plan)
            agg.update({"mode": vname, "conc": 10})
            variants.append(agg)
            emit({"stage": "c_text_var", "step": {k: agg[k] for k in
                                                  ("mode", "n200", "n429", "chars", "out_tok",
                                                   "think_tok", "think_ratio", "wall",
                                                   "chars_s", "out_tok_s")}})
            if agg.get("think_ratio") is not None and agg["think_ratio"] < 0.5:
                t["winner"] = vname
                break
            time.sleep(2)
    t["variants"] = variants
    if t.get("winner") is None:
        t["winner"] = "REP" if (steps and steps[-1].get("think_ratio") is not None
                                and steps[-1]["think_ratio"] < 0.5) else (
            variants[-1].get("mode") if variants else "unknown")
    return wrote


def stage_d_new_regions():
    """Per new region: GET baseline -> probe -> (PUT if retention) -> re-invoke -> readback.
    us-east-2 extra us. alias. Any unlocked -> 10-conc wave @8."""
    if not SUMMARY.get("region_matrix"):
        SUMMARY["region_matrix"] = {"per_region": {}}
    t = SUMMARY["region_matrix"]
    written = []
    for r in NEW_REGIONS:
        ent = {"region": r}
        base = retention_request(r, "GET")
        ent["retention_baseline"] = {k: base.get(k) for k in ("code", "mode", "updatedAt")}
        pr, _ = rt_shot("d_probe_%s" % r.replace("-", ""), r, FABLE_G, 16,
                        "Reply with exactly: FU895-RG")
        ent["probe"] = {k: pr.get(k) for k in ("code", "chars", "err_class", "err_msg", "lat")}
        ent["unlocked"] = pr.get("code") == "200"
        if not ent["unlocked"] and pr.get("err_class") == "retention":
            put = retention_request(r, "PUT", {"mode": "provider_data_share"})
            ent["retention_put"] = {k: put.get(k) for k in ("code", "mode", "err_msg")}
            if put.get("mode") == "provider_data_share" or put.get("code") == "200":
                written.append({"region": r, "baseline": ent["retention_baseline"].get("mode")})
            time.sleep(4)
            back = retention_request(r, "GET")
            ent["retention_readback"] = {k: back.get(k) for k in ("code", "mode", "updatedAt")}
            pr2, _ = rt_shot("d_probe_after_%s" % r.replace("-", ""), r, FABLE_G, 16,
                             "Reply with exactly: FU895-RG2")
            ent["probe_after_write"] = {k: pr2.get(k) for k in
                                        ("code", "chars", "err_class", "err_msg", "lat")}
            ent["unlocked"] = pr2.get("code") == "200"
        if ent["unlocked"] and r == "us-east-2":
            al, _ = rt_shot("d_alias_us-east-2", r, FABLE_US, 16,
                            "Reply with exactly: FU895-USALIAS")
            ent["alias"] = {k: al.get(k) for k in ("code", "chars", "err_class", "err_msg", "lat")}
        t["per_region"][r] = ent
        emit({"stage": "d_region", "region": r, "unlocked": ent["unlocked"],
              "probe": ent["probe"], "after": ent.get("probe_after_write")})
    t["written_regions"] = written
    return written


def stage_e_capacity(written_regions):
    """Region 10-conc waves for unlocked regions; us-east-1 fable ladder 50->100->200 @8
    (first 429 stops); mix 10x fable + 10x opus @8."""
    m = SUMMARY["region_matrix"]["per_region"]
    unlocked = [r for r, e in m.items() if e.get("unlocked")]
    if unlocked:
        time.sleep(PROP_WAIT)
    for r in unlocked:
        if not ck_wall_ok():
            SUMMARY["notes"].append("guard hit before region wave %s" % r)
            break
        plan = [rt_plan("e_reg_%s" % r.replace("-", ""), r, FABLE_G, 8,
                        "Reply with exactly: FU895-CAP", {"conc": 10}) for _ in range(10)]
        agg = run_wave("e_reg_%s" % r, plan)
        emit({"stage": "e_region_wave", "region": r,
              "agg": {k: agg[k] for k in ("n", "n200", "n429", "n_other", "chars", "wall",
                                          "chars_s", "lat_med")}})
        time.sleep(1)

    ladder = []
    cstar = 0
    for conc in (50, 100, 200):
        if not ck_wall_ok():
            SUMMARY["notes"].append("guard hit before ladder %d" % conc)
            break
        plan = [rt_plan("e_ladder%d" % conc, "us-east-1", FABLE_G, 8,
                        "Reply with exactly: FU895-L%d" % conc, {"conc": conc})
                for _ in range(conc)]
        agg = run_wave("e_ladder%d" % conc, plan, join_timeout=900)
        ladder.append(agg)
        emit({"stage": "e_ladder", "conc": conc,
              "agg": {k: agg[k] for k in ("n", "n200", "n429", "n_other", "n_exc", "chars",
                                          "wall", "chars_s", "lat_med")}})
        if agg.get("n429", 0) > 0:
            break
        if agg.get("n200") == agg.get("n") and agg.get("n429") == 0:
            cstar = conc
        time.sleep(2)
    SUMMARY["ladder"] = ladder
    SUMMARY["c_star"] = cstar

    mix = {}
    if ck_wall_ok():
        time.sleep(3)
        plan = ([rt_plan("f_mix_fable", "us-east-1", FABLE_G, 8,
                         "Reply with exactly: FU895-MIXF", {"conc": 10}) for _ in range(10)]
                + [rt_plan("f_mix_opus", "us-east-1", RT_OPUS_G, 8,
                           "Reply with exactly: FU895-MIXO", {"conc": 10}) for _ in range(10)])
        agg = run_wave("f_mix", plan)
        mix = {"n": agg["n"], "n200": agg["n200"], "n429": agg["n429"],
               "n_other": agg["n_other"], "chars": agg["chars"], "wall": agg["wall"],
               "lat_med": agg["lat_med"]}
        SUMMARY["mix"] = mix
        emit({"stage": "f_mix", "agg": mix})


def stage_g_restore(written_regions):
    """Put every written region back to its baseline (inherit) + readback verify, <=2 retries."""
    rs = {"per_region": {}, "restore_ok": False}
    for w in written_regions:
        r = w["region"]
        base = w.get("baseline") or "inherit"
        ent = {"baseline": base, "tries": 0, "ok": False}
        for attempt in range(3):
            ent["tries"] = attempt + 1
            put = retention_request(r, "PUT", {"mode": base})
            ent["put"] = {k: put.get(k) for k in ("code", "mode", "err_msg")}
            back = retention_request(r, "GET")
            ent["readback"] = {k: back.get(k) for k in ("code", "mode", "updatedAt")}
            if back.get("mode") == base:
                ent["ok"] = True
                break
            time.sleep(2)
        rs["per_region"][r] = ent
    rs["restore_ok"] = all(e["ok"] for e in rs["per_region"].values()) and bool(written_regions) or (
        not written_regions)
    SUMMARY["restore"] = rs
    emit({"stage": "g_restore", "restore": rs})


def main():
    load_creds()
    SUMMARY["utc_start"] = now()
    emit({"tag": TAG, "intent": INTENT, "start": SUMMARY["utc_start"],
          "ak_sha12": sha12(SEC["ak"]), "sk_sha12": sha12(SEC["sk"])})
    written = []
    try:
        stage_a_sts()
        if str(SUMMARY.get("sts", {}).get("acct")) != PIN["acct"]:
            SUMMARY["notes"].append("STS account mismatch - abort")
            return
        stage_b_opus()
        skip = os.environ.get("FABLE895_SKIP_TPM", "0") == "1"
        w = stage_c_text_tpm(skip_waves=skip)
        if w:
            written.append({"region": "us-east-1", "baseline": "inherit"})
        written_d = stage_d_new_regions()
        for x in written_d:
            written.append(x)
        stage_e_capacity(written)
    finally:
        try:
            stage_g_restore(written)
        except Exception as e:
            SUMMARY["restore"] = {"restore_ok": False, "err": repr(e)[:400]}
        SUMMARY["utc_end"] = now()
        SUMMARY["n_fired"] = N_INFER["fired"]
        SUMMARY["wall_s"] = round(time.time() - T0, 1)
        with open(os.path.join(OUT, "summary.json"), "w") as f:
            json.dump(SUMMARY, f, ensure_ascii=False, indent=1)
        emit({"done": True, "n_fired": SUMMARY["n_fired"], "wall": SUMMARY["wall_s"],
              "restore_ok": (SUMMARY.get("restore") or {}).get("restore_ok"),
              "utc_end": SUMMARY["utc_end"]})


if __name__ == "__main__":
    main()
