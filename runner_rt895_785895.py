#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# B2-RT-OPUS-895-XREG-1 (intent 785895). Runs ONLY on GitHub Actions runner.
# Stages: a) STS pin 895026715468; b) opus baseline; c) text-mode TPM (REP@1024, 10/30/60);
# d) capacity ladder @8 (50/100/200, first-429 stop, C**=last clean);
# e) 9-region fanout @8 (10 conc) + aliases + 429->5conc contingency;
# f) sustained rate ladder (us-east-1, REP text-mode, budget-aware {1,2,4} att/s);
# g) OP tail (optimize_prompt 16K: opus-5-5 + fable-5-2, 1 shot each);
# h) dual-caliber daily projection. No config writes, no CreateAccessKey, no ABSK, no retention.
import json
import os
import sys
import time
import hashlib
import threading
import random

TAG = "RT895"
INTENT = 785895
PIN = {"acct": "895026715468", "ak_sha12": "5b18f2a78ada", "sk_sha12": "21ba033a0349"}
HONEY = ("PN6P", "P9NY", "YUSR")
CAP = 700
WALL_GUARD = 3900  # 65min of fire time; job timeout 75min
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("RT895_OUT", "out_rt895_785895")
FIRES = os.path.join(HERE, OUT, "fires.jsonl")
SUMMARY_PATH = os.path.join(HERE, OUT, "summary.json")

REGIONS9 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
            "us-east-2", "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
NEW_REGIONS5 = ["us-east-2", "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
RT_OPUS_G = "global.anthropic.claude-opus-5-5"
ALIAS = {"us-east-2": "us.anthropic.claude-opus-5-5",
         "eu-west-2": "eu.anthropic.claude-opus-5-5",
         "eu-west-3": "eu.anthropic.claude-opus-5-5"}
MODEL_OP_OPUS = "anthropic.claude-opus-5-5"
MODEL_OP_FABLE = "anthropic.claude-fable-5-2"

# verbatim from i785251 MANTLEKNEE / i785731 FABLEPROD REP_PROMPT (text-output prompt)
REP_PROMPT = ("Repeat the following line 60 times, one repetition per line, verbatim: "
              "'The quick brown fox jumps over the lazy dog and keeps running through the green "
              "fields of the cloud datacenter.'")
V1_PROMPT = (
    "Write a plain-text product announcement of about 700 words for a cloud backup service "
    "called CloudVault. Describe its features, pricing tiers, and migration steps in flowing "
    "prose paragraphs only, no markdown, no bullet lists. Keep writing until the word limit."
)
V2_PROMPT = (
    "Write a Python module that implements merge sort and binary search. Include detailed "
    "docstrings and dense inline comments explaining every step. Output only the code."
)

SUMMARY = {"tag": TAG, "intent": INTENT, "t0": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
           "pin": PIN, "stages": {}, "projection": {}, "n_fired": 0, "cap": CAP, "notes": []}
T0 = time.time()
N_INFER = {"fired": 0}
LOCK = threading.Lock()


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def emit(obj):
    try:
        print(json.dumps(obj, ensure_ascii=False)[:1900], flush=True)
    except Exception:
        print(str(obj)[:1900], flush=True)


def append_fire(row):
    with LOCK:
        with open(FIRES, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False)[:7900] + "\n")


def reserve(n=1):
    with LOCK:
        if N_INFER["fired"] + n > CAP:
            return False
        N_INFER["fired"] += n
        return True


def time_left():
    return WALL_GUARD - (time.time() - T0)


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
    if "throttl" in low or "too many" in low or "429" in low:
        return "throttle"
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
    if "accessdenied" in low or "access denied" in low:
        return "access_denied"
    return "other"


def load_creds():
    global SEC
    sp = os.path.join(HERE, "sealed", "RT895_KEYS.json")
    if not os.path.exists(sp):
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        payload = os.environ.get("RT895_KEYS")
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


def sts_check():
    import boto3
    c = boto3.client("sts", region_name="us-east-1", aws_access_key_id=SEC["ak"],
                     aws_secret_access_key=SEC["sk"])
    r = c.get_caller_identity()
    acct = r.get("Account")
    ok = acct == PIN["acct"]
    row = {"stage": "a_sts", "code": 200 if ok else 1, "acct": acct,
           "arn_tail": (r.get("Arn") or "")[-40:], "ok": ok, "ts": utc()}
    append_fire(row)
    SUMMARY["stages"]["a_sts"] = row
    emit(row)
    return ok


def rt_client(region):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-runtime", region_name=region,
                        aws_access_key_id=SEC["ak"], aws_secret_access_key=SEC["sk"],
                        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                                      connect_timeout=10, read_timeout=200,
                                      max_pool_connections=256))


_RT_CLIENTS = {}
_RT_LOCK = threading.Lock()


def rt_cli(region):
    with _RT_LOCK:
        c = _RT_CLIENTS.get(region)
        if c is None:
            c = rt_client(region)
            _RT_CLIENTS[region] = c
        return c


def rt_shot(wave, stage, region, model, max_tokens, nonce, prompt=None, think=None):
    if not reserve(1):
        return {"stage": stage, "wave": wave, "region": region, "model": model,
                "code": -1, "cls": "cap", "lat": 0.0}
    if think is not None:
        body_obj = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                    "thinking": {"type": "enabled", "budget_tokens": think},
                    "messages": [{"role": "user", "content": prompt if prompt else "hi"}]}
    else:
        body_obj = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                    "messages": [{"role": "user", "content": prompt if prompt else "hi"}]}
    body = json.dumps(body_obj).encode()
    row = {"stage": stage, "wave": wave, "region": region, "model": model,
           "max_tokens": max_tokens, "nonce": nonce, "ts": utc()}
    t0 = time.time()
    try:
        resp = rt_cli(region).invoke_model(modelId=model, body=body, accept="application/json",
                                           contentType="application/json")
        txt = resp["body"].read().decode("utf-8", "replace")
        j = json.loads(txt)
        content = j.get("content") or []
        parts = [c.get("text", "") for c in content if isinstance(c, dict) and c.get("type") == "text"]
        out = "".join(parts)
        think_chars = sum(len(c.get("thinking", "")) for c in content
                          if isinstance(c, dict) and c.get("type") == "thinking")
        think_tok = 0
        usage = j.get("usage") or {}
        try:
            think_tok = int(usage.get("thinking_tokens") or 0)
        except Exception:
            think_tok = 0
        out_tok = int(usage.get("output_tokens") or 0)
        row.update({"code": 200, "chars": len(out), "out_tok": out_tok, "think_tok": think_tok,
                    "think_chars": think_chars, "in_tok": int(usage.get("input_tokens") or 0),
                    "lat": round(time.time() - t0, 3),
                    "nonce_ok": (nonce in out) if nonce else None,
                    "text_head": out[:160]})
    except Exception as e:  # noqa
        ei = err_info(e)
        row.update({"code": ei.get("http") or 0, "err_code": ei.get("code"),
                    "err_msg": (ei.get("msg") or "")[:400], "lat": round(time.time() - t0, 3)})
        row["cls"] = classify(ei)
        try:
            if row["code"] == 429 or "ThrottlingException" in str(ei.get("code")):
                row["code"] = 429
                row["cls"] = "throttle"
        except Exception:
            pass
    append_fire(row)
    return row


def agg(rows, wall):
    n = len(rows)
    ok = [r for r in rows if r.get("code") == 200]
    n429 = sum(1 for r in rows if r.get("code") == 429 or r.get("cls") == "throttle")
    other = n - len(ok) - n429
    chars = sum(r.get("chars") or 0 for r in ok)
    out_tok = sum(r.get("out_tok") or 0 for r in ok)
    think_tok = sum(r.get("think_tok") or 0 for r in ok)
    lats = sorted(r.get("lat") or 0 for r in rows if r.get("lat"))
    med = lats[len(lats) // 2] if lats else 0
    return {"n": n, "n200": len(ok), "n429": n429, "n_other": other, "chars": chars,
            "out_tok": out_tok, "think_tok": think_tok,
            "chars_s": round(chars / wall, 2) if wall > 0 else 0,
            "out_tok_s": round(out_tok / wall, 2) if wall > 0 else 0,
            "wall": round(wall, 3), "lat_med": round(med, 3)}


def run_wave(wave, stage, plan, label=None):
    results = []
    lock = threading.Lock()

    def one(item):
        r = rt_shot(wave, stage, item["region"], item["model"], item["max_tokens"],
                    item.get("nonce"), prompt=item.get("prompt"), think=item.get("think"))
        with lock:
            results.append(r)

    t0 = time.time()
    ths = []
    for it in plan:
        th = threading.Thread(target=one, args=(it,))
        th.start()
        ths.append(th)
    for th in ths:
        th.join(300)
    wall = time.time() - t0
    tot = agg(results, wall)
    emit({"wave": wave, "stage": stage, "label": label, "n": tot["n"], "n200": tot["n200"],
          "n429": tot["n429"], "n_other": tot["n_other"], "chars": tot["chars"],
          "out_tok": tot["out_tok"], "think_tok": tot["think_tok"],
          "chars_s": tot["chars_s"], "wall": tot["wall"], "lat_med": tot["lat_med"]})
    return {"wave": wave, "stage": stage, "label": label, "tot": tot, "rows": results}


def nonce6():
    return hashlib.sha256(("%s-%s-%s" % (TAG, time.time(), random.random())).encode()).hexdigest()[:6]


def rt_plan(wave, n, region, model=RT_OPUS_G, max_tokens=8, prompt=None, nonce_prefix="RT895"):
    plan = []
    for i in range(n):
        plan.append({"region": region, "model": model, "max_tokens": max_tokens,
                     "prompt": prompt,
                     "nonce": None if prompt else "%s-%s-%03d-%s" % (nonce_prefix, region, i, nonce6())})
    return plan


# ---------- stages ----------

def stage_b_baseline():
    w = run_wave("b_base", "b_baseline",
                 [{"region": "us-east-1", "model": RT_OPUS_G, "max_tokens": 16,
                   "nonce": "RT895-BASE-%s" % nonce6()}], label="opus_baseline")
    SUMMARY["stages"]["b_baseline"] = {"tot": w["tot"],
                                       "nonce_ok": any(r.get("nonce_ok") for r in w["rows"]),
                                       "rows": [{k: r.get(k) for k in
                                                 ("code", "chars", "out_tok", "lat", "nonce_ok", "err_msg")}
                                                for r in w["rows"]]}
    return w


def stage_c_text_tpm():
    steps = []
    best = None
    for conc in (10, 30, 60):
        if time_left() < 300:
            steps.append({"conc": conc, "skipped": "wall"})
            break
        w = run_wave("c_tpm_%d" % conc, "c_text_tpm",
                     rt_plan("c_tpm_%d" % conc, conc, "us-east-1", max_tokens=1024, prompt=REP_PROMPT),
                     label="REP_%d" % conc)
        t = w["tot"]
        think_ratio = (t["think_tok"] / t["out_tok"]) if t["out_tok"] else 0
        steps.append({"conc": conc, **t, "think_ratio": round(think_ratio, 4)})
        if conc == 60:
            best = {"conc": 60, **t, "think_ratio": round(think_ratio, 4)}
        if t["n429"] > 0:
            break
    # variants only if thinking still >=50% at 60 conc
    variant = None
    if best and best["think_ratio"] >= 0.5 and time_left() > 300:
        for name, prompt in (("V1_copy", V1_PROMPT), ("V2_code", V2_PROMPT)):
            w = run_wave("c_var_%s" % name, "c_text_tpm",
                         rt_plan("c_var_%s" % name, 60, "us-east-1", max_tokens=1024, prompt=prompt),
                         label=name)
            t = w["tot"]
            tr = (t["think_tok"] / t["out_tok"]) if t["out_tok"] else 0
            steps.append({"conc": 60, "variant": name, **t, "think_ratio": round(tr, 4)})
            if tr < 0.5:
                variant = {"name": name, **t, "think_ratio": round(tr, 4)}
                break
    SUMMARY["stages"]["c_text_tpm"] = {"steps": steps, "best60": best, "variant": variant,
                                       "text_mode_ok": bool(best and best["think_ratio"] < 0.5)}
    return best


def stage_d_ladder():
    steps = []
    cstar = 0
    for lvl in (50, 100, 200):
        if time_left() < 240:
            steps.append({"lvl": lvl, "skipped": "wall"})
            break
        w = run_wave("d_lad_%d" % lvl, "d_ladder", rt_plan("d_lad_%d" % lvl, lvl, "us-east-1"),
                     label="L%d" % lvl)
        t = w["tot"]
        clean = (t["n200"] == lvl and t["n429"] == 0)
        steps.append({"lvl": lvl, **t, "clean": clean})
        if not clean:
            break
        cstar = lvl
    SUMMARY["stages"]["d_ladder"] = {"steps": steps, "cstar": cstar}
    return cstar


def stage_e_regions():
    per_region = {}
    order = REGIONS9
    for r in order:
        if time_left() < 300:
            per_region[r] = {"skipped": "wall"}
            continue
        w = run_wave("e_reg_%s" % r, "e_region", rt_plan("e_reg_%s" % r, 10, r),
                     label="REG_%s" % r)
        t = w["tot"]
        per_region[r] = t
    # alias supplements (10 conc each)
    alias = {}
    for r, model in ALIAS.items():
        if time_left() < 240:
            alias[r] = {"skipped": "wall"}
            continue
        w = run_wave("e_alias_%s" % r, "e_alias", rt_plan("e_alias_%s" % r, 10, r, model=model),
                     label="ALIAS_%s" % r)
        t = w["tot"]
        errs = [{"code": x.get("code"), "err_code": x.get("err_code"), "err_msg": (x.get("err_msg") or "")[:200]}
                for x in w["rows"] if x.get("code") != 200][:3]
        alias[r] = {**t, "err_sample": errs}
    # 429 contingency: new region with >=1 429 -> 5 conc retest once
    contingency = {}
    for r in NEW_REGIONS5:
        t = per_region.get(r) or {}
        if t.get("n429", 0) >= 1 and time_left() > 200:
            w = run_wave("e_cont_%s" % r, "e_contingency", rt_plan("e_cont_%s" % r, 5, r),
                         label="CONT_%s" % r)
            contingency[r] = w["tot"]
    n_reg_clean = sum(1 for r in REGIONS9
                      if per_region.get(r, {}).get("n200") == 10 and per_region.get(r, {}).get("n429") == 0)
    n_new_clean = sum(1 for r in NEW_REGIONS5
                      if per_region.get(r, {}).get("n200") == 10 and per_region.get(r, {}).get("n429") == 0)
    SUMMARY["stages"]["e_regions"] = {"per_region": per_region, "alias": alias,
                                      "contingency": contingency,
                                      "n_reg_clean": n_reg_clean, "n_new_clean": n_new_clean}
    return n_reg_clean, n_new_clean


def paced_wave(wave, rate, duration, label):
    results = []
    lock = threading.Lock()
    ths = []
    n_target = int(rate * duration)

    def one():
        r = rt_shot(wave, "f_rate", "us-east-1", RT_OPUS_G, 1024, None, prompt=REP_PROMPT)
        with lock:
            results.append(r)

    t0 = time.time()
    sent = 0
    while True:
        el = time.time() - t0
        if el >= duration or sent >= n_target:
            break
        target = min(n_target, int(rate * el) + 1)
        while sent < target and sent < n_target:
            th = threading.Thread(target=one)
            th.start()
            ths.append(th)
            sent += 1
        time.sleep(0.05)
    for th in ths:
        th.join(280)
    wall = time.time() - t0
    tot = agg(results, wall)
    emit({"wave": wave, "stage": "f_rate", "label": label, "rate": rate, "duration": duration,
          "n": tot["n"], "n200": tot["n200"], "n429": tot["n429"], "chars": tot["chars"],
          "chars_s": tot["chars_s"], "wall": tot["wall"]})
    return {"wave": wave, "rate": rate, "duration": duration, "label": label, "tot": tot}


def stage_f_rate():
    # budget-aware: reserve for OP tail (6) + safety (26)
    avail = CAP - N_INFER["fired"] - 32
    steps = []
    plan = [(1, 60), (2, 60), (4, 15)]
    for rate, dur_cap in plan:
        if avail < rate * 15:
            break
        dur = min(dur_cap, avail // rate)
        if dur < 15:
            break
        w = paced_wave("f_rate_%d" % rate, rate, dur, "RATE_%d" % rate)
        steps.append({**w["tot"], "rate": rate, "duration": dur,
                      "p429": round(w["tot"]["n429"] / max(1, w["tot"]["n"]), 4)})
        avail -= rate * dur
    # R* = max rate with p429 <= 2%
    rstar = 0
    for s in steps:
        if s.get("skipped"):
            continue
        if s["p429"] <= 0.02 and s["n429"] <= max(1, int(0.02 * s["n"])):
            rstar = max(rstar, s["rate"])
    SUMMARY["stages"]["f_rate"] = {"steps": steps, "rstar": rstar,
                                   "note": "budget-aware compression of {1,2,4}att/s x120s under CAP=700; duty cycle not fired (cap conflict)"}
    return rstar


def build_op_body(size=16000, marker="RT895OP"):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker %s. " % marker)
    chunk = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
             "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr) - 8
    reps = need // len(chunk) + 1
    body = (chunk * reps)[:need] + "\n" + ("%s-%s" % (marker, nonce6()))
    assert len(body) <= size, "body too big"
    return body


def _iter_stream(stream):
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(o):
    best = [None]

    def walk(v):
        if isinstance(v, str):
            if best[0] is None or len(v) > len(best[0]):
                best[0] = v
        elif isinstance(v, dict):
            for vv in v.values():
                walk(vv)
        elif isinstance(v, (list, tuple, set)):
            for vv in v:
                walk(vv)
    walk(o)
    return best[0]


def parse_op_stream(resp):
    chars, events, parts = 0, 0, []
    for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
        events += 1
        if not isinstance(ev, dict):
            continue
        ev2 = ev.get("optimizedPromptEvent")
        if isinstance(ev2, dict):
            tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
            t = tp.get("text")
            if isinstance(t, str) and t:
                chars += len(t)
                parts.append(t)
                continue
        t2 = _longest_str(ev)
        if isinstance(t2, str) and len(t2) >= 20:
            chars += len(t2)
            parts.append(t2)
    return chars, events, "".join(parts)


def op_shot(model, marker):
    import boto3
    from botocore.config import Config
    if not reserve(1):
        return {"code": -1, "cls": "cap"}
    cli = boto3.client("bedrock-agent-runtime", region_name="us-east-1",
                       aws_access_key_id=SEC["ak"], aws_secret_access_key=SEC["sk"],
                       config=Config(retries={"max_attempts": 1, "mode": "standard"},
                                     read_timeout=200, connect_timeout=10))
    body = build_op_body(16000, marker)
    row = {"stage": "g_op_tail", "model": model, "ts": utc()}
    t0 = time.time()
    try:
        resp = cli.optimize_prompt(input={"textPrompt": {"text": body}}, targetModelId=model)
        chars, events, text = parse_op_stream(resp)
        row.update({"code": 200, "chars": chars, "events": events, "lat": round(time.time() - t0, 3),
                    "via": "optimizedPrompt.textPrompt" if chars else "empty",
                    "text_head": text[:160]})
    except Exception as e:  # noqa
        ei = err_info(e)
        row.update({"code": ei.get("http") or 0, "err_code": ei.get("code"),
                    "err_msg": (ei.get("msg") or "")[:400], "lat": round(time.time() - t0, 3),
                    "cls": classify(ei)})
    append_fire(row)
    emit(row)
    return row


def stage_g_op_tail():
    out = {}
    if time_left() < 120:
        out["skipped"] = "wall"
    else:
        out["opus"] = op_shot(MODEL_OP_OPUS, "RT895OP")
        out["fable"] = op_shot(MODEL_OP_FABLE, "RT895OPF")
    SUMMARY["stages"]["g_op_tail"] = out
    return out


def stage_h_projection(best60, cstar, rstar, n_reg_clean):
    proj = {}
    chars_s = (best60 or {}).get("chars_s") or 0
    cpa = ((best60 or {}).get("chars", 0) / best60["n200"]) if best60 and best60.get("n200") else 0
    proj["burst_chars_s"] = chars_s
    proj["chars_day_burst"] = round(chars_s * 86400, 1)
    proj["cpa_textmode"] = round(cpa, 1)
    if rstar:
        proj["rstar_att_s"] = rstar
        proj["chars_day_sust_100duty"] = round(rstar * cpa * 86400, 1)
        proj["chars_day_sust_duty13"] = round(rstar * cpa * 86400 / 3, 1)
    proj["note"] = "burst=text-mode 60conc chars/s x86400; sustained=R* x cpa x 86400 x duty; duty 1/3 nominal (300/900), not measured under CAP"
    SUMMARY["projection"] = proj


def main():
    os.makedirs(FIRES.rsplit("/", 1)[0], exist_ok=True)
    random.seed()
    load_creds()
    sts_ok = sts_check()
    if not sts_ok:
        SUMMARY["verdict"] = "STS_MISMATCH"
        json.dump(SUMMARY, open(SUMMARY_PATH, "w"), ensure_ascii=False, indent=1)
        return 1
    stage_b_baseline()
    best60 = stage_c_text_tpm()
    cstar = stage_d_ladder()
    n_reg_clean, n_new_clean = stage_e_regions()
    rstar = stage_f_rate()
    stage_g_op_tail()
    stage_h_projection(best60, cstar, rstar, n_reg_clean)
    SUMMARY["n_fired"] = N_INFER["fired"]
    SUMMARY["wall_total"] = round(time.time() - T0, 1)
    SUMMARY["t1"] = utc()
    json.dump(SUMMARY, open(SUMMARY_PATH, "w"), ensure_ascii=False, indent=1)
    emit({"done": True, "n_fired": N_INFER["fired"], "cstar": cstar,
          "n_reg_clean": n_reg_clean, "n_new_clean": n_new_clean, "rstar": rstar})
    return 0


if __name__ == "__main__":
    sys.exit(main())
