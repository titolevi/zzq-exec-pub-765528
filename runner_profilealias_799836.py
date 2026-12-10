#!/usr/bin/env python3
# B2-PROFILEALIAS-PROBE-1 (intent 799836) — cross-region inference-profile alias
# acceptance probe on bedrock-agent-runtime optimize_prompt.
# 18 fires max, >=1s spacing, 60s per-fire timeout, ZERO retries (429 not retried).
# AWS calls happen ONLY inside this GitHub Actions runner.
import json
import os
import sys
import time
import hashlib
import traceback

import boto3
from botocore.config import Config

TAG = os.environ.get("PFA_TAG", "C004")
ACCT = os.environ.get("PFA_ACCT", "561071802175")
EXPECTED_ARN = os.environ.get("PFA_ARN", "arn:aws:iam::561071802175:root")
SILENCE_UNTIL = int(os.environ.get("PFA_SILENCE_UNTIL", "0") or 0)
T0 = int(os.environ.get("PFA_T0", "0") or 0)
OUT = os.environ.get("PFA_OUT", "pfa_out")
WALL_S = int(os.environ.get("PFA_WALL_S", "1200") or 1200)
FIRED_CAP = int(os.environ.get("PFA_FIRED_CAP", "40") or 40)

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"

# canonical 16K body (sha256=8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44)
INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(INSTR)
BODY = INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
BODY_SHA = hashlib.sha256(BODY.encode()).hexdigest()
assert len(BODY) == 16000 and BODY_SHA.startswith("8119a90a"), BODY_SHA

REG4 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
ALIAS4 = [("direct", MODEL_OPUS),
          ("us", "us." + MODEL_OPUS),
          ("eu", "eu." + MODEL_OPUS),
          ("global", "global." + MODEL_OPUS)]

CELLS = []
for _region in REG4:                      # region-major, 16 cells
    for _key, _mid in ALIAS4:
        CELLS.append({"alias": _key, "model_id": _mid, "region": _region})
# 2 fable alias controls @us-east-1
CELLS.append({"alias": "fable_direct", "model_id": MODEL_FABLE, "region": "us-east-1"})
CELLS.append({"alias": "fable_global", "model_id": "global." + MODEL_FABLE, "region": "us-east-1"})
assert len(CELLS) == 18

ALIAS_KEYS = {"us", "eu", "global", "fable_global"}
DIRECT_KEYS = {"direct", "fable_direct"}

CREDS = {"ak": "", "sk": ""}
ROWS = []
FIRED = {"n": 0}


def clip(s, n=600):
    try:
        return str(s).replace("\n", " ")[:n]
    except Exception:
        return ""


def err_info(e):
    try:
        rb = e.response
        meta = rb.get("ResponseMetadata", {})
        http = meta.get("HTTPStatusCode", 0) or 0
        code = rb.get("Error", {}).get("Code", "") or type(e).__name__
        msg = rb.get("Error", {}).get("Message", "") or str(e)
        return {"http": int(http), "code": clip(code, 120), "msg": clip(msg, 400)}
    except Exception:
        return {"http": 0, "code": type(e).__name__, "msg": clip(e, 400)}


def mk_client(svc, region, read_timeout):
    return boto3.client(svc, region_name=region,
                        aws_access_key_id=CREDS["ak"],
                        aws_secret_access_key=CREDS["sk"],
                        config=Config(retries={"max_attempts": 0},
                                      read_timeout=read_timeout, connect_timeout=15))


def _sts():
    try:
        c = mk_client("sts", "us-east-1", 30)
        ident = c.get_caller_identity()
        arn = str(ident.get("Arn", ""))
        return {"arn": arn, "account": str(ident.get("Account", "")),
                "match": arn == EXPECTED_ARN,
                "account_match": str(ident.get("Account", "")) == ACCT,
                "error": None}
    except Exception as e:
        info = err_info(e)
        return {"arn": "", "account": "", "match": False, "account_match": False,
                "error": "%s %s %s" % (info["http"], info["code"], info["msg"])}


def _longest_str(obj, best):
    if isinstance(obj, str):
        if len(obj) > len(best[0]):
            return (obj,)
        return best
    if isinstance(obj, dict):
        for v in obj.values():
            best = _longest_str(v, best)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            best = _longest_str(v, best)
    return best


def _iter_stream(st):
    if st is None:
        return
    try:
        for ev in st:
            yield ev, None
    except Exception as e:
        yield None, e


def wait_silence():
    now = time.time()
    if SILENCE_UNTIL > now:
        w = min(SILENCE_UNTIL - now, WALL_S)
        print("### WAIT_SILENCE %.1fs (until epoch %d)" % (w, SILENCE_UNTIL), flush=True)
        time.sleep(w)
    return round(time.time(), 3)


def fire_cell(cell):
    """One fire, ZERO retries. Returns row dict."""
    FIRED["n"] += 1
    t = time.time()
    http, code, chars, err = 0, "", 0, ""
    try:
        c = mk_client("bedrock-agent-runtime", cell["region"], 60)
        r = c.optimize_prompt(input={"textPrompt": {"text": BODY}},
                              targetModelId=cell["model_id"])
        best = ("",)
        for ev, exc in _iter_stream(r.get("optimizedPrompt")):
            if exc is not None:
                raise exc
            if isinstance(ev, dict):
                best = _longest_str(ev, best)
        chars = len(best[0])
        http, code = 200, ""
    except Exception as e:
        info = err_info(e)
        http, code, err = info["http"], info["code"], info["msg"]
    lat = int((time.time() - t) * 1000)
    row = {"stage": "alias_probe", "alias": cell["alias"], "model_id": cell["model_id"],
           "region": cell["region"], "http": http, "chars": chars, "code": code,
           "err": clip(err, 400), "lat_ms": lat, "t_epoch": round(time.time(), 3)}
    ROWS.append(row)
    print("### CELL alias=%s region=%s model=%s http=%s chars=%s code=%s lat_ms=%s" %
          (cell["alias"], cell["region"], cell["model_id"], http, chars, code, lat),
          flush=True)
    return row


def main():
    global CREDS
    t_start = time.time()
    try:
        data = json.loads(os.environ.get("PFA_KEYS", ""))
        cred = data["creds"][0]
        CREDS = {"ak": cred["ak"], "sk": cred["sk"]}
    except Exception as e:
        print("### ABORT creds_parse %s" % clip(e, 200), flush=True)
        return 2

    os.makedirs(OUT, exist_ok=True)
    t_sil = wait_silence()
    sts = _sts()
    print("### STS %s" % json.dumps(sts)[:500], flush=True)

    aborted = None
    if not sts.get("match"):
        aborted = "STS_MISMATCH"
    else:
        soft = max(WALL_S * 0.9, 1)
        last_start = 0.0
        for cell in CELLS:
            if FIRED["n"] >= FIRED_CAP:
                aborted = "FIRED_CAP"
                break
            if time.time() - t_start > soft:
                aborted = "WALL_SOFT"
                break
            gap = last_start + 1.0 - time.time()   # >=1s spacing between fire starts
            if gap > 0:
                time.sleep(gap)
            last_start = time.time()
            fire_cell(cell)

    n200 = sum(1 for r in ROWS if r["http"] == 200)
    n_reject = sum(1 for r in ROWS if 400 <= r["http"] < 500 and r["http"] != 429)
    n_other = len(ROWS) - n200 - n_reject
    alias200 = sum(1 for r in ROWS if r["http"] == 200 and r["alias"] in ALIAS_KEYS)
    direct200 = sum(1 for r in ROWS if r["http"] == 200 and r["alias"] in DIRECT_KEYS)
    cls = "ALIAS_ACCEPTED" if alias200 > 0 else "ALIAS_REJECTED"
    verdict = "PROFILEALIAS_%d_%d_%d" % (n200, n_reject, n_other)

    # 4x4 grid + 2 fable controls
    grid = {}
    for r in ROWS:
        grid.setdefault(r["alias"], {})[r["region"]] = {
            "http": r["http"], "chars": r["chars"], "code": r["code"],
            "err": r["err"], "lat_ms": r["lat_ms"]}

    summary = {
        "arm": "PROFILEALIAS", "intent": 799836, "tag": TAG, "acct": ACCT,
        "expected_arn": EXPECTED_ARN, "sts": sts,
        "body_sha256": BODY_SHA, "body_len": len(BODY),
        "silence_until": SILENCE_UNTIL, "t0": T0, "t_sil": t_sil,
        "cells_planned": len(CELLS), "fired_total": len(ROWS),
        "counters": {"n_200": n200, "n_reject": n_reject, "n_other": n_other,
                     "alias_200": alias200, "direct_200": direct200},
        "grid": grid, "verdict": verdict, "class": cls,
        "aborted": aborted,
        "t_start": round(t_start, 3), "t_end": round(time.time(), 3),
        "wall_s": round(time.time() - t_start, 1),
    }
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
    with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
        for r in ROWS:
            f.write(json.dumps(r) + "\n")
    print("### VERDICT %s" % verdict, flush=True)
    print("### CLASS %s" % cls, flush=True)
    print("### COUNTS %s" % json.dumps(summary["counters"]), flush=True)
    if aborted:
        print("### ABORTED %s" % aborted, flush=True)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(3)
