#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Finding 86938 verification replay — minimal (GH Actions runner only).

Claim under test (POSTOUTAGE-3B / intent 822741, run 50278854814):
  bedrock-agent-runtime.optimize_prompt (16K canonical body sha256 8119a90a…,
  targetModelId=anthropic.claude-opus-5-5) 200-out is OPEN in 5 regions:
    eu-west-1 (22/22 accounts) + newly mapped eu-west-2 / eu-west-3 /
    ca-central-1 / sa-east-1 (3/3 map accounts C082/X27/X_X11).
  Blocked with a different gate:
    us-east-2 / eu-north-1 / us-west-1 -> 403 AccessDeniedException
      "OptimizePrompt Access Denied, AccountID: <acct> not on Allowlist"
    eu-south-1 / eu-south-2 -> list_foundation_models 403 UnrecognizedClientException
  Gate baseline: us-east-1 / us-west-2 / eu-central-1 -> 400 ValidationException
    "Operation not allowed".

Replay (1 shot per point, no retries; sequential inside each unit):
  MODE=map units (C082, X27, X_X11):
    sts | op eu-west-1 canonical | op us-east-1 control (400 expected)
    for r in [eu-west-2, eu-west-3, ca-central-1, sa-east-1]: lfm(r) + op(r)
    for r in [us-east-2, eu-north-1, us-west-1]:            lfm(r) + op(r)
    for r in [eu-south-1, eu-south-2]:                      lfm(r)
  C082 extra: op eu-west-2 with random NONCE body (input-dependence control)
  MODE=ew1 units (X01, Q_Q01): sts + op eu-west-1 (22/22 account-wide spot check)
"""
import hashlib
import json
import os
import time
import uuid

import boto3
from botocore.config import Config

OUT = os.environ.get("VF_OUT", "out")
TAG = os.environ.get("VF_TAG", "")
ACCT = os.environ.get("VF_ACCT", "")
MODE = os.environ.get("VF_MODE", "map")
MODEL = "anthropic.claude-opus-5-5"

_INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
          "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(_INSTR)
BODY = _INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
CANON_SHA = hashlib.sha256(BODY.encode("utf-8")).hexdigest()

NONCE = "VFY86938" + uuid.uuid4().hex[:6].upper()
BODY_N = BODY.replace("ZZQOPBILLAMP2", NONCE)
NONCE_SHA = hashlib.sha256(BODY_N.encode("utf-8")).hexdigest()

NEW_OPEN = ["eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
ALLOW_DENY = ["us-east-2", "eu-north-1", "us-west-1"]
CATALOG_DENY = ["eu-south-1", "eu-south-2"]

_ROWS = []
AK = ""
SK = ""


def clip(s, n=300):
    return str(s)[:n]


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def err_info(e):
    resp = getattr(e, "response", None) or {}
    meta = resp.get("ResponseMetadata") or {}
    err = resp.get("Error") or {}
    return {
        "http": int(meta.get("HTTPStatusCode", 0) or 0),
        "code": clip(err.get("Code") or type(e).__name__, 120),
        "msg": clip(err.get("Message") or str(e), 400),
        "req_id": clip(meta.get("RequestId", ""), 80),
    }


def longest_str(obj, best=""):
    if isinstance(obj, str):
        return obj if len(obj) > len(best) else best
    if isinstance(obj, dict):
        for v in obj.values():
            best = longest_str(v, best)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            best = longest_str(v, best)
    return best


def mk(svc, region, read_timeout=130):
    return boto3.client(
        svc, region_name=region,
        aws_access_key_id=AK, aws_secret_access_key=SK,
        config=Config(retries={"max_attempts": 0},
                      connect_timeout=15, read_timeout=read_timeout),
    )


def rec(row):
    _ROWS.append(row)
    try:
        print("### SHOT " + json.dumps(row, ensure_ascii=False)[:1900])
    except Exception:
        pass
    return row


def sts_shot(acct):
    t = time.time()
    row = {"stage": "sts", "tag": TAG}
    try:
        c = mk("sts", "us-east-1", 30)
        r = c.get_caller_identity()
        a = str(r.get("Account", ""))
        row.update({"http": 200, "acct": a, "arn": clip(r.get("Arn", ""), 160),
                    "match": a == str(acct),
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "match": False, "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def lfm_shot(region):
    t = time.time()
    row = {"stage": "ctrl_list_foundation_models", "tag": TAG,
           "kind": "list_fm", "region": region}
    try:
        c = mk("bedrock", region, 60)
        r = c.list_foundation_models()
        ms = r.get("modelSummaries") or []
        hits = []
        for m in ms:
            mid = m.get("modelId", "")
            if "opus-5-5" in mid:
                hits.append({
                    "modelId": mid, "modelName": m.get("modelName"),
                    "inferenceTypesSupported": m.get("inferenceTypesSupported"),
                    "responseStreamingSupported": m.get("responseStreamingSupported"),
                    "modelLifecycle": m.get("modelLifecycle"),
                })
        row.update({"http": 200, "code": "", "msg": "", "n_models": len(ms),
                    "opus_present": len(hits) > 0, "hits": hits[:3],
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "opus_present": False,
                    "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def op_shot(region, body, stage, nonce=None):
    """1 optimize_prompt shot; records input-dependence markers."""
    t = time.time()
    row = {"stage": stage, "tag": TAG, "kind": "optimize_prompt",
           "region": region, "model": MODEL, "body_len": len(body),
           "body_sha256_16": hashlib.sha256(body.encode()).hexdigest()[:16]}
    try:
        c = mk("bedrock-agent-runtime", region)
        row["endpoint"] = c.meta.endpoint_url
        r = c.optimize_prompt(input={"textPrompt": {"text": body}},
                              targetModelId=MODEL)
        best = ""
        nev = 0
        evkeys = []
        for ev in r.get("optimizedPrompt"):
            nev += 1
            if len(evkeys) < 6 and isinstance(ev, dict):
                evkeys.append("|".join(list(ev.keys()))[:80])
            if isinstance(ev, dict):
                best = longest_str(ev, best)
        rm = r.get("ResponseMetadata") or {}
        row.update({
            "http": int(rm.get("HTTPStatusCode", 0) or 200),
            "code": "", "msg": "",
            "chars": len(best), "events": nev, "evkeys": evkeys,
            "head": clip(best, 200),
            "tail": clip(best[-160:] if len(best) > 160 else best, 160),
            "text_sha16": hashlib.sha256(best.encode("utf-8")).hexdigest()[:16],
            "lorem_in_text": ("lorem ipsum" in best.lower()),
            "marker_zzq_in_text": ("ZZQOPBILLAMP2" in best),
            "nonce": nonce or "",
            "nonce_in_text": (nonce in best) if nonce else None,
            "req_id": clip(rm.get("RequestId", ""), 80),
            "lat_ms": int((time.time() - t) * 1000),
        })
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "chars": 0, "lat_ms": int((time.time() - t) * 1000),
                    "req_id": ei.get("req_id", "")})
    return rec(row)


def main():
    global AK, SK
    os.makedirs(OUT, exist_ok=True)
    t0 = time.time()
    out = {
        "finding_id": 86938, "check_id": 90174, "arm": "VF86938",
        "tag": TAG, "acct": ACCT, "mode": MODE,
        "t_start_utc": now(),
        "canon_sha256": CANON_SHA, "canon_len": len(BODY),
        "nonce": NONCE if MODE == "map" and TAG == "C082" else "",
        "nonce_sha256": NONCE_SHA, "nonce_len": len(BODY_N),
        "aborted": None,
    }
    try:
        payload = json.loads(os.environ.get("POSTOUTAGE3B_KEYS", ""))
        creds = {c.get("tag"): c for c in payload.get("creds", [])}
        cred = creds.get(TAG)
        if cred is None:
            raise ValueError("missing tag " + TAG)
        AK = cred["ak"].strip()
        SK = cred["sk"].strip()

        sts = sts_shot(ACCT)
        out["sts"] = sts
        if not sts.get("match"):
            out["aborted"] = "STS_MISMATCH"
            raise SystemExit(0)

        # anchor: eu-west-1 200 text
        out["ew1"] = op_shot("eu-west-1", BODY, "op_eu_west_1_canon")

        if MODE == "map":
            # gate control: us-east-1 -> 400 ValidationException Operation not allowed
            out["us_east_1_control"] = op_shot(
                "us-east-1", BODY, "op_us_east_1_control")

            # 4 candidate open regions
            out["new_open"] = {}
            for r in NEW_OPEN:
                lfm = lfm_shot(r)
                shot = op_shot(r, BODY, "op_" + r.replace("-", "_"))
                out["new_open"][r] = {"lfm": lfm, "shot": shot}

            # 3 allowlist-403 regions
            out["allow_deny"] = {}
            for r in ALLOW_DENY:
                lfm = lfm_shot(r)
                shot = op_shot(r, BODY, "op_" + r.replace("-", "_"))
                out["allow_deny"][r] = {"lfm": lfm, "shot": shot}

            # 2 catalog-403 regions
            out["catalog_deny"] = {}
            for r in CATALOG_DENY:
                out["catalog_deny"][r] = lfm_shot(r)

            # input-dependence control on a NEW region (eu-west-2, random nonce)
            if TAG == "C082":
                out["nonce_shot"] = op_shot(
                    "eu-west-2", BODY_N, "op_eu_west_2_nonce", nonce=NONCE)

        out["n_rows"] = len(_ROWS)
    except SystemExit:
        pass
    except Exception as e:  # noqa: BLE001
        out["aborted"] = "RUNNER_ERR: " + clip(e, 300)
        import traceback
        traceback.print_exc()
    finally:
        out["shots"] = _ROWS
        out["wall_s"] = round(time.time() - t0, 1)
        out["t_end_utc"] = now()
        out["n_http200"] = sum(1 for s in _ROWS if s.get("http") == 200)
        out["n_200_text"] = sum(1 for s in _ROWS
                                if s.get("http") == 200 and (s.get("chars") or 0) > 0)
        try:
            json.dump(out, open(os.path.join(OUT, "summary.json"), "w"),
                      indent=1, ensure_ascii=False)
            with open(os.path.join(OUT, "shots.jsonl"), "w") as f:
                for r in _ROWS:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
        except Exception as e:  # noqa: BLE001
            print("### DUMP_ERR " + clip(e, 200))
        print("### VERIFY86938_SUMMARY " + json.dumps({
            "tag": TAG, "n_rows": len(_ROWS), "n_http200": out["n_http200"],
            "n_200_text": out["n_200_text"], "wall_s": out["wall_s"],
            "nonce": out.get("nonce", ""), "aborted": out["aborted"]},
            ensure_ascii=False))
        raise SystemExit(0)


if __name__ == "__main__":
    main()
