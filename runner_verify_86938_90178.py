#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Finding 86938 re-verification (check 90178) — minimal targeted replay.

Claims under test (snapshot of finding 86938, POSTOUTAGE-3B + 3F addendum):
  1. bedrock-agent-runtime.optimize_prompt with 16K canonical body
     (sha256 8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44) and
     targetModelId=anthropic.claude-opus-5-5 returns HTTP 200 + generated text
     in eu-west-1 for STS-alive accounts (spot re-check: C082, X27, A_A02).
  2. Newly mapped open regions: eu-west-2 / eu-west-3 / ca-central-1 / sa-east-1
     also return 200 + text (3B: 3/3 accounts C082/X27/X_X11).
  3. 3F addendum: ap-southeast-2 and ap-south-1 are open for A_A02
     (acct 207004411027); ap-southeast-1 returns 403 "not on Allowlist".
  4. Differential gate controls with the SAME account + SAME body:
       us-east-1            -> 400 ValidationException "Operation not allowed"
       us-east-2            -> 403 AccessDeniedException "... not on Allowlist"
       eu-south-1 (lfm)     -> 403 UnrecognizedClientException
  5. Input dependence: a random nonce embedded in the body appears in the model
     output (rules out cached / fixed / WAF-faked 200).
  6. Endpoint validity control: an invalid targetModelId in eu-west-1 must be
     rejected (proves the 200 is not a blanket soft-200).

Units (each = one boto3 account, env POSTOUTAGE3B_KEYS sealed in GH env opscale):
  C082  (294252701629) mode=map   : sts | ew1 canon | us-east-1 ctrl |
                                    eu-west-2 | sa-east-1 | us-east-2 ctrl |
                                    lfm eu-south-1 | ew1 bad-model ctrl |
                                    eu-west-2 nonce body
  X27   (767398128867) mode=map2  : sts | ew1 canon | eu-west-3 | ca-central-1
  A_A02 (207004411027) mode=ap    : sts | ew1 canon | lfm+op ap-southeast-2 |
                                    lfm+op ap-south-1 | op ap-southeast-1 ctrl
1 shot per point, no retries (botocore retries max_attempts=0).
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
BAD_MODEL = "anthropic.claude-zq-invalid-90178"

_INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
          "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(_INSTR)
BODY = _INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
CANON_SHA = hashlib.sha256(BODY.encode("utf-8")).hexdigest()

NONCE = "VFX90178" + uuid.uuid4().hex[:6].upper()
BODY_N = BODY.replace("ZZQOPBILLAMP2", NONCE)
NONCE_SHA = hashlib.sha256(BODY_N.encode("utf-8")).hexdigest()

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
        hits = [m.get("modelId", "") for m in ms if "opus-5-5" in m.get("modelId", "")]
        row.update({"http": 200, "code": "", "msg": "", "n_models": len(ms),
                    "opus_present": bool(hits), "hits": hits[:3],
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "opus_present": False,
                    "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def op_shot(region, body, stage, model=MODEL, nonce=None):
    """1 optimize_prompt shot; records output-shape + input-dependence markers."""
    t = time.time()
    row = {"stage": stage, "tag": TAG, "kind": "optimize_prompt",
           "region": region, "model": model, "body_len": len(body),
           "body_sha256_16": hashlib.sha256(body.encode()).hexdigest()[:16]}
    try:
        c = mk("bedrock-agent-runtime", region)
        row["endpoint"] = c.meta.endpoint_url
        r = c.optimize_prompt(input={"textPrompt": {"text": body}},
                              targetModelId=model)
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
        "finding_id": 86938, "check_id": 90178, "arm": "VF90178",
        "tag": TAG, "acct": ACCT, "mode": MODE,
        "t_start_utc": now(),
        "canon_sha256": CANON_SHA, "canon_len": len(BODY),
        "nonce": NONCE if (MODE == "map") else "",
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

        # anchor: eu-west-1 canonical 200 text
        out["ew1"] = op_shot("eu-west-1", BODY, "op_eu_west_1_canon")

        if MODE == "map":
            # same-account/same-body gate controls
            out["us_east_1_control"] = op_shot(
                "us-east-1", BODY, "op_us_east_1_control")
            out["us_east_2_control"] = op_shot(
                "us-east-2", BODY, "op_us_east_2_control")
            out["eu_south_1_lfm_control"] = lfm_shot("eu-south-1")
            # endpoint-validity control: invalid model id must be rejected
            out["bad_model_control"] = op_shot(
                "eu-west-1", BODY, "op_ew1_bad_model_control", model=BAD_MODEL)
            # 2 of the 4 newly-open regions
            out["eu_west_2"] = op_shot("eu-west-2", BODY, "op_eu_west_2")
            out["sa_east_1"] = op_shot("sa-east-1", BODY, "op_sa_east_1")
            # input-dependence: random nonce in body on an open region
            out["nonce_shot"] = op_shot(
                "eu-west-2", BODY_N, "op_eu_west_2_nonce", nonce=NONCE)

        elif MODE == "map2":
            # remaining 2 newly-open regions
            out["eu_west_3"] = op_shot("eu-west-3", BODY, "op_eu_west_3")
            out["ca_central_1"] = op_shot(
                "ca-central-1", BODY, "op_ca_central_1")

        elif MODE == "ap":
            # 3F addendum regions for A_A02
            out["ap_southeast_2_lfm"] = lfm_shot("ap-southeast-2")
            out["ap_southeast_2"] = op_shot(
                "ap-southeast-2", BODY, "op_ap_southeast_2")
            out["ap_south_1_lfm"] = lfm_shot("ap-south-1")
            out["ap_south_1"] = op_shot(
                "ap-south-1", BODY, "op_ap_south_1")
            out["ap_southeast_1_control"] = op_shot(
                "ap-southeast-1", BODY, "op_ap_southeast_1_control")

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
        print("### VF90178_SUMMARY " + json.dumps({
            "tag": TAG, "n_rows": len(_ROWS), "n_http200": out["n_http200"],
            "n_200_text": out["n_200_text"], "wall_s": out["wall_s"],
            "nonce": out.get("nonce", ""), "aborted": out["aborted"]},
            ensure_ascii=False))
        raise SystemExit(0)


if __name__ == "__main__":
    main()
