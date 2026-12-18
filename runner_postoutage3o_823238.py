#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""POSTOUTAGE-3O (intent 823238) runner — AP 2 regions: bedrock-runtime plane P00 probe.

Runs ONLY inside the own GitHub Actions runner (job-level environment: opscale).

Context:
  3C (fact 822819): eu-west-1 OP 200 vs bedrock-runtime 400.
  3I (fact 823207): eu-west-2 / eu-west-3 / ca-central-1 / sa-east-1 — OP gate
     4/4 200, bedrock-runtime plane 26 shots all 400/403, 0x200.
  3F (fact 822977): ap-southeast-2 / ap-south-1 are POSTOUTAGE-open (A_A02 gate 200).
  3J (fact 823169): Q_Q01 908142069343 gate 200 in all 7 open regions incl. AP 2.

This runner closes the last untested region plane (AP 2):
  S0  sts.get_caller_identity -> exact account match gate
  S1  per region in [ap-southeast-2, ap-south-1]:
        a) bedrock-agent-runtime.optimize_prompt 16K canonical body
           (sha256 8119a90a...), targetModelId=anthropic.claude-opus-5-5   [1 shot]
           -> must be HTTP 200 with chars>0 to call the region "OP gate 200"
        b) if gate 200:
             list_inference_profiles(region)  (read-only; opus-5-5/fable-5-2
                profile ids in-region: global./apac./us./eu. whichever exist)
             list_foundation_models(region)   (read-only; catalog context)
        c) bedrock-runtime plane, ONE shot per form (16K body, max_tokens 64):
             invoke_model: anthropic.claude-opus-5-5 (bare)
                           + every listed opus-5-5 / fable-5-2 profile id
                           + anthropic.claude-fable-5-2 (bare)
             converse            (opus bare)
             start_async_invoke  (opus bare)
             invoke_inline_agent (opus bare; bedrock-agent-runtime)
        every 200/400/403 code+msg recorded verbatim (msg clipped at 400 chars)

Shot cap: SHOT_CAP=60 total (OP gates + runtime shots).  No retries.
Any HTTP 200 with chars>0 -> P00 hit.
Verdict: POSTOUTAGE3O_<n_sts>_<n_gate200>_<n_rt200>

Discipline: no CreateAccessKey, no support/quota, no CN, no honeypot tails.
"""
import hashlib
import json
import os
import time
import uuid

import boto3
from botocore.config import Config

OUT = os.environ.get("PO3O_OUT", "out")
TAG = os.environ.get("PO3O_TAG", "Q_Q01").strip() or "Q_Q01"

REGIONS = ["ap-southeast-2", "ap-south-1"]
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
S3_URI = "s3://zzq-po3o-823238-probe/out/"

SHOT_CAP = 60
WALL_GUARD_S = 1500

# --- 16K canonical body (sha256 8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44) ---
_INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
          "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(_INSTR)
BODY = _INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
BODY_SHA = hashlib.sha256(BODY.encode("utf-8")).hexdigest()
assert len(BODY) == 16000 and BODY_SHA.startswith("8119a90a"), BODY_SHA

AK = ""
SK = ""
ACCT = ""
_ROWS = []
_N_SHOTS = 0


def clip(s, n=400):
    return str(s)[:n]


def rec(row):
    _ROWS.append(row)
    try:
        print("### SHOT " + json.dumps(row, ensure_ascii=False)[:1900])
    except Exception:
        pass
    return row


def mk(svc, region, read_timeout=60, connect_timeout=15):
    return boto3.client(
        svc, region_name=region,
        aws_access_key_id=AK, aws_secret_access_key=SK,
        config=Config(retries={"max_attempts": 0},
                      connect_timeout=connect_timeout,
                      read_timeout=read_timeout),
    )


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


def text_of_anthropic(j):
    if not isinstance(j, dict):
        return ""
    out = []
    for b in (j.get("content") or []):
        if isinstance(b, dict) and b.get("type") == "text":
            out.append(b.get("text", ""))
    return "".join(out)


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


def iter_stream(st):
    if st is None:
        return
    try:
        for ev in st:
            yield ev
    except Exception as e:  # noqa: BLE001
        yield {"__stream_exc__": clip(e, 300)}


def shot_ok():
    """Reserve one shot against SHOT_CAP."""
    global _N_SHOTS
    if _N_SHOTS >= SHOT_CAP:
        return False
    _N_SHOTS += 1
    return True


# ---------------- stages ----------------

def do_sts():
    t = time.time()
    row = {"stage": "sts_get_caller_identity", "kind": "sts"}
    try:
        c = mk("sts", "us-east-1", 30)
        r = c.get_caller_identity()
        acct = str(r.get("Account", ""))
        row.update({"http": 200, "code": "", "msg": "",
                    "acct": acct, "arn": clip(r.get("Arn", ""), 200),
                    "match": acct == ACCT,
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "match": False, "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def op_gate(stage, region):
    """One optimize_prompt gate shot (16K body, opus-5-5) at <region>."""
    t = time.time()
    row = {"stage": stage, "kind": "optimize_prompt", "region": region,
           "model": MODEL_OPUS}
    if not shot_ok():
        row.update({"http": 0, "code": "SHOT_CAP", "msg": "skipped",
                    "chars": 0, "lat_ms": 0})
        return rec(row)
    try:
        c = mk("bedrock-agent-runtime", region, 120)
        r = c.optimize_prompt(input={"textPrompt": {"text": BODY}},
                              targetModelId=MODEL_OPUS)
        best = ""
        nev = 0
        sexc = ""
        for ev in iter_stream(r.get("optimizedPrompt")):
            nev += 1
            if isinstance(ev, dict) and "__stream_exc__" in ev:
                sexc = ev["__stream_exc__"]
                break
            best = longest_str(ev, best)
        row.update({"http": 200, "code": "", "msg": "",
                    "chars": len(best), "events": nev,
                    "head": clip(best, 100),
                    "lat_ms": int((time.time() - t) * 1000)})
        if sexc:
            row["stream_exc"] = sexc
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "chars": 0, "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def do_list_inference_profiles(region):
    """Read-only @ region: enumerate inference profiles for opus-5-5/fable-5-2."""
    t = time.time()
    row = {"stage": "ctrl_list_inference_profiles", "kind": "list_ip",
           "region": region}
    try:
        c = mk("bedrock", region, 60)
        r = c.list_inference_profiles(maxResults=100)
        ps = r.get("inferenceProfileSummaries") or []
        opus_hits = []
        fable_hits = []
        for p in ps:
            pid = p.get("inferenceProfileId", "")
            arns = [m.get("modelArn", "") for m in (p.get("models") or [])]
            blob = pid + " " + " ".join(arns)
            item = {"id": pid, "type": p.get("type"), "status": p.get("status"),
                    "models": arns[:5]}
            if "opus-5-5" in blob:
                opus_hits.append(item)
            if "fable-5-2" in blob:
                fable_hits.append(item)
        row.update({
            "http": 200, "code": "", "msg": "",
            "n_profiles": len(ps),
            "n_opus_hits": len(opus_hits),
            "n_fable_hits": len(fable_hits),
            "opus_hits": opus_hits[:10],
            "fable_hits": fable_hits[:10],
            "lat_ms": int((time.time() - t) * 1000),
        })
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "opus_hits": [], "fable_hits": [],
                    "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def do_list_foundation_models(region):
    t = time.time()
    row = {"stage": "ctrl_list_foundation_models", "kind": "list_fm",
           "region": region}
    try:
        c = mk("bedrock", region, 60)
        r = c.list_foundation_models()
        ms = r.get("modelSummaries") or []
        hits = []
        for m in ms:
            mid = m.get("modelId", "")
            if "opus-5-5" in mid or "fable-5-2" in mid:
                hits.append({
                    "modelId": mid,
                    "inferenceTypesSupported": m.get("inferenceTypesSupported"),
                    "responseStreamingSupported": m.get("responseStreamingSupported"),
                    "modelLifecycle": m.get("modelLifecycle"),
                })
        row.update({
            "http": 200, "code": "", "msg": "",
            "n_models": len(ms),
            "opus_present": any("opus-5-5" in (x.get("modelId") or "") for x in ms),
            "fable_present": any("fable-5-2" in (x.get("modelId") or "") for x in ms),
            "hits": hits[:8],
            "lat_ms": int((time.time() - t) * 1000),
        })
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def invoke_body():
    return json.dumps({
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 64,
        "messages": [{"role": "user",
                      "content": [{"type": "text", "text": BODY}]}],
    })


def invoke_model_shot(stage, model_id, region):
    t = time.time()
    row = {"stage": stage, "kind": "invoke_model", "region": region,
           "model": model_id}
    if not shot_ok():
        row.update({"http": 0, "code": "SHOT_CAP", "msg": "skipped",
                    "chars": 0, "lat_ms": 0})
        return rec(row)
    body = invoke_body()
    try:
        c = mk("bedrock-runtime", region, 120)
        r = c.invoke_model(modelId=model_id, body=body,
                           contentType="application/json",
                           accept="application/json")
        raw = r["body"].read()
        j = json.loads(raw.decode("utf-8", "replace"))
        text = text_of_anthropic(j)
        meta = r.get("ResponseMetadata") or {}
        row.update({"http": 200, "code": "", "msg": "",
                    "req_id": clip(meta.get("RequestId", ""), 80),
                    "chars": len(text), "head": clip(text, 120),
                    "stop_reason": j.get("stop_reason"),
                    "usage": j.get("usage"),
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "req_id": ei.get("req_id", ""),
                    "chars": 0, "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def converse_shot(region):
    t = time.time()
    row = {"stage": "rt_converse", "kind": "converse",
           "region": region, "model": MODEL_OPUS}
    if not shot_ok():
        row.update({"http": 0, "code": "SHOT_CAP", "msg": "skipped",
                    "chars": 0, "lat_ms": 0})
        return rec(row)
    try:
        c = mk("bedrock-runtime", region, 120)
        r = c.converse(modelId=MODEL_OPUS,
                       messages=[{"role": "user",
                                  "content": [{"text": BODY}]}],
                       inferenceConfig={"maxTokens": 64})
        content = ((r.get("output") or {}).get("message") or {}).get("content") or []
        text = "".join(b.get("text", "") for b in content
                       if isinstance(b, dict))
        meta = r.get("ResponseMetadata") or {}
        row.update({"http": 200, "code": "", "msg": "",
                    "req_id": clip(meta.get("RequestId", ""), 80),
                    "chars": len(text), "head": clip(text, 120),
                    "stopReason": r.get("stopReason"),
                    "usage": r.get("usage"),
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "req_id": ei.get("req_id", ""),
                    "chars": 0, "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def start_async_invoke_shot(region):
    t = time.time()
    row = {"stage": "rt_start_async_invoke", "kind": "start_async_invoke",
           "region": region, "model": MODEL_OPUS}
    if not shot_ok():
        row.update({"http": 0, "code": "SHOT_CAP", "msg": "skipped",
                    "chars": 0, "lat_ms": 0})
        return rec(row)
    model_input = json.loads(invoke_body())
    try:
        c = mk("bedrock-runtime", region, 60)
        r = c.start_async_invoke(
            modelId=MODEL_OPUS,
            modelInput=model_input,
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": S3_URI}},
        )
        meta = r.get("ResponseMetadata") or {}
        row.update({"http": 200, "code": "", "msg": "", "chars": 0,
                    "req_id": clip(meta.get("RequestId", ""), 80),
                    "invocationArn": clip(r.get("invocationArn", ""), 220),
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "req_id": ei.get("req_id", ""),
                    "chars": 0, "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def inline_agent_shot(region):
    t = time.time()
    nonce = "PO3OIA" + uuid.uuid4().hex[:8].upper()
    sess = "po3o-" + uuid.uuid4().hex[:20]
    row = {"stage": "agent_invoke_inline_agent", "kind": "invoke_inline_agent",
           "region": region, "model": MODEL_OPUS, "nonce": nonce}
    if not shot_ok():
        row.update({"http": 0, "code": "SHOT_CAP", "msg": "skipped",
                    "chars": 0, "lat_ms": 0})
        return rec(row)
    try:
        c = mk("bedrock-agent-runtime", region, 120)
        r = c.invoke_inline_agent(
            foundationModel=MODEL_OPUS,
            instruction="Reply with the single word: %s" % nonce,
            sessionId=sess,
            enableTrace=False,
            actionGroups=[],
        )
        parts = []
        nev = 0
        sexc = ""
        for ev in iter_stream(r.get("completion")):
            nev += 1
            if isinstance(ev, dict) and "__stream_exc__" in ev:
                sexc = ev["__stream_exc__"]
                break
            if isinstance(ev, dict) and "chunk" in ev:
                ch = ev.get("chunk") or {}
                b = ch.get("bytes")
                if isinstance(b, (bytes, bytearray)):
                    parts.append(bytes(b).decode("utf-8", "replace"))
            if nev >= 80:
                break
        text = "".join(parts)
        row.update({"http": 200, "code": "", "msg": "",
                    "chars": len(text), "events": nev,
                    "head": clip(text, 160),
                    "lat_ms": int((time.time() - t) * 1000)})
        if sexc:
            row["stream_exc"] = sexc
    except Exception as e:  # noqa: BLE001
        ei = err_info(e)
        row.update({"http": ei["http"], "code": ei["code"], "msg": ei["msg"],
                    "req_id": ei.get("req_id", ""),
                    "chars": 0, "lat_ms": int((time.time() - t) * 1000)})
    return rec(row)


def uniq(seq):
    out = []
    for x in seq:
        if x and x not in out:
            out.append(x)
    return out


def profile_ids(lip):
    """all opus-5-5 / fable-5-2 inference-profile ids listed in-region."""
    opus_ids = []
    fable_ids = []
    for h in (lip.get("opus_hits") or []):
        pid = (h.get("id") or "")
        if "opus-5-5" in pid and pid not in opus_ids:
            opus_ids.append(pid)
    for h in (lip.get("fable_hits") or []):
        pid = (h.get("id") or "")
        if "fable-5-2" in pid and pid not in fable_ids:
            fable_ids.append(pid)
    return opus_ids, fable_ids


def dump(summary, job0):
    try:
        os.makedirs(OUT, exist_ok=True)
        summary["wall_s"] = round(time.time() - job0, 1)
        summary["n_shot_rows"] = len(_ROWS)
        json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
                  indent=1, ensure_ascii=False)
        with open(os.path.join(OUT, "shots.jsonl"), "w") as f:
            for r in _ROWS:
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
    except Exception as e:  # noqa: BLE001
        print("### DUMP_ERR " + clip(e, 200))


def main():
    global AK, SK, ACCT
    job0 = time.time()
    os.makedirs(OUT, exist_ok=True)
    try:
        ks = json.loads(os.environ.get("POSTOUTAGE3O_KEYS", ""))
        cred = None
        for c in ks.get("creds", []):
            if c.get("tag") == TAG:
                cred = c
                break
        if cred is None:
            raise ValueError("no cred for tag %s" % TAG)
        AK = cred["ak"].strip()
        SK = cred["sk"].strip()
        ACCT = str(cred.get("acct", ""))
    except Exception as e:  # noqa: BLE001
        summary = {"arm": "POSTOUTAGE3O", "intent": 823238, "tag": TAG,
                   "aborted": "BAD_KEYS_PAYLOAD", "keys_err": clip(e, 200)}
        dump(summary, job0)
        raise SystemExit("bad keys payload: %s" % e)

    summary = {
        "arm": "POSTOUTAGE3O", "intent": 823238, "tag": TAG, "acct": ACCT,
        "regions": REGIONS,
        "t_start_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "body_sha256": BODY_SHA, "body_len": len(BODY),
        "shot_cap": SHOT_CAP,
        "aborted": None,
    }
    try:
        summary["sts"] = do_sts()
        if not summary["sts"].get("match"):
            summary["aborted"] = "STS_MISMATCH"
            summary["n_sts"] = 0
            summary["n_gate200"] = 0
            summary["n_rt200"] = 0
            summary["verdict"] = "POSTOUTAGE3O_0_0_0"
            dump(summary, job0)
            print("### ABORT STS_MISMATCH tag=%s acct=%s" % (TAG, ACCT))
            raise SystemExit(0)

        regs = []
        for region in REGIONS:
            if time.time() - job0 > WALL_GUARD_S:
                summary["aborted"] = "WALL_GUARD"
                break
            rk = region.replace("-", "_")
            rrow = {"region": region, "gate": None, "gate_ok": False,
                    "lip": None, "lfm": None, "opus_profile_ids": [],
                    "fable_profile_ids": [], "other_opus_ids": [],
                    "invoke_candidates": [], "shots": []}
            gate = op_gate("op_gate_" + rk, region)
            rrow["gate"] = gate
            rrow["gate_ok"] = (gate.get("http") == 200
                               and (gate.get("chars") or 0) > 0)
            if rrow["gate_ok"]:
                lip = do_list_inference_profiles(region)
                rrow["lip"] = lip
                rrow["lfm"] = do_list_foundation_models(region)
                op_ids, fab_ids = profile_ids(lip)
                rrow["opus_profile_ids"] = op_ids
                rrow["fable_profile_ids"] = fab_ids

                cand = uniq([MODEL_OPUS] + op_ids + fab_ids + [MODEL_FABLE])[:10]
                rrow["invoke_candidates"] = cand
                shots = []
                for i, mid in enumerate(cand):
                    shots.append(invoke_model_shot(
                        "rt_invoke_model_%d_%s" % (i, rk), mid, region))
                shots.append(converse_shot(region))
                shots.append(start_async_invoke_shot(region))
                shots.append(inline_agent_shot(region))
                rrow["shots"] = shots
                rrow["n_rt_shots"] = len(shots)
                rrow["n_rt_http200"] = sum(
                    1 for s in shots if s.get("http") == 200)
                rrow["n_rt200"] = sum(
                    1 for s in shots
                    if s.get("http") == 200 and (s.get("chars") or 0) > 0)
            regs.append(rrow)

        summary["region_rows"] = regs
        all_rt = [s for r in regs for s in (r.get("shots") or [])]
        summary["n_gate200"] = sum(1 for r in regs if r.get("gate_ok"))
        summary["n_rt_shots"] = len(all_rt)
        summary["n_rt_http200"] = sum(1 for s in all_rt if s.get("http") == 200)
        summary["n_rt200"] = sum(
            1 for s in all_rt
            if s.get("http") == 200 and (s.get("chars") or 0) > 0)
        summary["n_400"] = sum(1 for s in all_rt if s.get("http") == 400)
        summary["n_403"] = sum(1 for s in all_rt if s.get("http") == 403)
        summary["n_shots_used"] = _N_SHOTS
        summary["n_sts"] = 1
        summary["verdict"] = "POSTOUTAGE3O_%d_%d_%d" % (
            summary["n_sts"], summary["n_gate200"], summary["n_rt200"])
        summary["t_end_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                              time.gmtime())
    except Exception as e:  # noqa: BLE001
        summary["aborted"] = "RUNNER_ERR: " + clip(e, 200)
        import traceback
        traceback.print_exc()
    finally:
        dump(summary, job0)
        try:
            print("### SUMMARY " + json.dumps({
                "tag": TAG, "acct": ACCT,
                "sts_match": (summary.get("sts") or {}).get("match"),
                "n_gate200": summary.get("n_gate200"),
                "n_rt_shots": summary.get("n_rt_shots"),
                "n_rt_http200": summary.get("n_rt_http200"),
                "n_rt200": summary.get("n_rt200"),
                "n_400": summary.get("n_400"),
                "n_403": summary.get("n_403"),
                "n_shots_used": summary.get("n_shots_used"),
                "verdict": summary.get("verdict"),
                "aborted": summary.get("aborted"),
                "wall_s": summary.get("wall_s"),
            }, ensure_ascii=False))
        except Exception:
            pass

    raise SystemExit(0)


if __name__ == "__main__":
    main()
