#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# VF89018 v3: incremental breadth replay for finding 85997.
# Only delta items (core fable-5-2/account A+B already done in run 48014689639):
#  - RT InvokeModel controls (opus vs fable) on account A us-east-1
#  - OP fable-5-1 (second reported model ID) account A us-east-1
#  - OP fable-5-2 in eu-west-1 (cross-region spot check) account A
import json, os, sys, time, secrets

OUT = os.environ.get("VF89018_OUT", "out_vf89018")
os.makedirs(OUT, exist_ok=True)
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ACCT_A = "847644790717"
OPUS = "anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5-2"
FABLE51 = "anthropic.claude-fable-5-1"
CFG = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=180)
FIRES = os.path.join(OUT, "fires_v3.jsonl")


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def rec(**kw):
    kw["ts"] = now()
    print("### RESULT " + json.dumps(kw, ensure_ascii=False)[:3600], flush=True)
    with open(FIRES, "a") as fh:
        fh.write(json.dumps(kw, ensure_ascii=False) + "\n")


def build_prompt(marker, size):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker %s. " % marker)
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = max(size - len(instr), 1)
    return instr + (body * (need // len(body) + 1))[:need]


def op_call(acct, ak, sk, region, model, phase, marker, size):
    cli = boto3.client("bedrock-agent-runtime", region_name=region,
                       aws_access_key_id=ak, aws_secret_access_key=sk, config=CFG)
    text = build_prompt(marker, size)
    t0 = time.time()
    base = {"acct": acct, "region": region, "phase": phase, "model": model,
            "marker_sent": marker, "in_chars": len(text)}
    try:
        r = cli.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=model)
        md = r.get("ResponseMetadata") or {}
        pieces, nev = [], 0
        for ev in (r.get("optimizedPrompt") or []):
            nev += 1
            tp = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                  .get("textPrompt") or {}).get("text") or ""
            if tp:
                pieces.append(tp)
        out = "".join(pieces)
        base.update(ok=True, http=md.get("HTTPStatusCode", 200), chars=len(out), events=nev,
                    marker_out=(marker in out), reqid=md.get("RequestId"))
    except ClientError as e:
        er = (e.response or {}).get("Error") or {}
        md = (e.response or {}).get("ResponseMetadata") or {}
        base.update(ok=False, http=md.get("HTTPStatusCode"), code=er.get("Code"),
                    msg=(er.get("Message") or "")[:400], reqid=md.get("RequestId"))
    base["dt"] = round(time.time() - t0, 1)
    rec(**base)


def rt_call(acct, ak, sk, region, model, phase):
    cli = boto3.client("bedrock-runtime", region_name=region,
                       aws_access_key_id=ak, aws_secret_access_key=sk, config=CFG)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
                       "messages": [{"role": "user", "content": "Reply with OK only."}]})
    t0 = time.time()
    base = {"acct": acct, "region": region, "phase": phase, "model": model, "plane": "RT_INVOKE"}
    try:
        r = cli.invoke_model(modelId=model, body=body)
        raw = r.get("body").read() if r.get("body") else b""
        md = r.get("ResponseMetadata") or {}
        base.update(ok=True, http=md.get("HTTPStatusCode", 200), bytes=len(raw),
                    reqid=md.get("RequestId"), head=raw[:200].decode(errors="replace"))
    except ClientError as e:
        er = (e.response or {}).get("Error") or {}
        md = (e.response or {}).get("ResponseMetadata") or {}
        base.update(ok=False, http=md.get("HTTPStatusCode"), code=er.get("Code"),
                    msg=(er.get("Message") or "")[:500], reqid=md.get("RequestId"))
    base["dt"] = round(time.time() - t0, 1)
    rec(**base)


def main():
    raw = json.loads(os.environ["OPFABLE_KEYS"])
    creds = {c["acct"]: c for c in raw["creds"]}
    c = creds.get(ACCT_A)
    print("### ENV " + json.dumps({"boto3": boto3.__version__, "acct": ACCT_A}), flush=True)
    if not c:
        rec(phase="load", ok=False, code="NO_CRED"); return 3
    ak, sk = c["ak"], c["sk"]
    sts = boto3.client("sts", region_name="us-east-1", aws_access_key_id=ak,
                       aws_secret_access_key=sk, config=CFG)
    try:
        idn = sts.get_caller_identity()
        rec(acct=ACCT_A, phase="sts", ok=True, http=200, account=idn.get("Account"),
            match=(idn.get("Account") == ACCT_A))
    except Exception as e:
        rec(acct=ACCT_A, phase="sts", ok=False, code=type(e).__name__, msg=str(e)[:200])

    rt_call(ACCT_A, ak, sk, "us-east-1", OPUS, "RT_opus_ctl")
    rt_call(ACCT_A, ak, sk, "us-east-1", FABLE, "RT_fable_5_2")

    m1 = "VF89018-f51-" + secrets.token_hex(4)
    op_call(ACCT_A, ak, sk, "us-east-1", FABLE51, "A_fable_5_1_use1", m1, 16000)
    m2 = "VF89018-xreg-" + secrets.token_hex(4)
    op_call(ACCT_A, ak, sk, "eu-west-1", FABLE, "A_fable_5_2_euw1", m2, 16000)

    rows = [json.loads(l) for l in open(FIRES) if l.strip()]
    sm = {"tag": "VF89018v3", "finding": 85997, "check": 89018, "started": now(),
          "rows": [{k: x.get(k) for k in ("phase", "plane", "model", "region", "ok", "http",
                                          "code", "chars", "marker_out", "reqid")} for x in rows]}
    sm["ended"] = now()
    json.dump(sm, open(os.path.join(OUT, "summary_v3.json"), "w"), ensure_ascii=False, indent=1)
    print("### SUMMARY " + json.dumps(sm, ensure_ascii=False)[:2500], flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
