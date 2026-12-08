#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# Verification replay for finding 85997 (check 89018): bedrock-agent-runtime
# OptimizePrompt targetModelId fable-family acceptance.
# Runs ONLY on a GitHub Actions runner (platform-side zero direct AWS calls).
# Minimal: 2 accounts x us-east-1, fresh random markers, positive + 2 negative controls.
import json, os, sys, time, secrets, traceback

OUT = os.environ.get("VF89018_OUT", "out_vf89018")
os.makedirs(OUT, exist_ok=True)

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

REGION = "us-east-1"
OPUS = "anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5-2"
GLOBAL_FABLE = "global.anthropic.claude-fable-5-2"
FAKE = "anthropic.claude-vf89018-9-9"
ACCT_A = "847644790717"
ACCT_B = "353378146685"

CFG = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=180)
FIRES = os.path.join(OUT, "fires.jsonl")


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def rec(**kw):
    kw["ts"] = now()
    line = json.dumps(kw, ensure_ascii=False)
    with open(FIRES, "a") as fh:
        fh.write(line + "\n")
    print("### RESULT " + line[:3600], flush=True)
    return kw


def build_prompt(marker, size):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker %s. " % marker)
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = max(size - len(instr), 1)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


def _walk_strings(o, path=""):
    if isinstance(o, str):
        yield path, o
    elif isinstance(o, dict):
        for k, v in o.items():
            yield from _walk_strings(v, path + "." + str(k) if path else str(k))
    elif isinstance(o, (list, tuple)):
        for i, v in enumerate(o):
            yield from _walk_strings(v, "%s[%d]" % (path, i))


def op_call(acct, ak, sk, model, phase, marker, size):
    cli = boto3.client("bedrock-agent-runtime", region_name=REGION,
                       aws_access_key_id=ak, aws_secret_access_key=sk, config=CFG)
    text = build_prompt(marker, size)
    t0 = time.time()
    base = {"acct": acct, "region": REGION, "phase": phase, "model": model,
            "marker_sent": marker, "in_chars": len(text)}
    try:
        r = cli.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=model)
        md = r.get("ResponseMetadata") or {}
        pieces, vias, nev = [], set(), 0
        try:
            for ev in (r.get("optimizedPrompt") or []):
                nev += 1
                tp = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                      .get("textPrompt") or {}).get("text") or ""
                if tp:
                    pieces.append(tp)
                    vias.add("optimizedPrompt.textPrompt")
                    continue
                for path, s in _walk_strings(ev):
                    if s and "text" in path.lower():
                        pieces.append(s)
                        vias.add(path[:80])
            out = "".join(pieces)
            base.update(ok=True, http=md.get("HTTPStatusCode", 200), chars=len(out), events=nev,
                        marker_out=(marker in out), via=",".join(sorted(vias))[:80],
                        reqid=md.get("RequestId"), head=json.dumps(out[:200]))
        except Exception as e:
            base.update(ok=True, http=md.get("HTTPStatusCode", 200), chars=0, events=nev,
                        marker_out=False, reqid=md.get("RequestId"),
                        extract_err=("%s: %s" % (type(e).__name__, e))[:200])
    except ClientError as e:
        er = (e.response or {}).get("Error") or {}
        md = (e.response or {}).get("ResponseMetadata") or {}
        base.update(ok=False, http=md.get("HTTPStatusCode"), code=er.get("Code"),
                    msg=(er.get("Message") or "")[:400], reqid=md.get("RequestId"))
    except Exception as e:
        base.update(ok=False, http=None, code="EXC", msg=("%s: %s" % (type(e).__name__, e))[:300])
    base["dt"] = round(time.time() - t0, 1)
    return rec(**base)


def main():
    raw = json.loads(os.environ["OPFABLE_KEYS"])
    creds = {c["acct"]: c for c in raw["creds"]}
    summary = {"tag": "VF89018", "finding": 85997, "check": 89018,
               "started": now(), "region": REGION, "accounts": {}, "phases": {}}
    print("### ENV " + json.dumps({"boto3": boto3.__version__,
                                   "accts_loaded": list(creds.keys())}), flush=True)

    for acct in (ACCT_A, ACCT_B):
        c = creds.get(acct)
        if not c:
            rec(acct=acct, phase="load", ok=False, code="NO_CRED")
            continue
        sts = boto3.client("sts", region_name=REGION, aws_access_key_id=c["ak"],
                           aws_secret_access_key=c["sk"], config=CFG)
        try:
            idn = sts.get_caller_identity()
            r = rec(acct=acct, phase="sts", ok=True, http=200,
                    account=idn.get("Account"), arn=(idn.get("Arn") or "")[:120],
                    match=(idn.get("Account") == acct))
            summary["accounts"][acct] = {"sts_ok": True, "match": r.get("match")}
        except Exception as e:
            rec(acct=acct, phase="sts", ok=False, code=type(e).__name__, msg=str(e)[:200])
            summary["accounts"][acct] = {"sts_ok": False}

    # catalog context for account A (control-plane only)
    cA = creds.get(ACCT_A)
    if cA:
        try:
            bed = boto3.client("bedrock", region_name=REGION, aws_access_key_id=cA["ak"],
                               aws_secret_access_key=cA["sk"], config=CFG)
            ms = bed.list_foundation_models()["modelSummaries"]
            act = [m["modelId"] for m in ms
                   if "anthropic" in m.get("modelId", "")
                   and m.get("modelLifecycle", {}).get("status") == "ACTIVE"]
            rec(acct=ACCT_A, phase="list_models", ok=True, http=200,
                anthropic_active=len(act), fable_in_catalog=[m for m in act if "fable" in m][:8],
                sample=act[:10])
            summary["phases"]["list_models"] = {"n": len(act),
                                                "fable": [m for m in act if "fable" in m][:8]}
        except Exception as e:
            rec(acct=ACCT_A, phase="list_models", ok=False, code=type(e).__name__, msg=str(e)[:200])

    for acct, model, phase, size in (
            (ACCT_A, OPUS, "A_opus_ctl", 16000),
            (ACCT_A, FABLE, "A_fable_5_2", 16000),
            (ACCT_A, GLOBAL_FABLE, "A_neg_global", 300),
            (ACCT_A, FAKE, "A_neg_fake", 300),
            (ACCT_B, FABLE, "B_fable_5_2", 16000)):
        c = creds.get(acct)
        if not c:
            continue
        marker = "VF89018-%s-%s" % (acct[-4:], secrets.token_hex(4))
        r = op_call(acct, c["ak"], c["sk"], model, phase, marker, size)
        summary["phases"].setdefault(phase, []).append(
            {k: r.get(k) for k in ("model", "ok", "http", "code", "chars", "marker_out", "reqid", "dt")})

    rows = [json.loads(l) for l in open(FIRES) if l.strip()]
    fable_rows = [x for x in rows if x.get("phase") in ("A_fable_5_2", "B_fable_5_2")]
    neg = [x for x in rows if x.get("phase") in ("A_neg_global", "A_neg_fake")]
    summary.update(ended=now(), fires=len(rows),
                   fable_200=sum(1 for x in fable_rows if x.get("ok") and x.get("chars", 0) > 0),
                   fable_n=len(fable_rows),
                   neg_400=sum(1 for x in neg if x.get("http") == 400),
                   neg_n=len(neg))
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
    print("### SUMMARY " + json.dumps(summary, ensure_ascii=False)[:3000], flush=True)
    return 0 if summary["fable_200"] >= 1 and summary["neg_400"] == summary["neg_n"] else 2


if __name__ == "__main__":
    sys.exit(main())
