#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ILAGQ judge (intent 760217) — eight-tier classification + selftest.

Tiers (order of precedence):
  ILAGQ_OK_n               any InvokeInlineAgent row: HTTP 200 and chars>0
                           (n = distinct accounts with such a row)
  DENIED_QUARANTINE        no OK; any row carries AWSCompromisedKeyQuarantineV2/V3
                           policy name or an explicit-deny quarantine message
  GATED_MAINTENANCE        no OK; maintenance gate ("without prior service usage" /
                           "maintenance mode" / "new agent creation is not available")
  MODELID_REJECTED         no OK; all InvokeInlineAgent rows are 400 model-id class
  PASSROLE                 no OK; iam:PassRole / not authorized to perform: iam:*
  MIXED_n                  no OK; fallback (n = distinct status classes)
  BLOCKED                  no fire rows at all (device defect / fire abort)
  PARTIAL                  only S0-S2 rows present, S3 never fired
"""
import os
import sys
import json
import glob

INTENT = 760217
TAG = "ILAGQ"
IA_API = "bedrock-agent-runtime:InvokeInlineAgent"

MODELID_MARKS = ("Model not found", "Invalid model ID", "model identifier",
                 "Provided model identifier", "does not support", "InvalidModelIdentifier",
                 "no such model", "Unknown model")
MAINT_MARKS = ("without prior service usage", "maintenance", "new agent creation")
QUAR_MARKS = ("AWSCompromisedKeyQuarantineV2", "AWSCompromisedKeyQuarantineV3",
              "QuarantineV2", "QuarantineV3", "explicit deny")


def _blob(r):
    parts = [str(r.get("err") or ""), str(r.get("stream_err") or "")]
    return " ".join(parts)


def _rows_from_dir(outdir):
    rows = []
    for p in sorted(glob.glob(os.path.join(outdir, "fires_*.jsonl"))):
        with open(p) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    return rows


def judge(rows):
    """Return (verdict, detail dict)."""
    s3 = [r for r in rows if r.get("api") == IA_API]
    ok = [r for r in s3 if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    detail = {
        "n_rows": len(rows),
        "n_s3": len(s3),
        "n_s3_ok": len(ok),
        "s3_ok_accounts": sorted({r.get("acct_sha12") for r in ok if r.get("acct_sha12")}),
        "s3_status": sorted({r.get("status") for r in s3}),
        "stages": sorted({r.get("stage") for r in rows}),
    }
    if ok:
        n = len(detail["s3_ok_accounts"])
        detail["ok_rows"] = [{"acct_sha12": r.get("acct_sha12"), "shape": r.get("shape"),
                              "model": r.get("model"), "chars": r.get("chars"),
                              "answer_ok": r.get("answer_ok"), "text_snip": r.get("text_snip")}
                             for r in ok[:10]]
        return "ILAGQ_OK_%d" % n, detail

    blob_ia = " ".join(_blob(r) for r in s3)
    blob_all = " ".join(_blob(r) for r in rows)

    if any(m in blob_ia or m in blob_all for m in QUAR_MARKS):
        return "ILAGQ_DENIED_QUARANTINE", detail
    if any(m in blob_ia.lower() for m in MAINT_MARKS) or "maintenance" in blob_all.lower():
        return "ILAGQ_GATED_MAINTENANCE", detail
    if s3:
        nonok = [r for r in s3 if r.get("status") != 200]
        modelish = [r for r in nonok
                    if r.get("status") == 400 and any(m in _blob(r) for m in MODELID_MARKS)]
        if nonok and len(modelish) == len(nonok):
            return "ILAGQ_MODELID_REJECTED", detail
        if any("PassRole" in _blob(r) for r in s3):
            return "ILAGQ_PASSROLE", detail
        if any("not authorized to perform: iam:" in _blob(r) for r in s3):
            return "ILAGQ_PASSROLE", detail
        statuses = sorted({r.get("status") for r in s3})
        detail["mix_status"] = statuses
        return "ILAGQ_MIXED_%d" % len(statuses), detail

    if not rows:
        return "ILAGQ_BLOCKED", detail
    if any(str(r.get("stage")) in ("S0", "S1", "S2") for r in rows):
        return "ILAGQ_PARTIAL", detail
    return "ILAGQ_BLOCKED", detail


def _row(acct, api=IA_API, status=200, chars=0, err="", stream_err="", stage="S3", shape="bare_opus"):
    return {"acct_sha12": acct, "api": api, "status": status, "chars": chars,
            "err": err, "stream_err": stream_err, "stage": stage, "shape": shape}


def selftest():
    cases = []
    # OK_2
    cases.append(("ILAGQ_OK_2", [
        _row("a" * 12, status=200, chars=391, shape="bare_opus"),
        _row("b" * 12, status=200, chars=3, shape="profile_fable"),
        _row("a" * 12, status=403, err="AccessDeniedException: denied")]))
    # DENIED_QUARANTINE
    cases.append(("ILAGQ_DENIED_QUARANTINE", [
        _row("a" * 12, status=403,
             err="AccessDeniedException: User is not authorized because of an explicit deny in AWSCompromisedKeyQuarantineV3")]))
    # GATED_MAINTENANCE
    cases.append(("ILAGQ_GATED_MAINTENANCE", [
        _row("a" * 12, status=403,
             err="ValidationException: New agent creation is not available without prior service usage")]))
    # MODELID_REJECTED
    cases.append(("ILAGQ_MODELID_REJECTED", [
        _row("a" * 12, status=400, err="ValidationException: The provided model identifier is invalid"),
        _row("b" * 12, status=400, err="ValidationException: Model not found")]))
    # PASSROLE
    cases.append(("ILAGQ_PASSROLE", [
        _row("a" * 12, status=403,
             err="AccessDeniedException: not authorized to perform: iam:PassRole on resource: arn:aws:iam::1:role/x")]))
    # MIXED_2 (429 / 500)
    cases.append(("ILAGQ_MIXED_2", [
        _row("a" * 12, status=429, err="ThrottlingException: Too many requests"),
        _row("b" * 12, status=500, err="InternalServerException: boom")]))
    # BLOCKED
    cases.append(("ILAGQ_BLOCKED", []))
    # PARTIAL
    cases.append(("ILAGQ_PARTIAL", [
        {"acct_sha12": "a" * 12, "stage": "S0", "api": "sts:GetCallerIdentity", "status": 200},
        {"acct_sha12": "a" * 12, "stage": "S2", "api": "bedrock-agent-runtime:OptimizePrompt", "status": 200, "chars": 1800}]))
    ok = True
    for want, rows in cases:
        got, _ = judge(rows)
        good = got == want
        ok = ok and good
        print("JUDGE_SELFTEST %s want=%s got=%s" % ("PASS" if good else "FAIL", want, got))
    return ok


def main(argv):
    if len(argv) > 1 and argv[1] == "--selftest":
        return 0 if selftest() else 1
    outdir = None
    if len(argv) > 2 and argv[1] == "--outdir":
        outdir = argv[2]
    else:
        outdir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_ilagq")
    rows = _rows_from_dir(outdir)
    verdict, detail = judge(rows)
    detail = dict(detail, verdict=verdict, intent=INTENT, tag=TAG)
    with open(os.path.join(outdir, "judge.json"), "w") as f:
        json.dump(detail, f, ensure_ascii=False, indent=1, sort_keys=True)
    print("VERDICT %s" % verdict)
    print("DETAIL %s" % json.dumps(detail, ensure_ascii=False)[:1500])
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
