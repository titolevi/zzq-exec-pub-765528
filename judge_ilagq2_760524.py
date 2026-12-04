#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ILAGQ2 judge (intent 760524) -- eight-tier classification + selftest.

The decisive change vs ILAGQ-1: a 200 with chars>0 is NOT automatically OK.
Real output requires the parser's answer gate (391 in stream text) AND no
termination literal "Session is terminated as 'endSession' flag is set in request.".

Tiers (precedence):
  ILAGQ2_OK_n            >=1 InvokeInlineAgent row: HTTP 200, chars>0, term=False, answer_ok=True
                         (n = distinct accounts with such rows)
  INNER_ACCESS_DENIED    no OK; S3 rows carry inner stream exceptions (accessDenied etc.)
  GATED_MAINTENANCE      no OK; maintenance gate marks in S3 errs
  SESSION_TERM           no OK; S3 200 rows exist but all are termination-only (term=True)
  MODELID_REJECTED       no OK; all S3 non-200 rows are 400 model-id class
  PARTIAL                no OK; S3 rows are budget-skip (-3) or S3 never fired (only S0-S2)
  BLOCKED                no rows at all
  MIXED_n                otherwise; n = distinct per-account classes
"""
import os, sys, json, glob

INTENT = 760524
TAG = "ILAGQ2"
IA_API = "bedrock-agent-runtime:InvokeInlineAgent"

MODELID_MARKS = ("Model not found", "Invalid model ID", "model identifier",
                 "Provided model identifier", "does not support", "InvalidModelIdentifier",
                 "no such model", "Unknown model")
MAINT_MARKS = ("without prior service usage", "maintenance", "new agent creation")
QUAR_MARKS = ("AWSCompromisedKeyQuarantineV2", "AWSCompromisedKeyQuarantineV3",
              "QuarantineV2", "QuarantineV3", "explicit deny")
TERM_MARK = "Session is terminated"


def _blob(r):
    return " ".join([str(r.get("err") or ""), str(r.get("stream_errs") or ""),
                     str(r.get("text_snip") or "")])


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


def _is_real(r):
    return (r.get("status") == 200 and int(r.get("chars") or 0) > 0
            and not r.get("term") and r.get("answer_ok") is True)


def _acct_class(rows):
    """Classify one account's S3 rows."""
    if any(_is_real(r) for r in rows):
        return "OK"
    if any(r.get("stream_errs") for r in rows):
        return "INNER_DENY"
    if any(r.get("status") == 200 and r.get("term") for r in rows):
        return "TERM"
    if any("maintenance" in _blob(r).lower() or "without prior service usage" in _blob(r).lower() for r in rows):
        return "MAINT"
    nonok = [r for r in rows if r.get("status") != 200]
    if nonok and all(r.get("status") == 400 and any(m in _blob(r) for m in MODELID_MARKS) for r in nonok):
        return "MODELID"
    st = sorted({str(r.get("status")) for r in rows})
    return "OTHER:" + ",".join(st)


def judge(rows):
    s3 = [r for r in rows if r.get("api") == IA_API and r.get("stage") == "S3"]
    detail = {
        "n_rows": len(rows), "n_s3": len(s3),
        "s3_status": sorted({r.get("status") for r in s3}),
        "stages": sorted({str(r.get("stage")) for r in rows}),
    }
    real = [r for r in s3 if _is_real(r)]
    by_acct = {}
    for r in s3:
        by_acct.setdefault(r.get("acct_sha12"), []).append(r)
    classes = {a: _acct_class(rs) for a, rs in by_acct.items()}
    detail["acct_classes"] = classes
    detail["n_s3_real"] = len(real)

    if real:
        ok_accts = sorted({r.get("acct_sha12") for r in real})
        detail["ok_rows"] = [{"acct_sha12": r.get("acct_sha12"), "shape": r.get("shape"),
                              "rep": r.get("rep"), "model": r.get("model"),
                              "chars": r.get("chars"), "events": r.get("events"),
                              "answer_ok": r.get("answer_ok"), "term": r.get("term"),
                              "text_snip": str(r.get("text_snip") or "")[:120],
                              "reqid": r.get("reqid")} for r in real[:12]]
        return "ILAGQ2_OK_%d" % len(ok_accts), detail

    # no real output
    if not rows:
        return "ILAGQ2_BLOCKED", detail
    if not s3:
        if any(str(r.get("stage")) in ("S0", "S1", "S2") for r in rows):
            return "ILAGQ2_PARTIAL", detail
        return "ILAGQ2_BLOCKED", detail
    if any(r.get("status") == -3 for r in s3):
        return "ILAGQ2_PARTIAL", detail
    cls = set(classes.values())
    if cls == {"INNER_DENY"}:
        detail["inner_errs"] = [str(r.get("stream_errs"))[:200] for r in s3 if r.get("stream_errs")][:8]
        return "ILAGQ2_INNER_ACCESS_DENIED", detail
    if cls == {"MAINT"}:
        return "ILAGQ2_GATED_MAINTENANCE", detail
    if cls == {"TERM"}:
        detail["term_rows"] = [{"acct_sha12": r.get("acct_sha12"), "chars": r.get("chars"),
                                "text_snip": str(r.get("text_snip") or "")[:120]}
                               for r in s3 if r.get("term")][:8]
        return "ILAGQ2_SESSION_TERM", detail
    if cls == {"MODELID"}:
        return "ILAGQ2_MODELID_REJECTED", detail
    detail["mix_classes"] = sorted(cls)
    return "ILAGQ2_MIXED_%d" % len(cls), detail


def _row(acct, api=IA_API, status=200, chars=0, err="", stream_errs=None, stage="S3",
         shape="bare_opus", term=False, answer=False):
    return {"acct_sha12": acct, "api": api, "status": status, "chars": chars, "err": err,
            "stream_errs": stream_errs or [], "stage": stage, "shape": shape,
            "term": term, "answer_ok": answer}


def selftest():
    cases = []
    cases.append(("ILAGQ2_OK_2", [
        _row("a" * 12, chars=4, answer=True, shape="bare_opus"),
        _row("b" * 12, chars=391, answer=True, shape="profile_fable"),
        _row("a" * 12, status=403, err="AccessDeniedException: denied")]))
    cases.append(("ILAGQ2_INNER_ACCESS_DENIED", [
        _row("a" * 12, status=200, chars=0, stream_errs=["accessDeniedException: Access denied"])]))
    cases.append(("ILAGQ2_GATED_MAINTENANCE", [
        _row("a" * 12, status=403, err="ValidationException: New agent creation is not available without prior service usage")]))
    cases.append(("ILAGQ2_SESSION_TERM", [
        _row("a" * 12, status=200, chars=61, term=True,
             err="", shape="bare_opus")]))
    cases.append(("ILAGQ2_MODELID_REJECTED", [
        _row("a" * 12, status=400, err="ValidationException: The provided model identifier is invalid"),
        _row("b" * 12, status=400, err="ValidationException: Model not found")]))
    cases.append(("ILAGQ2_MIXED_2", [
        _row("a" * 12, status=200, chars=61, term=True),
        _row("b" * 12, status=403, err="ValidationException: maintenance mode without prior service usage")]))
    cases.append(("ILAGQ2_BLOCKED", []))
    cases.append(("ILAGQ2_PARTIAL", [
        _row("a" * 12, status=-3, err="skip:cap")]))
    passed = 0
    for expect, rows in cases:
        got, detail = judge(rows)
        ok = (got == expect)
        passed += 1 if ok else 0
        print("  %s %-28s got=%s" % ("PASS" if ok else "FAIL", expect, got))
    print("JUDGESELFTEST %d/%d %s" % (passed, len(cases), "OK" if passed == len(cases) else "FAIL"))
    return 0 if passed == len(cases) else 1


def main(argv):
    if len(argv) >= 2 and argv[1] == "selftest":
        return selftest()
    outdir = argv[1] if len(argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_ilagq2")
    rows = _rows_from_dir(outdir)
    verdict, detail = judge(rows)
    detail["verdict"] = verdict
    detail["intent"] = INTENT
    with open(os.path.join(outdir, "JUDGE.json"), "w") as f:
        json.dump(detail, f, ensure_ascii=False, indent=1)
    print("JUDGE %s" % verdict)
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv))
