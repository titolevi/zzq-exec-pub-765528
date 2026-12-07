#!/usr/bin/env python3
"""B2-ASYNC-CLOSE-1 judge (intent 778714) — StartAsyncInvoke close-out.

Pre-registered branches:
  ASYNCCLOSE_HIT_{n}                          any account/model completes with output chars>0
  ASYNCCLOSE_ALL_GATED_{n}_{code}             every valid account gated on every model
  ASYNCCLOSE_MIXED_{n_valid}_{n_gated}_{n_other}
  ASYNCCLOSE_DEVICE_BLOCKED                   device defect / zero valid accounts (NOT an AWS judgement)

Per-account async classes:
  ASYNC_HIT / ASYNC_GATED_<code> / ASYNC_NO_SINK_<code> / ASYNC_UNSUPPORTED_<code> /
  ASYNC_FAILED_<msg> / ASYNC_SUBMITTED_<status> / ASYNC_OTHER_<code>

This module is imported by the runner (selftest) and by the COLLECT arm.
"""
import hashlib


def _short(msg, n=60):
    return (msg or "unknown").replace(" ", "_")[:n]


def classify_submit_error(code, msg):
    """Return (cls, gate_code). cls in gated/unsupported/sink/other."""
    m = msg or ""
    if "Operation not allowed" in m:
        return "gated", "%s_ONA" % (code or "ValidationException")
    if code in ("AccessDeniedException", "AWSCompromisedKeyQuarantineV2",
                "AWSCompromisedKeyQuarantineV3", "UnauthorizedOperation",
                "AccessDenied", "ForbiddenException"):
        return "gated", code
    if code == "ValidationException" and ("not supported" in m.lower()
                                         or "unsupported" in m.lower()
                                         or "model identifier" in m.lower()):
        return "unsupported", code
    low = m.lower()
    if ("s3" in low or "bucket" in low) and ("access" in low or "exist" in low
                                             or "invalid" in low or "denied" in low):
        return "sink", code
    return "other", code


def classify_attempt(att):
    """One StartAsyncInvoke attempt row -> normalized class string."""
    if att.get("submit_status") == 200:
        poll = att.get("poll") or {}
        st = poll.get("status")
        if st == "Completed":
            if (att.get("output_chars") or 0) > 0:
                return "ASYNC_HIT"
            return "ASYNC_COMPLETED_NO_READ"
        if st in ("Failed", "Stopped"):
            return "ASYNC_FAILED_" + _short(poll.get("failureMessage") or st)
        return "ASYNC_SUBMITTED_" + _short(str(st or "NO_POLL"))
    kind = att.get("err_kind")
    code = att.get("err_code") or "ClientError"
    if kind == "gated":
        return "ASYNC_GATED_" + (att.get("gate_code") or code)
    if kind == "unsupported":
        return "ASYNC_UNSUPPORTED_" + code
    if kind == "sink":
        return "ASYNC_NO_SINK_" + code
    return "ASYNC_OTHER_" + code


def account_async_cls(attempts):
    """Combine opus/fable attempts for one account."""
    if not attempts:
        return "ASYNC_NO_ATTEMPT"
    cls = [classify_attempt(a) for a in attempts]
    for c in cls:
        if c == "ASYNC_HIT":
            return "ASYNC_HIT"
    if all(c.startswith("ASYNC_GATED_") for c in cls):
        return cls[0]
    if any(c.startswith("ASYNC_NO_SINK_") for c in cls) and not any(
            c.startswith("ASYNC_GATED_") for c in cls):
        return cls[0]
    for c in cls:
        if not c.startswith("ASYNC_GATED_"):
            return c
    return cls[0]


def judge_global(rows, device_flags=None):
    """rows: [{acct, s0:{ok,...}, s05:{ok,...}, async:{attempts:[...]}}]"""
    device_flags = device_flags or []
    if device_flags:
        return "ASYNCCLOSE_DEVICE_BLOCKED", {"device_flags": device_flags}
    valid, invalid = [], []
    for r in rows:
        if (r.get("s0") or {}).get("ok") and (r.get("s05") or {}).get("ok"):
            valid.append(r)
        else:
            invalid.append(r)
    if not valid:
        return "ASYNCCLOSE_DEVICE_BLOCKED", {"reason": "no_valid_accounts",
                                            "n_invalid": len(invalid)}
    hits, gated, other = [], [], []
    for r in valid:
        cls = account_async_cls(((r.get("async") or {}).get("attempts")) or [])
        r["_cls"] = cls
        if cls == "ASYNC_HIT":
            hits.append(r)
        elif cls.startswith("ASYNC_GATED_"):
            gated.append(r)
        else:
            other.append(r)
    detail = {"n_valid": len(valid), "n_invalid": len(invalid), "n_hit": len(hits),
              "n_gated": len(gated), "n_other": len(other)}
    if hits:
        return "ASYNCCLOSE_HIT_%d" % len(hits), detail
    if gated and not other and not invalid:
        codes = sorted({(r["_cls"] or "ASYNC_GATED_unknown").replace("ASYNC_GATED_", "")
                        for r in gated})
        return "ASYNCCLOSE_ALL_GATED_%d_%s" % (len(gated), "+".join(codes)), detail
    if gated or other:
        n_other = len(other) + len(invalid)
        return "ASYNCCLOSE_MIXED_%d_%d_%d" % (len(valid), len(gated), n_other), detail
    return "ASYNCCLOSE_DEVICE_BLOCKED", {"reason": "unclassifiable"}


# ---------------- six-branch selftest ----------------
def _row(acct, s0=True, s05=True, attempts=None):
    return {"acct": acct, "s0": {"ok": s0}, "s05": {"ok": s05},
            "async": {"attempts": attempts or []}}


def _att_gated(code="ValidationException", msg="Operation not allowed"):
    kind, gc = classify_submit_error(code, msg)
    return {"model": "m", "submit_status": 400, "err_kind": kind, "err_code": code,
            "gate_code": gc, "submit_err": "%s: %s" % (code, msg)}


def _att_hit(chars=42):
    return {"model": "m", "submit_status": 200, "poll": {"status": "Completed"},
            "output_chars": chars}


def selftest():
    checks = []

    def ck(name, got, want):
        checks.append({"name": name, "got": got, "want": want, "ok": got == want})

    # 1 ALL_GATED
    rows = [_row("a%d" % i, attempts=[_att_gated(), _att_gated()]) for i in range(4)]
    v, _ = judge_global(rows)
    ck("branch_all_gated", v, "ASYNCCLOSE_ALL_GATED_4_ValidationException_ONA")
    # 2 HIT
    rows = [_row("a", attempts=[_att_hit(42)]), _row("b", attempts=[_att_hit(40)]),
            _row("c", attempts=[_att_gated()])]
    v, _ = judge_global(rows)
    ck("branch_hit", v, "ASYNCCLOSE_HIT_2")
    # 3 MIXED (gated + other)
    rows = [_row("a", attempts=[_att_gated()]), _row("b", attempts=[_att_gated()]),
            _row("c", attempts=[{"model": "m", "submit_status": 400, "err_kind": "other",
                                 "err_code": "SomethingElse", "submit_err": "x"}])]
    v, _ = judge_global(rows)
    ck("branch_mixed", v, "ASYNCCLOSE_MIXED_3_2_1")
    # 4 MIXED with invalid account
    rows = [_row("a", attempts=[_att_gated()]), _row("b", s05=False)]
    v, _ = judge_global(rows)
    ck("branch_mixed_invalid", v, "ASYNCCLOSE_MIXED_1_1_1")
    # 5 DEVICE (no valid)
    rows = [_row("a", s0=False), _row("b", s05=False)]
    v, _ = judge_global(rows)
    ck("branch_device_no_valid", v, "ASYNCCLOSE_DEVICE_BLOCKED")
    # 6 DEVICE (flag)
    v, _ = judge_global([_row("a", attempts=[_att_hit()])], device_flags=["body_sha_mismatch"])
    ck("branch_device_flag", v, "ASYNCCLOSE_DEVICE_BLOCKED")
    # extra: forbidden/quarantine gate code
    att_q = _att_gated(code="AWSCompromisedKeyQuarantineV2", msg="explicit deny")
    ck("gate_quarantine", classify_attempt(att_q), "ASYNC_GATED_AWSCompromisedKeyQuarantineV2")
    # extra: unsupported model
    kind, gc = classify_submit_error("ValidationException", "model identifier is not supported")
    ck("unsupported", kind, "unsupported")
    # extra: sink error
    kind, gc = classify_submit_error("ValidationException", "The specified S3 bucket does not exist")
    ck("sink", kind, "sink")
    ok = all(c["ok"] for c in checks)
    return ok, checks


if __name__ == "__main__":
    ok, checks = selftest()
    for c in checks:
        print(("PASS " if c["ok"] else "FAIL ") + c["name"] + " -> " + str(c["got"]))
    print("JUDGE_SELFTEST_%s (%d/%d)" % ("OK" if ok else "FAIL", sum(1 for c in checks if c["ok"]),
                                         len(checks)))
    raise SystemExit(0 if ok else 1)
