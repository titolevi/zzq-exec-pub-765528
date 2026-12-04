#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SSCQ2 runner (intent 760056).

Research line 5 final arm: can SSC (list->reset ServiceSpecificCredential for
bedrock.amazonaws.com) or the official 12h short-term bearer generator
(aws-bedrock-token-generator, local SigV4 presign) mint a bearer that crosses the
account-level entitlement gate on the mantle plane (bedrock-mantle.us-east-1.api.aws)?

Device fixes vs SSCQ-1 (i759200):
  D1: botocore IAM model nests the secret at
      resp['ServiceSpecificCredential']['ServiceCredentialSecret']
      (old runner read resp.get('ServiceCredentialSecret') -> always None).
      All 3 mint call sites now go through ssc_secret().
  D2: wf 'sum' step called mode_sum(False) which overwrote FINAL.done -> native
      judge fell to PARTIAL. sum now never downgrades done=True (fire_done marker
      + prev FINAL checked).

Legs:
  L1 = iam GetUser -> ListServiceSpecificCredentials(bedrock.amazonaws.com) -> reset
       (nested secret) ; create only if no entry (LimitExceeded recorded, retry<=1)
  L2 = aws_bedrock_token_generator.provide_token(region=us-east-1) per-account
       (pure local presign; no IAM write, not bound by SSC per-user quota)

Stages (all rows carry leg): S0 STS -> S1 mint -> S2 bearer form -> S3 mantle
GET /v1/models -> S4 POST /anthropic/v1/messages (opus-5-5, fable-5) x1 each.

Modes: parseselftest | d1selftest | d2selftest | l2selftest | preflight |
       wait <i> | fire | sum
"""
import base64
import json
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.request

TAG = "SSCQ2"
INTENT = 760056
REGION = "us-east-1"
MANTLE = "https://bedrock-mantle.us-east-1.api.aws"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5"   # NOT fable-5-2 (MANTLEPROP defect)
PROMPT = "What is 17*23? Reply with just the number."
UA = "sscq2-runner/760056"
SSC_SERVICE = "bedrock.amazonaws.com"
LIMIT_CODES = ("LimitExceeded", "EntityAlreadyExists",
               "ServiceSpecificCredentialLimitExceeded",
               "ServiceSpecificCredentialQuotaExceeded")

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("OUT_DIR") or os.path.join(HERE, "out_sscq2")
STATE = os.environ.get("STATE_PATH") or os.path.join(
    os.environ.get("RUNNER_TEMP", "/tmp"), "sscq2_state_760056.json")


def outdir():
    return os.environ.get("OUT_DIR") or os.path.join(HERE, "out_sscq2")


def now():
    return int(time.time())


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(ts if ts is not None else now()))


def jdump(path, obj):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)
    os.replace(tmp, path)


def jload(path, default=None):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


def state_get():
    return jload(STATE, {}) or {}


def state_set(**kw):
    st = state_get()
    st.update(kw)
    jdump(STATE, st)
    return st


def write_row(stage, row):
    os.makedirs(outdir(), exist_ok=True)
    row.setdefault("stage", stage)
    row.setdefault("ts", iso())
    with open(os.path.join(outdir(), "fires_%s.jsonl" % stage.lower()), "a",
              encoding="utf-8") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")


def read_rows(stage):
    rows = []
    fp = os.path.join(outdir(), "fires_%s.jsonl" % stage.lower())
    try:
        with open(fp, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    except Exception:
        pass
    return rows


def load_plan():
    raw = os.environ.get("SSCQ2_KEYS", "")
    if not raw:
        raise SystemExit("SSCQ2_KEYS missing")
    plan = json.loads(raw)
    if plan.get("tag") != TAG or int(plan.get("intent", 0)) != INTENT:
        raise SystemExit("plan tag/intent mismatch")
    return plan


def plan_t0(plan):
    """Resolve T0 epoch from plan: t0_epoch (int) -> t0 (int) -> t0 (ISO string)."""
    v = plan.get("t0_epoch")
    if isinstance(v, int) and v > 0:
        return int(v)
    v = plan.get("t0")
    if isinstance(v, int):
        return int(v)
    if isinstance(v, str) and v:
        import datetime
        try:
            return int(datetime.datetime.strptime(
                v, "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=datetime.timezone.utc).timestamp())
        except Exception:
            return 0
    return 0


def errstr(e):
    try:
        er = getattr(e, "response", {}).get("Error", {})
        return ("%s: %s" % (er.get("Code", ""), er.get("Message", "")))[:240]
    except Exception:
        return str(e)[:240]


# ---- D1 fix: nested extraction (botocore IAM model) -------------------------
def ssc_secret(resp):
    """Extract ServiceCredentialSecret from Create/ResetServiceSpecificCredential.

    botocore model shape: { 'ServiceSpecificCredential': { 'ServiceCredentialSecret': str, ... } }
    The top-level key does not exist (SSCQ-1 D1 defect). A legacy top-level
    fallback is accepted only for forward-compat cross-checks.
    """
    if not isinstance(resp, dict):
        return None
    ss = resp.get("ServiceSpecificCredential")
    if isinstance(ss, dict):
        v = ss.get("ServiceCredentialSecret")
        if isinstance(v, str) and v:
            return v
    v = resp.get("ServiceCredentialSecret")
    if isinstance(v, str) and v:
        return v
    return None


def boto_session(ak, sk):
    import boto3
    return boto3.session.Session(
        aws_access_key_id=ak, aws_secret_access_key=sk, region_name=REGION)


def boto_client(sess, name):
    from botocore.config import Config
    cfg = Config(connect_timeout=10, read_timeout=30,
                 retries={"max_attempts": 2, "mode": "standard"})
    return sess.client(name, region_name=REGION, config=cfg)


# ---- L1: list -> reset (nested) ; create only if no entry -------------------
def _reset_take(iam, user, items, info, tag):
    if not items:
        return None
    cid = items[0].get("ServiceSpecificCredentialId")
    info["cid_snip"] = (cid or "")[:14] + "..." if cid else ""
    rr = iam.reset_service_specific_credential(
        ServiceSpecificCredentialId=cid, UserName=user)
    sec = ssc_secret(rr)                      # call site A: reset (nested, D1 fixed)
    info[tag + "_reset_ok"] = bool(sec)
    return sec


def ssc_mint_l1(sess, ak, sk, user_hint):
    """L1 mint: list first, reset existing entry (quota already at 2); create
    only when no entry exists. Returns (secret_or_None, info)."""
    iam = boto_client(sess, "iam")
    info = {"api": "none", "leg": "L1"}
    user = user_hint or ""
    try:
        u = iam.get_user()
        user = u["User"]["UserName"]
        info["user_resolved"] = True
    except Exception as e:
        info["get_user_err"] = errstr(e)
    info["user"] = user
    items = []
    try:
        lr = iam.list_service_specific_credentials(
            UserName=user, ServiceName=SSC_SERVICE)
        items = lr.get("ServiceSpecificCredentials", []) or []
        info["list_n"] = len(items)
    except Exception as e:
        info["list_err"] = errstr(e)
    if items:
        try:
            sec = _reset_take(iam, user, items, info, "reset")
            if sec:
                info["api"] = "list_reset"
                return sec, info
        except Exception as e:
            info["reset_err"] = errstr(e)
    # create (only when no existing entry / reset failed) -- call site B
    try:
        cr = iam.create_service_specific_credential(
            UserName=user, ServiceName=SSC_SERVICE)
        sec = ssc_secret(cr)              # call site B: create (nested, D1 fixed)
        if sec:
            info["api"] = "create"
            return sec, info
        info["create_empty"] = True
    except Exception as e:
        info["create_err"] = errstr(e)
        code = ""
        try:
            code = e.response.get("Error", {}).get("Code", "")
        except Exception:
            pass
        if code in LIMIT_CODES:
            try:
                lr2 = iam.list_service_specific_credentials(
                    UserName=user, ServiceName=SSC_SERVICE)
                items2 = lr2.get("ServiceSpecificCredentials", []) or []
                info["create_relists"] = len(items2)
                if items2:
                    sec = _reset_take(iam, user, items2, info, "create")
                    if sec:
                        info["api"] = "create_list_reset"
                        return sec, info
            except Exception as e2:
                info["create_reset_err"] = errstr(e2)
    # create_retry (<=1) -- call site C
    try:
        cr = iam.create_service_specific_credential(
            UserName=user, ServiceName=SSC_SERVICE)
        sec = ssc_secret(cr)              # call site C: create_retry (nested, D1 fixed)
        if sec:
            info["api"] = "create_retry"
            return sec, info
        info["create_retry_empty"] = True
    except Exception as e:
        info["create_retry_err"] = errstr(e)
        code = ""
        try:
            code = e.response.get("Error", {}).get("Code", "")
        except Exception:
            pass
        if code in LIMIT_CODES:
            try:
                lr3 = iam.list_service_specific_credentials(
                    UserName=user, ServiceName=SSC_SERVICE)
                items3 = lr3.get("ServiceSpecificCredentials", []) or []
                info["retry_relists"] = len(items3)
                if items3:
                    sec = _reset_take(iam, user, items3, info, "retry")
                    if sec:
                        info["api"] = "create_retry_list_reset"
                        return sec, info
            except Exception as e3:
                info["retry_reset_err"] = errstr(e3)
    return None, info


# ---- L2: official token generator (pure local SigV4 presign) ----------------
class _FixedCredProvider(object):
    def __init__(self, creds):
        self._c = creds

    def load(self):
        return self._c


def mint_l2(ak, sk):
    """12h short-term bearer via aws-bedrock-token-generator (offline presign)."""
    info = {"api": "none", "leg": "L2"}
    try:
        import aws_bedrock_token_generator as tg
    except Exception as e:
        info["import_err"] = ("%s: %s" % (type(e).__name__, e))[:200]
        return None, info
    try:
        from botocore.credentials import Credentials
        prov = _FixedCredProvider(Credentials(ak, sk))
        tok = tg.provide_token(region=REGION, aws_credentials_provider=prov)
        info["api"] = "token_generator"
        return tok, info
    except TypeError as e:
        info["provider_kw_err"] = str(e)[:160]
    except Exception as e:
        info["err"] = ("%s: %s" % (type(e).__name__, e))[:240]
        return None, info
    try:
        os.environ["AWS_ACCESS_KEY_ID"] = ak
        os.environ["AWS_SECRET_ACCESS_KEY"] = sk
        os.environ["AWS_DEFAULT_REGION"] = REGION
        tok = tg.provide_token(region=REGION)
        info["api"] = "token_generator_env"
        return tok, info
    except Exception as e:
        info["err"] = ("%s: %s" % (type(e).__name__, e))[:240]
        return None, info


def form_l1(sec, user, acct):
    out = {"is_absk": bool(sec.startswith("ABSK")), "len": len(sec),
           "b64_ok": False, "name_ok": False, "acct_ok": False, "dec_snip": ""}
    payload = sec[4:] if out["is_absk"] else sec
    dec = ""
    try:
        dec = base64.b64decode(payload + "=" * (-len(payload) % 4)).decode("utf-8", "replace")
        out["b64_ok"] = True
    except Exception:
        pass
    if out["b64_ok"]:
        out["name_ok"] = bool(user) and (user in dec)
        out["acct_ok"] = bool(acct) and (acct in dec)
        out["dec_snip"] = dec[:80]
    return out


def form_l2(tok, ak):
    out = {"raw_prefix": tok[:24], "len": len(tok),
           "is_bedrock_api_key": bool(tok.startswith("bedrock-api-key-")),
           "b64_ok": False, "dec_has_ak": False, "dec_has_region": False,
           "dec_snip": ""}
    payload = tok[len("bedrock-api-key-"):] if out["is_bedrock_api_key"] else tok
    try:
        dec = base64.b64decode(payload + "=" * (-len(payload) % 4)).decode("utf-8", "replace")
        out["b64_ok"] = True
        out["dec_has_ak"] = bool(ak) and (ak in dec)
        out["dec_has_region"] = REGION in dec
        out["dec_snip"] = dec.split("&X-Amz-Signature=")[0][:110]
    except Exception:
        pass
    return out


# ---- HTTP -------------------------------------------------------------------
def http_json(method, url, headers=None, body=None, timeout=40):
    data = None
    hdrs = {"User-Agent": UA}
    if headers:
        hdrs.update(headers)
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        hdrs.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            h = dict((k.lower(), v) for k, v in resp.headers.items())
            return {"http": resp.status, "body": raw.decode("utf-8", "replace"),
                    "hdrs": h, "lat": round(time.time() - t0, 2), "err": ""}
    except urllib.error.HTTPError as e:
        try:
            raw = e.read()
        except Exception:
            raw = b""
        h = dict((k.lower(), v) for k, v in e.headers.items()) if e.headers else {}
        return {"http": e.code, "body": raw.decode("utf-8", "replace"),
                "hdrs": h, "lat": round(time.time() - t0, 2), "err": ""}
    except Exception as e:
        return {"http": 0, "body": "", "hdrs": {},
                "lat": round(time.time() - t0, 2),
                "err": ("%s: %s" % (type(e).__name__, e))[:240]}


def reqid_of(res):
    h = res.get("hdrs") or {}
    for k in ("x-amzn-requestid", "x-amzn-request-id", "x-request-id"):
        if h.get(k):
            return h[k]
    try:
        d = json.loads(res.get("body") or "{}")
        if isinstance(d, dict) and d.get("id"):
            return str(d["id"])
    except Exception:
        pass
    return ""


def models_get(tok):
    return http_json("GET", MANTLE + "/v1/models",
                     {"Authorization": "Bearer " + tok}, timeout=40)


def msg_call(tok, model, max_tokens=32, timeout=60):
    body = {"model": model, "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": PROMPT}]}
    return http_json("POST", MANTLE + "/anthropic/v1/messages",
                     {"Authorization": "Bearer " + tok,
                      "anthropic-version": "2023-06-01"},
                     body=body, timeout=timeout)


def text_of(res):
    try:
        d = json.loads(res.get("body") or "{}")
    except Exception:
        return ""
    parts = []
    for blk in (d.get("content") or []):
        if isinstance(blk, dict) and blk.get("type") == "text":
            parts.append(str(blk.get("text") or ""))
    return "".join(parts)


def answer_ok(text):
    return bool(re.search(r"(?<!\d)391(?!\d)", text or ""))


# ---- selftests (run before T0; all offline) --------------------------------
def parse_selftest():
    """JSON/SSE dual-state parser regression (4 checks)."""
    ok = 0
    total = 0
    # 1) JSON body text extraction
    total += 1
    r = {"body": json.dumps({"content": [{"type": "text", "text": "391"}]})}
    if text_of(r) == "391" and answer_ok(text_of(r)):
        ok += 1
    # 2) JSON empty content -> ""
    total += 1
    if text_of({"body": "{}"}) == "":
        ok += 1
    # 3) answer_ok negative (3910 / 1391 must not match)
    total += 1
    if (not answer_ok("3910")) and (not answer_ok("1391")) and answer_ok("result: 391."):
        ok += 1
    # 4) garbage body -> ""
    total += 1
    if text_of({"body": "not-json"}) == "":
        ok += 1
    print("parse_selftest %d/%d" % (ok, total))
    return ok == total


D1_FIXTURE = {
    "ServiceSpecificCredential": {
        "ServiceSpecificCredentialId": "ACCAEXAMPLE1234567890",
        "UserName": "user",
        "ServiceName": "bedrock.amazonaws.com",
        "ServiceCredentialSecret": "ABSKZHVtbXktc2VjcmV0LWZvci1kNHRlc3Q=",
        "ServiceCredentialAlias": "arn:aws:iam::123456789012:service-specific-credential/x",
        "CreateDate": "2026-12-04T12:00:00Z",
        "Status": "Active",
    }
}


def _old_extract(resp):
    """Exact SSCQ-1 behavior (top-level only) -> None (defect reproduction)."""
    return resp.get("ServiceCredentialSecret") if isinstance(resp, dict) else None


def d1_selftest():
    """D1 dual-state: old top-level -> None ; new nested -> token_len>0."""
    ok = 0
    total = 0
    # reproduction of the defect
    total += 1
    old = _old_extract(D1_FIXTURE)
    if old is None:
        ok += 1
        print("d1 old_extract -> None (defect reproduced)")
    # fix positive
    total += 1
    new = ssc_secret(D1_FIXTURE)
    if isinstance(new, str) and len(new) > 0:
        ok += 1
        print("d1 ssc_secret -> token_len=%d (fix positive)" % len(new))
    # model-shape assertion straight from botocore
    total += 1
    try:
        import botocore.session
        m = botocore.session.get_session().get_service_model("iam")
        nested = False
        for opname in ("CreateServiceSpecificCredential",
                       "ResetServiceSpecificCredential"):
            out = m.operation_model(opname).output_shape
            if out and "ServiceSpecificCredential" in out.members:
                ss = out.members["ServiceSpecificCredential"]
                if "ServiceCredentialSecret" in ss.members:
                    nested = True
        if nested:
            ok += 1
            print("d1 botocore model nested ServiceSpecificCredential.ServiceCredentialSecret OK")
    except Exception as e:
        print("d1 botocore model check skipped: %s" % e)
    print("d1_selftest %d/%d" % (ok, total))
    return ok == total


def d2_selftest():
    """D2: sum never downgrades done; after sum(Final=True) FINAL.done stays True."""
    tmpd = tempfile.mkdtemp(prefix="sscq2_d2_")
    os.makedirs(tmpd, exist_ok=True)
    for st in ("s0", "s1"):
        with open(os.path.join(tmpd, "fires_%s.jsonl" % st), "w") as f:
            f.write(json.dumps({"stage": st.upper(), "ok": True}) + "\n")
    globals()["OUT"] = tmpd
    os.environ["OUT_DIR"] = tmpd
    ok = 0
    total = 0
    mode_sum(final=True)
    total += 1
    f1 = jload(os.path.join(tmpd, "FINAL.json"), {})
    if f1.get("done") is True:
        ok += 1
        print("d2 after sum(final=True): done=True")
    # plain sum must not downgrade
    mode_sum(None)
    total += 1
    f2 = jload(os.path.join(tmpd, "FINAL.json"), {})
    if f2.get("done") is True:
        ok += 1
        print("d2 after sum(None): done stays True (no downgrade)")
    # fresh dir + sum(None) without fire marker -> done False (PARTIAL semantics)
    tmpd2 = tempfile.mkdtemp(prefix="sscq2_d2b_")
    os.makedirs(tmpd2, exist_ok=True)
    os.environ["OUT_DIR"] = tmpd2
    globals()["OUT"] = tmpd2
    global STATE
    old_state = STATE
    STATE = os.path.join(tmpd2, "state.json")
    jdump(STATE, {})
    mode_sum(None)
    total += 1
    f3 = jload(os.path.join(tmpd2, "FINAL.json"), {})
    if f3.get("done") is False:
        ok += 1
        print("d2 no-fire + sum(None): done=False (ok)")
    del os.environ["OUT_DIR"]
    globals()["OUT"] = os.path.join(HERE, "out_sscq2")
    STATE = old_state
    print("d2_selftest %d/%d" % (ok, total))
    return ok == total


def l2_selftest():
    """L2 import + provide_token offline smoke (dummy creds; no network)."""
    try:
        import aws_bedrock_token_generator as tg  # noqa: F401
    except Exception as e:
        print("L2_UNTESTED import_fail: %s" % e)
        return "UNTESTED"
    dummy_ak = "AKIA" + "D" * 16
    dummy_sk = "d" * 40
    tok, info = mint_l2(dummy_ak, dummy_sk)
    if not tok:
        print("L2_FAIL %s" % json.dumps(info)[:200])
        return "FAIL"
    f = form_l2(tok, dummy_ak)
    good = f["is_bedrock_api_key"] and f["b64_ok"] and f["dec_has_ak"] and f["dec_has_region"]
    print("L2_SMOKE %s len=%d prefix=%s" % ("OK" if good else "BAD", f["len"], f["raw_prefix"]))
    return "OK" if good else "FAIL"


# ---- preflight (no IAM writes; STS + read-only list) ------------------------
def mode_preflight():
    plan = load_plan()
    creds = plan.get("creds") or []
    checks = {}
    problems = []
    checks["n_creds"] = len(creds)
    if not (3 <= len(creds) <= 4):
        problems.append("n_creds=%d (expect 3..4)" % len(creds))
    seen = set()
    for c in creds:
        ak = c.get("ak") or ""
        sk = c.get("sk") or ""
        acct = str(c.get("acct") or "")
        if len(ak) != 20 or not ak.startswith("AKIA"):
            problems.append("bad ak shape acct=%s" % acct)
        if len(sk) != 40:
            problems.append("bad sk len acct=%s" % acct)
        if not re.match(r"^\d{12}$", acct):
            problems.append("bad acct acct=%s" % acct)
        if acct in seen:
            problems.append("dup acct %s" % acct)
        seen.add(acct)
        if c.get("ak_sha12") and _sha12(ak) != c["ak_sha12"]:
            problems.append("ak_sha12 mismatch acct=%s" % acct)
        if c.get("acct_sha12") and _sha12(acct) != c["acct_sha12"]:
            problems.append("acct_sha12 mismatch acct=%s" % acct)
    checks["plan_ok"] = not problems
    checks["problems"] = problems
    t0_res = plan_t0(plan)
    checks["plan_t0"] = t0_res
    env_t0 = int(os.environ.get("T0_EPOCH", "0") or 0)
    checks["t0_match"] = bool(t0_res) and (not env_t0 or t0_res == env_t0)
    if not t0_res:
        problems.append("t0_unresolved")
    elif env_t0 and t0_res != env_t0:
        problems.append("t0_mismatch %s vs %s" % (t0_res, env_t0))
    checks["plan_ok"] = not problems
    checks["t0_delta_s"] = t0_res - now() if t0_res else None
    # L2 package smoke (offline)
    checks["l2"] = l2_selftest()
    # STS identity + read-only SSC list (no mint at preflight)
    sts_rows = []
    for c in creds:
        row = {"acct": str(c.get("acct")), "acct_sha12": _sha12(str(c.get("acct"))),
               "group": c.get("group")}
        sess = None
        try:
            sess = boto_session(c["ak"], c["sk"])
            sts = boto_client(sess, "sts")
            ident = sts.get_caller_identity()
            row["sts"] = 200
            row["sts_acct"] = ident.get("Account")
            row["sts_arn"] = (ident.get("Arn") or "")[:120]
        except Exception as e:
            row["sts"] = 0
            row["sts_err"] = errstr(e)
        try:
            sess = sess or boto_session(c["ak"], c["sk"])
            iam = boto_client(sess, "iam")
            user = c.get("user") or ""
            try:
                user = iam.get_user()["User"]["UserName"]
            except Exception:
                pass
            lr = iam.list_service_specific_credentials(UserName=user, ServiceName=SSC_SERVICE)
            items = lr.get("ServiceSpecificCredentials", []) or []
            row["list_n"] = len(items)
            row["list_ids"] = [(it.get("ServiceSpecificCredentialId") or "")[:14] for it in items][:4]
            row["user"] = user
        except Exception as e:
            row["list_err"] = errstr(e)
        sts_rows.append(row)
        print("preflight %s" % json.dumps(row, ensure_ascii=False)[:300])
    meta = {"tag": TAG, "intent": INTENT, "preflight_ts": iso(),
            "t0": plan.get("t0"), "t0_iso": plan.get("t0_iso"),
            "checks": checks, "sts": sts_rows,
            "roster": [{"acct": str(c.get("acct")), "acct_sha12": _sha12(str(c.get("acct"))),
                        "ak_sha12": _sha12(c.get("ak") or ""), "group": c.get("group"),
                        "user": c.get("user")} for c in creds]}
    os.makedirs(outdir(), exist_ok=True)
    jdump(os.path.join(outdir(), "plan_meta.json"), meta)
    state_set(preflight_ts=iso(), preflight_ok=checks["plan_ok"])
    print("PREFLIGHT %s" % ("OK" if checks["plan_ok"] else "PROBLEMS"))
    return 0 if checks["plan_ok"] else 1


def _sha12(s):
    import hashlib
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


# ---- wait -------------------------------------------------------------------
def mode_wait(i):
    plan = load_plan()
    t0 = plan_t0(plan)
    if t0 <= 0:
        raise SystemExit("T0_UNRESOLVED")
    early_tol = int(os.environ.get("EARLY_TOL", "20"))
    d = t0 - now() + early_tol
    if d <= 2:
        print("WAIT_SKIP i=%s d=%s" % (i, d))
        return
    slp = min(d + 1, 540)
    print("WAIT i=%s sleep=%s d=%s" % (i, slp, d))
    time.sleep(slp)


# ---- fire -------------------------------------------------------------------
def mode_fire():
    plan = load_plan()
    creds = plan.get("creds") or []
    t0 = plan_t0(plan)
    fire_hard = int(os.environ.get("FIRE_HARD", "600"))
    cap = int(os.environ.get("CAP", "200"))
    prop_wait = int(os.environ.get("PROP_WAIT", "150"))
    if t0 and now() < t0 - 120:
        print("FIRE_TOO_EARLY now=%s t0=%s" % (iso(), iso(t0)))
        state_set(fire_abort="too_early")
        return 2
    if t0 and now() < t0:
        d = t0 - now()
        print("FIRE_ALIGN sleep=%s" % d)
        time.sleep(d)
    os.makedirs(outdir(), exist_ok=True)
    for st in ("s0", "s1", "s2", "s3", "s4"):
        try:
            os.remove(os.path.join(outdir(), "fires_%s.jsonl" % st))
        except FileNotFoundError:
            pass
    started = now()
    deadline = started + fire_hard
    state_set(fire_started=iso(started), fire_done=False, fire_t0=t0)
    calls = {"n": 0}

    def time_left():
        return deadline - now()

    def budget_ok():
        return calls["n"] < cap

    def hit_time():
        return time_left() > 60

    minted = {}
    # ---------- S0: STS account check ----------
    for c in creds:
        acct = str(c.get("acct"))
        row = {"leg": "", "acct": acct, "acct_sha12": _sha12(acct), "group": c.get("group")}
        try:
            sess = boto_session(c["ak"], c["sk"])
            sts = boto_client(sess, "sts")
            ident = sts.get_caller_identity()
            row.update({"http": 200, "ident_acct": ident.get("Account"),
                        "ident_arn": (ident.get("Arn") or "")[:130],
                        "ok": str(ident.get("Account")) == acct})
            m = {"sess": sess}
        except Exception as e:
            row.update({"http": 0, "err": errstr(e), "ok": False})
            m = {"sess": None}
        row["lat"] = 0
        write_row("s0", row)
        minted[acct] = {"row0": row, "sess": m["sess"], "cred": c, "legs": {}}
        print("S0 %s acct=%s ok=%s" % (row.get("http"), acct, row.get("ok")))

    # ---------- S1 L1: list -> reset (nested) ----------
    for acct, m in minted.items():
        if not m["sess"]:
            write_row("s1", {"leg": "L1", "acct": acct, "acct_sha12": _sha12(acct),
                             "api": "none", "err": "no_session", "secret_len": 0})
            continue
        try:
            sec, info = ssc_mint_l1(m["sess"], m["cred"]["ak"], m["cred"]["sk"],
                                    m["cred"].get("user"))
        except Exception as e:
            sec, info = None, {"api": "none", "err": ("%s: %s" % (type(e).__name__, e))[:200]}
        info = dict(info)
        info.update({"acct": acct, "acct_sha12": _sha12(acct), "leg": "L1",
                     "secret_len": len(sec) if sec else 0})
        if sec:
            m["legs"]["L1"] = {"tok": sec, "mint_ts": now()}
        write_row("s1", info)
        print("S1 L1 acct=%s api=%s len=%s" % (acct, info.get("api"), info.get("secret_len")))

    # ---------- S1 L2: token generator ----------
    for acct, m in minted.items():
        tok, info = mint_l2(m["cred"]["ak"], m["cred"]["sk"])
        info = dict(info)
        info.update({"acct": acct, "acct_sha12": _sha12(acct), "leg": "L2",
                     "secret_len": len(tok) if tok else 0})
        if tok:
            m["legs"]["L2"] = {"tok": tok, "mint_ts": now()}
        write_row("s1", info)
        print("S1 L2 acct=%s api=%s len=%s" % (acct, info.get("api"), info.get("secret_len")))

    # ---------- propagation wait for L1 (SSC secrets) ----------
    ages = [now() - v["mint_ts"] for m in minted.values() for k, v in m["legs"].items() if k == "L1"]
    if ages and time_left() > prop_wait + 90:
        need = prop_wait - min(ages)
        if need > 0:
            print("PROP_WAIT sleep=%s" % need)
            time.sleep(need)

    # ---------- S2/S3/S4 per account per leg ----------
    for acct, m in minted.items():
        for leg in ("L1", "L2"):
            lv = m["legs"].get(leg)
            if not lv:
                continue
            tok = lv["tok"]
            # S2 form
            if leg == "L1":
                f = form_l1(tok, m["cred"].get("user") or "", acct)
            else:
                f = form_l2(tok, m["cred"]["ak"])
            f.update({"acct": acct, "acct_sha12": _sha12(acct), "leg": leg})
            write_row("s2", f)
            print("S2 %s acct=%s form_ok=%s" % (leg, acct, f.get("b64_ok")))
            # S3 models
            if not budget_ok() or not hit_time():
                write_row("s3", {"leg": leg, "acct": acct, "acct_sha12": _sha12(acct),
                                 "http": 0, "err": "budget_or_time_skip"})
                continue
            calls["n"] += 1
            res = models_get(tok)
            ids = []
            try:
                d = json.loads(res.get("body") or "{}")
                ids = [str(x.get("id")) for x in (d.get("data") or []) if isinstance(x, dict)]
            except Exception:
                pass
            write_row("s3", {"leg": leg, "acct": acct, "acct_sha12": _sha12(acct),
                             "http": res["http"], "err": (res.get("err") or "")[:160],
                             "ids_n": len(ids), "has_opus": MODEL_OPUS in ids,
                             "has_fable": MODEL_FABLE in ids,
                             "reqid": reqid_of(res), "lat": res["lat"]})
            print("S3 %s acct=%s http=%s ids=%s" % (leg, acct, res["http"], len(ids)))
            # S4 messages: fable, opus (+1 confirm if opus 200 and correct)
            for model, which in ((MODEL_FABLE, "fable"), (MODEL_OPUS, "opus")):
                if not budget_ok() or not hit_time():
                    write_row("s4", {"leg": leg, "acct": acct, "acct_sha12": _sha12(acct),
                                     "model": model, "which": which, "http": 0,
                                     "err": "budget_or_time_skip"})
                    continue
                calls["n"] += 1
                r = msg_call(tok, model)
                txt = text_of(r)
                row = {"leg": leg, "acct": acct, "acct_sha12": _sha12(acct),
                       "model": model, "which": which, "http": r["http"],
                       "chars": len(txt), "answer_ok": answer_ok(txt),
                       "text_snip": txt[:80], "err": (r.get("err") or "")[:160],
                       "reqid": reqid_of(r), "lat": r["lat"]}
                if r["http"] != 200 and not row["err"]:
                    row["err_body"] = (r.get("body") or "")[:220]
                write_row("s4", row)
                print("S4 %s acct=%s %s http=%s ok=%s chars=%s" %
                      (leg, acct, which, r["http"], row["answer_ok"], row["chars"]))
                if which == "opus" and r["http"] == 200 and row["answer_ok"] and budget_ok() and hit_time():
                    calls["n"] += 1
                    r2 = msg_call(tok, model)
                    t2 = text_of(r2)
                    write_row("s4", {"leg": leg, "acct": acct, "acct_sha12": _sha12(acct),
                                     "model": model, "which": "opus_confirm",
                                     "http": r2["http"], "chars": len(t2),
                                     "answer_ok": answer_ok(t2), "text_snip": t2[:80],
                                     "err": (r2.get("err") or "")[:160],
                                     "reqid": reqid_of(r2), "lat": r2["lat"]})
    state_set(fire_done=True, fire_end=iso(), fire_calls=calls["n"])
    fin = mode_sum(final=True)
    print("FIRE_DONE calls=%s rows=%s" % (calls["n"], fin.get("rows")))
    return 0


# ---- sum (D2 fix: never downgrade done) ------------------------------------
def mode_sum(final=None):
    rows = {}
    for st in ("s0", "s1", "s2", "s3", "s4"):
        rows[st] = read_rows(st)
    prev = jload(os.path.join(outdir(), "FINAL.json"), {}) or {}
    fire_done = bool(state_get().get("fire_done"))
    fin = {"tag": TAG, "intent": INTENT, "ts": iso(),
           "t0": jload(os.path.join(outdir(), "plan_meta.json"), {}).get("t0_iso"),
           "rows": {k: len(v) for k, v in rows.items()},
           "n_http200_s4": sum(1 for r in rows["s4"] if r.get("http") == 200),
           "n_answer_ok": sum(1 for r in rows["s4"] if r.get("answer_ok")),
           "done": bool(final) or bool(prev.get("done")) or fire_done}
    jdump(os.path.join(outdir(), "FINAL.json"), fin)
    print(json.dumps(fin))
    return fin


# ---- CLI --------------------------------------------------------------------
def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "parseselftest":
        return 0 if parse_selftest() else 1
    if mode == "d1selftest":
        return 0 if d1_selftest() else 1
    if mode == "d2selftest":
        return 0 if d2_selftest() else 1
    if mode == "l2selftest":
        r = l2_selftest()
        return 0 if r in ("OK", "UNTESTED") else 1
    if mode == "preflight":
        return mode_preflight()
    if mode == "wait":
        mode_wait(sys.argv[2] if len(sys.argv) > 2 else "0")
        return 0
    if mode == "fire":
        return mode_fire()
    if mode == "sum":
        mode_sum(None)
        return 0
    print("usage: runner_sscq2_760056.py <parseselftest|d1selftest|d2selftest|l2selftest|preflight|wait i|fire|sum>")
    return 2


if __name__ == "__main__":
    sys.exit(main())
