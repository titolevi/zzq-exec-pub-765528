#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SSCQ-1 (intent 759200) runner — Q-account ServiceSpecificCredential (ABSK) -> bedrock-mantle test.
DEPLOY-ONLY arm run by GitHub Actions runner; platform side performs zero AWS calls.

Modes: preflight | wait | fire | sum | stub | parseselftest

Fire stages (per account):
  S0  sts:GetCallerIdentity (account match)
  S1  iam:CreateServiceSpecificCredential(UserName=<resolved>, ServiceName=bedrock.amazonaws.com)
      -> ServiceCredentialSecret ; on EntityAlreadyExists/LimitExceeded: list_service_specific_credentials
      to obtain ServiceSpecificCredentialId, then reset_service_specific_credential(
      ServiceSpecificCredentialId=<id>, UserName=<user>) and retry create at most once.
      (fixes the MANTLEFABLE defect: the old code called reset with ServiceName and no id ->
       ParamValidationError "Missing required parameter ServiceSpecificCredentialId / Unknown parameter ServiceName")
  S2  bearer form check (ABSK prefix, base64 decodes, decoded "<user>-at-<account>:" matches)
  S3  GET https://bedrock-mantle.us-east-1.api.aws/v1/models  (Bearer)
  S4  POST /anthropic/v1/messages model=anthropic.claude-fable-5 (1 shot) and
      model=anthropic.claude-opus-5-5 (1 shot, plus 1 confirm shot if opus 200 & correct)
"""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.request

TAG = "SSCQ"
INTENT = 759200
REGION = "us-east-1"
OUT = "out_sscq"
RUNNER_TEMP = os.environ.get("RUNNER_TEMP") or "/tmp"
STATE = os.path.join(RUNNER_TEMP, "sscq_state_759200.json")
M_OPUS = "anthropic.claude-opus-5-5"
M_FABLE = "anthropic.claude-fable-5"      # NOTE: not fable-5-2 (MANTLEPROP defect)
MANTLE = "https://bedrock-mantle.%s.api.aws" % REGION
Q = "What is 17*23? Reply with just the number."


def now():
    return time.time()


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t if t is not None else now()))


def jd(o):
    return json.dumps(o, ensure_ascii=False, separators=(",", ":"))


def body_snip(b, n=400):
    return (b or "")[:n].replace("\n", "\\n")


def http_json(method, url, payload=None, headers=None, timeout=40):
    data = None
    h = {"Accept": "application/json", "User-Agent": "sscq-runner-759200"}
    if payload is not None:
        data = json.dumps(payload).encode()
        h["Content-Type"] = "application/json"
    if headers:
        h.update(headers)
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    t0 = now()
    code = 0
    txt = ""
    reqid = ""
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            code = r.status
            raw = r.read()
            reqid = r.headers.get("x-amzn-requestid") or r.headers.get("x-amzn-RequestId") or ""
            txt = raw[:8000].decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        code = e.code
        reqid = e.headers.get("x-amzn-requestid") or e.headers.get("x-amzn-RequestId") or ""
        try:
            txt = e.read()[:8000].decode("utf-8", "replace")
        except Exception:
            txt = ""
    except Exception as e:
        return {"http": 0, "err": "%s:%s" % (type(e).__name__, str(e)[:200]),
                "lat": round(now() - t0, 3), "reqid": "", "body": "", "url": url}
    return {"http": code, "err": None if code < 400 else body_snip(txt), "lat": round(now() - t0, 3),
            "reqid": reqid, "body": txt, "url": url}


def _collect_text(j, out):
    if isinstance(j, dict):
        c = j.get("content")
        if isinstance(c, list):
            for it in c:
                if isinstance(it, dict) and isinstance(it.get("text"), str):
                    out.append(it["text"])
        if isinstance(j.get("completion"), str):
            out.append(j["completion"])
        ch = j.get("choices")
        if isinstance(ch, list):
            for it in ch:
                m = (it or {}).get("message") or {}
                if isinstance(m.get("content"), str):
                    out.append(m["content"])
        d = j.get("delta")
        if isinstance(d, dict) and isinstance(d.get("text"), str):
            out.append(d["text"])


def parse_text(body):
    out = []
    s = (body or "").strip()
    if not s:
        return ""
    if s[0] == "{":
        try:
            _collect_text(json.loads(s), out)
        except Exception:
            pass
    if not out:
        for line in s.split("\n"):
            line = line.strip()
            if line.startswith("data:"):
                d = line[5:].strip()
                if not d or d == "[DONE]":
                    continue
                try:
                    _collect_text(json.loads(d), out)
                except Exception:
                    pass
    return "".join(out)


def parseselftest():
    cases = [
        ('json_content', '{"content":[{"type":"text","text":"ABCD"}]}', 'ABCD'),
        ('json_choices', '{"choices":[{"message":{"content":"WXYZ"}}]}', 'WXYZ'),
        ('sse_delta', 'event: message_start\ndata: {"delta":{"text":"391"}}\n\ndata: [DONE]\n', '391'),
        ('sse_content', 'data: {"content":[{"text":"FABLE-OK"}]}\n', 'FABLE-OK'),
    ]
    ok = 0
    for name, body, want in cases:
        got = parse_text(body)
        if got == want:
            ok += 1
            print("PARSE_CASE_OK %s" % name)
        else:
            print("PARSE_CASE_FAIL %s got=%r want=%r" % (name, got, want))
    print("PARSE_SELFTEST %d/%d" % (ok, len(cases)))
    if ok != len(cases):
        sys.exit(1)


def load_plan():
    raw = (os.environ.get("SSCQ_KEYS") or "").strip()
    if not raw:
        raise SystemExit("PLAN_MISSING")
    p = json.loads(raw)
    if p.get("tag") != TAG or int(p.get("intent") or 0) != INTENT:
        raise SystemExit("PLAN_TAG_MISMATCH %s %s" % (p.get("tag"), p.get("intent")))
    creds = p.get("creds") or []
    if len(creds) < 3:
        raise SystemExit("PLAN_TOO_FEW_CREDS %d" % len(creds))
    return p


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def write_row(stage, row):
    ensure_out()
    with open(os.path.join(OUT, "fires_%s.jsonl" % stage), "a") as f:
        f.write(jd(row) + "\n")
        f.flush()


def ssc_mint_fixed(ak, sk, user_hint):
    """Return (secret, api_used, info). api_used in create|reset|create_retry|none."""
    info = {"get_user_err": None, "create_err": None, "list_err": None, "list_n": None,
            "reset_err": None, "create_retry_err": None, "user": None}
    try:
        import boto3
        from botocore.exceptions import ClientError
    except Exception as e:
        info["create_err"] = "boto3_missing:%s" % str(e)[:80]
        return None, "none", info
    cli = boto3.client("iam", region_name=REGION, aws_access_key_id=ak, aws_secret_access_key=sk,
                       config=None)
    user = user_hint or ""
    try:
        r = cli.get_user()
        u = (r.get("User") or {}).get("UserName")
        if u:
            user = u
    except Exception as e:
        info["get_user_err"] = "%s:%s" % (type(e).__name__, str(e)[:140])
    if not user:
        info["create_err"] = "no_user_resolved"
        return None, "none", info
    info["user"] = user
    code = ""
    try:
        r = cli.create_service_specific_credential(UserName=user, ServiceName="bedrock.amazonaws.com")
        sec = r.get("ServiceCredentialSecret")
        if sec:
            return sec, "create", info
        info["create_err"] = "empty_secret"
    except ClientError as e:
        code = (e.response.get("Error") or {}).get("Code") or ""
        info["create_err"] = "%s:%s" % (code or type(e).__name__, str(e)[:200])
    except Exception as e:
        info["create_err"] = "%s:%s" % (type(e).__name__, str(e)[:200])
    if code not in ("EntityAlreadyExists", "LimitExceeded", "ServiceSpecificCredentialLimitExceeded"):
        return None, "none", info
    # ---- fixed reset path: resolve id via list, reset with (ServiceSpecificCredentialId, UserName) ----
    try:
        lst = cli.list_service_specific_credentials(UserName=user, ServiceName="bedrock.amazonaws.com")
        items = lst.get("ServiceSpecificCredentials") or []
        info["list_n"] = len(items)
        if not items:
            info["list_err"] = "list_empty"
            return None, "none", info
        cid = items[0].get("ServiceSpecificCredentialId")
        info["cid_snip"] = (cid or "")[:12]
        r2 = cli.reset_service_specific_credential(ServiceSpecificCredentialId=cid, UserName=user)
        sec = r2.get("ServiceCredentialSecret")
        if sec:
            return sec, "reset", info
        info["reset_err"] = "empty_secret"
    except Exception as e:
        info["reset_err"] = "%s:%s" % (type(e).__name__, str(e)[:200])
    # retry create at most once
    try:
        r = cli.create_service_specific_credential(UserName=user, ServiceName="bedrock.amazonaws.com")
        sec = r.get("ServiceCredentialSecret")
        if sec:
            return sec, "create_retry", info
        info["create_retry_err"] = "empty_secret"
    except Exception as e:
        info["create_retry_err"] = "%s:%s" % (type(e).__name__, str(e)[:160])
    return None, "none", info


def bearer_form(sec, user, acct):
    out = {"is_absk": bool(sec.startswith("ABSK")), "b64_ok": False, "name_ok": False, "acct_ok": False}
    blob = sec[4:] if out["is_absk"] else sec
    try:
        dec = base64.b64decode(blob + "=" * (-len(blob) % 4)).decode("utf-8", "replace")
        out["b64_ok"] = True
        out["dec_snip"] = dec[:24]
        out["name_ok"] = bool(user) and dec.startswith(user + "-at-")
        out["acct_ok"] = bool(acct) and ("-at-%s" % acct) in dec
    except Exception as e:
        out["err"] = "%s:%s" % (type(e).__name__, str(e)[:100])
    return out


def msg_call(sec, model):
    r = http_json("POST", MANTLE + "/anthropic/v1/messages",
                  {"model": model, "max_tokens": 32,
                   "messages": [{"role": "user", "content": Q}]},
                  headers={"Authorization": "Bearer " + sec, "anthropic-version": "2023-06-01"},
                  timeout=60)
    r["text"] = parse_text(r.get("body") or "")
    return r


def mode_preflight():
    p = load_plan()
    ensure_out()
    t0 = int(p.get("t0_epoch") or 0)
    if not t0 or abs(t0 - now()) > 86400:
        raise SystemExit("PLAN_T0_INSANE %s" % t0)
    state = {"tag": TAG, "intent": INTENT, "t0": t0, "mint": {}, "created": iso()}
    meta = {"tag": TAG, "intent": INTENT, "t0_epoch": t0, "t0_iso": iso(t0), "region": REGION,
            "models": [M_OPUS, M_FABLE], "n_creds": len(p["creds"]),
            "creds": [{"acct_sha12": c.get("acct_sha12"), "ak_sha12": c.get("ak_sha12"),
                       "group": c.get("group", ""), "pool_id": c.get("pool_id"),
                       "user_hint": c.get("user", "")} for c in p["creds"]],
            "checks": {"sts": [], "mint": []}}
    sts_ok = 0
    try:
        import boto3
    except Exception as e:
        raise SystemExit("boto3_missing %s" % e)
    for c in p["creds"]:
        acct = c.get("acct") or ""
        ak, sk = c["ak"], c["sk"]
        row = {"acct_sha12": c.get("acct_sha12")}
        try:
            sts = boto3.client("sts", region_name=REGION, aws_access_key_id=ak, aws_secret_access_key=sk)
            ident = sts.get_caller_identity()
            got = str(ident.get("Account") or "")
            row.update({"ok": got == acct, "got": got})
            sts_ok += 1 if got == acct else 0
        except Exception as e:
            row.update({"ok": False, "err": "%s:%s" % (type(e).__name__, str(e)[:140])})
        meta["checks"]["sts"].append(row)
        sec, api_used, info = ssc_mint_fixed(ak, sk, c.get("user") or "")
        state["mint"][c["acct_sha12"]] = {
            "secret": sec, "api": api_used, "mint_epoch": int(now()),
            "user": info.get("user") or "", "err": None if sec else info.get("create_err")}
        meta["checks"]["mint"].append({"acct_sha12": c.get("acct_sha12"), "ok": bool(sec),
                                       "api": api_used, "user": info.get("user") or "",
                                       "err": None if sec else info.get("create_err"),
                                       "list_n": info.get("list_n"),
                                       "reset_err": info.get("reset_err")})
        print("PREFLIGHT_ACCT %s sts=%s mint=%s api=%s" % (
            c.get("acct_sha12"), "OK" if row.get("ok") else row.get("err"),
            "OK" if sec else "FAIL", api_used))
    json.dump(meta, open(os.path.join(OUT, "plan_meta.json"), "w"), indent=1)
    json.dump(state, open(STATE, "w"))
    n_mint = sum(1 for v in state["mint"].values() if v.get("secret"))
    print("PREFLIGHT_DONE sts_ok=%d/%d mint_ok=%d/%d t0=%s" % (sts_ok, len(p["creds"]), n_mint, len(p["creds"]), iso(t0)))
    if n_mint == 0:
        print("PREFLIGHT_ALL_MINT_FAIL")


def mode_wait():
    p = load_plan()
    t0 = int(p["t0_epoch"])
    d = t0 - now()
    if d <= 2:
        print("WAIT_SKIP rem=%.1f" % d)
        return
    sl = min(d + 1, 540)
    print("WAIT_SLEEP %.1f rem=%.1f" % (sl, d))
    sys.stdout.flush()
    time.sleep(sl)
    print("WAIT_DONE rem=%.1f" % (t0 - now()))


def mode_fire():
    p = load_plan()
    t0 = int(p["t0_epoch"])
    if now() < t0 - 90:
        print("TOO_EARLY now=%s t0=%s" % (iso(), iso(t0)))
        sys.exit(5)
    state = {}
    if os.path.exists(STATE):
        try:
            state = json.load(open(STATE))
        except Exception:
            state = {}
    state.setdefault("mint", {})
    ensure_out()
    try:
        import boto3
    except Exception as e:
        raise SystemExit("boto3_missing %s" % e)
    mint_rows = []
    for c in p["creds"]:
        acct = c.get("acct") or ""
        ak, sk = c["ak"], c["sk"]
        tag = c.get("acct_sha12")
        row0 = {"stage": "S0", "acct_sha12": tag, "acct": acct, "group": c.get("group", ""), "ts": iso()}
        try:
            sts = boto3.client("sts", region_name=REGION, aws_access_key_id=ak, aws_secret_access_key=sk)
            ident = sts.get_caller_identity()
            row0.update({"http": 200, "account": str(ident.get("Account") or ""),
                         "userid_snip": str(ident.get("UserId") or "")[:24],
                         "ok": str(ident.get("Account") or "") == acct})
        except Exception as e:
            row0.update({"http": 0, "err": "%s:%s" % (type(e).__name__, str(e)[:200]), "ok": False})
        write_row("s0", row0)
        m = state["mint"].get(tag) or {}
        if not m.get("secret"):
            sec, api_used, info = ssc_mint_fixed(ak, sk, c.get("user") or "")
            m = {"secret": sec, "api": api_used, "mint_epoch": int(now()),
                 "user": info.get("user") or "", "err": None if sec else info.get("create_err")}
            state["mint"][tag] = m
        row1 = {"stage": "S1", "acct_sha12": tag, "group": c.get("group", ""), "api": m.get("api"),
                "secret_len": len(m.get("secret") or ""), "mint_epoch": m.get("mint_epoch"),
                "mint_age_s": int(now() - int(m.get("mint_epoch") or now())),
                "user": m.get("user") or "", "err": m.get("err"), "ts": iso()}
        write_row("s1", row1)
        mint_rows.append((c, m))
    ages = [int(now() - int(m.get("mint_epoch") or now())) for _, m in mint_rows if m.get("secret")]
    if ages and min(ages) < 150:
        sl = min(300, 150 - min(ages))
        print("PROP_WAIT %d" % sl)
        sys.stdout.flush()
        time.sleep(sl)
    for c, m in mint_rows:
        tag = c.get("acct_sha12")
        sec = m.get("secret") or ""
        if not sec:
            write_row("s2", {"stage": "S2", "acct_sha12": tag, "skip": "no_token", "ts": iso()})
            write_row("s3", {"stage": "S3", "acct_sha12": tag, "skip": "no_token", "ts": iso()})
            continue
        bf = bearer_form(sec, m.get("user") or "", c.get("acct") or "")
        bf.update({"stage": "S2", "acct_sha12": tag, "ts": iso()})
        write_row("s2", bf)
        r = http_json("GET", MANTLE + "/v1/models", headers={"Authorization": "Bearer " + sec})
        ids = []
        try:
            j = json.loads(r.get("body") or "{}")
            ids = [it.get("id") for it in (j.get("data") or []) if isinstance(it, dict)]
        except Exception:
            pass
        row3 = {"stage": "S3", "acct_sha12": tag, "http": r["http"], "ids_n": len(ids),
                "has_opus": any(M_OPUS in (x or "") for x in ids),
                "has_fable": any(M_FABLE in (x or "") for x in ids),
                "err": r.get("err"), "reqid": r.get("reqid"), "lat": r.get("lat"), "ts": iso()}
        write_row("s3", row3)
        if not (r["http"] == 200 and len(ids) > 0):
            continue
        for model, which in ((M_FABLE, "fable"), (M_OPUS, "opus")):
            rr = msg_call(sec, model)
            write_row("s4", {"stage": "S4", "acct_sha12": tag, "group": c.get("group", ""),
                             "model": model, "which": which, "http": rr["http"],
                             "chars": len(rr.get("text") or ""),
                             "answer_ok": ("391" in (rr.get("text") or "")),
                             "text_snip": (rr.get("text") or "")[:60], "err": rr.get("err"),
                             "reqid": rr.get("reqid"), "lat": rr.get("lat"), "ts": iso()})
            if which == "opus" and rr["http"] == 200 and "391" in (rr.get("text") or ""):
                rr2 = msg_call(sec, model)
                write_row("s4", {"stage": "S4", "acct_sha12": tag, "group": c.get("group", ""),
                                 "model": model, "which": "opus_confirm", "http": rr2["http"],
                                 "chars": len(rr2.get("text") or ""),
                                 "answer_ok": ("391" in (rr2.get("text") or "")),
                                 "text_snip": (rr2.get("text") or "")[:60], "err": rr2.get("err"),
                                 "reqid": rr2.get("reqid"), "lat": rr2.get("lat"), "ts": iso()})
    json.dump(state, open(STATE, "w"))
    mode_sum(final=True)


def mode_sum(final=False):
    ensure_out()
    res = {}
    for st in ("s0", "s1", "s2", "s3", "s4"):
        fp = os.path.join(OUT, "fires_%s.jsonl" % st)
        rows = []
        if os.path.exists(fp):
            for line in open(fp):
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
        res[st] = rows

    def cnt(rows, pred):
        return len({r.get("acct_sha12") for r in rows if pred(r)})

    fin = {
        "tag": TAG, "intent": INTENT,
        "s0_ok": cnt(res["s0"], lambda r: r.get("http") == 200 and r.get("ok")),
        "mint_ok": cnt(res["s1"], lambda r: int(r.get("secret_len") or 0) > 0),
        "bearer_form_ok": cnt(res["s2"], lambda r: r.get("is_absk") and r.get("b64_ok") and r.get("acct_ok")),
        "s3_200": cnt(res["s3"], lambda r: r.get("http") == 200 and int(r.get("ids_n") or 0) > 0),
        "s3_401": cnt(res["s3"], lambda r: r.get("http") == 401),
        "s3_403": cnt(res["s3"], lambda r: r.get("http") == 403),
        "msg_200_ok": cnt(res["s4"], lambda r: r.get("http") == 200 and r.get("answer_ok")),
        "msg_403": cnt(res["s4"], lambda r: r.get("http") == 403),
        "msg_401": cnt(res["s4"], lambda r: r.get("http") == 401),
        "done": bool(final), "ts": iso(),
    }
    json.dump(fin, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    print("SUM " + jd(fin))


def mode_stub():
    ensure_out()
    with open(os.path.join(OUT, "STUB.txt"), "w") as f:
        f.write("stub %s\n" % iso())
    print("STUB_OK")


def main():
    if len(sys.argv) < 2:
        sys.exit("usage: runner_sscq_759200.py <preflight|wait|fire|sum|stub|parseselftest>")
    mode = sys.argv[1]
    if mode == "preflight":
        mode_preflight()
    elif mode == "wait":
        mode_wait()
    elif mode == "fire":
        mode_fire()
    elif mode == "sum":
        mode_sum(False)
    elif mode == "stub":
        mode_stub()
    elif mode == "parseselftest":
        parseselftest()
    else:
        sys.exit("unknown mode %s" % mode)


if __name__ == "__main__":
    main()
