#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-PLANECONTRAST-1 runner (intent 768287).

Single GH runner window, single NO_INVOKE account:
  S0    STS GetCallerIdentity Account exact match
  S0.5  device gate: OptimizePrompt opus-5-5 16K EN -> 200 & chars>0 & events>=2
  S1    plane matrix (same window, consecutive):
        A = bedrock-runtime InvokeModel anthropic.claude-opus-5-5 (1 shot)
        B = InvokeModelWithResponseStream same body (1 shot)
        C = Converse anthropic.claude-opus-5-5 (1 shot)
        D = InvokeModel non-Anthropic cheap text model (1 shot; model picked
            live from list_foundation_models)
        E = OptimizePrompt opus-5-5 (1 shot, same-window recheck)
  S2    (budget surplus) fable-5-2 InvokeModel + OptimizePrompt recheck

Verdicts:
  PLANECONTRAST_OK                  A/B/C/D all 4xx-rejected && E 200 chars>0
  PLANECONTRAST_IMLIVE              A status 200 (P00 candidate!)
  PLANECONTRAST_MIXED_n             some runtime planes 200
  PLANECONTRAST_ACCOUNT_OK_MODEL_GATED  only D 200 (non-Anthropic)
  PLANECONTRAST_BLOCKED             S0 or S0.5 device gate failed (raw 2KB attached)
  PLANECONTRAST_INCONCLUSIVE        E no output
"""
import hashlib
import json
import os
import random
import re
import subprocess
import sys
import time

TAG = "PLANECONTRAST"
INTENT = 768287
OUT_DIR = os.environ.get("PLANECONTRAST_OUT") or "out_planecontrast"
SECRET_ENV = "PLANECONTRAST_KEYS"
EXPECT_ACCT = "779846825266"
EXPECT_PRINCIPAL = "arn:aws:iam::779846825266:root"
ACCT_SHA12 = "0cb90eeee17a"
AK_SHA12 = "7d9745bd5a12"
SK_SHA12 = "9eaac007aa5f"
REGION_MAIN = "us-east-1"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"

OP_DIAG = {}


def now():
    return time.time()


def now_s():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(x):
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def ensure_out():
    if OUT_DIR and not os.path.isdir(OUT_DIR):
        os.makedirs(OUT_DIR, exist_ok=True)


def emit(name, obj):
    ensure_out()
    with open(os.path.join(OUT_DIR, name), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")


def save(name, obj):
    ensure_out()
    with open(os.path.join(OUT_DIR, name), "w") as f:
        json.dump(obj, f, ensure_ascii=False, default=str, indent=1)


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing secret env " + SECRET_ENV)
    d = json.loads(raw)
    cs = d.get("creds") or []
    if not cs:
        raise SystemExit("secret has no creds")
    c = cs[0]
    return {"ak": c["ak"].strip(), "sk": c["sk"].strip(),
            "acct": str(c.get("acct") or d.get("acct") or ""),
            "acct_sha12": c.get("acct_sha12") or ""}


CREDS = None


def creds():
    global CREDS
    if CREDS is None:
        CREDS = load_creds()
    return CREDS


def mk_client(service, region):
    import boto3
    from botocore.config import Config
    c = creds()
    return boto3.client(service, region_name=region,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 0},
                                      connect_timeout=10, read_timeout=180))


def err_fields(e):
    """Return (http_status, code, message, request_id) from botocore ClientError or generic."""
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        er = resp.get("Error") or {}
        md = resp.get("ResponseMetadata") or {}
        status = md.get("HTTPStatusCode") or 0
        code = str(er.get("Code") or type(e).__name__)
        msg = str(er.get("Message") or "")
        reqid = str(md.get("RequestId") or "")
        return int(status or 0), code, msg[:400], reqid
    m = re.search(r"StatusCode:\s*(\d+)", str(e))
    return (int(m.group(1)) if m else 0), type(e).__name__, str(e)[:400], ""


def _iter_stream(stream):
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    return best


def parse_op_stream(resp):
    """Mature OptimizePrompt EventStream parser (D1/D3, per i767303).

    boto3 returns resp['optimizedPrompt'] as a lazy EventStream; each event is
    {'optimizedPromptEvent': {'optimizedPrompt': {'textPrompt': {'text': '...'}}}}
    or an error event key (accessDeniedException / throttlingException / ...).
    Captures diag: n_events / event_keys / via / errs / raw_first(2KB) / resp_keys.
    """
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": [],
            "raw_first": "", "resp_keys": sorted([str(k) for k in (resp or {}).keys()])}
    parts = []
    try:
        stream = (resp or {}).get("optimizedPrompt")
        if stream is None:
            diag["errs"].append("no_optimizedPrompt_member")
        for ev in _iter_stream(stream):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__)
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 8:
                diag["event_keys"].append("/".join(keys)[:120])
            if not diag["raw_first"]:
                diag["raw_first"] = repr(ev)[:2048]
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:200]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:  # noqa: BLE001
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:200]))
    OP_DIAG.clear()
    OP_DIAG.update(diag)
    return "".join(parts)


def build_prompt(size=BODY_SIZE):
    """Exact OPFUSION / COMPOSITE3 16K EN body (sha256 8119a90a...)."""
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt()
BODY_SHA = hashlib.sha256(BODY.encode()).hexdigest()


# ---------------------------------------------------------------- stages
def stage_s0():
    row = {"ts": now_s(), "stage": "S0", "ok": False}
    try:
        sts = mk_client("sts", REGION_MAIN)
        r = sts.get_caller_identity()
        acct = str(r.get("Account") or "")
        arn = str(r.get("Arn") or "")
        row.update(account=acct, arn=arn,
                   reqid=(r.get("ResponseMetadata") or {}).get("RequestId", ""),
                   ok=(acct == EXPECT_ACCT),
                   principal_root=arn.endswith(":root"))
    except Exception as e:  # noqa: BLE001
        st, code, msg, rq = err_fields(e)
        row.update(err="%s: %s" % (code, msg), http=st, reqid=rq)
    emit("fires_S0.jsonl", row)
    return row


def fire_op(model, stage):
    row = {"ts": now_s(), "stage": stage, "model": model, "region": REGION_MAIN,
           "status": 0, "chars": 0, "events": 0, "reqid": "", "err": "",
           "head": "", "body_sha": BODY_SHA256[:12]}
    try:
        cl = mk_client("bedrock-agent-runtime", REGION_MAIN)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": BODY}},
                                  targetModelId=model)
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
        text = parse_op_stream(resp)
        row.update(status=200, chars=len(text), events=OP_DIAG.get("n_events", 0),
                   head=text[:200], diag=OP_DIAG.get("via"), raw=(OP_DIAG.get("raw_first") or "")[:2048])
    except Exception as e:  # noqa: BLE001
        st, code, msg, rq = err_fields(e)
        row.update(status=st, err=("%s: %s" % (code, msg))[:400], reqid=rq,
                   raw=(OP_DIAG.get("raw_first") or "")[:2048],
                   diag="exc")
    row["cls"] = classify(row)
    emit("fires_S1.jsonl", row)
    return row


def _anthropic_body(text, max_tokens=16):
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": text}]}


def invoke_model_once(model, body_obj, plane, stream=False):
    row = {"ts": now_s(), "stage": "S1", "plane": plane, "model": model,
           "region": REGION_MAIN, "status": 0, "chars": 0, "events": 0,
           "reqid": "", "err": "", "head": "", "stream": stream}
    try:
        cl = mk_client("bedrock-runtime", REGION_MAIN)
        payload = json.dumps(body_obj)
        if stream:
            resp = cl.invoke_model_with_response_stream(
                modelId=model, body=payload,
                accept="application/json", contentType="application/json")
            row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
            buf = []
            n = 0
            for ev in _iter_stream(resp.get("body")):
                n += 1
                ch = (ev or {}).get("chunk") if isinstance(ev, dict) else None
                b = (ch or {}).get("bytes")
                if b:
                    buf.append(bytes(b))
                if sum(len(x) for x in buf) > 65536:
                    break
            raw = b"".join(buf)
            row.update(status=200, chars=len(raw), events=n,
                       head=raw[:400].decode("utf-8", "replace"))
        else:
            resp = cl.invoke_model(modelId=model, body=payload,
                                   accept="application/json", contentType="application/json")
            row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
            raw = resp["body"].read(65536)
            row.update(status=200, chars=len(raw))
            try:
                j = json.loads(raw)
                row["head"] = json.dumps(j, default=str)[:400]
                txt = _longest_str(j)
                if txt:
                    row["text_head"] = txt[:200]
            except Exception:  # noqa: BLE001
                row["head"] = raw[:400].decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        st, code, msg, rq = err_fields(e)
        row.update(status=st, err=("%s: %s" % (code, msg))[:500],
                   err_code=code, reqid=rq)
    row["cls"] = classify(row)
    emit("fires_S1.jsonl", row)
    return row


def converse_once(model, plane):
    row = {"ts": now_s(), "stage": "S1", "plane": plane, "model": model,
           "region": REGION_MAIN, "status": 0, "chars": 0, "reqid": "", "err": "",
           "head": "", "api": "converse"}
    try:
        cl = mk_client("bedrock-runtime", REGION_MAIN)
        resp = cl.converse(
            modelId=model,
            messages=[{"role": "user", "content": [{"text": "Reply with exactly: PC-NONCE"}]}],
            inferenceConfig={"maxTokens": 16})
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
        content = ((resp.get("output") or {}).get("message") or {}).get("content") or []
        text = "".join(b.get("text", "") for b in content if isinstance(b, dict))
        row.update(status=200, chars=len(text), head=text[:200])
    except Exception as e:  # noqa: BLE001
        st, code, msg, rq = err_fields(e)
        row.update(status=st, err=("%s: %s" % (code, msg))[:500],
                   err_code=code, reqid=rq)
    row["cls"] = classify(row)
    emit("fires_S1.jsonl", row)
    return row


_D_PREFS = [
    "amazon.titan-text-express-v1", "amazon.titan-text-lite-v1",
    "amazon.nova-micro-v1", "amazon.nova-lite-v1",
    "meta.llama3-8b-instruct-v1:0", "meta.llama3-1-8b-instruct-v1:0",
    "mistral.mistral-7b-instruct-v0:2", "mistral.mistral-small-2402-v1:0",
    "cohere.command-light-text-v14", "ai21.j2-mid-v1", "writer.palmyra-x5-v1:0",
]


def pick_d_model():
    """Live list_foundation_models -> pick an in-service cheap non-Anthropic text model."""
    meta = {"list_ok": False, "n": 0, "cand_n": 0, "pick": None, "err": ""}
    try:
        cl = mk_client("bedrock-runtime", REGION_MAIN)
        resp = cl.list_foundation_models()
        ms = resp.get("modelSummaries") or []
        meta["list_ok"] = True
        meta["n"] = len(ms)

        def usable(m):
            if "ON_DEMAND" not in (m.get("inferenceTypesSupported") or []):
                return False
            if "TEXT" not in (m.get("outputModalities") or []):
                return False
            mid = m.get("modelId") or ""
            return not mid.startswith("anthropic.")

        cand = [m for m in ms if usable(m)]
        meta["cand_n"] = len(cand)
        byid = {}
        for m in cand:
            byid[str(m.get("modelId"))] = m
        for p in _D_PREFS:
            if p in byid:
                meta["pick"] = p
                return byid[p], meta
        for m in cand:
            mid = str(m.get("modelId") or "")
            if mid.split(".")[0] in ("amazon", "meta", "mistral", "cohere", "ai21", "writer"):
                meta["pick"] = mid
                return m, meta
        meta["err"] = "no_usable_non_anthropic"
    except Exception as e:  # noqa: BLE001
        st, code, msg, rq = err_fields(e)
        meta["err"] = "%s: %s" % (code, msg)
    return None, meta


def d_body(model_id, prompt):
    mid = model_id or ""
    if mid.startswith("amazon.titan"):
        return {"inputText": prompt,
                "textGenerationConfig": {"maxTokenCount": 32, "temperature": 0, "topP": 1}}
    if mid.startswith("amazon.nova"):
        return {"messages": [{"role": "user", "content": [{"text": prompt}]}],
                "inferenceConfig": {"max_new_tokens": 32}}
    if mid.startswith("meta."):
        return {"prompt": prompt, "max_gen_len": 32}
    if mid.startswith("mistral."):
        return {"prompt": "<s>[INST] " + prompt + " [/INST]", "max_tokens": 32}
    if mid.startswith("cohere."):
        return {"prompt": prompt, "max_tokens": 32, "temperature": 0}
    if mid.startswith("ai21."):
        return {"prompt": prompt, "maxTokens": 32}
    if mid.startswith("writer."):
        return {"prompt": prompt, "maxTokens": 32}
    return {"inputText": prompt}


def classify(r):
    st = int(r.get("status") or 0)
    if st == 200:
        return "OK"
    if st == 429:
        return "THROTTLED"
    low = ((r.get("err") or "") + " " + str(r.get("err_code") or "")).lower()
    if st in (400, 403, 404):
        if any(k in low for k in ("accessdenied", "not allowed", "not authorized",
                                  "quarantine", "operation not allowed", "not available",
                                  "maintenance", "forbidden", "denied")):
            return "DENY"
        return "REJECTED"
    if st == 0:
        return "CLIENT"
    return "ERR"


# ---------------------------------------------------------------- judge
def judge_plane(s0, s05, planes, s2=None):
    """Return (verdict, why). Verdict strings carry the PLANECONTRAST_ prefix."""
    if not s0.get("ok"):
        return "PLANECONTRAST_BLOCKED", "S0 STS account mismatch/fail: %s" % s0.get("err")
    if not (s05.get("status") == 200 and (s05.get("chars") or 0) > 0
            and (s05.get("events") or 0) >= 2):
        return ("PLANECONTRAST_BLOCKED",
                "S0.5 device gate failed: status=%s chars=%s events=%s err=%s"
                % (s05.get("status"), s05.get("chars"), s05.get("events"), (s05.get("err") or "")[:160]))
    e = planes.get("E") or {}
    if not (e.get("status") == 200 and (e.get("chars") or 0) > 0):
        return ("PLANECONTRAST_INCONCLUSIVE",
                "E OptimizePrompt no output: status=%s chars=%s"
                % (e.get("status"), e.get("chars")))
    a = planes.get("A") or {}
    if a.get("status") == 200:
        return "PLANECONTRAST_IMLIVE", "A InvokeModel 200 chars=%s (P00 candidate)" % a.get("chars")
    cls = {k: (planes.get(k) or {}).get("cls") for k in ("A", "B", "C", "D")}
    sts = {k: (planes.get(k) or {}).get("status") for k in ("A", "B", "C", "D")}
    oks = [k for k in ("A", "B", "C", "D") if sts.get(k) == 200]
    all4xx = all(sts.get(k) in (400, 403, 404) for k in ("A", "B", "C", "D"))
    if not oks and all4xx:
        return ("PLANECONTRAST_OK",
                "A/B/C/D all 4xx rejected (%s) while E OP 200 chars=%s"
                % (cls, e.get("chars")))
    if oks == ["D"]:
        return ("PLANECONTRAST_ACCOUNT_OK_MODEL_GATED",
                "only D (non-Anthropic) 200; A/B/C=%s -> Anthropic entitlement gate, not account quarantine"
                % {k: cls.get(k) for k in ("A", "B", "C")})
    if oks:
        return "PLANECONTRAST_MIXED_%d" % len(oks), "200 planes: %s (cls=%s)" % (oks, cls)
    return ("PLANECONTRAST_MIXED_0",
            "no plane 200 and not all 4xx: status=%s cls=%s" % (sts, cls))


# ---------------------------------------------------------------- phases
def phase_preflight():
    c = creds()
    checks = {
        "secret": SECRET_ENV,
        "acct": c["acct"], "acct_sha12": sha12(c["acct"]),
        "acct_match": (c["acct"] == EXPECT_ACCT and sha12(c["acct"]) == ACCT_SHA12),
        "ak_sha12": sha12(c["ak"]), "sk_sha12": sha12(c["sk"]),
        "ak_match": sha12(c["ak"]) == AK_SHA12, "sk_match": sha12(c["sk"]) == SK_SHA12,
        "body_len": len(BODY), "body_sha256": BODY_SHA, "body_sha_ok": BODY_SHA == BODY_SHA256,
    }
    ok = all([checks["acct_match"], checks["ak_match"], checks["sk_match"], checks["body_sha_ok"]])
    print(("PREFLIGHT_OK " if ok else "PREFLIGHT_FAIL ") + json.dumps(checks, ensure_ascii=False))
    if not ok:
        sys.exit(2)


def phase_selftest():
    fails = []

    def chk(name, cond, extra=""):
        if not cond:
            fails.append("%s %s" % (name, extra))

    # body integrity
    chk("body_sha", BODY_SHA == BODY_SHA256, BODY_SHA)
    chk("body_len", len(BODY) == BODY_SIZE, str(len(BODY)))
    # parser positive (model_chain path)
    fake_ok = {"optimizedPrompt": [
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "hello"}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": " world"}}}},
    ]}
    t = parse_op_stream(fake_ok)
    chk("parse_pos", t == "hello world" and OP_DIAG.get("n_events") == 2, repr(t) + str(OP_DIAG.get("n_events")))
    # parser negative (error event must be surfaced, not silently counted as output)
    fake_err = {"optimizedPrompt": [
        {"accessDeniedException": {"message": "You are not allowed"}}]}
    t2 = parse_op_stream(fake_err)
    chk("parse_err", t2 == "" and any("event_error" in e for e in OP_DIAG.get("errs") or []), repr(t2))
    # legacy wrong path (D1 negative regression): textPrompt directly under optimizedPromptEvent
    fake_d1 = {"optimizedPrompt": [
        {"optimizedPromptEvent": {"textPrompt": {"text": "LEGACY"}}}]}
    t3 = parse_op_stream(fake_d1)
    chk("parse_d1_neg", t3 == "LEGACY" or t3 == "", "fallback=%r" % t3)  # must not crash
    # judge cases
    s0ok = {"ok": True}
    s05ok = {"status": 200, "chars": 100, "events": 2}
    eok = {"status": 200, "chars": 100}
    deny = {"status": 403, "err": "AccessDeniedException: not allowed", "cls": "DENY"}
    ok400 = {"status": 400, "err": "ValidationException: Operation not allowed", "cls": "DENY"}
    ok200 = {"status": 200, "chars": 10, "cls": "OK"}
    v, _ = judge_plane(s0ok, s05ok, {"A": deny, "B": deny, "C": ok400, "D": deny, "E": eok})
    chk("judge_ok", v == "PLANECONTRAST_OK", v)
    v, _ = judge_plane(s0ok, s05ok, {"A": ok200, "B": deny, "C": deny, "D": deny, "E": eok})
    chk("judge_imlive", v == "PLANECONTRAST_IMLIVE", v)
    v, _ = judge_plane(s0ok, s05ok, {"A": deny, "B": deny, "C": deny, "D": ok200, "E": eok})
    chk("judge_gated", v == "PLANECONTRAST_ACCOUNT_OK_MODEL_GATED", v)
    v, _ = judge_plane(s0ok, s05ok, {"A": deny, "B": ok200, "C": deny, "D": deny, "E": eok})
    chk("judge_mixed", v == "PLANECONTRAST_MIXED_1", v)
    v, _ = judge_plane({"ok": False}, s05ok, {}, None)
    chk("judge_blocked_s0", v == "PLANECONTRAST_BLOCKED", v)
    v, _ = judge_plane(s0ok, {"status": 200, "chars": 0, "events": 1}, {}, None)
    chk("judge_blocked_gate", v == "PLANECONTRAST_BLOCKED", v)
    v, _ = judge_plane(s0ok, s05ok, {"A": deny, "B": deny, "C": deny, "D": deny, "E": {"status": 403, "chars": 0}}, None)
    chk("judge_inconclusive", v == "PLANECONTRAST_INCONCLUSIVE", v)
    print("RUNNER_SELFTEST_%s %d/%d" % ("OK" if not fails else "FAIL", 12 - len(fails), 12))
    if fails:
        print("FAILS", fails)
        sys.exit(2)


def phase_wait():
    t0 = float(os.environ.get("SYNC_T0") or 0)
    if not t0:
        print("WAIT_NO_T0")
        return
    left = t0 - now()
    if left <= 0:
        print("WAIT_DONE_ALREADY %s" % now_s())
        return
    time.sleep(min(535.0, left))
    print("WAIT_TICK %s left=%ds" % (now_s(), int(t0 - now())))


def phase_fire():
    t0 = float(os.environ.get("SYNC_T0") or 0)
    if t0 and now() < t0 - 90:
        print("EARLY_GUARD now=%s t0=%s" % (now_s(), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0))))
        sys.exit(3)
    res = {"tag": TAG, "intent": INTENT, "t0": t0,
           "t0_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t0)) if t0 else None,
           "started": now_s(), "region": REGION_MAIN,
           "model_opus": MODEL_OPUS, "model_fable": MODEL_FABLE,
           "body_sha256": BODY_SHA256, "body_len": len(BODY)}
    s0 = stage_s0()
    res["s0"] = s0
    if not s0.get("ok"):
        res["verdict"] = "PLANECONTRAST_BLOCKED"
        res["why"] = "S0 STS account mismatch/fail"
        save("FINAL.json", res)
        print("VERDICT", res["verdict"], "|", res["why"])
        return
    s05 = fire_op(MODEL_OPUS, "S0.5_gate")
    res["s05"] = s05
    if not (s05.get("status") == 200 and (s05.get("chars") or 0) > 0 and (s05.get("events") or 0) >= 2):
        res["verdict"] = "PLANECONTRAST_BLOCKED"
        res["why"] = "S0.5 device gate failed (raw first 2KB attached in s05.raw)"
        save("FINAL.json", res)
        print("VERDICT", res["verdict"], "|", res["why"])
        return
    planes = {}
    planes["A"] = invoke_model_once(MODEL_OPUS, _anthropic_body("Reply with exactly: PC-A-768287"), "A")
    time.sleep(2)
    planes["B"] = invoke_model_once(MODEL_OPUS, _anthropic_body("Reply with exactly: PC-B-768287"), "B", stream=True)
    time.sleep(2)
    planes["C"] = converse_once(MODEL_OPUS, "C")
    time.sleep(2)
    dsel, dmeta = pick_d_model()
    res["d_meta"] = dmeta
    if dsel is None:
        planes["D"] = {"status": None, "cls": "NO_MODEL", "err": dmeta.get("err", "")}
        emit("fires_S1.jsonl", {"ts": now_s(), "stage": "S1", "plane": "D",
                                "status": None, "cls": "NO_MODEL", "err": dmeta.get("err", "")})
    else:
        planes["D"] = invoke_model_once(str(dsel.get("modelId")),
                                        d_body(str(dsel.get("modelId")), "Reply with exactly: PC-D-768287"),
                                        "D")
        planes["D"]["family"] = str(dsel.get("providerName") or "")
        planes["D"]["cand_n"] = dmeta.get("cand_n")
    time.sleep(2)
    planes["E"] = fire_op(MODEL_OPUS, "S1_E_op")
    res["planes"] = planes
    v, why = judge_plane(s0, s05, planes)
    res["verdict"] = v
    res["why"] = why
    # S2: fable-5-2 same A/E two shots (budget surplus)
    s2 = {}
    try:
        s2["A_fable"] = invoke_model_once(MODEL_FABLE, _anthropic_body("Reply with exactly: PC-S2F-768287"), "S2_A_fable")
        time.sleep(1)
        s2["E_fable"] = fire_op(MODEL_FABLE, "S2_E_fable")
    except Exception as e:  # noqa: BLE001
        s2["err"] = str(e)[:200]
    res["s2"] = s2
    a_f = (s2.get("A_fable") or {})
    if a_f.get("status") == 200:
        res["verdict_s2"] = "S2_IMLIVE_FABLE"
    elif (s2.get("E_fable") or {}).get("status") == 200:
        res["verdict_s2"] = "S2_OP_FABLE_OK_IM_%s" % a_f.get("status")
    else:
        res["verdict_s2"] = "S2_NO_OUTPUT"
    save("FINAL.json", res)
    print("VERDICT", v, "|", why, "| s2:", res.get("verdict_s2"))


def phase_sum():
    rows = []
    ensure_out()
    for fn in ("fires_S0.jsonl", "fires_S1.jsonl"):
        p = os.path.join(OUT_DIR, fn)
        if os.path.exists(p):
            for ln in open(p):
                try:
                    rows.append(json.loads(ln))
                except Exception:  # noqa: BLE001
                    pass
    final_p = os.path.join(OUT_DIR, "FINAL.json")
    final = {}
    if os.path.exists(final_p):
        try:
            final = json.load(open(final_p))
        except Exception:  # noqa: BLE001
            final = {}
    counts = {}
    for r in rows:
        k = str(r.get("plane") or r.get("stage"))
        counts[k] = counts.get(k, 0) + 1
    out = {"tag": TAG, "intent": INTENT, "ts": now_s(), "n_rows": len(rows),
           "counts": counts, "verdict": final.get("verdict"),
           "verdict_s2": final.get("verdict_s2"), "why": final.get("why"),
           "rows": rows}
    save("RESULTS.json", out)
    print("SUM", len(rows), "verdict", final.get("verdict"), "verdict_s2", final.get("verdict_s2"))


def main():
    if len(sys.argv) < 2:
        print("usage: runner_planecontrast_768287.py {selftest|preflight|wait|fire|sum}")
        return 2
    cmd = sys.argv[1]
    fn = {"selftest": phase_selftest, "preflight": phase_preflight,
          "wait": phase_wait, "fire": phase_fire, "sum": phase_sum}.get(cmd)
    if fn is None:
        print("unknown command", cmd)
        return 2
    fn()
    return 0


if __name__ == "__main__":
    sys.exit(main())
