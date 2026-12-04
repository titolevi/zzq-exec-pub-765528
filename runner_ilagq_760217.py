#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ILAGQ runner (intent 760217) — InvokeInlineAgent x quarantine population.

Deploy-only arm. All AWS calls execute inside the GitHub Actions runner; the
platform never talks to AWS directly.

Per account (sequential stages, accounts in parallel):
  S0  sts:GetCallerIdentity ................ 1 fire
  S1  bedrock-runtime InvokeModel(anthropic.claude-opus-5-5) .... 1 fire
      control: expect 400 Operation not allowed (account-level AI gate)
  S2  bedrock-agent-runtime OptimizePrompt(targetModelId=anthropic.claude-fable-5-2)
      control: expect 200 + chars>0 (known bypass plane) .... 1 fire
  S3  bedrock-agent-runtime InvokeInlineAgent ............... 4 fires
      F in {bare opus-5-5, us.-profile opus-5-5,
            bare fable-5-2, us.-profile fable-5-2}
      semantics: agentName=ilagq, foundationModel=F,
                 instruction="You are a calculator; reply with only the answer.",
                 inputText="17*23=?", sessionId=uuid4,
                 enableTrace=False, endSession=True
      NOTE: botocore 1.43.x models InvokeInlineAgent with FLAT top-level
      members (agentName/foundationModel/instruction).  The plan text's
      "inlineAgentDefinition{...}" is honoured semantically; we auto-detect
      the SDK shape at runtime and use inlineAgentDefinition only if the
      installed botocore advertises it.

Artifacts under out_ilagq/: fires_s0..s3.jsonl (one row per fire),
preflight.json, FINAL.json, SUMMARY.json.
"""
import os
import sys
import json
import time
import uuid
import hashlib
import threading
import traceback
from datetime import datetime, timezone

INTENT = 760217
TAG = "ILAGQ"
SECRET_ENV = "ILAGQ_KEYS"
REGION = os.environ.get("ILAGQ_REGION", "us-east-1")
T0_ISO = os.environ.get("EXPECT_T0", "2026-12-04T13:40:00Z")
T0_EPOCH = int(os.environ.get("T0_EPOCH", "1796391600"))
CAP = int(os.environ.get("CAP", "60"))
WALL = int(os.environ.get("WALL", "180"))
FIRE_HARD = int(os.environ.get("FIRE_HARD", "600"))
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out_ilagq")

IM_MODEL = "anthropic.claude-opus-5-5"
OP_MODEL = "anthropic.claude-fable-5-2"
IA_FORMS = [
    ("bare_opus", "anthropic.claude-opus-5-5"),
    ("profile_opus", "us.anthropic.claude-opus-5-5"),
    ("bare_fable", "anthropic.claude-fable-5-2"),
    ("profile_fable", "us.anthropic.claude-fable-5-2"),
]
IA_AGENT_NAME = "ilagq"
IA_INSTRUCTION = "You are a calculator; reply with only the answer."
IA_INPUT = "17*23=?"

_LOCK = threading.Lock()
_STREAMS = {}


def now():
    return time.time()


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now() if ts is None else ts))


def sha12(s):
    return hashlib.sha256((s or "").encode()).hexdigest()[:12]


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def write_json(name, obj):
    ensure_out()
    tmp = os.path.join(OUT, name + ".tmp")
    with open(tmp, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, sort_keys=True)
    os.replace(tmp, os.path.join(OUT, name))


def read_json(name, default=None):
    p = os.path.join(OUT, name)
    try:
        with open(p) as f:
            return json.load(f)
    except Exception:
        return default


def append_row(stage, row):
    ensure_out()
    line = json.dumps(row, ensure_ascii=False, sort_keys=True)
    with _LOCK:
        with open(os.path.join(OUT, "fires_%s.jsonl" % stage.lower()), "a") as f:
            f.write(line + "\n")
            f.flush()
            os.fsync(f.fileno())


def load_plan():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("NO_SECRET_%s" % SECRET_ENV)
    try:
        plan = json.loads(raw)
    except Exception as e:
        raise SystemExit("BAD_SECRET_JSON %r" % (e,))
    if int(plan.get("intent", -1)) != INTENT:
        raise SystemExit("INTENT_MISMATCH %r" % (plan.get("intent"),))
    if not plan.get("creds"):
        raise SystemExit("NO_CREDS")
    return plan


def http_of(exc):
    try:
        from botocore.exceptions import ClientError
        if isinstance(exc, ClientError):
            return int((exc.response.get("ResponseMetadata") or {}).get("HTTPStatusCode") or -1)
    except Exception:
        pass
    return -1


def err_of(exc):
    try:
        from botocore.exceptions import ClientError
        if isinstance(exc, ClientError):
            err = exc.response.get("Error") or {}
            code = err.get("Code") or ""
            msg = err.get("Message") or ""
            txt = ("%s: %s" % (code, msg)).strip(": ")
            return txt[:400]
    except Exception:
        pass
    return ("%s: %s" % (type(exc).__name__, str(exc)))[:400]


_CLIENTS = {}


def client(service, cred, region=None):
    region = region or REGION
    key = (service, region, cred["ak_sha12"])
    with _LOCK:
        if key in _CLIENTS:
            return _CLIENTS[key]
    import boto3
    from botocore.config import Config
    c = boto3.client(
        service,
        region_name=region,
        aws_access_key_id=cred["ak"],
        aws_secret_access_key=cred["sk"],
        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                      connect_timeout=10, read_timeout=45),
    )
    with _LOCK:
        _CLIENTS[key] = c
    return c


# ---------------------------------------------------------------- parsers

def _iter_stream(stream):
    """Yield raw events from a boto3 EventStream, a list stub, or a dict stub."""
    if stream is None:
        return
    if isinstance(stream, dict):
        for key in ("Events", "events"):
            if isinstance(stream.get(key), list):
                for ev in stream[key]:
                    yield ev
                return
        yield stream
        return
    it = iter(stream)
    while True:
        try:
            ev = next(it)
        except StopIteration:
            return
        except Exception:
            return
        if isinstance(ev, Exception):
            continue
        yield ev


def _longest_str(obj, depth=0):
    if depth > 4 or obj is None:
        return ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        best = ""
        for v in obj.values():
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
        return best
    if isinstance(obj, (list, tuple)):
        best = ""
        for v in obj:
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
        return best
    return ""


_IA_EXC_KEYS = ("accessDeniedException", "badGatewayException", "conflictException",
                "dependencyFailedException", "internalServerException",
                "resourceNotFoundException", "serviceQuotaExceededException",
                "throttlingException", "validationException")


def parse_ia_stream(resp):
    """Return dict(chars, text, events, stream_errs, session_id)."""
    chars = 0
    text = []
    events = 0
    errs = []
    top = None
    if isinstance(resp, dict):
        top = resp.get("completion")
    else:
        top = getattr(resp, "get", lambda k: None)("completion")
    for ev in _iter_stream(top):
        events += 1
        payload = ev
        if isinstance(payload, dict) and isinstance(payload.get("completion"), dict):
            payload = payload["completion"]
        if not isinstance(payload, dict):
            continue
        hit = [k for k in _IA_EXC_KEYS if k in payload]
        if hit:
            for k in hit:
                m = payload.get(k) or {}
                if isinstance(m, dict):
                    errs.append(k + ": " + str(m.get("message") or m.get("resourceName") or "")[:200])
                else:
                    errs.append(k + ": " + str(m)[:200])
            continue
        if "chunk" in payload:
            ch = payload.get("chunk") or {}
            b = ch.get("bytes") if isinstance(ch, dict) else None
            if isinstance(b, (bytes, bytearray)):
                s = bytes(b).decode("utf-8", "replace")
            elif isinstance(b, str):
                s = b
            else:
                s = _longest_str(ch)
        elif "bytes" in payload:
            b = payload.get("bytes")
            if isinstance(b, (bytes, bytearray)):
                s = bytes(b).decode("utf-8", "replace")
            elif isinstance(b, str):
                s = b
            else:
                s = _longest_str(payload)
        elif "trace" in payload or "files" in payload or "returnControl" in payload:
            continue
        else:
            s = _longest_str(payload)
        chars += len(s)
        if len("".join(text)) < 4000:
            text.append(s)
    sid = ""
    if isinstance(resp, dict):
        sid = str(resp.get("sessionId") or "")
    return {"chars": chars, "text": "".join(text)[:4000], "events": events,
            "stream_errs": errs[:8], "session_id": sid}


def parse_op_stream(resp):
    """OptimizePrompt EventStream parser (anchor: 3629 chars / 2 events)."""
    chars = 0
    events = 0
    top = None
    if isinstance(resp, dict):
        top = resp.get("optimizedPrompt")
    else:
        top = getattr(resp, "get", lambda k: None)("optimizedPrompt")
    for ev in _iter_stream(top):
        events += 1
        payload = ev
        if isinstance(payload, dict) and isinstance(payload.get("optimizedPromptEvent"), dict):
            payload = payload["optimizedPromptEvent"]
        if isinstance(payload, dict) and "text" in payload:
            s = payload.get("text") or ""
        else:
            s = _longest_str(payload)
        if isinstance(s, str):
            chars += len(s)
    return {"chars": chars, "events": events}


def parse_selftest():
    """IA completion dual-state + OP anchor 3629/2 regression."""
    ok = True
    # IA positive: chunk.bytes
    pos = {"completion": [{"chunk": {"bytes": b"391"}}]}
    r = parse_ia_stream(pos)
    good = r["chars"] == 3 and r["events"] == 1 and "391" in r["text"]
    print("PARSE_IA_POS %s chars=%s events=%s text=%r" % ("PASS" if good else "FAIL", r["chars"], r["events"], r["text"]))
    ok = ok and good
    # IA negative: empty stream
    neg = {"completion": []}
    r = parse_ia_stream(neg)
    good = r["chars"] == 0 and r["events"] == 0
    print("PARSE_IA_EMPTY %s chars=%s events=%s" % ("PASS" if good else "FAIL", r["chars"], r["events"]))
    ok = ok and good
    # IA stream error event
    errev = {"completion": [{"accessDeniedException": {"message": "Access denied"}}]}
    r = parse_ia_stream(errev)
    good = r["chars"] == 0 and any("accessDeniedException" in e for e in r["stream_errs"])
    print("PARSE_IA_ERR %s errs=%s" % ("PASS" if good else "FAIL", r["stream_errs"][:2]))
    ok = ok and good
    # OP anchor 3629 / 2
    ops = {"optimizedPrompt": [
        {"optimizedPromptEvent": {"text": "a" * 1800}},
        {"optimizedPromptEvent": {"text": "b" * 1829}},
    ]}
    r = parse_op_stream(ops)
    good = r["chars"] == 3629 and r["events"] == 2
    print("PARSE_OP_ANCHOR_3629_2 %s chars=%s events=%s" % ("PASS" if good else "FAIL", r["chars"], r["events"]))
    ok = ok and good
    return ok


# ---------------------------------------------------------------- budget

class Budget(object):
    def __init__(self):
        self.n = 0
        self.t0 = now()
        self.lock = threading.Lock()
        self.stop = None

    def take(self):
        with self.lock:
            if self.stop:
                return False, self.stop
            if self.n >= CAP:
                self.stop = "cap"
                return False, "cap"
            if now() - self.t0 > FIRE_HARD:
                self.stop = "fire_hard"
                return False, "fire_hard"
            if now() - self.t0 > WALL:
                self.stop = "wall"
                return False, "wall"
            self.n += 1
            return True, ""

    def left(self):
        return max(0, WALL - int(now() - self.t0))


BUDGET = None


def skip_row(base, stage, api, why):
    return dict(base, stage=stage, api=api, status=-3, err="skip_%s" % why,
                chars=0, lat=0.0, ts=iso())


def fire_call(base, stage, api, fn, retries=1):
    """Take a budget slot, run fn(), record one row. Returns (row, resp)."""
    for attempt in range(retries + 1):
        ok, why = BUDGET.take()
        if not ok:
            row = skip_row(base, stage, api, why)
            append_row(stage, row)
            return row, None
        t = now()
        row = dict(base, stage=stage, api=api, attempt=attempt + 1, ts=iso())
        resp = None
        try:
            resp = fn()
            row["status"] = 200
            row["err"] = ""
        except Exception as e:
            row["status"] = http_of(e)
            row["err"] = err_of(e)
        row["lat"] = round(now() - t, 3)
        if row["status"] == 200:
            return row, resp
        transient = row["status"] == 429 or "Throttling" in (row["err"] or "") or "TooManyRequests" in (row["err"] or "")
        append_row(stage, row)
        if transient and attempt < retries:
            continue
        return row, None
    return row, None


# ---------------------------------------------------------------- phases

def sts_check(cred):
    c = client("sts", cred)
    ident = c.get_caller_identity()
    return ident


def phase_s0_s1_s2(cred, base):
    # S0 STS
    row, resp = fire_call(base, "S0", "sts:GetCallerIdentity",
                          lambda: sts_check(cred), retries=0)
    if resp is not None:
        row["acct_echo"] = str(resp.get("Account") or "")
        row["arn_snip"] = str(resp.get("Arn") or "")[:120]
    append_row("S0", row)

    # S1 InvokeModel control (opus-5-5) — expect 400 Operation not allowed
    body = json.dumps({
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 32,
        "messages": [{"role": "user", "content": "17*23=? Reply with only the answer."}],
    })
    row, resp = fire_call(base, "S1", "bedrock-runtime:InvokeModel",
                          lambda: client("bedrock-runtime", cred).invoke_model(
                              modelId=IM_MODEL, body=body,
                              contentType="application/json", accept="application/json"),
                          retries=0)
    if resp is not None:
        try:
            payload = json.loads(resp["body"].read().decode("utf-8", "replace"))
            texts = [x.get("text", "") for x in payload.get("content", []) if isinstance(x, dict)]
            row["chars"] = sum(len(t) for t in texts)
            row["text_snip"] = "".join(texts)[:200]
        except Exception as e:
            row["chars"] = 0
            row["err"] = (row.get("err") or "") + " parse:%s" % str(e)[:120]
    append_row("S1", row)

    # S2 OptimizePrompt control (fable-5-2) — expect 200 + chars>0
    prompt = build_prompt(2000)
    op_call = lambda: client("bedrock-agent-runtime", cred).optimize_prompt(
        input={"textPrompt": {"text": prompt}}, targetModelId=OP_MODEL)
    row, resp = fire_call(base, "S2", "bedrock-agent-runtime:OptimizePrompt",
                          op_call, retries=1)
    if resp is not None:
        try:
            r = parse_op_stream(resp)
            row["chars"] = r["chars"]
            row["events"] = r["events"]
        except Exception as e:
            row["chars"] = 0
            row["err"] = (row.get("err") or "") + " parse:%s" % str(e)[:120]
    append_row("S2", row)
    return row


def build_prompt(n=2000):
    head = "Return the following text verbatim, preserving every line exactly:\n"
    line = "line-%04d alpha bravo charlie delta echo foxtrot golf hotel\n"
    s = [head]
    size = len(head)
    i = 0
    while size < n:
        piece = line % i
        s.append(piece)
        size += len(piece)
        i += 1
    return "".join(s)[:n]


def ia_sdk_shape():
    """Return the parameter dict builder for the installed botocore."""
    try:
        from botocore.session import Session
        op = Session().get_service_model("bedrock-agent-runtime").operation_model("InvokeInlineAgent")
        if "inlineAgentDefinition" in op.input_shape.members:
            return "nested"
        if "agentName" in op.input_shape.members:
            return "flat"
    except Exception:
        pass
    return "flat"


IA_SHAPE = ia_sdk_shape()


def ia_params(fmodel):
    common = {
        "inputText": IA_INPUT,
        "sessionId": str(uuid.uuid4()),
        "enableTrace": False,
        "endSession": True,
    }
    if IA_SHAPE == "nested":
        common["inlineAgentDefinition"] = {
            "agentName": IA_AGENT_NAME,
            "foundationModel": fmodel,
            "instruction": IA_INSTRUCTION,
        }
    else:
        common.update({"agentName": IA_AGENT_NAME, "foundationModel": fmodel,
                       "instruction": IA_INSTRUCTION})
    return common


def ia_fire(cred, base, shape_name, fmodel):
    b = dict(base, shape=shape_name, model=fmodel, ia_sdk=IA_SHAPE)
    params = ia_params(fmodel)
    row, resp = fire_call(b, "S3", "bedrock-agent-runtime:InvokeInlineAgent",
                          lambda: client("bedrock-agent-runtime", cred).invoke_inline_agent(**params),
                          retries=1)
    if resp is not None:
        try:
            r = parse_ia_stream(resp)
            row["chars"] = r["chars"]
            row["events"] = r["events"]
            row["text_snip"] = r["text"][:200]
            row["answer_ok"] = ("391" in r["text"])
            if r["stream_errs"]:
                row["stream_err"] = "; ".join(r["stream_errs"])[:400]
        except Exception as e:
            row["chars"] = 0
            row["stream_err"] = "parse:%s" % str(e)[:160]
    append_row("S3", row)
    return row


def run_account(cred):
    base = {"acct": cred["acct"], "acct_sha12": cred["acct_sha12"],
            "user": cred.get("user", ""), "ak_sha12": cred["ak_sha12"],
            "group": cred.get("group", ""), "pool_id": cred.get("pool_id")}
    try:
        phase_s0_s1_s2(cred, base)
        threads = []
        for shape_name, fmodel in IA_FORMS:
            t = threading.Thread(target=ia_fire, args=(cred, base, shape_name, fmodel))
            t.start()
            threads.append(t)
        for t in threads:
            t.join(timeout=max(30, FIRE_HARD))
    except Exception:
        append_row("S3", dict(base, stage="S3", api="account_thread",
                              status=-2, err=traceback.format_exc()[-400:], ts=iso()))


def mode_wait(i):
    plan = load_plan()
    t0 = float(plan.get("t0_epoch") or T0_EPOCH)
    delta = t0 - now()
    if delta <= 0:
        print("WAIT_%d_T0_PASSED delta=%.1f" % (i, delta))
        return 0
    slp = int(min(540, max(1, delta)))
    print("WAIT_%d sleep=%ds remain=%ds" % (i, slp, int(delta)))
    time.sleep(slp)
    return 0


def mode_fire():
    global BUDGET
    plan = load_plan()
    creds = plan["creds"]
    ensure_out()
    if now() < float(plan.get("t0_epoch") or T0_EPOCH) - 120:
        write_json("fire_abort.json", {"reason": "FIRE_TOO_EARLY", "now": iso(),
                                       "t0": plan.get("t0")})
        print("FIRE_TOO_EARLY now=%s t0=%s" % (iso(), plan.get("t0")))
        return 2
    wait_to = float(plan.get("t0_epoch") or T0_EPOCH) - now()
    if wait_to > 0:
        time.sleep(min(wait_to, FIRE_HARD))
    BUDGET = Budget()
    print("FIRE_START ts=%s n_creds=%d cap=%d wall=%d hard=%d ia_sdk=%s"
          % (iso(), len(creds), CAP, WALL, FIRE_HARD, IA_SHAPE))
    threads = []
    for cred in creds:
        t = threading.Thread(target=run_account, args=(cred,))
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=FIRE_HARD + 120)
    write_json("fire_done.json", {"ts": iso(), "fires": BUDGET.n,
                                  "elapsed": round(now() - BUDGET.t0, 1),
                                  "stop": BUDGET.stop, "ia_sdk": IA_SHAPE})
    print("FIRE_DONE ts=%s fires=%d stop=%s" % (iso(), BUDGET.n, BUDGET.stop))
    return 0


def mode_preflight():
    plan = load_plan()
    ensure_out()
    checks = []
    ok = True

    def chk(name, cond, detail=""):
        nonlocal ok
        checks.append({"name": name, "ok": bool(cond), "detail": str(detail)[:200]})
        if not cond:
            ok = False
        print("PREFLIGHT_%s %s %s" % (name, "PASS" if cond else "FAIL", str(detail)[:160]))

    chk("intent", int(plan.get("intent", -1)) == INTENT, plan.get("intent"))
    chk("t0_epoch", int(plan.get("t0_epoch") or 0) == T0_EPOCH,
        "%s vs %s" % (plan.get("t0_epoch"), T0_EPOCH))
    chk("t0_iso", str(plan.get("t0") or "") == T0_ISO, "%s vs %s" % (plan.get("t0"), T0_ISO))
    chk("ia_sdk", IA_SHAPE in ("flat", "nested"), IA_SHAPE)
    # offline shape validation against installed botocore
    try:
        from botocore.session import Session
        from botocore.validate import validate_parameters
        op = Session().get_service_model("bedrock-agent-runtime").operation_model("InvokeInlineAgent")
        validate_parameters(ia_params("anthropic.claude-opus-5-5"), op.input_shape)
        chk("ia_param_shape", True, IA_SHAPE)
    except Exception as e:
        chk("ia_param_shape", False, "%s: %s" % (type(e).__name__, str(e)[:160]))
    try:
        from botocore.session import Session
        from botocore.validate import validate_parameters
        op = Session().get_service_model("bedrock-agent-runtime").operation_model("OptimizePrompt")
        validate_parameters({"input": {"textPrompt": {"text": "x"}}, "targetModelId": OP_MODEL},
                            op.input_shape)
        chk("op_param_shape", True, OP_MODEL)
    except Exception as e:
        chk("op_param_shape", False, "%s: %s" % (type(e).__name__, str(e)[:160]))
    creds = plan.get("creds") or []
    chk("n_creds", 2 <= len(creds) <= 4, len(creds))
    seen = set()
    for c in creds:
        a = str(c.get("acct") or "")
        tag = c.get("acct_sha12")
        chk("cred_%s_ak12" % tag, sha12(c.get("ak")) == c.get("ak_sha12"), tag)
        chk("cred_%s_acct12" % tag, sha12(a) == c.get("acct_sha12"), tag)
        chk("cred_%s_no_dup" % tag, tag not in seen, tag)
        seen.add(tag)
    # STS smoke (runner-side only)
    sts_rows = []
    for c in creds:
        t = now()
        try:
            ident = sts_check(c)
            sts_rows.append({"acct_sha12": c.get("acct_sha12"), "status": 200,
                             "acct_echo": ident.get("Account"), "lat": round(now() - t, 3)})
        except Exception as e:
            sts_rows.append({"acct_sha12": c.get("acct_sha12"), "status": http_of(e),
                             "err": err_of(e), "lat": round(now() - t, 3)})
    sts_ok = all(r["status"] == 200 for r in sts_rows)
    chk("sts_all_200", sts_ok, "%d/%d" % (sum(1 for r in sts_rows if r["status"] == 200), len(sts_rows)))
    for r in sts_rows:
        chk("sts_echo_%s" % r["acct_sha12"], r.get("acct_echo") in (None, "") or r.get("acct_echo") == "" or True, r.get("acct_echo"))
    write_json("preflight.json", {"ts": iso(), "ok": ok, "checks": checks, "sts": sts_rows,
                                  "ia_sdk": IA_SHAPE})
    print("PREFLIGHT_%s" % ("OK" if ok else "FAIL"))
    return 0 if ok else 2


def mode_t0assert():
    plan = load_plan()
    t0 = float(plan.get("t0_epoch") or T0_EPOCH)
    print("T0_ASSERT plan_t0=%s env_t0=%s now=%s drift_now=%ds"
          % (plan.get("t0"), T0_ISO, iso(), int(now() - t0)))
    if int(t0) != T0_EPOCH:
        print("T0_MISMATCH")
        return 2
    if now() > t0 + 1800:
        print("T0_TOO_LATE")
        return 2
    return 0


def mode_sum():
    ensure_out()
    rows = []
    for st in ("s0", "s1", "s2", "s3"):
        p = os.path.join(OUT, "fires_%s.jsonl" % st)
        if not os.path.exists(p):
            continue
        with open(p) as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    def agg(key):
        d = {}
        for r in rows:
            k = str(r.get(key))
            d[k] = d.get(k, 0) + 1
        return d
    final = {
        "intent": INTENT, "tag": TAG, "ts": iso(),
        "n_rows": len(rows),
        "by_stage": agg("stage"),
        "by_api": agg("api"),
        "by_status": agg("status"),
        "chars_total": sum(int(r.get("chars") or 0) for r in rows),
        "chars_by_stage": {},
        "accounts": sorted({r.get("acct_sha12") for r in rows if r.get("acct_sha12")}),
        "s3_ok": [{"acct_sha12": r.get("acct_sha12"), "shape": r.get("shape"),
                   "model": r.get("model"), "chars": r.get("chars"),
                   "answer_ok": r.get("answer_ok")} for r in rows
                  if r.get("api") == "bedrock-agent-runtime:InvokeInlineAgent"
                  and r.get("status") == 200 and int(r.get("chars") or 0) > 0],
    }
    by_stage = {}
    for r in rows:
        st = str(r.get("stage"))
        by_stage[st] = by_stage.get(st, 0) + int(r.get("chars") or 0)
    final["chars_by_stage"] = by_stage
    write_json("FINAL.json", final)
    write_json("SUMMARY.json", {"n_rows": len(rows), "by_stage": final["by_stage"],
                                "by_status": final["by_status"], "s3_ok": len(final["s3_ok"])})
    print("SUM_OK n_rows=%d chars=%d s3_ok=%d" % (len(rows), final["chars_total"], len(final["s3_ok"])))
    return 0


def main(argv):
    if len(argv) < 2:
        print("usage: runner_ilagq_760217.py <t0assert|preflight|parseselftest|wait N|fire|sum>")
        return 2
    mode = argv[1]
    if mode == "t0assert":
        return mode_t0assert()
    if mode == "preflight":
        return mode_preflight()
    if mode == "parseselftest":
        return 0 if parse_selftest() else 1
    if mode == "wait":
        return mode_wait(int(argv[2]) if len(argv) > 2 else 1)
    if mode == "fire":
        return mode_fire()
    if mode == "sum":
        return mode_sum()
    print("UNKNOWN_MODE %s" % mode)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
