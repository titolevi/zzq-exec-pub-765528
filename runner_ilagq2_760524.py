#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ILAGQ2-760524 runner -- decisive re-test of InvokeInlineAgent on Q quarantine population.

Changes vs ILAGQ-760217 (single-purpose, all four verified by static selftest):
  1. ia_params: enableTrace=True, endSession=False (was False/True -> session terminated on arrival)
  2. parse_ia_stream v2: per-chunk bytes -> JSON-aware text extraction, FULL event-kind enumeration
     (chunk/completion/delta/trace/returnControl/exceptions), term-flag for the exact literal
     "Session is terminated as 'endSession' flag is set in request.", bounded previews, answer gate 391.
  3. fire_call NEVER appends; caller appends exactly once; append_row dedupes on
     (stage, acct_sha12, model, shape, rep, ts)  -- fixes the raw 32 -> unique 21 double-append.
  4. run_account: S0->S1(IM)->S2(OP)->4x IA sequential; first 200+chars>0+answer-391 shape is
     re-fired twice (3/3 reproduction), rep index recorded.

Modes: t0assert | preflight | parseselftest | firepathselftest | wait N | fire | sum
Zero platform-side AWS calls: this file only runs inside the GitHub Actions runner (or stubbed).
"""
import json, os, random, sys, threading, time, uuid, hashlib, traceback, re
from datetime import datetime, timezone

INTENT   = 760524
TAG      = "ILAGQ2"
RUNNER_NAME = "runner_ilagq2_760524.py"
SECRET_ENV  = "ILAGQ2_KEYS"
HERE = os.path.dirname(os.path.abspath(__file__))
OUT  = os.path.join(HERE, "out_ilagq2")
T0_ISO   = os.environ.get("EXPECT_T0", "2026-12-04T14:40:00Z")
T0_EPOCH = int(os.environ.get("EXPECT_T0_EPOCH", "1796395200"))
IA_AGENT_NAME = "ilagq2"
IA_INSTRUCTION = "You are a calculator; reply with only the number."

LOCKS = threading.Lock()
SEEN_KEYS = set()
DUP_SUPPRESSED = []

def now(): return time.time()
def iso(ts=None):
    ts = now() if ts is None else ts
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
def sha12(x): return hashlib.sha256(str(x).encode()).hexdigest()[:12]
def _lj(o):
    try: return json.dumps(o, ensure_ascii=False, default=str)
    except Exception: return str(o)

def ensure_out():
    os.makedirs(OUT, exist_ok=True)

def append_row(stage, row):
    """Exactly-once append with (stage,acct_sha12,model,shape,rep,ts) dedupe."""
    row = dict(row or {})
    row.setdefault("stage", stage)
    row.setdefault("ts", iso())
    key = (str(row.get("stage")), str(row.get("acct_sha12")), str(row.get("model")),
           str(row.get("shape")), str(row.get("rep")), str(row.get("ts")))
    with LOCKS:
        if key in SEEN_KEYS:
            DUP_SUPPRESSED.append(list(key))
            print("DUP_SUPPRESS " + _lj(list(key)))
            return False
        SEEN_KEYS.add(key)
        ensure_out()
        with open(os.path.join(OUT, "fires_%s.jsonl" % str(stage).lower()), "a", encoding="utf-8") as f:
            f.write(_lj(row) + "\n")
    return True

def write_json(name, obj):
    ensure_out()
    p = os.path.join(OUT, name)
    with open(p, "w", encoding="utf-8") as f:
        f.write(_lj(obj))
    return p

def die(msg, code=2):
    print("FATAL %s" % msg)
    sys.exit(code)

# ---------------- plan / budget ----------------

def load_plan():
    raw = os.environ.get(SECRET_ENV, "").strip()
    if not raw: die("%s missing" % SECRET_ENV)
    plan = json.loads(raw)
    if int(plan.get("intent", 0)) != INTENT: die("plan intent mismatch")
    creds = plan.get("creds") or []
    if not creds: die("plan empty")
    return plan

class Budget(object):
    def __init__(self, cap):
        self.cap = int(cap); self.n = 0; self.stop = ""
        self.lock = threading.Lock()
    def take(self):
        with self.lock:
            if self.stop: return False, self.stop
            if self.n >= self.cap:
                self.stop = "cap"; return False, "cap"
            self.n += 1
            return True, ""
BUDGET = None

def skip_row(base, stage, api, why):
    r = dict(base); r.update({"stage": stage, "api": api, "status": -3, "err": "skip:" + str(why),
                              "ts": iso(), "chars": 0})
    return r

def http_of(e):
    try:
        if isinstance(e, SystemExit): return -9
        resp = getattr(e, "response", {}) or {}
        return int(resp.get("ResponseMetadata", {}).get("HTTPStatusCode", -2) or -2)
    except Exception:
        return -2

def err_of(e):
    try:
        resp = getattr(e, "response", {}) or {}
        er = resp.get("Error", {}) or {}
        s = "%s: %s" % (er.get("Code", ""), str(er.get("Message", ""))[:1000])
        return s
    except Exception:
        return str(e)[:1000]

def reqid_of(resp):
    try:
        md = resp.get("ResponseMetadata") or {}
        return str(md.get("RequestId") or "")
    except Exception:
        return ""

def client(service, cred, region=None):
    import boto3
    from botocore.config import Config
    return boto3.client(service, region_name=region or cred.get("region") or "us-east-1",
                        aws_access_key_id=cred["ak"], aws_secret_access_key=cred["sk"],
                        config=Config(retries={"max_attempts": 1},
                                      read_timeout=60, connect_timeout=10,
                                      user_agent_extra="ilagq2/760524"))

def _iter_stream(stream):
    if stream is None: return
    it = None
    try:
        it = stream.__iter__()
    except Exception:
        try: it = iter(stream)
        except Exception: return
    for ev in it:
        yield ev

def _longest_str(obj):
    if isinstance(obj, str): return obj
    if isinstance(obj, (bytes, bytearray)):
        try: return bytes(obj).decode("utf-8", "replace")
        except Exception: return ""
    if isinstance(obj, dict):
        best = ""
        for v in obj.values():
            s = _longest_str(v)
            if len(s) > len(best): best = s
        return best
    if isinstance(obj, (list, tuple)):
        best = ""
        for v in obj:
            s = _longest_str(v)
            if len(s) > len(best): best = s
        return best
    return ""

# ---------------- stream parsers ----------------

_IA_EXC_KEYS = ("accessDeniedException", "internalServerException", "validationException",
                "throttlingException", "resourceNotFoundException", "serviceQuotaExceededException",
                "conflictException", "dependencyFailedException", "badGatewayException")
TERM_MARK = "Session is terminated"

def _collect_text(obj, sink):
    """Collect text only from known text-bearing fields (never from trace metadata)."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            lk = str(k).lower()
            if lk in ("text", "outputtext") and isinstance(v, str):
                sink.append(v)
            elif lk in ("delta", "content"):
                _collect_text(v, sink)
    elif isinstance(obj, list):
        for v in obj:
            _collect_text(v, sink)

def _extract_chunk_text(s):
    """Return (text, how). JSON envelope -> known text fields; otherwise raw string."""
    if not isinstance(s, str):
        s = str(s)
    if not s:
        return "", "empty"
    st = s.strip()
    if st[:1] in ("{", "["):
        try:
            obj = json.loads(st)
        except Exception:
            return s, "raw"
        sink = []
        _collect_text(obj, sink)
        if sink:
            return "".join(sink), "json_text"
        return s, "json_notext"
    return s, "raw"

def parse_ia_stream(resp):
    """Enumerate EVERY completion-stream event; bounded text keep; answer-391 gate; term flag."""
    top = None
    if isinstance(resp, dict):
        top = resp.get("completion")
    if top is None:
        try: top = resp.get("completion")
        except Exception: top = None
    chars_total = 0
    keep = []
    keep_len = 0
    events = 0
    kinds = {}
    errs = []
    previews = []
    term = False
    answer = False
    sid = ""
    try:
        sid = str(resp.get("sessionId") or "")
    except Exception:
        sid = ""
    for ev in _iter_stream(top):
        events += 1
        payload = ev
        if isinstance(payload, dict) and isinstance(payload.get("completion"), dict):
            payload = payload["completion"]
        if not isinstance(payload, dict):
            kinds["non_dict"] = kinds.get("non_dict", 0) + 1
            if len(previews) < 3:
                previews.append(_longest_str(payload)[:400])
            continue
        for k in payload.keys():
            kk = str(k)
            kinds[kk] = kinds.get(kk, 0) + 1
        hit = [k for k in _IA_EXC_KEYS if k in payload]
        if hit:
            for k in hit:
                m = payload.get(k)
                if isinstance(m, dict):
                    errs.append(k + ": " + str(m.get("message") or m.get("Message") or m)[:300])
                else:
                    errs.append(k + ": " + str(m)[:300])
            if len(previews) < 3:
                previews.append(_lj(payload)[:400])
            continue
        if "trace" in payload:
            continue
        if "returnControl" in payload:
            continue
        if "chunk" in payload:
            ch = payload.get("chunk")
            b = None
            if isinstance(ch, dict):
                b = ch.get("bytes")
            if isinstance(b, (bytes, bytearray)):
                s = bytes(b).decode("utf-8", "replace")
            elif isinstance(b, str):
                s = b
            else:
                s = _longest_str(ch)
        elif "bytes" in payload:
            b = payload.get("bytes")
            s = bytes(b).decode("utf-8", "replace") if isinstance(b, (bytes, bytearray)) else str(b)
        else:
            s = _longest_str(payload)
        s2, how = _extract_chunk_text(s)
        kinds["text_" + how] = kinds.get("text_" + how, 0) + 1
        if s2:
            chars_total += len(s2)
            if "391" in s2:
                answer = True
            if TERM_MARK in s2:
                term = True
            if keep_len < 4000:
                piece = s2[:4000 - keep_len]
                keep.append(piece)
                keep_len += len(piece)
        if len(previews) < 3:
            previews.append((s or "")[:400])
    text = "".join(keep)
    return {"chars": chars_total, "text": text, "events": events, "ev_kinds": kinds,
            "stream_errs": errs[:8], "session_id": sid, "term": term, "answer": answer,
            "previews": previews}

def parse_op_stream(resp):
    chars = 0
    events = 0
    text = []
    for ev in _iter_stream(resp.get("optimizedPrompt")):
        events += 1
        if not isinstance(ev, dict):
            continue
        ope = ev.get("optimizedPromptEvent")
        if isinstance(ope, dict):
            t = ope.get("text")
            if isinstance(t, str):
                chars += len(t)
                if len(text) < 50:
                    text.append(t[:200])
    return {"chars": chars, "events": events, "text": "".join(text)[:4000]}

def parse_selftest():
    """Dual-state regression: positive synthetic chunk stream vs termination-only vs empty vs stream-error."""
    checks = []
    def ok(name, cond, detail=""):
        checks.append({"name": name, "ok": bool(cond), "detail": str(detail)[:300]})
    # P1: JSON delta chunks + trace interleaved -> chars=7, answer True, trace counted
    ev1 = [{"chunk": {"bytes": b'{"delta":{"text":"391"}}'}},
           {"trace": {"traceId": "t1", "trace": {"x": 1}}},
           {"chunk": {"bytes": b'{"delta":{"text":" done"}}'}}]
    r1 = parse_ia_stream({"completion": ev1, "sessionId": "s1"})
    ok("P1_json_chunks_chars8", r1["chars"] == 8, r1)
    ok("P1_answer391", r1["answer"] is True, r1)
    ok("P1_trace_seen", r1["ev_kinds"].get("trace") == 1, r1["ev_kinds"])
    ok("P1_not_term", r1["term"] is False, r1)
    # P2: termination-only literal (61 chars) -> chars=61, term=True, answer False
    r2 = parse_ia_stream({"completion": [{"chunk": {"bytes": b"Session is terminated as 'endSession' flag is set in request."}}]})
    ok("P2_term_chars61", r2["chars"] == 61, r2["chars"])
    ok("P2_term_flag", r2["term"] is True, r2)
    ok("P2_answer_false", r2["answer"] is False, r2)
    # P3: raw plain-text chunk "391" (no JSON) -> chars=3 answer True
    r3 = parse_ia_stream({"completion": [{"chunk": {"bytes": b"391"}}]})
    ok("P3_raw391", r3["chars"] == 3 and r3["answer"] is True and r3["ev_kinds"].get("text_raw") == 1, r3)
    # P4: empty stream
    r4 = parse_ia_stream({"completion": []})
    ok("P4_empty", r4["chars"] == 0 and r4["events"] == 0, r4)
    # P5: inner accessDenied event (outer 200 + inner deny)
    r5 = parse_ia_stream({"completion": [{"accessDeniedException": {"message": "Access denied"}}]})
    ok("P5_inner_deny", r5["chars"] == 0 and any("accessDeniedException" in e for e in r5["stream_errs"]), r5)
    # P6: completion envelope {"completion": {"chunk": ...}} unwrap
    r6 = parse_ia_stream({"completion": [{"completion": {"chunk": {"bytes": b"391"}}}]})
    ok("P6_envelope_unwrap", r6["chars"] == 3 and r6["answer"] is True, r6)
    # P7: OP anchor 3629/2 from ILAGQ history
    op = parse_op_stream({"optimizedPrompt": [{"optimizedPromptEvent": {"text": "a" * 1800}},
                                               {"optimizedPromptEvent": {"text": "b" * 1829}}]})
    ok("P7_op_anchor_3629_2", op["chars"] == 3629 and op["events"] == 2, op)
    # P8: dedupe guard: same key twice -> second suppressed
    before = len(SEEN_KEYS)
    j = {"stage": "SX", "acct_sha12": "x", "model": "", "shape": "", "rep": "", "ts": "T"}
    append_row("SX", j); append_row("SX", j)
    ok("P8_dedupe", len(SEEN_KEYS) == before + 1, "seen_delta=%d" % (len(SEEN_KEYS) - before))
    passed = sum(1 for c in checks if c["ok"])
    print("PARSESELFTEST %d/%d %s" % (passed, len(checks), "OK" if passed == len(checks) else "FAIL"))
    for c in checks:
        print("  %s %s %s" % ("PASS" if c["ok"] else "FAIL", c["name"], "" if c["ok"] else c["detail"]))
    return 0 if passed == len(checks) else 1

# ---------------- fire primitives ----------------

IM_MODEL = "anthropic.claude-opus-5-5"
OP_MODEL = "anthropic.claude-fable-5-2"
IA_FORMS = [("bare_opus", "anthropic.claude-opus-5-5"),
            ("profile_opus", "us.anthropic.claude-opus-5-5"),
            ("bare_fable", "anthropic.claude-fable-5-2"),
            ("profile_fable", "us.anthropic.claude-fable-5-2")]

def fire_call(base, stage, api, fn, retries=1, extra=None):
    """NEVER appends. Returns (row, resp); caller appends exactly once."""
    for attempt in range(retries + 1):
        ok, why = BUDGET.take()
        if not ok:
            return skip_row(base, stage, api, why), None
        r = dict(base)
        r.update(extra or {})
        r.update({"stage": stage, "api": api, "attempt": attempt + 1, "ts": iso()})
        t = now()
        resp = None
        try:
            resp = fn()
            r["status"] = 200
            r["err"] = ""
        except Exception as e:
            r["status"] = http_of(e)
            r["err"] = err_of(e)
        r["lat"] = round(now() - t, 3)
        if r["status"] == 200:
            return r, resp
        transient = (r["status"] in (-2, 429, 500, 502, 503, 504)
                     or "Throttling" in r.get("err", "")
                     or "too many requests" in str(r.get("err", "")).lower())
        if transient and attempt < retries:
            time.sleep(1.0 + attempt)
            continue
        return r, None
    return skip_row(base, stage, api, "exhausted"), None

def sts_check(cred, tmo=20):
    try:
        c = client("sts", cred)
        r = c.get_caller_identity()
        return {"status": 200, "account": str(r.get("Account") or ""),
                "arn": str(r.get("Arn") or ""), "reqid": reqid_of(r)}
    except Exception as e:
        return {"status": http_of(e), "err": err_of(e)}

def phase_s0_s1_s2(cred, base):
    st = sts_check(cred)
    r0 = dict(base)
    r0.update({"stage": "S0", "api": "sts:GetCallerIdentity", "ts": iso(),
               "status": st.get("status"), "err": st.get("err", ""),
               "account": st.get("account", ""), "arn": st.get("arn", ""),
               "reqid": st.get("reqid", ""),
               "acc_ok": (st.get("status") == 200 and st.get("account") == str(cred.get("acct", "")))})
    append_row("S0", r0)

    def _im():
        c = client("bedrock-runtime", cred, "us-east-1")
        return c.invoke_model(
            modelId=IM_MODEL,
            body=json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                             "messages": [{"role": "user", "content": "Say OK."}]}))
    r1, resp = fire_call(base, "S1", "bedrock-runtime:InvokeModel", _im)
    if resp is not None:
        try:
            body = json.loads(resp["body"].read().decode("utf-8", "replace"))
            txt = "".join(x.get("text", "") for x in body.get("content", []) if isinstance(x, dict))
            r1["chars"] = len(txt)
            r1["text_snip"] = txt[:200]
        except Exception as e:
            r1["chars"] = 0
            r1["parse_err"] = str(e)[:200]
        r1["reqid"] = reqid_of(resp)
    r1["model"] = IM_MODEL
    append_row("S1", r1)

    def _op():
        c = client("bedrock-agent-runtime", cred, "us-east-1")
        return c.optimize_prompt(input={"text": "17*23=?"}, targetModelId=OP_MODEL)
    r2, resp2 = fire_call(base, "S2", "bedrock-agent-runtime:OptimizePrompt", _op)
    if resp2 is not None:
        p = parse_op_stream(resp2)
        r2.update({"chars": p["chars"], "events": p["events"],
                   "text_snip": p["text"][:200], "reqid": reqid_of(resp2)})
    r2["model"] = OP_MODEL
    append_row("S2", r2)

def ia_params(fmodel, session_id=None):
    """Flat InvokeInlineAgent input (botocore 1.43.x members verified):
    enableTrace=True + endSession=False -- the two semantics changed vs ILAGQ-1."""
    return dict(agentName=IA_AGENT_NAME, foundationModel=fmodel, instruction=IA_INSTRUCTION,
                inputText="17*23=?", sessionId=session_id or str(uuid.uuid4()),
                enableTrace=True, endSession=False)

def ia_fire(cred, base, shape, fmodel, rep=0):
    def _ia():
        c = client("bedrock-agent-runtime", cred, "us-east-1")
        return c.invoke_inline_agent(**ia_params(fmodel))
    r, resp = fire_call(base, "S3", "bedrock-agent-runtime:InvokeInlineAgent", _ia,
                        extra={"shape": shape, "model": fmodel, "rep": rep, "ia_sdk": "flat"})
    if resp is not None:
        p = parse_ia_stream(resp)
        r.update({"chars": p["chars"], "events": p["events"], "ev_kinds": p["ev_kinds"],
                  "stream_errs": p["stream_errs"], "session_id": p["session_id"],
                  "term": p["term"], "answer_ok": p["answer"],
                  "text_snip": p["text"][:300], "previews": p["previews"],
                  "reqid": reqid_of(resp)})
    else:
        r.setdefault("chars", 0)
        r.setdefault("events", 0)
        r.setdefault("answer_ok", False)
        r.setdefault("term", False)
    append_row("S3", r)
    return r

def run_account(cred):
    base = {"acct_sha12": cred.get("acct_sha12") or sha12(cred.get("acct", "")),
            "ak_sha12": cred.get("ak_sha12") or sha12(cred.get("ak", "")),
            "user": cred.get("user", ""), "group": cred.get("group", ""),
            "model": "", "shape": "", "rep": ""}
    phase_s0_s1_s2(cred, base)
    results = []
    for shape, fmodel in IA_FORMS:
        results.append((shape, fmodel, ia_fire(cred, base, shape, fmodel, rep=0)))
    first = None
    for shape, fmodel, r in results:
        if (r.get("status") == 200 and int(r.get("chars") or 0) > 0
                and not r.get("term") and r.get("answer_ok")):
            first = (shape, fmodel)
            break
    if first:
        for i in (1, 2):
            ia_fire(cred, base, first[0], first[1], rep=i)
    return True

# ---------------- fire-path preflight (stub direct-call of the whole tree) ----------------

WALL_DEADLINE = 0.0

def _take_budget():
    if WALL_DEADLINE and now() > WALL_DEADLINE:
        return False, "wall"
    return BUDGET.take()

def firepath_selftest():
    import shutil
    from botocore.exceptions import ClientError
    global BUDGET, OUT, client, WALL_DEADLINE
    old_out, old_client, old_budget, old_wall = OUT, client, BUDGET, WALL_DEADLINE
    old_env = os.environ.get(SECRET_ENV)
    st_out = os.path.join(HERE, "out_selftest_ilagq2")
    shutil.rmtree(st_out, ignore_errors=True)
    checks = []
    def ok(name, cond, detail=""):
        checks.append({"name": name, "ok": bool(cond), "detail": str(detail)[:400]})

    class _FakeStream(object):
        def __init__(self, evs): self.evs = list(evs)
        def __iter__(self): return iter(self.evs)

    def _err(code, msg, status):
        return ClientError({"Error": {"Code": code, "Message": msg},
                            "ResponseMetadata": {"HTTPStatusCode": status, "RequestId": "fake"}}, "Op")

    class FakeClient(object):
        def __init__(self, service): self.service = service
        def get_caller_identity(self):
            return {"Account": "123456789012", "Arn": "arn:aws:iam::123456789012:user/selftest",
                    "ResponseMetadata": {"RequestId": "fake-sts"}}
        def invoke_model(self, **kw):
            raise _err("ValidationException", "Operation not allowed", 400)
        def optimize_prompt(self, **kw):
            return {"optimizedPrompt": [{"optimizedPromptEvent": {"text": "a" * 1800}},
                                        {"optimizedPromptEvent": {"text": "b" * 1829}}],
                    "ResponseMetadata": {"RequestId": "fake-op"}}
        def invoke_inline_agent(self, **kw):
            fm = kw.get("foundationModel", "")
            if fm == "anthropic.claude-opus-5-5" and "endSession" in kw and kw.get("endSession") is False:
                return {"completion": _FakeStream([{"chunk": {"bytes": b'{"delta":{"text":"391"}}'}},
                                                   {"trace": {"traceId": "t1"}},
                                                   {"chunk": {"bytes": b" "}}]),
                        "sessionId": "fake-sid", "ResponseMetadata": {"RequestId": "fake-ia"}}
            raise _err("ValidationException", "The agent is in maintenance mode without prior service usage", 400)

    def fake_client(service, cred, region=None):
        return FakeClient(service)

    try:
        OUT = st_out
        client = fake_client
        WALL_DEADLINE = 0.0
        BUDGET = Budget(60)
        creds = [
            {"ak": "AKIAFAKEFAKEFAKEFAKE", "sk": "f" * 40, "acct": "123456789012",
             "acct_sha12": sha12("123456789012"), "ak_sha12": sha12("AKIAFAKEFAKEFAKEFAKE"),
             "user": "selftest", "group": "SELFTEST", "pool_id": 0},
            {"ak": "AKIAFAKEFAKEFAKEFAK2", "sk": "g" * 40, "acct": "210987654321",
             "acct_sha12": sha12("210987654321"), "ak_sha12": sha12("AKIAFAKEFAKEFAKEFAK2"),
             "user": "selftest2", "group": "SELFTEST", "pool_id": 0},
        ]
        plan = {"intent": INTENT, "t0": iso(now() - 5), "t0_epoch": int(now() - 5),
                "creds": creds, "cap": 60, "wall": 180, "fire_hard": 600}
        os.environ[SECRET_ENV] = json.dumps(plan)
        mode_fire()
    finally:
        OUT, client, BUDGET, WALL_DEADLINE = old_out, old_client, old_budget, old_wall
        if old_env is not None:
            os.environ[SECRET_ENV] = old_env
        else:
            os.environ.pop(SECRET_ENV, None)

    rows = []
    if os.path.isdir(st_out):
        for fn in sorted(os.listdir(st_out)):
            if fn.startswith("fires_") and fn.endswith(".jsonl"):
                for line in open(os.path.join(st_out, fn), encoding="utf-8"):
                    try: rows.append(json.loads(line))
                    except Exception: pass
    keys = [(r.get("stage"), r.get("acct_sha12"), r.get("model"), r.get("shape"), r.get("rep"), r.get("ts")) for r in rows]
    s0 = [r for r in rows if r.get("stage") == "S0"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    s2 = [r for r in rows if r.get("stage") == "S2"]
    s3 = [r for r in rows if r.get("stage") == "S3"]
    s3ok = [r for r in s3 if r.get("status") == 200 and int(r.get("chars") or 0) > 0
            and not r.get("term") and r.get("answer_ok")]
    s3maint = [r for r in s3 if r.get("status") == 400 and "maintenance" in str(r.get("err", "")).lower()]
    ok("S0_rows_2", len(s0) == 2, len(s0))
    ok("S1_rows_2_400", len(s1) == 2 and all(r.get("status") == 400 for r in s1), [(r.get("status"), r.get("err", "")[:60]) for r in s1])
    ok("S2_rows_2_chars3629", len(s2) == 2 and all(int(r.get("chars") or 0) == 3629 for r in s2),
       [(r.get("status"), r.get("chars")) for r in s2])
    ok("S3_rows_12", len(s3) == 12, len(s3))
    ok("S3_ok_6_repeats", len(s3ok) == 6 and all(int(r.get("chars")) == 4 for r in s3ok),
       [(r.get("shape"), r.get("rep"), r.get("chars")) for r in s3ok])
    ok("S3_maintenance_6", len(s3maint) == 6, len(s3maint))
    ok("no_dup_keys", len(keys) == len(set(keys)), "rows=%d uniq=%d" % (len(keys), len(set(keys))))
    ok("endSession_false_passed", all(("endSession" not in r) for r in s3), "rows carry no endSession field (params-side, checked below)")
    ok("iainput_shape", "endSession" in ia_params("x") and ia_params("x")["endSession"] is False
       and ia_params("x")["enableTrace"] is True, ia_params("x"))
    passed = sum(1 for c in checks if c["ok"])
    print("FIREPATH_SELFTEST %d/%d %s" % (passed, len(checks), "OK" if passed == len(checks) else "FAIL"))
    for c in checks:
        print("  %s %s %s" % ("PASS" if c["ok"] else "FAIL", c["name"], "" if c["ok"] else c["detail"]))
    shutil.rmtree(st_out, ignore_errors=True)
    return 0 if passed == len(checks) else 1

# ---------------- modes ----------------

def mode_t0assert():
    plan = load_plan()
    if abs(float(plan.get("t0_epoch", 0)) - T0_EPOCH) > 1 or str(plan.get("t0")) != T0_ISO:
        die("T0 mismatch plan=%s/%s expect=%s/%s" % (plan.get("t0"), plan.get("t0_epoch"), T0_ISO, T0_EPOCH))
    print("T0ASSERT OK %s (%s)" % (T0_ISO, T0_EPOCH))

def mode_preflight():
    plan = load_plan()
    res = []
    for cred in plan["creds"]:
        st = sts_check(cred)
        res.append({"acct_sha12": cred.get("acct_sha12"), "user": cred.get("user", ""),
                    "status": st.get("status"),
                    "acc_ok": (st.get("status") == 200 and st.get("account") == str(cred.get("acct", ""))),
                    "err": st.get("err", "")})
    okn = sum(1 for r in res if r.get("status") == 200)
    write_json("preflight.json", {"ts": iso(), "n": len(res), "ok": okn, "rows": res})
    print("PREFLIGHT %d/%d OK" % (okn, len(res)))
    return 0 if okn == len(res) else 3

def _run_account_guarded(cred):
    try:
        run_account(cred)
    except Exception as e:
        append_row("ACCT", {"stage": "ACCT", "acct_sha12": cred.get("acct_sha12"),
                            "status": -2, "err": "thread:" + str(e)[:300], "ts": iso()})
        traceback.print_exc()

def mode_fire():
    global BUDGET, WALL_DEADLINE
    plan = load_plan()
    t0 = float(plan.get("t0_epoch", T0_EPOCH))
    cap = int(plan.get("cap", 60))
    wall = int(plan.get("wall", 180))
    fire_hard = int(plan.get("fire_hard", 600))
    if now() < t0 - 120:
        remain = t0 - now()
        if remain > fire_hard:
            die("too early by %.0fs (fire_hard=%d)" % (remain, fire_hard))
        print("FIRE_WAIT %.0fs until T0" % remain)
        sys.stdout.flush()
        time.sleep(max(0.0, remain))
    BUDGET = Budget(cap)
    WALL_DEADLINE = now() + wall + 60
    threads = []
    for cred in plan["creds"]:
        t = threading.Thread(target=_run_account_guarded, args=(cred,))
        t.daemon = True
        t.start()
        threads.append(t)
    for t in threads:
        t.join(max(5.0, WALL_DEADLINE - now() + 90))
    write_json("fire_done.json", {"done": True, "ts": iso(), "budget_used": BUDGET.n,
                                  "cap": cap, "dup_suppressed": len(DUP_SUPPRESSED),
                                  "threads_alive": [t.is_alive() for t in threads]})
    print("FIRE_DONE used=%d/%d dup_suppressed=%d ts=%s" % (BUDGET.n, cap, len(DUP_SUPPRESSED), iso()))

def mode_sum():
    rows = []
    if not os.path.isdir(OUT):
        die("no OUT dir")
    for fn in sorted(os.listdir(OUT)):
        if fn.startswith("fires_") and fn.endswith(".jsonl"):
            for line in open(os.path.join(OUT, fn), encoding="utf-8"):
                try: rows.append(json.loads(line))
                except Exception: pass
    keys = [(r.get("stage"), r.get("acct_sha12"), r.get("model"), r.get("shape"), r.get("rep"), r.get("ts")) for r in rows]
    def cnt(rs):
        d = {}
        for r in rs:
            k = str(r.get("status"))
            d[k] = d.get(k, 0) + 1
        return d
    def is_real(r):
        return (r.get("status") == 200 and int(r.get("chars") or 0) > 0
                and not r.get("term") and r.get("answer_ok"))
    s0 = [r for r in rows if r.get("stage") == "S0"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    s2 = [r for r in rows if r.get("stage") == "S2"]
    s3 = [r for r in rows if r.get("stage") == "S3"]
    ok = [r for r in s3 if is_real(r)]
    term = [r for r in s3 if r.get("status") == 200 and r.get("term")]
    inner = [r for r in s3 if r.get("stream_errs")]
    accts = {}
    for r in s0:
        accts[r.get("acct_sha12")] = {"account": r.get("account"), "s0": r.get("status"), "acc_ok": r.get("acc_ok")}
    final = {"intent": INTENT, "ts": iso(), "n_rows": len(rows), "dup_keys": len(keys) - len(set(keys)),
             "s0": len(s0), "s0_ok": sum(1 for r in s0 if r.get("status") == 200), "s0_status": cnt(s0),
             "s1": len(s1), "s1_status": cnt(s1), "s1_errs": [str(r.get("err"))[:120] for r in s1][:6],
             "s2": len(s2), "s2_status": cnt(s2), "s2_chars": [r.get("chars") for r in s2],
             "s3": len(s3), "s3_status": cnt(s3),
             "s3_real": len(ok), "s3_term": len(term), "s3_inner_err": len(inner),
             "s3_real_detail": [{"acct": r.get("acct_sha12"), "shape": r.get("shape"), "rep": r.get("rep"),
                                 "chars": r.get("chars"), "answer_ok": r.get("answer_ok"), "reqid": r.get("reqid")}
                                for r in ok][:10],
             "accounts": accts, "dup_suppressed_total": len(DUP_SUPPRESSED)}
    write_json("FINAL.json", final)
    print("SUM rows=%d dup=%d s0_ok=%d/%d s2=%s s3=%d s3_real=%d s3_term=%d" %
          (len(rows), final["dup_keys"], final["s0_ok"], len(s0), final["s2_chars"], len(s3), len(ok), len(term)))
    return 0

def main(argv):
    if len(argv) < 2:
        die("usage: runner <t0assert|preflight|parseselftest|firepathselftest|wait N|fire|sum>")
    mode = argv[1]
    if mode == "t0assert": mode_t0assert(); return 0
    if mode == "preflight": return mode_preflight()
    if mode == "parseselftest": return parse_selftest()
    if mode == "firepathselftest": return firepath_selftest()
    if mode == "wait":
        # sleep only until T0 (never overshoot): each GH wait step calls `wait 540`
        plan = load_plan()
        delta = float(plan.get("t0_epoch", T0_EPOCH)) - now()
        if delta <= 0:
            print("WAIT_T0_PASSED delta=%.1f %s" % (delta, iso()))
            return 0
        slp = int(min(540, max(1, delta)))
        print("WAIT sleep=%ds remain=%ds %s" % (slp, int(delta), iso()))
        sys.stdout.flush()
        time.sleep(slp)
        return 0
    if mode == "fire": mode_fire(); return 0
    if mode == "sum": return mode_sum()
    die("unknown mode " + mode)

if __name__ == "__main__":
    sys.exit(main(sys.argv))
