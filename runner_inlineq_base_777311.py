#!/usr/bin/env python3
"""RATEAXIS base (intent 777230): cloned from REGIONAGG lineage (proven pacer + async 16K parse pool).
S0 STS / OP OptimizePrompt fire / fixed-bucket lane workers / EventStream parse
(FIXED chain: optimizedPrompt -> optimizedPromptEvent -> optimizedPrompt.textPrompt.text
 + longest-string fallback; the old broken chain missed the optimizedPrompt layer).
FIX vs RATEAXIS: arm label is attached to every row at fire time, and every on-disk name is
ASCII-safe (safe_name) -> upload-artifact can always package the per-fire jsonl (no '?').
Outputs under $RATEAXIS_OUT (default out_rateaxis_777230).
Platform side: zero AWS direct; every AWS call happens inside the GH runner only."""
import json, os, re, sys, time, random, threading, hashlib
from datetime import datetime, timezone

try:  # module-level for fire_head exception classification (429/ISE split)
    from botocore.exceptions import ClientError
except Exception:  # pragma: no cover
    ClientError = ()

TAG = "INLINEQ"
INTENT = 777311
SECRET_ENV = "INLINEQ_KEYS"
OUT_DIR = os.environ.get("INLINEQ_OUT") or "out_inlineq_777311"
SYNC_T0 = int(os.environ.get("INLINEQ_SYNC_T0", "0") or 0)
REPO = "titolevi/zzq-exec-pub-765528"
BRANCH = "inlineq/777311"
WF = "inlineq_777311.yml"
SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def safe_name(name):
    """ASCII-safe artifact filename component (upload-artifact@v4 rejects '?' etc.)."""
    s = re.sub(r"[^A-Za-z0-9._-]", "_", str(name))
    return s if s else "unknown"

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS8 = ["us-east-1"]
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
CAP = 400000

# approved roster: 1 fresh OP-200 account (roster_inlineq_777311.json)
# seen >=6h silence before T0=2026-12-07T06:55:00Z; zero intersection with in-flight rosters.
ROSTER = []
GRP = {}
_roster_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "roster_inlineq_777311.json")
if os.path.exists(_roster_path):
    _rd = json.load(open(_roster_path))
    for _e in _rd["entries"]:
        ROSTER.append((_e["acct"], _e["ak_sha12"], _e["sk_sha12"]))
        GRP[_e["acct"]] = _e.get("grp") or "T"
    import hashlib as _hl
    ROSTER_SHA12 = _hl.sha256(json.dumps([[a, ak, sk] for a, ak, sk in ROSTER]).encode()).hexdigest()[:12]
else:
    ROSTER_SHA12 = "no_roster"

LOCK = threading.Lock()
FIRED = {"n": 0}
CREDS = {}
CLIENTS = {}
STOP = threading.Event()


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts or now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_hex(s):
    return hashlib.sha256(s.encode() if isinstance(s, str) else s).hexdigest()


def s12(s):
    return sha256_hex(s)[:12]


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt(BODY_SIZE)


def emit(path, obj):
    p = os.path.join(OUT_DIR, path)
    d = os.path.dirname(p)
    if d:
        os.makedirs(d, exist_ok=True)
    with LOCK:
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_jsonl(name):
    p = os.path.join(OUT_DIR, "fires_%s.jsonl" % name)
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p, encoding="utf-8", errors="replace"):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing env " + SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if not creds and isinstance(d, dict):
        creds = [{"acct": k, "ak": v.get("ak"), "sk": v.get("sk"), "grp": v.get("grp")}
                 for k, v in d.items() if isinstance(v, dict) and v.get("ak")]
    if not creds:
        raise SystemExit("empty creds in " + SECRET_ENV)
    for c in creds:
        CREDS[c["acct"]] = {"ak": c["ak"], "sk": c["sk"], "grp": c.get("grp")}
    return creds


def acct_keys(creds):
    """FIX-1 (FLEETV5 / #775657): production load_creds() returns list[dict]
    ({"creds":[{"acct":...}]}); the legacy dict {acct: {...}} payload is converted to the
    same list form by load_creds(). NEVER call .keys() on the list form. Returns the
    sorted account keys for both shapes."""
    if isinstance(creds, dict):
        return sorted(str(k) for k in creds.keys())
    out = set()
    for c in creds or []:
        if isinstance(c, dict):
            a = c.get("acct")
            if a is not None:
                out.add(str(a))
        elif isinstance(c, (str, int)):
            out.add(str(c))
    return sorted(out)


def precreate_clients():
    import boto3
    from botocore.config import Config
    for acct in CREDS:
        for reg in REGIONS8:
            CLIENTS[(acct, reg)] = boto3.client(
                "bedrock-agent-runtime", region_name=reg,
                aws_access_key_id=CREDS[acct]["ak"], aws_secret_access_key=CREDS[acct]["sk"],
                config=Config(retries={"max_attempts": 0}, max_pool_connections=128,
                              connect_timeout=10, read_timeout=90))


def mk_client(acct, region):
    key = (acct, region)
    c = CLIENTS.get(key)
    if c is not None:
        return c
    import boto3
    from botocore.config import Config
    c = boto3.client("bedrock-agent-runtime", region_name=region,
                     aws_access_key_id=CREDS[acct]["ak"], aws_secret_access_key=CREDS[acct]["sk"],
                     config=Config(retries={"max_attempts": 0}, max_pool_connections=128,
                                   connect_timeout=10, read_timeout=90))
    CLIENTS[key] = c
    return c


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


def _longest_str(o, best=[None]):
    best[0] = None

    def walk(v):
        if isinstance(v, str):
            if best[0] is None or len(v) > len(best[0]):
                best[0] = v
        elif isinstance(v, dict):
            for vv in v.values():
                walk(vv)
        elif isinstance(v, (list, tuple, set)):
            for vv in v:
                walk(vv)
    walk(o)
    return best[0]


class OpStreamErr(Exception):
    def __init__(self, msg, raw, chars=0, events=0):
        super().__init__(msg)
        self.raw = raw
        self.chars = chars
        self.events = events


def parse_op_stream(resp):
    """FIXED chain: optimizedPrompt EventStream -> optimizedPromptEvent ->
    optimizedPrompt.textPrompt.text (+ longest-string fallback >=20 chars)."""
    chars = 0
    events = 0
    parts = []
    raws = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            events += 1
            if not isinstance(ev, dict):
                if len(raws) < 4:
                    raws.append(repr(ev)[:600])
                continue
            if len(raws) < 4:
                raws.append(repr(ev)[:600])
            keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
            errkeys = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if errkeys:
                raise OpStreamErr("err_event:" + ",".join(errkeys),
                                  "".join(raws)[:2000], chars, events)
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
                t = tp.get("text")
                if isinstance(t, str) and t:
                    chars += len(t)
                    parts.append(t)
                    continue
            t2 = _longest_str(ev)
            if isinstance(t2, str) and len(t2) >= 20:
                chars += len(t2)
                parts.append(t2)
    except OpStreamErr:
        raise
    text = "".join(parts)
    return chars, events, text, "".join(raws)[:2000]


def fire_one(acct, region, model, nonce):
    t_call = now()
    row = {"ts": iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "model": model, "nonce": nonce, "status": 0, "chars": 0, "events": 0,
           "lat": None, "err": "", "reqid": "", "head": "", "tail": "", "raw_head": "",
           "body_sha": BODY_SHA256[:12]}
    try:
        cl = mk_client(acct, region)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": BODY}}, targetModelId=model)
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
        row["lat"] = round(now() - t_call, 3)
        chars, events, text, raw = parse_op_stream(resp)
        row["chars"] = chars
        row["events"] = events
        row["status"] = 200
        row["head"] = text[:80]
        row["tail"] = text[-80:]
        row["raw_head"] = raw[:2000] if chars == 0 else ""
    except Exception as e:
        row["lat"] = round(now() - t_call, 3)
        try:
            from botocore.exceptions import ClientError
        except Exception:
            ClientError = ()
        if ClientError and isinstance(e, ClientError):
            md = e.response.get("ResponseMetadata") or {}
            row["status"] = int(md.get("HTTPStatusCode") or 0)
            row["reqid"] = md.get("RequestId") or ""
            err = e.response.get("Error") or {}
            code = str(err.get("Code") or "")
            row["err"] = ("%s: %s" % (code, err.get("Message")))[:400]
            if code in ("ThrottlingException", "TooManyRequestsException"):
                row["status"] = 429
        elif isinstance(e, OpStreamErr):
            row["status"] = 200
            row["chars"] = e.chars
            row["events"] = e.events
            row["err"] = str(e)[:400]
            row["raw_head"] = (e.raw or "")[:2000]
        else:
            msg = str(e)
            m = re.search(r"StatusCode: (\d+)", msg)
            row["status"] = int(m.group(1)) if m else 0
            if row["status"] == 0 and ("Throttling" in msg or "Too many requests" in msg):
                row["status"] = 429
            row["err"] = msg[:400]
            rq = re.search(r"RequestId: ([0-9a-fA-F-]{8,})", msg)
            if rq:
                row["reqid"] = rq.group(1)
    with LOCK:
        FIRED["n"] += 1
        if FIRED["n"] > CAP:
            STOP.set()
    return row


def s0(acct):
    import boto3
    from botocore.config import Config
    row = {"ts": iso(), "stage": "S0", "acct": acct, "status": 0, "err": "", "ok": False}
    try:
        sts = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=CREDS[acct]["ak"],
                           aws_secret_access_key=CREDS[acct]["sk"],
                           config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=30))
        r = sts.get_caller_identity()
        row["status"] = 200
        row["account"] = r.get("Account")
        row["arn"] = r.get("Arn")
        row["userid"] = r.get("UserId")
        row["ok"] = (str(r.get("Account")) == str(acct))
    except Exception as e:
        row["err"] = str(e)[:400]
        row["ok"] = False
    return row


def preflight():
    creds = load_creds()
    exp = {a: (ak, sk) for a, ak, sk in ROSTER}
    if len(creds) != len(ROSTER):
        raise SystemExit("creds count %d != roster %d" % (len(creds), len(ROSTER)))
    nt = sum(1 for c in creds if c.get("grp") == "T")
    if nt != len(ROSTER):
        raise SystemExit("group counts T=%d != roster %d" % (nt, len(ROSTER)))
    if len(ROSTER) > 16 or len(ROSTER) < 1:
        raise SystemExit("roster size %d out of 1..16" % len(ROSTER))
    seen = set()
    for c in creds:
        a = c["acct"]
        if a in seen:
            raise SystemExit("dup acct " + a)
        seen.add(a)
        if a not in exp:
            raise SystemExit("unexpected acct " + a)
        if s12(c["ak"]) != exp[a][0] or s12(c["sk"]) != exp[a][1]:
            raise SystemExit("sha12 mismatch " + a)
        if not (c["ak"].startswith("AKIA") and len(c["ak"]) == 20 and len(c["sk"]) == 40):
            raise SystemExit("shape mismatch " + a)
        if GRP.get(a) != c.get("grp"):
            raise SystemExit("grp mismatch " + a)
    if sha256_hex(BODY) != BODY_SHA256:
        raise SystemExit("body sha mismatch")
    print("PREFLIGHT_OK accts=%d t=%d body_sha=%s roster_sha12=%s" % (
        len(creds), len(ROSTER), BODY_SHA256[:12], ROSTER_SHA12))


def selftest_artifact_names():
    """Mandatory REGIONAXIS fix: prove every on-disk name is upload-artifact@v4 safe.
    Emits a probe json through the same emit() path, then asserts every name in OUT_DIR
    matches ^[A-Za-z0-9][A-Za-z0-9._-]*$ (no '?', no spaces, no CJK)."""
    probe = "selftest_probe.json"
    emit(probe, {"probe": True, "ts": iso()})
    bad = []
    names = []
    for fn in sorted(os.listdir(OUT_DIR)):
        names.append(fn)
        if not SAFE_NAME_RE.match(fn):
            bad.append(fn)
    try:
        os.remove(os.path.join(OUT_DIR, probe))
    except OSError:
        pass
    for name in ("A_ctx", "A_hot", "B1", "B2", "PROF", "gate"):
        fn = "fires_%s.jsonl" % safe_name(name)
        if not SAFE_NAME_RE.match(fn):
            bad.append(fn)
    print("SELFTEST_ARTIFACT_NAMES names=%d bad=%s" % (len(names), bad[:10]))
    return (len(bad) == 0), bad


def selftest_base():
    checks = []
    checks.append(("body_len", len(BODY), BODY_SIZE, len(BODY) == BODY_SIZE))
    checks.append(("body_sha_8119a90a", sha256_hex(BODY)[:12], "8119a90a",
                   sha256_hex(BODY).startswith("8119a90a")))
    fixture = {"optimizedPrompt": [{"optimizedPromptEvent": {
        "optimizedPrompt": {"textPrompt": {"text": "X" * 64}}}}]}
    c, ev, t, raw = parse_op_stream(fixture)
    checks.append(("parse_nested", "chars=%d" % c, "64", c == 64))
    old = {"optimizedPrompt": [{"optimizedPromptEvent": {"textPrompt": {"text": "Y" * 48}}}]}
    c2, ev2, _, _ = parse_op_stream(old)  # old broken shape still caught by longest-str fallback
    checks.append(("parse_fallback", "chars=%d" % c2, "48", c2 == 48))
    checks.append(("roster_n", len(ROSTER), len(ROSTER), len(ROSTER) >= 1))
    checks.append(("grp_t", sum(1 for g in GRP.values() if g == "T"), len(ROSTER),
                   sum(1 for g in GRP.values() if g == "T") == len(ROSTER)))
    checks.append(("safe_name_qmark", safe_name("fires_?"), "fires__", safe_name("fires_?") == "fires__"))
    checks.append(("safe_name_arms", safe_name("A_ctx"), "A_ctx", safe_name("A_ctx") == "A_ctx"))
    ok_names, bad = selftest_artifact_names()
    checks.append(("artifact_names_ascii", "bad=%d" % len(bad), "bad=0", ok_names))
    ok = all(x[3] for x in checks)
    for name, gotv, expv, good in checks:
        print("SELFTEST %s got=%s exp=%s %s" % (name, gotv, expv, "OK" if good else "FAIL"))
    return ok


def wait_phase():
    left = SYNC_T0 - now()
    print("WAIT_ENTER left=%.0f now=%s" % (left, iso()))
    if left <= 0:
        print("WAIT_PAST_T0")
        return
    s = min(535.0, left)
    time.sleep(s)
    left2 = SYNC_T0 - now()
    print("WAIT_STEP slept=%.0f left=%.0f" % (s, left2))
    if left2 <= 5:
        print("WAIT_DONE_T0")


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(OUT_DIR, exist_ok=True)
    if cmd == "wait":
        wait_phase()
    elif cmd == "preflight":
        preflight()
    elif cmd == "selftest":
        ok = selftest_base()
        print("RUNNER_SELFTEST_OK" if ok else "RUNNER_SELFTEST_FAIL")
        if not ok:
            raise SystemExit(1)
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()


# ================= RATEAXIS async-body hook (rate-ladder fix) =================
# Root cause of PRODRECIPE R2/R3/R4 under-emission (fact#774765): lat p50~0.30s but every
# fire's 16K EventStream body is parsed synchronously inside the lane thread; per-cell body
# reads stall ~20s on 3 region paths -> all 6 lanes of a cell blocked -> tier rate collapses
# to ~1xR0 regardless of ladder multiplier. Fix: lanes only wait for response HEADERS; the
# body is drained+parsed by a dedicated parser pool, so the bucket keeps its nominal pace.
PARSE_SUBMIT = {"fn": None}


def fire_head(acct, region, model, nonce, extra=None):
    t_call = now()
    row = {"ts": iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "model": model, "nonce": nonce, "status": 0, "chars": 0, "events": 0,
           "lat": None, "err": "", "reqid": "", "head": "", "tail": "", "raw_head": "",
           "body_sha": BODY_SHA256[:12], "body_label": "B16", "body_chars": len(BODY),
           "via": "none"}
    if extra:
        row.update(extra)
    try:
        cl = mk_client(acct, region)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": BODY}}, targetModelId=model)
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId") or ""
        row["lat"] = round(now() - t_call, 3)
        row["status"] = 200
        with LOCK:
            FIRED["n"] += 1
            if FIRED["n"] > CAP:
                STOP.set()
        fn = PARSE_SUBMIT.get("fn")
        if fn is not None:
            fn(row, resp)          # body drained by parser pool
            return None
        chars, events, text, raw = parse_op_stream(resp)   # sync fallback (gates)
        row["chars"] = chars
        row["events"] = events
        row["head"] = (text or "")[:80]
        row["tail"] = (text or "")[-80:]
        row["via"] = "textPrompt" if chars > 0 else "none"
        if chars <= 0:
            row["raw_head"] = (raw or "")[:2000]
        return row
    except Exception as e:
        row["lat"] = round(now() - t_call, 3)
        if isinstance(e, ClientError):
            code = (e.response.get("Error") or {}).get("Code", "ClientError")
            msg = (e.response.get("Error") or {}).get("Message", "")[:220]
            row["err"] = code + ": " + msg
            if code in ("ThrottlingException", "TooManyRequestsException"):
                row["status"] = 429
            elif code in ("ModelStreamErrorException", "InternalServerException",
                          "ServiceUnavailableException", "ModelTimeoutException",
                          "ModelNotReadyException"):
                row["status"] = "ISE"
            elif code in ("ValidationException", "AccessDeniedException",
                          "ResourceNotFoundException", "UnrecognizedClientException",
                          "InvalidSignatureException", "SerializationException"):
                row["status"] = 403 if "AccessDenied" in code else 400
            else:
                row["status"] = "ERR"
            row["head"] = code
        elif isinstance(e, OpStreamErr):
            row["status"] = "ISE"
            row["events"] = e.events
            row["raw_head"] = (e.raw or "")[:2000]
            row["err"] = "OpStreamErr(%s) events=%d %s" % (str(e)[:120], e.events, e.raw[:200])
        else:
            msg = str(e)
            m = re.search(r"StatusCode: (\d+)", msg)
            row["status"] = int(m.group(1)) if m else "EXC"
            if row["status"] in (0, "EXC") and ("EndpointConnection" in msg or "ConnectTimeout" in msg or "ReadTimeout" in msg or "ConnectionClosed" in msg):
                row["status"] = "ISE"
            if "Throttling" in msg or "Too many requests" in msg:
                row["status"] = 429
            row["err"] = type(e).__name__ + ":" + msg[:300]
            rq = re.search(r"RequestId: ([0-9a-fA-F-]{8,})", msg)
            if rq:
                row["reqid"] = rq.group(1)
        with LOCK:
            FIRED["n"] += 1
            if FIRED["n"] > CAP:
                STOP.set()
        return row


# ================= INLINEQ: InvokeInlineAgent hook =================
IA_INSTRUCTION = ("You are a benchmark probe. The user message contains a nonce. "
                  "Reply with exactly one short sentence that includes the nonce verbatim. "
                  "Do not use any tools and do not ask questions.")
IA_MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2",
             "amazon.nova-pro-v1:0", "amazon.nova-lite-v1:0", "amazon.nova-micro-v1:0",
             "anthropic.claude-3-5-haiku-20241022-v1:0",
             "anthropic.claude-3-haiku-20240307-v1:0"]
IA_EXC_KEYS = ("accessDeniedException", "badGatewayException", "conflictException",
               "dependencyFailedException", "internalServerException",
               "resourceNotFoundException", "serviceQuotaExceededException",
               "throttlingException", "validationException")
TERM_MARK = "Session is terminated"


def _iter_stream(stream):
    if stream is None:
        return
    if isinstance(stream, (bytes, bytearray)):
        return
    if hasattr(stream, "iter_events"):
        for ev in stream.iter_events():
            yield ev
        return
    if hasattr(stream, "__iter__"):
        for ev in stream:
            yield ev


def _ia_extract_text(ev):
    if not isinstance(ev, dict):
        return ""
    if "chunk" in ev and isinstance(ev["chunk"], dict):
        b = ev["chunk"].get("bytes")
        if isinstance(b, (bytes, bytearray)):
            return bytes(b).decode("utf-8", "replace")
    if isinstance(ev.get("bytes"), (bytes, bytearray)):
        return bytes(ev["bytes"]).decode("utf-8", "replace")
    c = ev.get("completion")
    if isinstance(c, dict):
        ch = c.get("chunk")
        if isinstance(ch, dict):
            b = ch.get("bytes")
            if isinstance(b, (bytes, bytearray)):
                return bytes(b).decode("utf-8", "replace")
            t = ch.get("text")
            if isinstance(t, str):
                return t
        if isinstance(ch, (bytes, bytearray)):
            return bytes(ch).decode("utf-8", "replace")
        if isinstance(ch, str):
            return ch
        t = c.get("text")
        if isinstance(t, str):
            return t
    try:
        s = _longest_str(ev)
        if isinstance(s, str) and len(s) <= 8000:
            return s
    except Exception:
        pass
    return ""


def parse_ia_stream(resp, nonce):
    chars = 0; events = 0; parts = []; raws = []; stream_errs = []; kinds = {}
    session_id = ""
    try:
        stream = resp.get("completion")
        if stream is None:
            stream = resp.get("stream") or resp.get("body")
        for ev in _iter_stream(stream):
            events += 1
            if isinstance(ev, dict):
                for k in ev.keys():
                    if k == "ResponseMetadata":
                        continue
                    kinds[k] = kinds.get(k, 0) + 1
                    if k.endswith("Exception") or k.endswith("exception"):
                        raws.append("%s:%s" % (k, str(ev.get(k))[:400]))
                if isinstance(ev.get("sessionId"), str):
                    session_id = ev["sessionId"]
            t = _ia_extract_text(ev)
            if t:
                parts.append(t); chars += len(t)
            elif len(raws) < 8:
                raws.append(json.dumps(ev, default=str)[:600])
    except Exception as e:
        stream_errs.append("%s:%s" % (type(e).__name__, str(e)[:200]))
    text = "".join(parts)
    return {"chars": chars, "events": events, "text": text, "text_head": text[:120],
            "text_tail": text[-120:], "term": (TERM_MARK in text),
            "nonce_ok": (nonce in text), "kinds": kinds, "session_id": session_id,
            "raws": raws[:8], "stream_errs": stream_errs}


def fire_ia(acct, region, model, nonce, extra=None):
    import boto3
    from botocore.config import Config
    t_call = now()
    row = {"ts": iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "action": "IA", "model": model, "nonce": nonce, "status": 0, "chars": 0,
           "events": 0, "lat": None, "err": "", "reqid": "", "head": "", "tail": "",
           "term": False, "nonce_ok": False, "kinds": {}, "session_id": "",
           "raw_head": "", "http": 0}
    if extra:
        row.update(extra)
    try:
        cl = mk_client(acct, region)
        kwargs = dict(
            inputText="Nonce: %s. Reply in one short sentence with the nonce." % nonce,
            instruction=IA_INSTRUCTION, foundationModel=model,
            agentName="ia-%s" % nonce.lower(), sessionId="s-%s" % nonce.lower(),
            endSession=False, enableTrace=False)
        resp = cl.invoke_inline_agent(**kwargs)
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId") or ""
        row["lat"] = round(now() - t_call, 3)
        pa = parse_ia_stream(resp, nonce)
        row.update({"status": 200, "http": 200, "chars": pa["chars"], "events": pa["events"],
                    "head": pa["text_head"], "tail": pa["text_tail"], "term": pa["term"],
                    "nonce_ok": pa["nonce_ok"], "kinds": pa["kinds"],
                    "session_id": pa["session_id"]})
        if pa["raws"] and pa["chars"] == 0:
            row["raw_head"] = " | ".join(pa["raws"])[:800]
        if pa["stream_errs"]:
            row["err"] = "; ".join(pa["stream_errs"])[:400]
    except Exception as e:
        row["lat"] = round(now() - t_call, 3)
        status = 0; code = ""; msg = ""
        try:
            from botocore.exceptions import ClientError
            is_ce = isinstance(e, ClientError)
        except Exception:
            is_ce = False
        if is_ce:
            md = e.response.get("ResponseMetadata") or {}
            status = int(md.get("HTTPStatusCode") or 0)
            row["reqid"] = md.get("RequestId") or ""
            er = e.response.get("Error") or {}
            code = str(er.get("Code") or "")
            msg = str(er.get("Message") or "")
        else:
            msg = str(e)
            import re as _re
            m = _re.search(r"StatusCode: (\d+)", msg)
            status = int(m.group(1)) if m else 0
        row["status"] = status; row["http"] = status
        row["err"] = ("%s: %s" % (code, msg))[:500]
        lc = (code + " " + msg).lower()
        if code in ("ThrottlingException", "TooManyRequestsException") or "throttl" in lc:
            row["status"] = 429
        elif "internalserver" in lc:
            row["status"] = "ISE"
    with LOCK:
        FIRED["n"] += 1
        if FIRED["n"] > CAP:
            STOP.set()
    return row
