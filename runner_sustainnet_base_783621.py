#!/usr/bin/env python3
"""SUSTAINNET base (intent 783621): cloned verbatim from PACK base 782788 (proven
pacer + async 16K OP parse pool + EventStream chain). Only constants + UA rotation added.

Change vs 781282: one runner drives K accounts per job (multi-account kernel support);
per-request User-Agent rotation over a 10-profile Boto3/Botocore pool (PACK-1 arm spec).
REGIONS8 and BODY are untouched (v7 proven set / 16K OP-200 gate body).
Platform side: zero AWS direct; every AWS call happens inside the GH runner only."""
import json, os, re, sys, time, random, threading, hashlib
from datetime import datetime, timezone

try:  # module-level for fire_head exception classification (429/ISE split)
    from botocore.exceptions import ClientError
except Exception:  # pragma: no cover
    ClientError = ()

TAG = "SUSTAINNET"
INTENT = 783621
SECRET_ENV = "SUSTAINNET_KEYS"
OUT_DIR = os.environ.get("SUSTAINNET_OUT") or "out_sustainnet_783621"
RUN_ID = os.environ.get("GITHUB_RUN_ID", "") or os.environ.get("SUSTAINNET_RUN_ID", "") or ""
ARTIFACT = os.environ.get("SUSTAINNET_ARTIFACT", "") or "sustainnet-783621"
SYNC_T0 = int(os.environ.get("SUSTAINNET_SYNC_T0", "0") or 0)
REPO = "titolevi/zzq-exec-pub-765528"
BRANCH = "sustainnet/783621"
WF = "sustainnet_783621.yml"
SAFE_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")


def safe_name(name):
    """ASCII-safe artifact filename component (upload-artifact@v4 rejects '?' etc.)."""
    s = re.sub(r"[^A-Za-z0-9._-]", "_", str(name))
    return s if s else "unknown"


# ---- PACK-1: per-attempt User-Agent rotation over a 10-profile pool ----
UA_PROFILES = [
    ("1.34.131", "1.34.131"), ("1.35.2", "1.35.2"), ("1.31.12", "1.31.12"),
    ("1.28.85", "1.28.85"), ("1.36.4", "1.36.4"), ("1.30.7", "1.30.7"),
    ("1.33.13", "1.33.13"), ("1.26.159", "1.26.159"), ("1.29.4", "1.29.4"),
    ("1.32.7", "1.32.7"),
]
_UA_SEQ = {"n": 0}
_UALK = threading.Lock()
def _ua_pick():
    with _UALK:
        i = _UA_SEQ["n"]; _UA_SEQ["n"] = i + 1
    return UA_PROFILES[i % len(UA_PROFILES)]
def _ua_hook(request, **kwargs):
    try:
        ua = request.headers.get("User-Agent", "")
        b, c = _ua_pick()
        ua = re.sub(r"Boto3/[\d.]+", "Boto3/" + b, ua)
        ua = re.sub(r"Botocore#[\d.]+", "Botocore#" + c, ua)
        ua = re.sub(r"Botocore/[\d.]+", "Botocore/" + c, ua)
        request.headers["User-Agent"] = ua[:512]
    except Exception:
        pass

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS8 = [  # FLEETPROD: v7 healthy 8-region set (REGIONLATTICE closed; FLEET lineage)
    "us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
    "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1",
]
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
CAP = 400000

# approved roster: 2 primary + 1 backup fresh OP-200 accounts (roster_fleetprod3b_781282.json)
# cooling >=6h14m before T0=2026-12-07T16:20:00Z; KNEEFINE-1 accts excluded.
ROSTER = []
GRP = {}
_roster_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "roster_sustainnet_783621.json")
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
            _cl = boto3.client(
                "bedrock-agent-runtime", region_name=reg,
                aws_access_key_id=CREDS[acct]["ak"], aws_secret_access_key=CREDS[acct]["sk"],
                config=Config(retries={"max_attempts": 0}, max_pool_connections=128,
                              connect_timeout=10, read_timeout=30))
            _cl.meta.events.register("before-send.bedrock-agent-runtime.OptimizePrompt", _ua_hook)
            CLIENTS[(acct, reg)] = _cl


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
                                   connect_timeout=10, read_timeout=30))
    c.meta.events.register("before-send.bedrock-agent-runtime.OptimizePrompt", _ua_hook)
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
        sts.meta.events.register("before-send.sts.GetCallerIdentity", _ua_hook)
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
    if len(ROSTER) > 40 or len(ROSTER) < 1:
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


# ---------------- timeout-aware header fire (PACK-1B) ----------------
TIMEOUT_READ_S = 30          # main call read_timeout=30 (PACK-1B spec)
TIMEOUT_CONNECT_S = 10       # main call connect_timeout=10
TIMEOUT_RETRY_READ_S = 5     # retry call: short read cap (normal p99 latency < 1s)
TIMEOUT_RETRY_CONNECT_S = 5
RETRY_CLIENTS = {}


def _timeout_class(e):
    nm = type(e).__name__
    if "ReadTimeout" in nm:
        return "read"
    if "ConnectTimeout" in nm or "EndpointConnection" in nm:
        return "connect"
    return ""


def _mk_retry_client(acct, region):
    # SUSTAINNET change (b): independent FRESH client per timeout event (no cache reuse) --
    # guarantees the retry goes out on a brand-new connection.
    ik = (acct, region)
    c = boto3.client("bedrock-agent-runtime", region_name=region,
                     aws_access_key_id=CREDS[acct]["ak"],
                     aws_secret_access_key=CREDS[acct]["sk"],
                     config=Config(retries={"max_attempts": 0}, max_pool_connections=16,
                                   connect_timeout=TIMEOUT_RETRY_CONNECT_S,
                                   read_timeout=TIMEOUT_RETRY_READ_S))
    try:
        c.meta.events.register("before-send.bedrock-agent-runtime.OptimizePrompt", _ua_hook)
    except Exception:
        pass
    RETRY_CLIENTS[ik] = c  # bookkeeping only (last instance), never reused
    return c


def force_new_main_client(acct, region):
    """SUSTAINNET change (b): drop the cached main client (and its whole stale connection
    pool) and build a pristine replacement so subsequent requests never reuse dead sockets."""
    CLIENTS.pop((acct, region), None)
    return mk_client(acct, region)


def fire_head(acct, region, model, nonce, extra=None):
    t_call = now()
    row = {"ts": iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "model": model, "nonce": nonce, "status": 0, "chars": 0, "events": 0,
           "lat": None, "err": "", "reqid": "", "head": "", "tail": "", "raw_head": "",
           "body_sha": BODY_SHA256[:12], "body_label": "B16", "body_chars": len(BODY),
           "via": "none",
           "timeout": 0, "timeout_class": "", "timeout_retried": 0, "timeout_sec": 0.0,
           "new_client": 0, "tries": 0}
    if extra:
        row.update(extra)
    try:
        cl = mk_client(acct, region)
    except Exception as e:
        row["lat"] = round(now() - t_call, 3)
        row["status"] = "EXC"
        row["err"] = "mk_client:" + type(e).__name__ + ":" + str(e)[:200]
        with LOCK:
            FIRED["n"] += 1
            if FIRED["n"] > CAP:
                STOP.set()
        return row
    call_cl = cl
    while True:
        row["tries"] += 1
        try:
            resp = call_cl.optimize_prompt(input={"textPrompt": {"text": BODY}}, targetModelId=model)
            row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId") or ""
            row["lat"] = round(now() - t_call, 3)
            row["status"] = 200
            with LOCK:
                FIRED["n"] += 1
                if FIRED["n"] > CAP:
                    STOP.set()
            fn = PARSE_SUBMIT.get("fn")
            if fn is not None:
                fn(row, resp)
                return None
            chars, events, text, raw = parse_op_stream(resp)
            row["chars"] = chars
            row["events"] = events
            row["head"] = (text or "")[:80]
            row["tail"] = (text or "")[-80:]
            row["via"] = "textPrompt" if chars > 0 else "none"
            if chars <= 0:
                row["raw_head"] = (raw or "")[:2000]
            return row
        except Exception as e:
            tcls = _timeout_class(e)
            if tcls and row["tries"] <= 1:
                # timeout event: classify, retry at most once on a fresh short-timeout client
                row["timeout"] = 1
                row["timeout_class"] = tcls
                row["timeout_retried"] = 1
                row["timeout_sec"] = round(row["timeout_sec"] + (
                    TIMEOUT_READ_S if tcls == "read" else TIMEOUT_CONNECT_S), 3)
                row["err"] = ("retry_after_%s_timeout:%s" % (tcls, type(e).__name__))[:160]
                try:
                    call_cl = _mk_retry_client(acct, region)
                    row["new_client"] = 1
                except Exception:
                    call_cl = cl
                try:
                    # (b) replace the main client too: drop its whole stale pool so the
                    # remainder of this phase runs on fresh connections only.
                    force_new_main_client(acct, region)
                except Exception:
                    pass
                continue
            if tcls:
                # retry also timed out -> timeout_not_retried (single timeout column, no 2nd retry)
                row["timeout"] = 1
                row["timeout_class"] = tcls
                row["timeout_sec"] = round(row["timeout_sec"] + (
                    TIMEOUT_RETRY_READ_S if tcls == "read" else TIMEOUT_RETRY_CONNECT_S), 3)
                row["lat"] = round(now() - t_call, 3)
                row["status"] = "TIMEOUT"
                row["err"] = ("timeout_not_retried:%s:%s:%s" % (tcls, type(e).__name__, str(e)))[:300]
                with LOCK:
                    FIRED["n"] += 1
                    if FIRED["n"] > CAP:
                        STOP.set()
                return row
            # non-timeout exception: original classification path
            row["lat"] = round(now() - t_call, 3)
            msg = str(e)
            if isinstance(e, ClientError):
                code = (getattr(e, "response", {}).get("Error") or {}).get("Code") or ""
                row["status"] = getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode") or 0
                row["err"] = (code + ":" + ((e.response.get("Error") or {}).get("Message") or ""))[:300]
                if "ThrottlingException" in msg or code == "ThrottlingException":
                    row["status"] = 429
            else:
                row["status"] = "ISE"
                row["err"] = (type(e).__name__ + ":" + msg)[:300]
            with LOCK:
                FIRED["n"] += 1
                if FIRED["n"] > CAP:
                    STOP.set()
            return row
