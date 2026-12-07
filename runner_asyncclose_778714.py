#!/usr/bin/env python3
"""B2-ASYNC-CLOSE-1 runner (intent 778714) — StartAsyncInvoke formal close-out.

Device fixes vs prior arms:
  * async client = boto3.client('bedrock-runtime')  (CAPSCREEN used 'bedrock-agent-runtime' -> zero AWS async calls)
  * per-attempt JSONL emit (PRODCHAIN-4 v4 discipline): every S0/S0.5 retry/async attempt is a row,
    failures included -> no observability holes.
  * S0.5 OP-200 16K smoke staggered per account (T0 + idx*45s), first-try 429 -> backoff 15/30/60s <=3
    (RATEAXIS-2 same-instant self-crowding lesson #778629).

Modes: preflight | selftest | dryfire | wait | fire
Env: ASYNCCLOSE_KEYS (sealed JSON), ASYNCCLOSE_T0 (epoch), ASYNCCLOSE_STAGGER,
     ASYNCCLOSE_REGION, ASYNCCLOSE_MODEL, ASYNCCLOSE_MODEL2
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out_asyncclose_778714")
TAG = "asyncclose"
INTENT = 778714

REGION = os.environ.get("ASYNCCLOSE_REGION", "us-east-1")
MODEL = os.environ.get("ASYNCCLOSE_MODEL", "anthropic.claude-opus-5-5")
MODEL2 = os.environ.get("ASYNCCLOSE_MODEL2", "anthropic.claude-fable-5-2")
STAGGER = float(os.environ.get("ASYNCCLOSE_STAGGER", "45") or 45)
ASYNC_SERVICE = "bedrock-runtime"          # MUST be bedrock-runtime (not -agent-runtime)
OP_SERVICE = "bedrock-agent-runtime"       # OptimizePrompt lives here

INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
FILL = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
        "incididunt ut labore et dolore magna aliqua. ")


def build_prompt(size=16000):
    need = size - len(INSTR)
    reps = need // len(FILL) + 1
    return INSTR + (FILL * reps)[:need]


BODY16 = build_prompt(16000)
BODY_SHA12 = hashlib.sha256(BODY16.encode()).hexdigest()[:12]
EXPECT_BODY_SHA12 = "8119a90a5e84"


def iso(t=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t or time.time()))


def nonce():
    return "%08x%08x" % (int(time.time() * 1000) & 0xFFFFFFFF, os.getpid() & 0xFFFFFFFF)


def err_of(e):
    resp = getattr(e, "response", None) or {}
    er = resp.get("Error") or {}
    meta = resp.get("ResponseMetadata") or {}
    return {"code": er.get("Code") or type(e).__name__,
            "message": (er.get("Message") or str(e))[:400],
            "http": meta.get("HTTPStatusCode")}


def load_keys():
    raw = os.environ.get("ASYNCCLOSE_KEYS") or ""
    if not raw:
        p = os.path.join(HERE, "sealed_asyncclose_778714.json")
        if os.path.exists(p):
            raw = open(p).read()
    d = json.loads(raw or "{}")
    return d.get("creds") or []


def t0_epoch():
    return float(os.environ.get("ASYNCCLOSE_T0", "0") or 0)


# ---------------- client factory ----------------
def mk(service, c, read_timeout=60):
    import boto3
    from botocore.config import Config
    return boto3.client(
        service, region_name=REGION,
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                      connect_timeout=10, read_timeout=read_timeout))


def prod_factory(c):
    return {"sts": mk("sts", c, 20), "op": mk(OP_SERVICE, c, 90),
            "runtime": mk(ASYNC_SERVICE, c, 60), "s3": mk("s3", c, 20)}


# ---------------- stream parsing (OptimizePrompt) ----------------
class OpStreamErr(Exception):
    def __init__(self, kind, raw, chars, events):
        super().__init__(kind)
        self.kind, self.raw, self.chars, self.events = kind, raw, chars, events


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


def _longest_str(o, best=None):
    best = [None]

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


def parse_op_stream(resp):
    chars, events, parts, raws = 0, 0, [], []
    for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
        events += 1
        if not isinstance(ev, dict):
            if len(raws) < 4:
                raws.append(repr(ev)[:600])
            continue
        if len(raws) < 4:
            raws.append(repr(ev)[:600])
        keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
        if [k for k in keys if k.endswith("Exception") or k.endswith("exception")]:
            raise OpStreamErr("err_event:" + ",".join(keys), "".join(raws)[:2000], chars, events)
        ev2 = ev.get("optimizedPromptEvent")
        if isinstance(ev2, dict):
            t = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text")
            if isinstance(t, str) and t:
                chars += len(t)
                parts.append(t)
                continue
        t2 = _longest_str(ev)
        if isinstance(t2, str) and len(t2) >= 20:
            chars += len(t2)
            parts.append(t2)
    text = "".join(parts)
    return chars, events, text, "".join(raws)[:2000]


# ---------------- per-account worker ----------------
def emit(acct, row, lock=None, fh=None):
    row = dict(row)
    row.setdefault("ts", iso())
    row.setdefault("t_epoch", round(time.time(), 3))
    row["acct"] = acct
    os.makedirs(OUT, exist_ok=True)
    line = json.dumps(row, ensure_ascii=False)
    p = os.path.join(OUT, "rows_%s.jsonl" % acct)
    if fh is not None:
        fh.write(line + "\n")
        fh.flush()
    else:
        with open(p, "a") as f:
            f.write(line + "\n")


def s0(c, clients):
    try:
        r = clients["sts"].get_caller_identity()
        return {"ok": r.get("Account") == c["acct"], "Account": r.get("Account"),
                "Arn": r.get("Arn"), "err": None}
    except Exception as e:
        return {"ok": False, "Account": None, "Arn": None, "err": err_of(e)}


def op_smoke(c, clients):
    """S0.5 OP-200 16K smoke, 429-retry 15/30/60 <=3. Returns (result, attempts)."""
    attempts = []
    delays = [15, 30, 60]
    for i in range(4):
        n = nonce()
        row = {"phase": "S0.5_OP", "attempt": i + 1, "nonce": n, "model": MODEL,
               "status": None, "chars": 0, "via": "none", "err": None,
               "body_sha12": BODY_SHA12, "t_rel_T0": round(time.time() - t0_epoch(), 3)}
        try:
            resp = clients["op"].optimize_prompt(
                input={"textPrompt": {"text": "Nonce: %s\n\n%s" % (n, BODY16)}},
                targetModelId=MODEL)
            row["status"] = 200
            chars, events, text, raw = parse_op_stream(resp)
            row.update({"chars": chars, "events": events, "via": "textPrompt" if chars > 0 else "none",
                        "head": (text or "")[:80]})
            if chars <= 0:
                row["raw_head"] = (raw or "")[:600]
        except OpStreamErr as e:
            row.update({"status": 200, "stream_err": e.kind, "events": e.events, "chars": e.chars})
        except Exception as e:
            row["err"] = err_of(e)
        attempts.append(row)
        emit(c["acct"], row)
        if row["status"] == 200 and row["chars"] > 0:
            return {"ok": True, "chars": row["chars"], "err": None}, attempts
        # retry only on throttling / 429
        code = ((row.get("err") or {}).get("code") or "")
        http = ((row.get("err") or {}).get("http") or 0)
        if code in ("ThrottlingException", "TooManyRequestsException") or http == 429:
            if i < 3:
                time.sleep(delays[i])
                continue
        return {"ok": False, "chars": 0, "err": row.get("err") or {"code": "EMPTY"}}, attempts
    return {"ok": False, "chars": 0, "err": {"code": "RETRY_EXHAUSTED"}}, attempts


def extract_text_chars(raw_bytes):
    """Best-effort real text length from the async output object."""
    s = raw_bytes.decode("utf-8", "replace")
    try:
        o = json.loads(s)
    except Exception:
        return 0, len(s)
    buf = []

    def walk(v):
        if isinstance(v, dict):
            for k, vv in v.items():
                if k in ("text", "completion", "outputText", "generation") and isinstance(vv, str):
                    buf.append(vv)
                else:
                    walk(vv)
        elif isinstance(v, list):
            for vv in v:
                walk(vv)
    walk(o)
    return (sum(len(x) for x in buf), len(s))


def fire_async_once(c, clients, model, bucket, no_sink):
    n = nonce()
    row = {"phase": "B_ASYNC", "nonce": n, "model": model,
           "region": REGION, "bucket": bucket, "no_sink": bool(no_sink),
           "submit_status": None, "submit_err": None, "err_kind": None, "err_code": None,
           "gate_code": None, "invocation_arn": "", "poll": None,
           "output_raw_len": None, "output_chars": None, "read_err": None,
           "body_sha12": BODY_SHA12, "t_rel_T0": round(time.time() - t0_epoch(), 3)}
    body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 256,
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "Nonce: %s. Reply with one short sentence containing this nonce.\n\n%s"
                 % (n, BODY16)}]}]}
    s3uri = "s3://%s/%s/%s/%s/" % (bucket or ("asyncclose-nosink-" + c["acct"]),
                                   TAG, c["acct"], n)
    row["s3uri"] = s3uri
    try:
        r = clients["runtime"].start_async_invoke(
            modelId=model, modelInput=body,
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": s3uri}})
        row["submit_status"] = 200
        arn = r.get("invocationArn") or r.get("invocationARN") or ""
        row["invocation_arn"] = arn
        last = None
        deadline = time.time() + 300
        while arn and time.time() < deadline:
            try:
                g = clients["runtime"].get_async_invoke(invocationArn=arn)
                last = {"status": g.get("status"),
                        "failureMessage": (g.get("failureMessage") or "")[:300],
                        "outputDataConfig": g.get("outputDataConfig")}
            except Exception as e:
                last = {"status": "POLL_ERR", "err": err_of(e)}
            if last.get("status") in ("Completed", "Failed", "Stopped"):
                break
            time.sleep(15)
        row["poll"] = last
        if last and last.get("status") == "Completed":
            uri = (((last.get("outputDataConfig") or {}).get("s3OutputDataConfig") or {}).get("s3Uri")
                   or s3uri)
            raw_len, text_chars = 0, 0
            try:
                pre = uri.split("s3://", 1)[-1]
                bkt, pfx = pre.split("/", 1)
                objs = (clients["s3"].list_objects_v2(Bucket=bkt, Prefix=pfx).get("Contents") or [])
                objs.sort(key=lambda x: x.get("Size") or 0, reverse=True)
                for o in objs[:3]:
                    g = clients["s3"].get_object(Bucket=bkt, Key=o["Key"])
                    raw = g["Body"].read(200000)
                    tc, rl = extract_text_chars(raw)
                    raw_len, text_chars = max(raw_len, rl), max(text_chars, tc)
                    if raw_len > 0:
                        break
            except Exception as e:
                row["read_err"] = err_of(e)
            row["output_raw_len"] = raw_len
            row["output_chars"] = text_chars if text_chars > 0 else (raw_len if raw_len > 0 else 0)
        elif last and last.get("status") in ("Failed", "Stopped"):
            pass
    except Exception as e:
        eo = err_of(e)
        row["submit_err"] = eo
        row["err_code"] = eo["code"]
        import judge_asyncclose_778714 as J
        kind, gate = J.classify_submit_error(eo["code"], eo["message"])
        row["err_kind"], row["gate_code"] = kind, gate
    return row


def fire_async_account(c, clients):
    """Both models: opus first; on any submit error also fable (record both raw)."""
    buckets, s3_err = [], None
    try:
        r = clients["s3"].list_buckets()
        buckets = [b.get("Name") for b in (r.get("Buckets") or []) if b.get("Name")]
    except Exception as e:
        s3_err = err_of(e)
    bucket = None
    for b in buckets:
        if c["acct"] in b:
            bucket = b
            break
    if not bucket and buckets:
        bucket = sorted(buckets)[0]
    no_sink = bucket is None
    attempts = []
    a1 = fire_async_once(c, clients, MODEL, bucket, no_sink)
    a1["buckets_n"] = len(buckets)
    a1["s3_err"] = s3_err
    attempts.append(a1)
    emit(c["acct"], a1)
    if a1.get("submit_status") != 200:
        a2 = fire_async_once(c, clients, MODEL2, bucket, no_sink)
        a2["buckets_n"] = len(buckets)
        a2["s3_err"] = s3_err
        attempts.append(a2)
        emit(c["acct"], a2)
    return {"attempts": attempts}


def run_account(e, idx, factory):
    acct = e["acct"]
    row = {"acct": acct, "idx": idx, "ak_sha12": e.get("ak_sha12"),
           "t_start": iso(), "s0": None, "s05": None, "async": None, "fatal": None}
    try:
        target = t0_epoch() + idx * STAGGER
        left = target - time.time()
        if left > 0:
            time.sleep(left)
        clients = factory(e)
        row["s0"] = s0(e, clients)
        emit(acct, {"phase": "S0_STS", "ok": row["s0"]["ok"],
                    "Account": row["s0"].get("Account"), "err": row["s0"].get("err"),
                    "t_rel_T0": round(time.time() - t0_epoch(), 3)})
        if not row["s0"]["ok"]:
            row["fatal"] = "S0_FAIL"
            return row
        row["s05"], _atts = op_smoke(e, clients)
        if not row["s05"]["ok"]:
            row["fatal"] = "S05_FAIL"
            return row
        row["async"] = fire_async_account(e, clients)
    except Exception as e2:
        row["fatal"] = "EXC:" + repr(e2)[:200]
        row["trace"] = traceback.format_exc()[-1200:]
    return row


def mode_fire():
    creds = load_keys()
    if not creds:
        print("FIRE_FAIL no creds")
        return 2
    os.makedirs(OUT, exist_ok=True)
    results, lock = {}, threading.Lock()
    threads = []
    for idx, e in enumerate(creds):
        def _run(e=e, idx=idx):
            r = run_account(e, idx, prod_factory)
            with lock:
                results[e["acct"]] = r
                with open(os.path.join(OUT, "rows_%s.json" % e["acct"]), "w") as f:
                    json.dump(r, f, indent=1)
        th = threading.Thread(target=_run, daemon=True)
        th.start()
        threads.append(th)
    deadline = time.time() + 1900
    for th in threads:
        th.join(timeout=max(1.0, deadline - time.time()))
    rows = [results[e["acct"]] for e in creds if e["acct"] in results]
    for e in creds:
        if e["acct"] not in results:
            rows.append({"acct": e["acct"], "ak_sha12": e.get("ak_sha12"), "s0": None,
                         "s05": None, "async": None, "fatal": "THREAD_TIMEOUT"})
    import judge_asyncclose_778714 as J
    verdict, detail = J.judge_global(rows)
    final = {"tag": TAG, "intent": INTENT, "utc": iso(), "region": REGION,
             "t0_epoch": t0_epoch(), "stagger": STAGGER,
             "models": [MODEL, MODEL2], "body_sha12": BODY_SHA12,
             "async_service": ASYNC_SERVICE, "verdict": verdict, "detail": detail,
             "rows": rows}
    with open(os.path.join(OUT, "FINAL_asyncclose_778714.json"), "w") as f:
        json.dump(final, f, indent=1)
    print("FINAL", verdict, json.dumps(detail))
    return 0


def mode_wait():
    t0 = t0_epoch()
    left = t0 - time.time()
    if left <= 0:
        print("T0_REACHED")
        return 0
    time.sleep(min(535.0, left))
    print("WAIT_DONE remaining=%.0fs" % max(0.0, t0 - time.time()))
    return 0


def mode_preflight():
    creds = load_keys()
    errs = []
    if len(creds) < 4:
        errs.append("n_creds=%d < 4" % len(creds))
    for c in creds:
        for k in ("acct", "ak", "sk", "ak_sha12"):
            if not c.get(k):
                errs.append("missing %s for %s" % (k, c.get("acct")))
        if not str(c.get("ak", "")).startswith("AKIA"):
            errs.append("bad ak prefix %s" % c.get("acct"))
    if BODY_SHA12 != EXPECT_BODY_SHA12:
        errs.append("body16 sha12=%s != %s" % (BODY_SHA12, EXPECT_BODY_SHA12))
    if ASYNC_SERVICE != "bedrock-runtime":
        errs.append("async service misconfigured: %s" % ASYNC_SERVICE)
    src = open(os.path.abspath(__file__)).read()
    if 'ASYNC_SERVICE = "bedrock-runtime"' not in src:
        errs.append("ASYNC_SERVICE assignment contaminated")
    env = {"tag": TAG, "intent": INTENT, "utc": iso(), "n_creds": len(creds),
           "body16_chars": len(BODY16), "body_sha12": BODY_SHA12,
           "async_service": ASYNC_SERVICE, "op_service": OP_SERVICE,
           "t0_epoch": t0_epoch(), "stagger": STAGGER, "region": REGION,
           "models": [MODEL, MODEL2], "accts": [c["acct"] for c in creds],
           "ak_sha12": [c["ak_sha12"] for c in creds]}
    try:
        import boto3
        env["boto3"] = boto3.__version__
        import botocore
        env["botocore"] = botocore.__version__
    except Exception as e:
        errs.append("boto3 import: %r" % e)
    os.makedirs(OUT, exist_ok=True)
    json.dump(env, open(os.path.join(OUT, "env_asyncclose_778714.json"), "w"), indent=1)
    if errs:
        print("PREFLIGHT_FAIL " + " | ".join(errs[:10]))
        return 2
    print("PREFLIGHT_OK n=%d body_sha12=%s async_service=%s boto3=%s"
          % (len(creds), BODY_SHA12, ASYNC_SERVICE, env.get("boto3")))
    return 0


# ---------------- dryfire mocks ----------------
class MockBody:
    def __init__(self, b):
        self.b = b

    def read(self, n=200000):
        return self.b[:n]


class MockSTS:
    def __init__(self, c):
        self.c = c

    def get_caller_identity(self):
        return {"Account": self.c["acct"], "Arn": "arn:aws:iam::%s:user/mock" % self.c["acct"]}


class MockOP:
    def __init__(self, mode="ok"):
        self.mode, self.n = mode, 0

    def optimize_prompt(self, **kw):
        self.n += 1
        if self.mode == "throttle2" and self.n <= 2:
            from botocore.exceptions import ClientError
            raise ClientError({"Error": {"Code": "ThrottlingException",
                                         "Message": "Too many requests"}, "ResponseMetadata": {}}, "OptimizePrompt")
        if self.mode == "fail":
            from botocore.exceptions import ClientError
            raise ClientError({"Error": {"Code": "AccessDeniedException", "Message": "mock deny"},
                               "ResponseMetadata": {}}, "OptimizePrompt")
        return {"optimizedPrompt": [{"optimizedPromptEvent": {
            "optimizedPrompt": {"textPrompt": {"text": "Mock optimized text " * 40}}}}]}


class MockRuntime:
    def __init__(self, mode="hit"):
        self.mode, self.poll_n = mode, 0

    def start_async_invoke(self, **kw):
        if self.mode == "gated":
            from botocore.exceptions import ClientError
            raise ClientError({"Error": {"Code": "ValidationException",
                                         "Message": "Operation not allowed"},
                               "ResponseMetadata": {"HTTPStatusCode": 400}}, "StartAsyncInvoke")
        if self.mode == "deny":
            from botocore.exceptions import ClientError
            raise ClientError({"Error": {"Code": "AccessDeniedException", "Message": "mock deny"},
                               "ResponseMetadata": {"HTTPStatusCode": 403}}, "StartAsyncInvoke")
        return {"invocationArn": "arn:aws:bedrock:%s:123:async-invoke/mock" % REGION}

    def get_async_invoke(self, **kw):
        self.poll_n += 1
        return {"status": "Completed", "failureMessage": "",
                "outputDataConfig": {"s3OutputDataConfig": {
                    "s3Uri": "s3://mockbucket/asyncclose/x/"}}}


class MockS3:
    def __init__(self, mode="ok"):
        self.mode = mode

    def list_buckets(self):
        return {"Buckets": [{"Name": "mockbucket"}]}

    def list_objects_v2(self, **kw):
        return {"Contents": [{"Key": "asyncclose/x/out.json", "Size": 64}]}

    def get_object(self, **kw):
        return {"Body": MockBody(json.dumps({"content": [{"text": "Mock async answer nonce"}]}).encode())}


def mock_factory_ok(c):
    return {"sts": MockSTS(c), "op": MockOP("throttle2"), "runtime": MockRuntime("hit"),
            "s3": MockS3()}


def mock_factory_gated(c):
    return {"sts": MockSTS(c), "op": MockOP("ok"), "runtime": MockRuntime("gated"),
            "s3": MockS3()}


def mode_dryfire():
    """Positive: hit path with throttle-retry S0.5. Negative: gated path."""
    global OUT
    creds = load_keys()
    if not creds:
        print("DRYFIRE_FAIL no creds")
        return 2
    errs = []
    sample = creds[:2]
    old_out = OUT
    os.environ["ASYNCCLOSE_T0"] = "0"   # dryfire: no T0 gate, run immediately
    OUT = os.path.join(HERE, "out_dryfire_778714")
    os.makedirs(OUT, exist_ok=True)
    # positive run (2 accounts)
    results = []
    threads = []
    for idx, e in enumerate(sample):
        th = threading.Thread(target=lambda e=e, idx=idx: results.append(run_account(e, idx, mock_factory_ok)))
        th.start()
        threads.append(th)
    for th in threads:
        th.join(60)
    import judge_asyncclose_778714 as J
    v1, d1 = J.judge_global(results)
    if not v1.startswith("ASYNCCLOSE_HIT_"):
        errs.append("positive expected HIT got %s" % v1)
    # negative run (2 accounts) gated
    results2 = []
    threads = []
    for idx, e in enumerate(sample):
        th = threading.Thread(target=lambda e=e, idx=idx: results2.append(run_account(e, idx, mock_factory_gated)))
        th.start()
        threads.append(th)
    for th in threads:
        th.join(60)
    v2, d2 = J.judge_global(results2)
    if not v2.startswith("ASYNCCLOSE_ALL_GATED_"):
        errs.append("negative expected ALL_GATED got %s" % v2)
    # static: async service
    if ASYNC_SERVICE != "bedrock-runtime":
        errs.append("ASYNC_SERVICE=%s" % ASYNC_SERVICE)
    # judge selftest
    okj, checks = J.selftest()
    if not okj:
        errs.append("judge selftest failed")
    print("DRYFIRE_positive=%s %s" % (v1, json.dumps(d1)))
    print("DRYFIRE_negative=%s %s" % (v2, json.dumps(d2)))
    print("DRYFIRE_judge_selftest=%s" % ("OK" if okj else "FAIL"))
    OUT = old_out
    if errs:
        print("DRYFIRE_FAIL " + " | ".join(errs[:8]))
        return 2
    print("DRYFIRE_ALL_PASS")
    return 0


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else os.environ.get("ASYNCCLOSE_MODE", "preflight")).lower()
    modes = {"preflight": mode_preflight, "selftest": lambda: 0 if __import__(
        "judge_asyncclose_778714").selftest()[0] else 1, "dryfire": mode_dryfire,
        "wait": mode_wait, "fire": mode_fire}
    if mode not in modes:
        print("UNKNOWN_MODE " + mode)
        return 2
    rc = modes[mode]()
    if mode == "selftest":
        # selftest = judge six-branch + static async-service assertions
        import judge_asyncclose_778714 as J
        ok, checks = J.selftest()
        for c in checks:
            print(("PASS " if c["ok"] else "FAIL ") + c["name"])
        src = open(os.path.abspath(__file__)).read()
        static_ok = ('ASYNC_SERVICE = "bedrock-runtime"' in src
                     and "start_async_invoke" in src and "get_async_invoke" in src)
        print("STATIC_ASYNC_SERVICE_%s" % ("OK" if static_ok else "FAIL"))
        print("SELFTEST_%s" % ("OK" if (ok and static_ok) else "FAIL"))
        return 0 if (ok and static_ok) else 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
