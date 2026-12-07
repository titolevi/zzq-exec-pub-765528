#!/usr/bin/env python3
"""CAPSCREEN-1 (intent 778528) runner.

Single-region (us-east-1) per-account entitlement screen:
  S0  : sts:GetCallerIdentity, Account must match roster account exactly
  K1  : bedrock-agent-runtime:InvokeInlineAgent (1 call; opus-5-5 -> fable-5-2)
  K2  : bedrock-agent-runtime:StartAsyncInvoke (1 call; opus-5-5 -> fable-5-2)
        outputDataConfig = read-only discovered existing S3 bucket (NO CreateBucket);
        no bucket -> ASYNC_NO_SINK, still record API status.
Judgement moved to judge_capscreen_778528.py (also exercised by selftest).
"""
import hashlib
import io
import json
import os
import sys
import time
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out_capscreen_778528")
T0_DEFAULT = 1796634960  # 2026-12-07T09:16:00Z
OPUS = "anthropic.claude-opus-5-5"
FABLE = "claude-fable-5-2"
REGION = "us-east-1"

INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
BODY = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
        "incididunt ut labore et dolore magna aliqua. ")


def build_prompt(size=16000):
    need = size - len(INSTR)
    reps = need // len(BODY) + 1
    return INSTR + (BODY * reps)[:need]


BODY16 = build_prompt(16000)
BODY16_SHA12 = hashlib.sha256(BODY16.encode()).hexdigest()[:12]
IA_INSTRUCTION = ("You are a concise assistant. Reply with one short sentence that "
                  "contains the nonce given by the user, verbatim.")


def log(*a):
    print(*a, flush=True)


def jdump(path, obj):
    p = os.path.join(OUT, path)
    d = os.path.dirname(p)
    if d:
        os.makedirs(d, exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


def load_secret():
    return json.loads(os.environ["CAPSCREEN_KEYS"])


def t0():
    return int(os.environ.get("CAPSCREEN_T0") or T0_DEFAULT)


def shard_of(creds):
    idx = int(os.environ.get("CAPSCREEN_SHARD", "0"))
    n = int(os.environ.get("CAPSCREEN_SHARDS", "4"))
    return [c for i, c in enumerate(creds) if i % n == idx]


def nonce():
    return uuid.uuid4().hex[:12]


def sha12(s):
    b = s if isinstance(s, bytes) else str(s).encode()
    return hashlib.sha256(b).hexdigest()[:12]


# ---------------- AWS helpers ----------------

def mk(service, c, read_timeout=90):
    import boto3
    from botocore.config import Config
    return boto3.client(
        service, region_name=REGION,
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        config=Config(retries={"max_attempts": 1}, connect_timeout=10,
                      read_timeout=read_timeout))


def err_of(e):
    resp = getattr(e, "response", None) or {}
    er = resp.get("Error") or {}
    meta = resp.get("ResponseMetadata") or {}
    return {"code": er.get("Code") or type(e).__name__,
            "message": (er.get("Message") or str(e))[:400],
            "http": meta.get("HTTPStatusCode")}


def s0(c, clients=None):
    try:
        cl = (clients or {}).get("sts") or mk("sts", c, read_timeout=20)
        r = cl.get_caller_identity()
        return {"ok": r.get("Account") == c["acct"], "Account": r.get("Account"),
                "Arn": r.get("Arn"), "err": None}
    except Exception as e:
        return {"ok": False, "Account": None, "Arn": None, "err": err_of(e)}


def parse_ia_stream(resp, cap=20000):
    parts, events, kinds, errs = [], 0, {}, []
    try:
        for ev in (resp.get("completion") or []):
            events += 1
            for k in ev:
                kinds[k] = kinds.get(k, 0) + 1
            if "chunk" in ev:
                b = (ev["chunk"] or {}).get("bytes") or b""
                t = b.decode("utf-8", "replace") if isinstance(b, (bytes, bytearray)) else str(b)
                parts.append(t)
            elif "returnControl" in ev:
                parts.append("")
    except Exception as e:
        errs.append(str(e)[:200])
    text = "".join(parts)[:cap]
    return {"events": events, "kinds": kinds, "chars": len(text),
            "head": text[:300], "tail": text[-200:], "stream_err": errs}


def fire_ia(c, model, clients=None):
    cl = (clients or {}).get("agent") or mk("bedrock-agent-runtime", c)
    n = nonce()
    kwargs = dict(
        inputText="Nonce: %s. Reply with one short sentence containing this nonce.\n\n%s" % (n, BODY16),
        instruction=IA_INSTRUCTION,
        foundationModel=model,
        agentName=("cs-%s" % n),
        sessionId=("s-%s" % n),
        endSession=False,
        enableTrace=False,
    )
    try:
        r = cl.invoke_inline_agent(**kwargs)
        p = parse_ia_stream(r)
        return {"nonce": n, "model": model, "status": 200, "cls": "IA_HIT" if p["chars"] > 0 else "IA_EMPTY",
                "parse": p, "err": None}
    except Exception as e:
        return {"nonce": n, "model": model, "status": None, "cls": None, "parse": None, "err": err_of(e)}


def fire_async(c, model, clients=None):
    cs = clients or {}
    s3 = cs.get("s3") or mk("s3", c, read_timeout=20)
    buckets, s3_err = [], None
    try:
        r = s3.list_buckets()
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
    n = nonce()
    out = {"nonce": n, "model": model, "buckets_n": len(buckets), "bucket": bucket,
           "no_sink": no_sink, "s3_err": s3_err, "submit_status": None,
           "submit_err": None, "poll": None, "output_chars": None, "cls": None}
    cl = cs.get("agent") or mk("bedrock-agent-runtime", c)
    body = {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": 1024,
        "messages": [{"role": "user", "content": [
            {"type": "text", "text": "Nonce: %s. Reply with a short sentence containing this nonce.\n\n%s" % (n, BODY16)}]}],
    }
    s3uri = "s3://%s/capscreen/%s/%s/" % (bucket or ("capscreen-nosink-" + c["acct"]), c["acct"], n)
    try:
        r = cl.start_async_invoke(modelId=model, modelInput=body,
                                  outputDataConfig={"s3OutputDataConfig": {"s3Uri": s3uri}})
        out["submit_status"] = 200
        arn = r.get("invocationArn") or r.get("invocationARN") or ""
        out["invocation_arn"] = arn
        deadline = time.time() + (300 if not no_sink else 60)
        last = None
        while arn and time.time() < deadline:
            try:
                g = cl.get_async_invoke(invocationArn=arn)
                last = {"status": g.get("status"), "failureMessage": (g.get("failureMessage") or "")[:300],
                        "outputDataConfig": g.get("outputDataConfig")}
            except Exception as e:
                last = {"status": "POLL_ERR", "err": err_of(e)}
            if last.get("status") in ("Completed", "Failed", "Stopped"):
                break
            time.sleep(15)
        out["poll"] = last
        if last and last.get("status") == "Completed":
            uri = (((last.get("outputDataConfig") or {}).get("s3OutputDataConfig") or {}).get("s3Uri") or "")
            chars, read_err = 0, None
            try:
                if isinstance(s3, MockS3):
                    chars = s3.output_chars(uri)
                else:
                    pre = uri.split("s3://", 1)[-1]
                    bkt, pfx = pre.split("/", 1)
                    objs = s3.list_objects_v2(Bucket=bkt, Prefix=pfx).get("Contents") or []
                    objs.sort(key=lambda x: x.get("Size") or 0, reverse=True)
                    for o in objs[:3]:
                        g = s3.get_object(Bucket=bkt, Key=o["Key"])
                        raw = g["Body"].read(200000)
                        chars = max(chars, len(raw.decode("utf-8", "replace")))
                        if chars > 0:
                            break
            except Exception as e:
                read_err = err_of(e)
            out["output_chars"] = chars
            out["read_err"] = read_err
            out["cls"] = "ASYNC_HIT" if chars > 0 else "ASYNC_COMPLETED_NO_READ"
        elif last and last.get("status") in ("Failed", "Stopped"):
            out["cls"] = "ASYNC_FAILED_" + str((last.get("failureMessage") or "unknown")[:60]).replace(" ", "_")
        else:
            out["cls"] = "ASYNC_SUBMITTED_" + str((last or {}).get("status") or "NO_POLL")
        if no_sink:
            out["cls"] = out["cls"] + "_NOSINK"
    except Exception as e:
        out["submit_err"] = err_of(e)
    return out


def classify(exc_or_out, kind):
    """Pure classification (selftest-visible). Returns string class."""
    if kind == "ia":
        if exc_or_out.get("err") is None:
            return "IA_HIT" if (exc_or_out.get("parse") or {}).get("chars", 0) > 0 else "IA_EMPTY"
        e = exc_or_out["err"]
        code, msg, http = e.get("code", ""), (e.get("message") or "").lower(), e.get("http")
        if (http == 403 or "accessdenied" in code.lower() or "accessdenied" in msg) and "maintenance mode" in msg:
            return "IA_MAINT"
        if http == 403 or "AccessDenied" in code:
            return "IA_DENY_" + code
        if http == 400:
            return "IA_" + code
        if http == 429:
            return "IA_THROTTLE"
        return "IA_ERR_" + code
    else:
        if exc_or_out.get("submit_err"):
            e = exc_or_out["submit_err"]
            code, msg, http = e.get("code", ""), (e.get("message") or "").lower(), e.get("http")
            if http == 400 and "operation not allowed" in msg:
                return "ASYNC_GATED_" + code
            if http == 403 or "AccessDenied" in code or "Quarantine" in code:
                return "ASYNC_GATED_" + code
            if http == 400:
                return "ASYNC_" + code
            return "ASYNC_ERR_" + code
        return exc_or_out.get("cls") or "ASYNC_UNKNOWN"


# ---------------- mock (dryfire / selftest) ----------------

class MockSts:
    def __init__(self, acct):
        self.acct = acct
    def get_caller_identity(self):
        return {"Account": self.acct, "Arn": "arn:aws:iam::%s:user/mock" % self.acct, "UserId": "MOCK"}


class MockAgentHit:
    def invoke_inline_agent(self, **kw):
        if kw.get("foundationModel") == OPUS:
            raise MockClientError(400, "ValidationException", "model not supported")
        return {"completion": [{"chunk": {"bytes": b"OK nonce"}}, {"chunk": {"bytes": b"-tail"}}]}
    def start_async_invoke(self, **kw):
        if kw.get("modelId") == OPUS:
            raise MockClientError(400, "ValidationException", "model not supported")
        return {"invocationArn": "arn:mock/capscreen"}
    def get_async_invoke(self, **kw):
        return {"status": "Completed", "outputDataConfig": {"s3OutputDataConfig": {"s3Uri": "s3://mock/capscreen/x/"}}}


class MockAgentGated:
    def invoke_inline_agent(self, **kw):
        raise MockClientError(403, "AccessDeniedException",
                              "Bedrock Agents is in Maintenance Mode. This feature is not available for accounts without prior service usage.")
    def start_async_invoke(self, **kw):
        raise MockClientError(400, "ValidationException", "Operation not allowed")
    def get_async_invoke(self, **kw):
        raise MockClientError(500, "InternalServerException", "unexpected")


class MockS3:
    def list_buckets(self):
        return {"Buckets": [{"Name": "mock-bucket-a"}]}
    def output_chars(self, uri):
        return 1234


class MockClientError(Exception):
    def __init__(self, http, code, msg):
        self.response = {"Error": {"Code": code, "Message": msg},
                         "ResponseMetadata": {"HTTPStatusCode": http}}
        super().__init__(msg)


# ---------------- phases ----------------

def phase_preflight():
    creds = load_secret()["creds"]
    roster = json.load(open(os.path.join(HERE, "roster_capscreen_778528.json")))
    ra = {e["acct"] for e in roster["entries"]}
    ca = {c["acct"] for c in creds}
    mine = [c["acct"] for c in shard_of(creds)]
    ok = (len(creds) == 24 and len(ca) == 24 and ra == ca and len(mine) == 6
          and all(len(c.get("ak", "")) >= 16 and len(c.get("sk", "")) >= 20 for c in creds))
    out = {"ok": ok, "n_creds": len(creds), "n_roster": len(ra), "shard_accounts": mine,
           "body16_sha12": BODY16_SHA12, "t0": t0()}
    jdump("preflight_%s.json" % os.environ.get("CAPSCREEN_SHARD", "0"), out)
    log("PREFLIGHT", "PASS" if ok else "FAIL", "shard_n=%d" % len(mine))
    if not ok:
        raise SystemExit(2)


def selftest():
    checks = []

    def ck(name, cond):
        checks.append({"name": name, "ok": bool(cond)})

    # IA classification
    hit = {"err": None, "parse": {"chars": 10}}
    ck("ia_hit", classify(hit, "ia") == "IA_HIT")
    maint = {"err": {"code": "AccessDeniedException", "message": "Bedrock Agents is in Maintenance Mode. not available for accounts without prior service usage", "http": 403}}
    ck("ia_maint", classify(maint, "ia") == "IA_MAINT")
    deny = {"err": {"code": "AccessDeniedException", "message": "nope", "http": 403}}
    ck("ia_deny", classify(deny, "ia") == "IA_DENY_AccessDeniedException")
    v400 = {"err": {"code": "ValidationException", "message": "x", "http": 400}}
    ck("ia_400", classify(v400, "ia") == "IA_ValidationException")
    # async classification
    ona = {"submit_err": {"code": "ValidationException", "message": "Operation not allowed", "http": 400}}
    ck("async_gated", classify(ona, "async") == "ASYNC_GATED_ValidationException")
    q = {"submit_err": {"code": "AccessDeniedException", "message": "AWSCompromisedKeyQuarantineV2", "http": 403}}
    ck("async_quar", classify(q, "async") == "ASYNC_GATED_AccessDeniedException")
    done = {"cls": "ASYNC_HIT", "submit_err": None}
    ck("async_hit", classify(done, "async") == "ASYNC_HIT")
    # dryfire full path (mock)
    d1 = fire_core([{"acct": "111111111111", "ak": "AKIA" + "X" * 16, "sk": "S" * 40}],
                   clients_factory=lambda c: {"sts": MockSts(c["acct"]), "agent": MockAgentHit(), "s3": MockS3()})
    ck("dry_hit", d1[0]["ia"]["cls"] == "IA_HIT" and d1[0]["async"]["cls"].startswith("ASYNC_HIT"))
    d2 = fire_core([{"acct": "222222222222", "ak": "AKIA" + "Y" * 16, "sk": "T" * 40}],
                   clients_factory=lambda c: {"sts": MockSts(c["acct"]), "agent": MockAgentGated(), "s3": MockS3()})
    ck("dry_gated", d2[0]["ia"]["cls"] == "IA_MAINT" and d2[0]["async"]["cls"] == "ASYNC_GATED_ValidationException")
    g1 = judge_global([summ_of(d1[0]), summ_of(d2[0])])
    ck("judge_mixed", g1["verdict"].startswith("CAPSCREEN_"))
    # device gate
    bad = dict(summ_of(d1[0])); bad["s0_ok"] = False
    g2 = judge_global([bad])
    ck("judge_s0fail", g2["verdict"].startswith("CAPSCREEN_DEVICE") or g2["n_valid"] == 0)
    ok = all(c["ok"] for c in checks)
    jdump("selftest.json", {"ok": ok, "checks": checks, "body16_sha12": BODY16_SHA12})
    log("SELFTEST", "PASS" if ok else "FAIL", "%d/%d" % (sum(c["ok"] for c in checks), len(checks)))
    if not ok:
        raise SystemExit(3)


def fire_core(accounts, clients_factory=None):
    rows = []
    started = time.time()
    for c in accounts:
        row = {"acct": c["acct"], "t": int(time.time()), "t0": t0()}
        try:
            clients = clients_factory(c) if clients_factory else {}
            s = s0(c, clients)
            row["s0"] = s
            if not s["ok"]:
                row["ia"] = {"cls": "IA_SKIPPED_S0FAIL"}
                row["async"] = {"cls": "ASYNC_SKIPPED_S0FAIL"}
                rows.append(row)
                continue
            models = [OPUS]
            ia = fire_ia(c, OPUS, clients)
            ia_cls = classify(ia, "ia")
            if ia_cls.startswith("IA_ValidationException") or ia_cls.startswith("IA_ResourceNotFound"):
                ia2 = fire_ia(c, FABLE, clients)
                if not classify(ia2, "ia").startswith(("IA_ValidationException", "IA_ResourceNotFound")):
                    ia, ia_cls = ia2, classify(ia2, "ia")
            ia["cls"] = ia_cls
            row["ia"] = ia
            if time.time() - started > 2100:
                row["async"] = {"cls": "ASYNC_SKIPPED_TIME"}
                rows.append(row)
                continue
            ao = fire_async(c, OPUS, clients)
            acls = classify(ao, "async")
            if acls.startswith("ASYNC_ValidationException"):
                ao2 = fire_async(c, FABLE, clients)
                acls2 = classify(ao2, "async")
                if not acls2.startswith("ASYNC_ValidationException"):
                    ao, acls = ao2, acls2
            ao["cls"] = acls
            row["async"] = ao
        except Exception as e:
            row["device_err"] = str(e)[:300]
        rows.append(row)
    return rows


def summ_of(row):
    return {"acct": row["acct"], "s0_ok": bool((row.get("s0") or {}).get("ok")),
            "ia_class": ((row.get("ia") or {}).get("cls") or "IA_MISSING"),
            "async_class": ((row.get("async") or {}).get("cls") or "ASYNC_MISSING"),
            "t": row.get("t"), "t0": row.get("t0"), "device_err": row.get("device_err")}


def judge_global(summaries):
    s0 = [s for s in summaries if s["s0_ok"]]
    s0fail = [s for s in summaries if not s["s0_ok"]]
    hits = [s for s in s0 if s["ia_class"] == "IA_HIT" or s["async_class"].startswith("ASYNC_HIT")]
    def gated(s):
        return s["ia_class"] in ("IA_MAINT", "IA_DENY_AccessDeniedException", "IA_ValidationException") \
            and (s["async_class"].startswith(("ASYNC_GATED", "ASYNC_NO_SINK"))
                 or s["async_class"].startswith("ASYNC_ValidationException"))
    g = [s for s in s0 if gated(s)]
    ia_set = sorted({s["ia_class"] for s in s0})
    as_set = sorted({s["async_class"].split("_NOSINK")[0] for s in s0})
    out = {"n_total": len(summaries), "n_valid": len(s0), "n_s0fail": len(s0fail),
           "n_hit": len(hits), "n_gated": len(g), "ia_set": ia_set, "async_set": as_set,
           "hits": [s["acct"] for s in hits],
           "s0fail": [s["acct"] for s in s0fail]}
    if not s0:
        out["verdict"] = "CAPSCREEN_DEVICE_BLOCKED_S0ALLFAIL"
        return out
    if hits:
        which = "both" if any(s["ia_class"] == "IA_HIT" and s["async_class"].startswith("ASYNC_HIT") for s in hits) else \
                ("ia" if any(s["ia_class"] == "IA_HIT" for s in hits) else "async")
        out["verdict"] = "CAPSCREEN_HIT_%d_%s" % (len(hits), which)
        return out
    if len(g) == len(s0):
        ia_code = "MAINT" if ia_set == ["IA_MAINT"] else "MIXED"
        as_code = as_set[0].replace("ASYNC_GATED_", "") if len(as_set) == 1 else "MIXED"
        out["verdict"] = "CAPSCREEN_ALL_GATED_%d_%s_%s" % (len(s0), ia_code, as_code)
        return out
    out["verdict"] = "CAPSCREEN_MIXED_%d_%d_%d" % (len(s0), len(g), len(s0) - len(g))
    return out


def phase_dryfire():
    creds = load_secret()["creds"]
    mine = shard_of(creds)
    rows = fire_core(mine, clients_factory=lambda c: {
        "sts": MockSts(c["acct"]), "agent": MockAgentHit(), "s3": MockS3()})
    g = judge_global([summ_of(r) for r in rows])
    ok = all((r.get("s0") or {}).get("ok") for r in rows) and g["verdict"].startswith("CAPSCREEN_HIT")
    jdump("dryfire_%s.json" % os.environ.get("CAPSCREEN_SHARD", "0"),
          {"ok": ok, "verdict": g["verdict"], "rows": [summ_of(r) for r in rows]})
    log("DRYFIRE", "PASS" if ok else "FAIL", g["verdict"])
    if not ok:
        raise SystemExit(4)


def phase_wait():
    left = t0() - int(time.time())
    if left <= 0:
        log("WAIT", "T0_REACHED")
        return
    s = min(535, left)
    log("WAIT", "sleep=%ds left=%ds" % (s, left))
    time.sleep(max(1, s))
    log("WAIT", "EXIT left_now=%ds" % (t0() - int(time.time())))


def phase_fire():
    while int(time.time()) < t0():
        left = t0() - int(time.time())
        time.sleep(max(1, min(535, left)))
    creds = load_secret()["creds"]
    mine = shard_of(creds)
    rows = fire_core(mine)
    shard = os.environ.get("CAPSCREEN_SHARD", "0")
    for r in rows:
        with open(os.path.join(OUT, "rows_%s.jsonl" % shard), "a", encoding="utf-8") as f:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    g = judge_global([summ_of(r) for r in rows])
    jdump("summary_%s.json" % shard, {"shard": shard, "judge": g,
                                      "rows": [summ_of(r) for r in rows],
                                      "body16_sha12": BODY16_SHA12})
    for r in rows:
        log("ROW", r["acct"], "s0=%s" % (r.get("s0") or {}).get("ok"),
            "ia=%s" % ((r.get("ia") or {}).get("cls")),
            "async=%s" % ((r.get("async") or {}).get("cls")))
    log("JUDGE", g["verdict"])


def main():
    os.makedirs(OUT, exist_ok=True)
    mode = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    {"preflight": phase_preflight, "selftest": selftest, "dryfire": phase_dryfire,
     "wait": phase_wait, "fire": phase_fire}[mode]()


if __name__ == "__main__":
    main()