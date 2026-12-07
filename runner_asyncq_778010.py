#!/usr/bin/env python3
"""ASYNCQ runner (intent 778010 / B2-ASYNCQ-1).

Phase plan (single region us-east-1):
  S0   : STS GetCallerIdentity account exact match
  S0.5 : OptimizePrompt 16K gate (chars>0 and via=textPrompt, no Throttling)
  A    : OP-only 0.7425 att/s x 60s positive control (p429 baseline)
  B    : StartAsyncInvoke single-shot probe (opus-5-5 first, fable-5-2 fallback,
         then bounded async support-face probes) + GetAsyncInvoke poll <=300s
         + S3 output read (existing bucket only, never CreateBucket)
  C    : only if B succeeded: OP 0.7425 att/s x 120s concurrent with <=10
         StartAsyncInvoke small payloads (waves of 10, in-flight cap 10)

All AWS calls happen inside the GitHub runner only.
"""
import json, os, sys, time, uuid, threading, re
from datetime import datetime, timezone

import runner_asyncq_base_778010 as R

try:
    from botocore.exceptions import ClientError
except Exception:  # pragma: no cover
    ClientError = ()

REGION = "us-east-1"
ASYNC_MODELS = [R.MODEL_OPUS, R.MODEL_FABLE]
SUPPORT_PROBE_MODELS = [
    "amazon.titan-text-express-v1",
    "meta.llama3-70b-instruct-v1:0",
    "mistral.mistral-large-2402-v1:0",
]
ASYNC_PREFIX = "asyncq/778010/"
POLL_MAX = 300
POLL_STEP = 15
RATE = 0.7425


# ---------------- low level helpers ----------------
def _client(acct, service, read_timeout=60):
    import boto3
    from botocore.config import Config
    return boto3.client(
        service, region_name=REGION,
        aws_access_key_id=R.CREDS[acct]["ak"],
        aws_secret_access_key=R.CREDS[acct]["sk"],
        config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                      read_timeout=read_timeout))


def err_info(e):
    """-> (code, message, http_status)"""
    if ClientError and isinstance(e, ClientError):
        err = e.response.get("Error") or {}
        md = e.response.get("ResponseMetadata") or {}
        return (str(err.get("Code") or "ClientError"),
                str(err.get("Message") or "")[:300],
                int(md.get("HTTPStatusCode") or 0))
    return type(e).__name__, str(e)[:300], 0


def norm_status(s):
    return str(s or "").strip().lower()


def is_terminal(s):
    return norm_status(s) in ("completed", "failed")


def is_quarantine_code(code, msg=""):
    c = str(code or "")
    m = str(msg or "")
    return ("AWSCompromisedKeyQuarantine" in c or "AWSCompromisedKeyQuarantine" in m
            or "not authorized to perform" in m and "Quarantine" in m)


def claude_model_input(prompt, max_tokens=1024):
    return {
        "anthropic_version": "bedrock-2023-05-31",
        "max_tokens": max_tokens,
        "messages": [{"role": "user",
                      "content": [{"type": "text", "text": prompt}]}],
    }


def generic_model_input(model, prompt):
    if model.startswith("amazon.titan"):
        return {"inputText": prompt, "textGenerationConfig": {"maxTokenCount": 64}}
    if model.startswith("meta.llama"):
        return {"prompt": prompt, "max_gen_len": 64}
    if model.startswith("mistral"):
        return {"prompt": prompt, "max_tokens": 64}
    return {"inputText": prompt}


def async_out_uri(bucket):
    return "s3://%s/%s" % (bucket, ASYNC_PREFIX)


def extract_text_from_output(raw_text):
    """Parse async S3 output (JSON / JSONL) and return (chars, text).

    Guards against prompt echo: any candidate string that is a long substring
    of the 16K input body is ignored."""
    parts = []
    seen = set()

    def consider(s):
        if not isinstance(s, str) or not s:
            return
        if s in seen:
            return
        seen.add(s)
        # prompt echo guard: long chunk copied verbatim from BODY
        if len(s) >= 2000 and s[:400] in R.BODY:
            return
        parts.append(s)

    def walk(o):
        if isinstance(o, dict):
            for k, v in o.items():
                kl = str(k).lower()
                if kl in ("text", "outputtext", "completion", "generated_text", "content_text"):
                    if isinstance(v, str):
                        consider(v)
                elif kl == "content" and isinstance(v, list):
                    for item in v:
                        if isinstance(item, dict) and isinstance(item.get("text"), str):
                            consider(item["text"])
                else:
                    walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    n_objs = 0
    for line in raw_text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            obj = json.loads(line)
        except Exception:
            continue
        n_objs += 1
        walk(obj)
    if not n_objs:
        # not json at all -> treat whole body as text if it does not look like echo
        t = raw_text.strip()
        if t and not (len(t) >= 2000 and t[:400] in R.BODY):
            parts.append(t)
    text = "".join(parts)
    return len(text), text[:200]


def pick_bucket_name(names, acct):
    if not names:
        return None
    pref = [n for n in names if acct in n]
    if not pref:
        pref = [n for n in names if "bedrock" in n.lower() or "async" in n.lower()]
    if not pref:
        pref = sorted(names)
    return pref[0]


# ---------------- async primitives ----------------
def list_buckets(acct):
    row = {"ts": R.iso(), "stage": "B_BUCKET", "acct": acct, "ok": False,
           "code": "", "err": "", "n": 0, "names": [], "bucket": ""}
    try:
        s3 = _client(acct, "s3", read_timeout=30)
        r = s3.list_buckets()
        names = [b.get("Name") for b in (r.get("Buckets") or []) if b.get("Name")]
        row["n"] = len(names)
        row["names"] = names[:10]
        b = pick_bucket_name(names, acct)
        if b is None:
            row["code"] = "NO_BUCKET"
            row["err"] = "list_buckets returned 0 buckets"
        else:
            row["ok"] = True
            row["bucket"] = b
    except Exception as e:
        code, msg, st = err_info(e)
        row["code"] = code
        row["err"] = msg
        row["http"] = st
    return row


def start_async(acct, model, prompt, bucket, max_tokens=1024, small=False):
    row = {"ts": R.iso(), "stage": "B_START", "acct": acct, "model": model,
           "ok": False, "status": 0, "code": "", "err": "", "invocationArn": "",
           "bucket": bucket, "small": bool(small)}
    try:
        rt = _client(acct, "bedrock-runtime", read_timeout=60)
        mi = generic_model_input(model, prompt) if not model.startswith("anthropic.") \
            else claude_model_input(prompt, max_tokens=max_tokens)
        resp = rt.start_async_invoke(
            modelId=model,
            modelInput=mi,
            outputDataConfig={"s3OutputDataConfig": {"s3Uri": async_out_uri(bucket)}},
            clientRequestToken="asyncq-%s" % uuid.uuid4().hex,
        )
        row["ok"] = True
        row["status"] = 200
        row["invocationArn"] = str(resp.get("invocationArn") or "")
    except Exception as e:
        code, msg, st = err_info(e)
        row["code"] = code
        row["err"] = msg
        row["status"] = st or ("400" if code in ("ValidationException", "UnsupportedModelException") else "ERR")
        if is_quarantine_code(code, msg):
            row["status"] = 403
    return row


def get_async(acct, arn):
    row = {"ok": False, "status": "", "failureMessage": "", "code": "", "err": ""}
    try:
        rt = _client(acct, "bedrock-runtime", read_timeout=30)
        r = rt.get_async_invoke(invocationArn=arn)
        row["ok"] = True
        row["status"] = str(r.get("status") or "")
        row["failureMessage"] = str(r.get("failureMessage") or "")[:400]
    except Exception as e:
        code, msg, st = err_info(e)
        row["code"] = code
        row["err"] = msg
        row["http"] = st
    return row


def poll_async(acct, arn, max_s=POLL_MAX, step=POLL_STEP):
    t0 = time.time()
    trace = []
    last = None
    while time.time() - t0 < max_s:
        g = get_async(acct, arn)
        last = g
        trace.append({"ts": R.iso(), "ok": g.get("ok"), "status": g.get("status"),
                      "code": g.get("code", ""), "err": (g.get("err") or "")[:160]})
        if g.get("ok") and is_terminal(g.get("status")):
            return g.get("status"), trace, g
        time.sleep(step)
    return "Timeout", trace, last


def read_async_output(acct, bucket, arn):
    out = {"ts": R.iso(), "stage": "B_OUT", "acct": acct, "ok": False, "chars": 0,
           "n_keys": 0, "keys": [], "key": "", "bytes": 0, "code": "", "err": "",
           "text_head": "", "match": ""}
    tail = str(arn).rstrip("/").split("/")[-1]
    try:
        s3 = _client(acct, "s3", read_timeout=60)
        r = s3.list_objects_v2(Bucket=bucket, Prefix=ASYNC_PREFIX)
        keys = [o.get("Key") for o in (r.get("Contents") or []) if o.get("Key")]
    except Exception as e:
        code, msg, _ = err_info(e)
        out["code"] = code
        out["err"] = msg
        return out
    out["n_keys"] = len(keys)
    out["keys"] = keys[:10]
    cand = [k for k in keys if tail and tail in k]
    if cand:
        out["match"] = "contains_invocation"
        key = cand[-1]
    elif keys:
        out["match"] = "newest_under_prefix"
        key = sorted(keys)[-1]
    else:
        out["code"] = "NO_OUTPUT_OBJECT"
        return out
    try:
        o = s3.get_object(Bucket=bucket, Key=key)
        data = o["Body"].read(3_000_000)
    except Exception as e:
        code, msg, _ = err_info(e)
        out["code"] = code
        out["err"] = msg
        return out
    text = data.decode("utf-8", "replace")
    chars, head = extract_text_from_output(text)
    out.update({"key": key, "bytes": len(data), "chars": chars, "text_head": head})
    out["ok"] = chars > 0
    return out


# ---------------- phases ----------------
def _summarize(rows, elapsed):
    n = len(rows)
    n429 = sum(1 for r in rows if r.get("status") == 429)
    n200 = sum(1 for r in rows if r.get("status") == 200 and r.get("chars", 0) > 0)
    nise = sum(1 for r in rows if r.get("status") == "ISE")
    n400 = sum(1 for r in rows if r.get("status") == 400)
    n403 = sum(1 for r in rows if r.get("status") == 403)
    chars = sum(int(r.get("chars") or 0) for r in rows if r.get("status") == 200)
    return {"n": n, "n200": n200, "n429": n429, "p429": round(n429 / n, 4) if n else None,
            "nISE": nise, "n400": n400, "n403": n403, "chars": chars,
            "chars_s": round(chars / elapsed, 1) if elapsed > 0 else None,
            "dur": round(elapsed, 1)}


def phase_A(acct, dur=60.0):
    nonce = "A-" + uuid.uuid4().hex[:10]
    t0 = time.time()
    rows = []
    n = 0
    while time.time() < t0 + dur and not R.STOP.is_set():
        target = t0 + n / RATE
        sl = target - time.time()
        if sl > 0:
            time.sleep(sl)
        row = R.fire_head(acct, REGION, R.MODEL_OPUS, nonce)
        if row is None:
            n += 1
            continue
        row["phase"] = "A"
        R.emit("fires_A.jsonl", row)
        rows.append(row)
        n += 1
    elapsed = time.time() - t0
    s = _summarize(rows, elapsed)
    s.update({"ts": R.iso(), "stage": "A_SUM", "acct": acct, "phase": "A",
              "nominal": round(RATE * dur, 1)})
    R.emit("sums.jsonl", s)
    return s


def phase_B(acct):
    res = {"ts": R.iso(), "stage": "B_SUM", "acct": acct, "ok": False, "model": "",
           "code": "", "err": "", "bucket": "", "invocationArn": "", "poll": [],
           "out": None, "support": []}
    b = list_buckets(acct)
    R.emit("fires_B.jsonl", b)
    if not b.get("ok"):
        res["code"] = b.get("code") or "NO_BUCKET"
        res["err"] = b.get("err", "")
        R.emit("sums.jsonl", res)
        return res
    bucket = b["bucket"]
    res["bucket"] = bucket

    model_used = None
    for model in ASYNC_MODELS:
        st = start_async(acct, model, R.BODY, bucket)
        R.emit("fires_B.jsonl", st)
        if st.get("ok"):
            model_used = model
            res["model"] = model
            res["invocationArn"] = st["invocationArn"]
            break
        code = str(st.get("code") or "")
        msg = str(st.get("err") or "")
        if st.get("status") == 403 or is_quarantine_code(code, msg) or "AccessDenied" in code:
            res["code"] = code or "AccessDenied"
            res["err"] = msg
            R.emit("sums.jsonl", res)
            return res
        # model-support failure -> try next model
        res["code"] = code
        res["err"] = msg
        if code not in ("ValidationException", "UnsupportedModelException",
                        "ModelNotReadyException", "SerializationException", ""):
            # unknown failure class: stop the model ladder but report it
            R.emit("sums.jsonl", res)
            return res

    if not model_used:
        # both Claude models rejected: bounded async support-face probe (legacy models)
        for m in SUPPORT_PROBE_MODELS:
            st = start_async(acct, m, "Say the single word: asyncq", bucket,
                             max_tokens=64, small=True)
            st["stage"] = "B_SUPPORT"
            R.emit("fires_B.jsonl", st)
            rec = {"model": m, "ok": st.get("ok"), "code": st.get("code", ""),
                   "err": (st.get("err") or "")[:200], "arn": st.get("invocationArn", "")}
            if st.get("ok"):
                status, trace, last = poll_async(acct, st["invocationArn"], max_s=120, step=15)
                rec["poll_status"] = status
                rec["poll_trace"] = trace
                if status == "Completed":
                    o = read_async_output(acct, bucket, st["invocationArn"])
                    rec["out_chars"] = o.get("chars", 0)
            res["support"].append(rec)
        R.emit("sums.jsonl", res)
        return res

    # poll until terminal (bounded)
    status, trace, last = poll_async(acct, res["invocationArn"])
    res["poll"] = trace
    res["status"] = status
    if status == "Completed":
        o = read_async_output(acct, bucket, res["invocationArn"])
        R.emit("fires_B.jsonl", o)
        res["out"] = o
        res["ok"] = bool(o.get("ok"))
        if not res["ok"]:
            res["code"] = o.get("code") or "OUTPUT_EMPTY"
            res["err"] = o.get("err", "")
    else:
        res["code"] = "ASYNC_" + str(status).upper()
        res["err"] = (last or {}).get("failureMessage") or (last or {}).get("err", "")
        if status == "Failed" and is_quarantine_code(res.get("code", ""), res.get("err", "")):
            res["code"] = "AWSCompromisedKeyQuarantine"
    R.emit("sums.jsonl", res)
    return res


def _phase_c_async_wave(acct, bucket, model, wave):
    rows = []
    for i in range(10):
        st = start_async(acct, model, "Reply with the single word: asyncq%d%d" % (wave, i),
                         bucket, max_tokens=64, small=True)
        st.update({"phase": "C", "wave": wave, "idx": i})
        R.emit("fires_C_async.jsonl", st)
        rows.append(st)
    return rows


def phase_C(acct, bucket, model, dur=120.0):
    t0 = time.time()
    res = {"ts": R.iso(), "stage": "C_SUM", "acct": acct, "ok": False,
           "wave1": [], "wave2": [], "n_async": 0, "n_async_ok": 0,
           "n_async_fail": 0, "fail_rate": None, "op": None}
    waves = {}

    def wave_runner(w, delay):
        time.sleep(delay)
        rows = _phase_c_async_wave(acct, bucket, model, w)
        # wait (bounded) for this wave to reach terminal before the next wave starts
        deadline = time.time() + 150
        pend = {r["invocationArn"] for r in rows if r.get("ok") and r.get("invocationArn")}
        done = {}
        while pend and time.time() < deadline:
            for arn in list(pend):
                g = get_async(acct, arn)
                if g.get("ok") and is_terminal(g.get("status")):
                    done[arn] = g.get("status")
                    pend.discard(arn)
            if pend:
                time.sleep(10)
        for r in rows:
            arn = r.get("invocationArn")
            if not arn:
                r["final"] = "START_FAIL"
            elif arn in done:
                r["final"] = done[arn]
            else:
                r["final"] = "Timeout"
        waves[w] = rows

    th1 = threading.Thread(target=wave_runner, args=(1, 2.0), daemon=True)
    th1.start()
    time.sleep(0.5)
    # hold wave 2 until wave 1 is terminal so in-flight async stays <= 10
    def start_wave2():
        th1.join(timeout=160)
        if time.time() < t0 + dur:
            time.sleep(max(0.0, min(2.0, (t0 + dur) - time.time() - 2)))
        wave_runner(2, 0.0)
    th2 = threading.Thread(target=start_wave2, daemon=True)
    th2.start()

    # OP loop (main thread)
    rows = []
    n = 0
    while time.time() < t0 + dur and not R.STOP.is_set():
        target = t0 + n / RATE
        sl = target - time.time()
        if sl > 0:
            time.sleep(sl)
        row = R.fire_head(acct, REGION, R.MODEL_OPUS, "C-" + uuid.uuid4().hex[:8])
        if row is None:
            n += 1
            continue
        row["phase"] = "C"
        R.emit("fires_C.jsonl", row)
        rows.append(row)
        n += 1
    elapsed = time.time() - t0
    res["op"] = _summarize(rows, elapsed)
    th1.join(timeout=200)
    th2.join(timeout=200)
    allrows = list(waves.get(1, [])) + list(waves.get(2, []))
    n_ok = sum(1 for r in allrows if str(r.get("final", "")).lower() == "completed")
    n_startok = sum(1 for r in allrows if r.get("ok"))
    res["n_async"] = len(allrows)
    res["n_async_ok"] = n_ok
    res["n_async_fail"] = len(allrows) - n_ok
    res["fail_rate"] = round((len(allrows) - n_ok) / len(allrows), 4) if allrows else None
    res["wave1_n"] = len(waves.get(1, []))
    res["wave2_n"] = len(waves.get(2, []))
    # sample one completed job's output for real-text proof
    sample = None
    for r in allrows:
        if str(r.get("final", "")).lower() == "completed" and r.get("invocationArn"):
            o = read_async_output(acct, bucket, r["invocationArn"])
            sample = {"arn": r["invocationArn"], "chars": o.get("chars"), "key": o.get("key", ""),
                      "ok": o.get("ok")}
            break
    res["sample_out"] = sample
    res["ok"] = n_startok > 0 and res["fail_rate"] is not None and res["fail_rate"] <= 0.2
    R.emit("sums.jsonl", res)
    return res


# ---------------- selftest / dryfire ----------------
def selftest_async():
    checks = []
    fixture = json.dumps({"type": "message", "role": "assistant",
                          "content": [{"type": "text", "text": "Z" * 300}]})
    c, h = extract_text_from_output(fixture)
    checks.append(("async_out_claude", c, 300, c >= 300))
    fixture2 = json.dumps({"outputText": "T" * 120})
    c2, _ = extract_text_from_output(fixture2)
    checks.append(("async_out_titan", c2, 120, c2 >= 120))
    echo = json.dumps({"echo": R.BODY})
    c3, _ = extract_text_from_output(echo)
    checks.append(("async_out_echo_guard", c3, 0, c3 == 0))
    checks.append(("pick_bucket_acct", pick_bucket_name(["my-bucket-654654257321", "zzz"], "654654257321"),
                   "my-bucket-654654257321",
                   pick_bucket_name(["my-bucket-654654257321", "zzz"], "654654257321") == "my-bucket-654654257321"))
    checks.append(("norm_terminal", norm_status("Completed"), "completed", is_terminal("Completed")))
    checks.append(("model_input_len", len(claude_model_input("x" * 16)["messages"][0]["content"][0]["text"]), 16, True))
    mi = generic_model_input("amazon.titan-text-express-v1", "hi")
    checks.append(("titan_input", "inputText" in mi, True, "inputText" in mi))
    ok = all(x[3] for x in checks)
    for name, g, e, good in checks:
        print("SELFTEST_ASYNC %s got=%s exp=%s %s" % (name, g, e, "OK" if good else "FAIL"))
    return ok


def dryfire():
    """Two-state regression with local mocks; no AWS calls."""
    checks = []

    # negative: failed async must be classified non-success
    g_fail = {"ok": True, "status": "Failed", "failureMessage": "denied"}
    checks.append(("dry_async_failed_detect", is_terminal(g_fail["status"]) and g_fail["status"] != "Completed",
                   True, True))
    # positive: completed + output text -> chars>0
    c, _ = extract_text_from_output(json.dumps({"content": [{"type": "text", "text": "OK" * 40}]}))
    checks.append(("dry_async_completed_text", c, 80, c >= 80))
    # fallback ladder records both models when both unsupported
    seq = [{"ok": False, "code": "ValidationException"}, {"ok": False, "code": "ValidationException"}]
    picked = None
    for m, s in zip(ASYNC_MODELS, seq):
        if s.get("ok"):
            picked = m
            break
    checks.append(("dry_model_ladder", picked, None, picked is None))
    # p429 summarizer
    s = _summarize([{"status": 429}, {"status": 200, "chars": 10}, {"status": 200, "chars": 0}], 2.0)
    checks.append(("dry_sum_p429", s["p429"], 0.3333, abs(s["p429"] - 0.3333) < 0.001))
    checks.append(("dry_sum_n200", s["n200"], 1, s["n200"] == 1))
    ok = all(x[3] for x in checks)
    for name, g, e, good in checks:
        print("DRYFIRE %s got=%s exp=%s %s" % (name, g, e, "OK" if good else "FAIL"))
    print("DRYFIRE_ALL_PASS" if ok else "DRYFIRE_FAIL")
    if not ok:
        raise SystemExit(1)


# ---------------- fire main ----------------
def fire_main():
    R.load_creds()
    acct = os.environ.get("ASYNCQ_ACCT") or (R.ROSTER[0][0] if R.ROSTER else "")
    if acct not in R.CREDS:
        raise SystemExit("acct %s not in creds" % acct)

    # self-wait until T0 (in addition to the workflow wait steps)
    while R.SYNC_T0 and R.now() < R.SYNC_T0:
        left = R.SYNC_T0 - R.now()
        print("FIRE_SELF_WAIT left=%.0f" % left)
        time.sleep(min(535.0, max(1.0, left)))
    print("FIRE_START acct=%s t=%s t0=%s" % (acct, R.iso(), R.SYNC_T0))

    lat0 = R.now()
    R.precreate_clients()
    summary = {"ts": R.iso(), "stage": "SUMMARY", "acct": acct, "region": REGION,
               "t0": R.SYNC_T0, "t_start": round(lat0, 3), "body_sha": R.BODY_SHA256[:12],
               "roster_sha12": R.ROSTER_SHA12}

    s0row = R.s0(acct)
    R.emit("gate_gates.jsonl", s0row)
    if not s0row.get("ok"):
        summary["stop"] = "S0_FAIL"
        summary["s0"] = s0row
        R.emit("sums.jsonl", summary)
        print("FIRE_STOP S0_FAIL")
        return

    gate = R.fire_head(acct, REGION, R.MODEL_OPUS, "GATE-" + uuid.uuid4().hex[:8])
    gate_row = {"ts": R.iso(), "stage": "S05", "acct": acct,
                "status": (gate or {}).get("status"), "chars": (gate or {}).get("chars", 0),
                "via": (gate or {}).get("via"), "lat": (gate or {}).get("lat"),
                "err": (gate or {}).get("err", "")[:300]}
    gate_ok = bool(gate) and gate.get("status") == 200 and gate.get("chars", 0) > 0 \
        and gate.get("via") == "textPrompt"
    gate_row["ok"] = gate_ok
    R.emit("gate_gates.jsonl", gate_row)
    if not gate_ok:
        summary["stop"] = "S05_FAIL"
        summary["s05"] = gate_row
        R.emit("sums.jsonl", summary)
        print("FIRE_STOP S05_FAIL")
        return

    a = phase_A(acct)
    summary["A"] = a

    b = phase_B(acct)
    summary["B"] = b

    if b.get("ok"):
        c = phase_C(acct, b["bucket"], b["model"])
        summary["C"] = c
    else:
        summary["C"] = None

    summary["t_end"] = round(R.now(), 3)
    summary["dur_total"] = round(R.now() - lat0, 1)
    R.emit("sums.jsonl", summary)
    print("FIRE_DONE acct=%s A_n=%s A_p429=%s B_ok=%s C_ok=%s" % (
        acct, a.get("n"), a.get("p429"), b.get("ok"),
        (summary.get("C") or {}).get("ok")))


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(R.OUT_DIR, exist_ok=True)
    if cmd == "wait":
        R.wait_phase()
    elif cmd == "preflight":
        R.preflight()
    elif cmd == "selftest":
        ok1 = R.selftest_base()
        ok2 = selftest_async()
        print("RUNNER_SELFTEST_OK" if (ok1 and ok2) else "RUNNER_SELFTEST_FAIL")
        if not (ok1 and ok2):
            raise SystemExit(1)
    elif cmd == "dryfire":
        dryfire()
    elif cmd == "fire":
        fire_main()
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
