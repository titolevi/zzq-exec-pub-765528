#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""INLINEAGENT 766854 - InvokeInlineAgent on clean OP-200 accounts.

Stages: S0 STS, S0.5 OP gate, S1 ILAG matrix, S2 OP pressure + concurrent ILAG,
S3 ILAG lane ramp. All AWS calls happen inside the GitHub Actions runner only.
"""
import collections
import hashlib
import json
import os
import random
import sys
import threading
import time
import uuid

INTENT = 767495
TAG = "INLINEAGENT2"
SECRET_ENV = "INLINEAGENT2_KEYS"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGION = "us-east-1"
PROMPT_SIZE = 16000
PROMPT_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
T0_EPOCH = int(os.environ.get("SYNC_T0", "0"))
WALL_S = int(os.environ.get("WALL_S", "2400"))
ILAG_READ_TIMEOUT = 90
OP_READ_TIMEOUT = 60
S2_OP_LANES = 12
S2_OP_WALL = 120
S2_OP_CAP = 700
S2_ILAG_N = 10
S3_LANES = [1, 2, 4, 8]
S3_WALL = 120
ILAG_CAP = 300


def now():
    return time.time()


def out_dir():
    d = os.environ.get("OUT_DIR", "out_inlineagent2")
    os.makedirs(d, exist_ok=True)
    return d


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def build_prompt(size=PROMPT_SIZE):
    """Byte-for-byte OPFUSION 16K body (verified sha256 == PROMPT_SHA256)."""
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


PROMPT = build_prompt(PROMPT_SIZE)
PROMPT_SHA = hashlib.sha256(PROMPT.encode()).hexdigest()


def emit(name, obj):
    p = os.path.join(out_dir(), name)
    with open(p, "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")
        f.flush()


def load_rows(*names):
    rows = []
    for n in names:
        p = os.path.join(out_dir(), n)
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
    return rows


def dedupe(rows):
    seen = set()
    out = []
    for r in rows:
        k = (r.get("stage"), r.get("acct_sha12"), r.get("model"), r.get("shape"),
             r.get("rep"), r.get("lane"), r.get("ts"), r.get("status"), r.get("chars"),
             r.get("reqid"), r.get("lat"), r.get("session_id"))
        if k in seen:
            continue
        seen.add(k)
        out.append(r)
    return out


def pctile(vals, q):
    if not vals:
        return None
    vals = sorted(vals)
    i = min(len(vals) - 1, max(0, int(round((len(vals) - 1) * q))))
    return vals[i]


def metrics(rows):
    lat = [r["lat"] for r in rows if r.get("lat")]
    sb = {}
    s429 = 0
    for r in rows:
        c = r.get("status")
        sb[str(c)] = sb.get(str(c), 0) + 1
        if c == 429:
            s429 += 1
    span = (max(lat) if lat else 0)
    n = len(rows)
    return {
        "n": n,
        "span_s": round(span, 2),
        "req_s": round(n / span, 3) if span > 0 else None,
        "429": s429,
        "429pct": round(100.0 * s429 / n, 1) if n else None,
        "status": dict(sorted(sb.items())),
        "lat_p50": round(pctile(lat, 0.5), 2) if lat else None,
        "lat_p95": round(pctile(lat, 0.95), 2) if lat else None,
    }


def chars_of(rows):
    return sum(int(r.get("chars") or 0) for r in rows if r.get("status") == 200)


def http_of(e):
    return getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0


def err_of(e):
    resp = getattr(e, "response", {}) or {}
    er = resp.get("Error", {}) or {}
    code = er.get("Code", "")
    msg = er.get("Message", "")
    if not code and not msg:
        return "%s: %s" % (type(e).__name__, str(e)[:400])
    return ("%s: %s" % (code, msg))[:400]


OP_DIAG = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}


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
    if isinstance(obj, (bytes, bytearray)):
        try:
            return bytes(obj).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            return ""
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
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}
    parts = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__)
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 6:
                diag["event_keys"].append("/".join(keys)[:100])
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:180]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    diag["via"] = "model_chain" if diag["via"] != "model_chain" else diag["via"]
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:  # noqa: BLE001
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    OP_DIAG.clear()
    OP_DIAG.update(diag)
    text = "".join(parts)
    return {"status": 200, "chars": len(text), "events": diag["n_events"],
            "text": text, "text_head": text[:300], "text_tail": text[-200:],
            "err": "; ".join(diag["errs"])[:400]}


_IA_EXC_KEYS = ("accessDeniedException", "internalServerException", "validationException",
                "throttlingException", "resourceNotFoundException", "serviceQuotaExceededException",
                "conflictException", "dependencyFailedException", "badGatewayException")
TERM_MARK = "Session is terminated"


def _collect_text(obj, sink):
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
    if not isinstance(s, str):
        s = str(s)
    if not s:
        return "", "empty"
    st = s.strip()
    if st[:1] in ("{", "["):
        try:
            obj = json.loads(st)
        except Exception:  # noqa: BLE001
            return s, "raw"
        sink = []
        _collect_text(obj, sink)
        if sink:
            return "".join(sink), "json_text"
        return s, "json_notext"
    return s, "raw"


def parse_ia_stream(resp, nonce):
    top = None
    try:
        top = resp.get("completion")
    except Exception:  # noqa: BLE001
        top = None
    chars_total = 0
    keep = []
    keep_len = 0
    events = 0
    kinds = collections.Counter()
    errs = []
    term = False
    sid = ""
    try:
        sid = str(resp.get("sessionId") or "")
    except Exception:  # noqa: BLE001
        sid = ""
    try:
        for ev in _iter_stream(top):
            events += 1
            payload = ev
            if isinstance(payload, dict) and isinstance(payload.get("completion"), dict):
                payload = payload["completion"]
            if not isinstance(payload, dict):
                kinds["non_dict"] += 1
                continue
            for k in payload.keys():
                kinds[str(k)] += 1
            hit = [k for k in _IA_EXC_KEYS if k in payload]
            if hit:
                for k in hit:
                    m = payload.get(k)
                    if isinstance(m, dict):
                        errs.append(k + ": " + str(m.get("message") or m)[:300])
                    else:
                        errs.append(k + ": " + str(m)[:300])
                continue
            if "trace" in payload or "returnControl" in payload:
                continue
            if "chunk" in payload:
                ch = payload.get("chunk")
                b = ch.get("bytes") if isinstance(ch, dict) else None
                if isinstance(b, (bytes, bytearray)):
                    st = bytes(b).decode("utf-8", "replace")
                elif isinstance(b, str):
                    st = b
                else:
                    st = _longest_str(ch)
            elif "bytes" in payload:
                b = payload.get("bytes")
                st = bytes(b).decode("utf-8", "replace") if isinstance(b, (bytes, bytearray)) else str(b)
            else:
                st = ""
            s2, how = _extract_chunk_text(st)
            kinds["text_" + how] += 1
            if s2:
                chars_total += len(s2)
                if TERM_MARK in s2:
                    term = True
                if keep_len < 8000:
                    piece = s2[:8000 - keep_len]
                    keep.append(piece)
                    keep_len += len(piece)
    except Exception as e:  # noqa: BLE001
        errs.append("stream:%s" % err_of(e))
    text = "".join(keep)
    body = text.strip()
    return {"chars": chars_total, "events": events, "kinds": dict(kinds),
            "text_head": body[:300], "text_tail": body[-200:],
            "nonce_ok": bool(nonce and nonce in body), "term": term,
            "stream_errs": errs[:8], "session_id": sid}


def parse_exc(e):
    status = http_of(e)
    err = err_of(e)
    return status, err


def sts_check(c, acct):
    try:
        r = c.get_caller_identity()
        got = r.get("Account", "")
        return {
            "ok": got == acct,
            "account": got,
            "arn": r.get("Arn", ""),
            "user_id": r.get("UserId", ""),
            "err": "" if got == acct else ("account_mismatch expected=%s got=%s" % (acct, got)),
        }
    except Exception as e:
        return {"ok": False, "account": "", "arn": "", "user_id": "", "err": err_of(e)}


def make_client(region, cred, service, read_timeout):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10,
                 read_timeout=read_timeout, tcp_keepalive=False)
    return boto3.client(
        service, region_name=region,
        aws_access_key_id=cred["ak"], aws_secret_access_key=cred["sk"],
        config=cfg)


def fire_op(c, lane, stage, meta, model, rep="", stop_at=None, cap=None, counter=None, lock=None, extra=None):
    """One OptimizePrompt (16K EN). Returns row dict (and emits)."""
    if stop_at is not None and now() >= stop_at:
        return None
    if counter is not None and lock is not None:
        with lock:
            if cap is not None and counter[0] >= cap:
                return None
            counter[0] += 1
    body = {"input": {"textPrompt": {"text": PROMPT}}, "targetModelId": model}
    t1 = now()
    status, chars, events, err, reqid, head, tail = 0, 0, 0, "", "", "", ""
    try:
        r = c.optimize_prompt(**body)
        status = 200
        p = parse_op_stream(r)
        chars, events, err = p["chars"], p["events"], p["err"]
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
        head, tail = p["text_head"], p["text_tail"]
    except Exception as e:
        status, err = parse_exc(e)
    lat = round(now() - t1, 3)
    row = {
        "stage": stage, "lane": lane, "region": REGION, "model": model, "shape": "OP16K",
        "rep": rep, "status": status, "chars": chars, "events": events, "err": err,
        "reqid": reqid, "lat": lat, "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "ep": round(now(), 3), "acct_sha12": meta["acct_sha12"], "ak_sha12": meta["ak_sha12"],
        "text_head": head, "text_tail": tail,
    }
    if extra:
        row.update(extra)
    emit("fires_%s.jsonl" % stage, row)
    return row


def fire_ilag(c, lane, stage, meta, model, nonce, stop_at=None, cap=None, counter=None, lock=None, extra=None):
    """One InvokeInlineAgent call; fully drains the event stream."""
    if stop_at is not None and now() >= stop_at:
        return None
    if counter is not None and lock is not None:
        with lock:
            if cap is not None and counter[0] >= cap:
                return None
            counter[0] += 1
    sid = str(uuid.uuid4())
    instr = build_ilag_instruction(nonce)
    if not validate_instruction(instr):
        row = {"stage": stage, "lane": lane, "region": REGION, "model": model, "shape": "ILAG",
               "status": 0, "outer200": False, "chars": 0, "events": 0, "ev_kinds": {},
               "term": False, "nonce_ok": False, "live": False,
               "err": "LOCAL_INSTR_TOO_SHORT len=%d min=%d" % (len(instr), INSTRUCTION_MIN),
               "reqid": "", "lat": 0.0, "session_id": sid, "instr_len": len(instr),
               "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "ep": round(now(), 3),
               "acct_sha12": meta["acct_sha12"], "ak_sha12": meta["ak_sha12"],
               "text_head": "", "text_tail": ""}
        if extra:
            row.update(extra)
        emit("fires_%s.jsonl" % stage, row)
        return row
    prompt = "What is 17*23? Reply with exactly: ILAG2-%s" % nonce
    t1 = now()
    status, err, reqid = 0, "", ""
    p = {"chars": 0, "events": 0, "kinds": {}, "text_head": "", "text_tail": "",
         "nonce_ok": False, "term": False, "stream_errs": []}
    outer = False
    try:
        r = c.invoke_inline_agent(
            inputText=prompt, foundationModel=model, instruction=instr,
            sessionId=sid, enableTrace=True, endSession=False)
        status = 200
        outer = True
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
        try:
            p = parse_ia_stream(r, nonce)
        except Exception as e:
            p["stream_errs"] = ["parse:%s" % err_of(e)]
    except Exception as e:
        status, err = parse_exc(e)
    if p.get("stream_errs"):
        err = (err + " | " if err else "") + "; ".join(p["stream_errs"])[:400]
    lat = round(now() - t1, 3)
    live = bool(status == 200 and p["chars"] > 0 and p["nonce_ok"] and not p["term"])
    row = {
        "stage": stage, "lane": lane, "region": REGION, "model": model, "shape": "ILAG",
        "status": status, "outer200": outer, "chars": p["chars"], "events": p["events"],
        "ev_kinds": p["kinds"], "term": p["term"], "nonce_ok": p["nonce_ok"], "live": live,
        "err": err, "reqid": reqid, "lat": lat, "session_id": sid, "instr_len": len(instr),
        "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "ep": round(now(), 3),
        "acct_sha12": meta["acct_sha12"], "ak_sha12": meta["ak_sha12"],
        "text_head": p["text_head"], "text_tail": p["text_tail"],
    }
    if extra:
        row.update(extra)
    emit("fires_%s.jsonl" % stage, row)
    return row


def nonce8():
    return "%08X" % random.getrandbits(32)


INSTRUCTION_MIN = 40  # bedrock-agent-runtime 2023-07-26 Instruction shape min length (botocore)

def build_ilag_instruction(nonce):
    """>=40 chars by construction; carries the nonce for answer attribution."""
    return ("You are a precise assistant. Reply with exactly: ILAG2-%s and nothing else." % nonce)

def validate_instruction(s):
    """Local guard mirroring the SDK min length: too-short must never reach AWS."""
    return isinstance(s, str) and len(s) >= INSTRUCTION_MIN


def run_account(cred, idx, deadline):
    """Full per-account ladder; returns dict summary."""
    meta = {"acct": cred["acct"], "acct_sha12": cred["acct_sha12"],
            "ak_sha12": cred["ak_sha12"]}
    res = {"acct_sha12": cred["acct_sha12"], "idx": idx,
           "s0": None, "s05": None, "s1": [], "s2": None, "s3": None}
    sts = make_client(REGION, cred, "sts", OP_READ_TIMEOUT)
    res["s0"] = sts_check(sts, cred["acct"])
    emit("fires_S0.jsonl", {"stage": "S0", "acct_sha12": cred["acct_sha12"],
                            "ak_sha12": cred["ak_sha12"], "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                            **res["s0"]})
    if not res["s0"]["ok"]:
        res["abort"] = "S0_STS_FAIL"
        return res
    # S0.5 OP gate
    op = make_client(REGION, cred, "bedrock-agent-runtime", OP_READ_TIMEOUT)
    r = fire_op(op, 0, "S0_5", meta, MODEL_OPUS, rep="gate")
    res["s05"] = {"status": r["status"], "chars": r["chars"], "err": r["err"], "reqid": r["reqid"]}
    emit("fires_S0_5_MARK.jsonl", {"stage": "S0_5_MARK", "acct_sha12": cred["acct_sha12"],
                                   "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                   "gate_ok": (r["status"] == 200 and r["chars"] > 0),
                                   **res["s05"]})
    if not (r["status"] == 200 and r["chars"] > 0):
        res["abort"] = "S0_5_OP_GATE_FAIL"
        return res
    # S1 ILAG matrix
    ia = make_client(REGION, cred, "bedrock-agent-runtime", ILAG_READ_TIMEOUT)
    for model in (MODEL_OPUS, MODEL_FABLE):
        row = fire_ilag(ia, 0, "S1", meta, model, nonce8())
        if row:
            res["s1"].append({"model": model, "status": row["status"], "chars": row["chars"],
                              "nonce_ok": row["nonce_ok"], "live": row["live"],
                              "term": row["term"], "ev_kinds": row["ev_kinds"],
                              "err": row["err"], "reqid": row["reqid"], "lat": row["lat"]})
    live = [x for x in res["s1"] if x["live"]]
    if not live:
        res["abort"] = "S1_NO_LIVE"
        return res
    if now() + 240 > deadline:
        res["abort"] = "DEADLINE_BEFORE_S2"
        return res
    # S2: OP pressure same window + 10 ILAG (retry with 16 lanes if underloaded)
    res["s2"] = phase_s2(op, ia, meta, S2_OP_LANES, 1)
    b1 = judge_s2_pass(res["s2"])
    res["s2_judge"] = b1
    if b1 in ("UNDERLOAD", "UNDETERMINED") and now() + 150 < deadline:
        res["s2b"] = phase_s2(op, ia, meta, 16, 2)
        res["s2b_judge"] = judge_s2_pass(res["s2b"])
    verdicts = [res.get("s2_judge"), res.get("s2b_judge")]
    if "SHARED" in verdicts:
        res["bucket"] = "SHARED"
    elif "INDEPENDENT" in verdicts:
        res["bucket"] = "INDEPENDENT"
    elif "UNDERLOAD" in verdicts:
        res["bucket"] = "INDEPENDENT_UNDERLOAD"
    else:
        res["bucket"] = "UNDETERMINED"
    # S3 only when independent-ish
    if res["bucket"] in ("INDEPENDENT", "INDEPENDENT_UNDERLOAD"):
        if now() + 520 < deadline:
            res["s3"] = phase_s3(ia, meta)
        else:
            res["s3"] = {"skipped": "DEADLINE"}
    return res


def judge_s2_pass(p):
    if not p:
        return "UNDETERMINED"
    if (p.get("ilag_429") or 0) > 0:
        return "SHARED"
    if (p.get("ilag_live") or 0) >= 8 and (p.get("op429pct") or 0) >= 30.0:
        return "INDEPENDENT"
    if (p.get("ilag_live") or 0) >= 8:
        return "UNDERLOAD"
    return "UNDETERMINED"


def phase_s2(op, ia, meta, lanes=S2_OP_LANES, s2pass=1):
    """OP lanes x 120s + 10 concurrent ILAG in the same window."""
    stop_at = now() + S2_OP_WALL
    counter = [0]
    lock = threading.Lock()
    op_rows = []
    ilag_rows = []

    def op_lane(lane):
        while now() < stop_at:
            r = fire_op(op, lane, "S2OP", meta, MODEL_OPUS, rep="s2",
                        stop_at=stop_at, cap=S2_OP_CAP, counter=counter, lock=lock,
                        extra={"s2pass": s2pass})
            if r is None:
                break
            op_rows.append(r)

    threads = [threading.Thread(target=op_lane, args=(i,), daemon=True) for i in range(lanes)]
    for t in threads:
        t.start()
    time.sleep(15)
    ilag_threads = []
    for i in range(S2_ILAG_N):
        th = threading.Thread(target=lambda lane=i: ilag_rows.append(
            fire_ilag(ia, lane, "S2ILAG", meta, MODEL_OPUS, nonce8(),
                      extra={"s2pass": s2pass})), daemon=True)
        ilag_threads.append(th)
        th.start()
    for th in threads + ilag_threads:
        th.join(timeout=200)
    m = metrics(op_rows)
    il = [r for r in ilag_rows if r]
    return {
        "op_n": len(op_rows), "op429pct": m["429pct"], "op_req_s": m["req_s"],
        "op_chars": chars_of(op_rows),
        "op_status": m["status"],
        "ilag_n": len(il), "ilag_live": sum(1 for r in il if r["live"]),
        "ilag_200": sum(1 for r in il if r["status"] == 200),
        "ilag_429": sum(1 for r in il if r["status"] == 429),
        "ilag_chars": chars_of(il),
        "ilag": [{"status": r["status"], "chars": r["chars"], "live": r["live"],
                  "nonce_ok": r["nonce_ok"], "term": r["term"], "ev_kinds": r["ev_kinds"],
                  "err": r["err"], "lat": r["lat"]} for r in il],
    }


def phase_s3(ia, meta):
    """ILAG-only lane ramp 1/2/4/8 x 120s."""
    counter = [0]
    lock = threading.Lock()
    phases = []
    for nl in S3_LANES:
        stop_at = now() + S3_WALL
        rows = []

        def lane(i):
            while now() < stop_at:
                r = fire_ilag(ia, i, "S3ILAG", meta, MODEL_OPUS, nonce8(),
                              stop_at=stop_at, cap=ILAG_CAP, counter=counter, lock=lock,
                              extra={"phase_lanes": nl})
                if r is None:
                    break
                rows.append(r)

        ts = [threading.Thread(target=lane, args=(i,), daemon=True) for i in range(nl)]
        for t in ts:
            t.start()
        for t in ts:
            t.join(timeout=S3_WALL + 60)
        m = metrics(rows)
        phases.append({
            "lanes": nl, "n": len(rows), "req_s": m["req_s"], "429pct": m["429pct"],
            "429": m["429"], "chars": chars_of(rows), "status": m["status"],
            "chars_s": round(chars_of(rows) / S3_WALL, 1),
            "live": sum(1 for r in rows if r["live"]),
        })
    return {"phases": phases, "cap": ILAG_CAP}


def load_sealed():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing env %s" % SECRET_ENV)
    d = json.loads(raw)
    if d.get("tag") != TAG or int(d.get("intent", 0)) != INTENT:
        raise SystemExit("sealed tag/intent mismatch")
    creds = d.get("creds") or []
    if not creds:
        raise SystemExit("sealed has no creds")
    out = []
    for c in creds:
        if sha12(c["acct"]) != c["acct_sha12"]:
            raise SystemExit("acct_sha12 mismatch for %s" % c["acct"])
        if sha12(c["ak"]) != c["ak_sha12"] or sha12(c["sk"]) != c["sk_sha12"]:
            raise SystemExit("ak/sk sha12 mismatch for %s" % c["acct"])
        out.append(c)
    return d, out


def mode_preflight():
    import hashlib as _h
    checks = {
        "prompt_len": len(PROMPT) == PROMPT_SIZE,
        "prompt_sha_ok": PROMPT_SHA == PROMPT_SHA256,
        "t0_set": T0_EPOCH > 0,
        "note_t0": "SYNC_T0=%d" % T0_EPOCH,
        "ilag_models": [MODEL_OPUS, MODEL_FABLE],
        "region": REGION,
        "instr_len": len(build_ilag_instruction("PREFLIGHT")),
        "instr_ok": validate_instruction(build_ilag_instruction("PREFLIGHT")),
    }
    d, creds = load_sealed()
    checks["sealed_tag"] = d.get("tag")
    checks["sealed_intent"] = d.get("intent")
    checks["n_creds"] = len(creds)
    checks["creds"] = [{"acct": c["acct"], "acct_sha12": c["acct_sha12"],
                        "ak_sha12": c["ak_sha12"], "sk_sha12": c["sk_sha12"]} for c in creds]
    ok = (all(v is True for k, v in checks.items() if k.startswith(("prompt_", "t0_"))) and
          checks.get("instr_ok") is True and len(creds) >= 1)
    print("PREFLIGHT", json.dumps(checks)[:1800])
    print("PREFLIGHT_OK" if ok else "PREFLIGHT_FAIL")
    return 0 if ok else 1


def mode_fire():
    t_start = now()
    emit("markers_fire.jsonl", {"marker": "FIRE_ENTER", "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                "ep": round(t_start, 3), "t0": T0_EPOCH})
    if T0_EPOCH <= 0:
        emit("markers_fire.jsonl", {"marker": "FIRE_ABORT", "reason": "NO_T0"})
        return 2
    if t_start < T0_EPOCH - 120:
        emit("markers_fire.jsonl", {"marker": "FIRE_ABORT", "reason": "EARLY",
                                    "now": t_start, "t0": T0_EPOCH})
        return 2
    d, creds = load_sealed()
    deadline = min(T0_EPOCH + WALL_S, t_start + WALL_S)
    results = []
    for i, cred in enumerate(creds):
        if now() >= deadline:
            results.append({"idx": i, "acct_sha12": cred["acct_sha12"], "abort": "DEADLINE"})
            continue
        try:
            results.append(run_account(cred, i, deadline))
        except Exception:
            err = traceback.format_exc()[:1200]
            emit("fires_ERR.jsonl", {"stage": "ACCOUNT", "idx": i,
                                     "acct_sha12": cred["acct_sha12"], "err": err,
                                     "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())})
            results.append({"idx": i, "acct_sha12": cred["acct_sha12"], "abort": "EXC",
                            "err": err[:300]})
    emit("markers_fire.jsonl", {"marker": "FIRE_DONE", "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                "ep": round(now(), 3), "wall_s": round(now() - t_start, 1),
                                "accounts": results})
    print("FIRE_DONE", json.dumps(results)[:3000])
    return 0


def fire_row(d):
    return next((r for r in d if r.get("stage") == "S0"), None)


def judge_account(acct_sha12, s0_rows, s05_rows, s1, s2op, s2ilag, s3):
    a = {"acct_sha12": acct_sha12}
    s0 = next((r for r in s0_rows if r.get("acct_sha12") == acct_sha12), None)
    s05 = next((r for r in s05_rows if r.get("acct_sha12") == acct_sha12), None)
    s1 = [r for r in s1 if r.get("acct_sha12") == acct_sha12]
    s2op = [r for r in s2op if r.get("acct_sha12") == acct_sha12]
    s2ilag = [r for r in s2ilag if r.get("acct_sha12") == acct_sha12]
    s3 = [r for r in s3 if r.get("acct_sha12") == acct_sha12]
    a["s0_ok"] = bool(s0 and s0.get("ok"))
    a["s0_err"] = (s0 or {}).get("err", "")
    a["s05"] = None if not s05 else {"status": s05.get("status"), "chars": s05.get("chars"),
                                     "err": s05.get("err")}
    a["s1"] = [{"model": r.get("model"), "status": r.get("status"), "chars": r.get("chars"),
                "live": r.get("live"), "nonce_ok": r.get("nonce_ok"), "term": r.get("term"),
                "ev_kinds": r.get("ev_kinds"), "err": r.get("err"), "lat": r.get("lat")}
               for r in s1]
    live = [r for r in s1 if r.get("live")]
    a["s1_live"] = len(live)
    if not a["s0_ok"]:
        a["bucket"] = "S0_FAIL"
        return a
    if not (s05 and s05.get("status") == 200 and (s05.get("chars") or 0) > 0):
        a["bucket"] = "OP_GATE_FAIL"
        return a
    if live:
        passes = {}
        for pn in sorted({r.get("s2pass") or 1 for r in s2op + s2ilag}):
            orr = [r for r in s2op if (r.get("s2pass") or 1) == pn]
            irr = [r for r in s2ilag if (r.get("s2pass") or 1) == pn]
            mm = metrics(orr)
            il429 = sum(1 for r in irr if r.get("status") == 429)
            ilive = sum(1 for r in irr if r.get("live"))
            v = ("SHARED" if il429 > 0 else
                 "INDEPENDENT" if ilive >= 8 and (mm["429pct"] or 0) >= 30.0 else
                 "UNDERLOAD" if ilive >= 8 else "UNDETERMINED")
            passes[pn] = {"op_n": len(orr), "op429pct": mm["429pct"], "op_req_s": mm["req_s"],
                          "op_chars": chars_of(orr), "ilag_n": len(irr), "ilag_live": ilive,
                          "ilag_429": il429, "ilag_200": sum(1 for r in irr if r.get("status") == 200),
                          "ilag_chars": chars_of(irr), "judge": v}
        a["s2_passes"] = passes
        vs = [x["judge"] for x in passes.values()]
        if "SHARED" in vs:
            a["bucket"] = "SHARED"
        elif "INDEPENDENT" in vs:
            a["bucket"] = "INDEPENDENT"
        elif "UNDERLOAD" in vs:
            a["bucket"] = "INDEPENDENT_UNDERLOAD"
        else:
            a["bucket"] = "UNDETERMINED"
        if s3:
            m3 = metrics(s3)
            phases = []
            for nl in S3_LANES:
                rr = [r for r in s3 if r.get("phase_lanes") == nl]
                if not rr:
                    phases.append({"lanes": nl, "n": 0})
                    continue
                mm = metrics(rr)
                ch = chars_of(rr)
                phases.append({"lanes": nl, "n": len(rr), "429pct": mm["429pct"],
                               "429": mm["429"], "req_s": mm["req_s"], "chars": ch,
                               "chars_s": round(ch / S3_WALL, 1),
                               "live": sum(1 for r in rr if r.get("live"))})
            a["s3"] = {"phases": phases, "n": len(s3), "429pct": m3["429pct"],
                       "req_s": m3["req_s"], "chars": chars_of(s3)}
        return a
    # no live: classify
    errs = " | ".join([str(r.get("err") or "") for r in s1])
    kinds = {}
    for r in s1:
        for k, v in (r.get("ev_kinds") or {}).items():
            kinds[k] = kinds.get(k, 0) + v
    a["err_join"] = errs[:800]
    a["ev_kinds"] = kinds
    low = errs.lower()
    if "accessdenied" in low:
        a["bucket"] = "GATED"
    elif "maintenance" in low or "serviceunavailable" in low:
        a["bucket"] = "GATED_MAINTENANCE"
    elif "validationexception" in low:
        a["bucket"] = "UNSUPPORTED"
    else:
        a["bucket"] = "NO_LIVE_OTHER"
    return a


def mode_sum():
    files = ["fires_S0.jsonl", "fires_S0_5.jsonl", "fires_S1.jsonl", "fires_S2OP.jsonl",
             "fires_S2ILAG.jsonl", "fires_S3ILAG.jsonl", "fires_ERR.jsonl", "markers_fire.jsonl"]
    rows = {n: load_rows(n) for n in files}
    s0 = dedupe(rows["fires_S0.jsonl"])
    s05 = dedupe(rows["fires_S0_5.jsonl"])
    s1 = dedupe(rows["fires_S1.jsonl"])
    s2op = dedupe(rows["fires_S2OP.jsonl"])
    s2ilag = dedupe(rows["fires_S2ILAG.jsonl"])
    s3 = dedupe(rows["fires_S3ILAG.jsonl"])
    markers = rows["markers_fire.jsonl"]
    accts = []
    for r in s0:
        if r.get("acct_sha12") and r["acct_sha12"] not in accts:
            accts.append(r["acct_sha12"])
    if not accts:
        accts = sorted({r.get("acct_sha12") for r in s05 + s1 if r.get("acct_sha12")})
    accounts = [judge_account(a, s0, s05, s1, s2op, s2ilag, s3) for a in accts]
    buckets = [a.get("bucket") for a in accounts]
    if "INDEPENDENT" in buckets:
        verdict, reason = "ILAG2_LIVE_INDEPENDENT", "ilag_live_and_bucket_independent"
    elif "INDEPENDENT_UNDERLOAD" in buckets:
        verdict, reason = "ILAG2_PARTIAL", "ilag_live_8of10_but_op_underload_unproven"
    elif "SHARED" in buckets:
        verdict, reason = "ILAG2_LIVE_SHARED", "ilag_429_during_op_pressure"
    elif "UNDETERMINED" in buckets or any(a.get("s1_live", 0) > 0 for a in accounts):
        verdict, reason = "ILAG2_LIVE_SHARED", "ilag_live_but_bucket_undetermined"
    elif "GATED" in buckets or "GATED_MAINTENANCE" in buckets:
        verdict, reason = "ILAG2_GATED", "no_live_access_denied_or_maintenance"
    elif "UNSUPPORTED" in buckets:
        verdict, reason = "ILAG2_UNSUPPORTED", "validation_rejected"
    elif "OP_GATE_FAIL" in buckets or "S0_FAIL" in buckets or not s1:
        verdict, reason = "ILAG2_BLOCKED", "device_gate_or_zero_ilag_attempts"
    else:
        verdict, reason = "ILAG2_PARTIAL", "no_live_other"
    final = {
        "intent": INTENT, "tag": TAG, "verdict": verdict, "reason": reason,
        "t0": T0_EPOCH,
        "ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "counts": {"s0": len(s0), "s0_5": len(s05), "s1": len(s1), "s2op": len(s2op),
                   "s2ilag": len(s2ilag), "s3": len(s3),
                   "s1_live": sum(1 for r in s1 if r.get("live")),
                   "ilag_total_live": sum(1 for r in s1 + s2ilag + s3 if r.get("live"))},
        "accounts": accounts,
        "markers": markers[-4:],
        "config": {"region": REGION, "models": [MODEL_OPUS, MODEL_FABLE],
                   "s2_op_lanes": S2_OP_LANES, "s2_op_wall": S2_OP_WALL,
                   "s3_lanes": S3_LANES, "s3_wall": S3_WALL,
                   "ilag_cap": ILAG_CAP, "wall_s": WALL_S},
    }
    p = os.path.join(out_dir(), "FINAL.json")
    with open(p, "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    print("FINAL", json.dumps({"verdict": verdict, "reason": reason,
                               "counts": final["counts"]})[:800])
    return 0


def mode_wait():
    left = T0_EPOCH - now() - 25
    if T0_EPOCH <= 0:
        return 1
    if left <= 0:
        print("WAIT_DONE already")
        return 0
    s = min(535, left)
    print("WAIT_SLEEP %.0f" % s)
    time.sleep(s)
    return 0


def mode_selftest():
    ok = []
    ok.append(("prompt_len", len(PROMPT) == PROMPT_SIZE))
    ok.append(("prompt_sha", PROMPT_SHA == PROMPT_SHA256))
    ok.append(("nonce_fmt", len(nonce8()) == 8))
    # instruction length device guard: 39 chars must be blocked locally, 40 must pass
    ok.append(("instr_39_blocked", validate_instruction("x" * 39) is False))
    ok.append(("instr_40_pass", validate_instruction("x" * 40) is True))
    _i = build_ilag_instruction("ABCD1234")
    ok.append(("instr_built_ge40", len(_i) >= INSTRUCTION_MIN and validate_instruction(_i)))
    ok.append(("instr_built_nonce", ("ILAG2-ABCD1234" in _i) and len(_i) >= 40))
    # synthetic ILAG stream parse
    class R:
        def __init__(self, evs):
            self.evs = evs
        def get(self, k, d=None):
            if k == "completion":
                return iter(self.evs)
            return d
    evs = [{"chunk": {"bytes": b"ILAG2-ABCD1234"}}, {"trace": {"x": 1}}, {"trace": {"x": 2}}]
    p = parse_ia_stream(R(evs), "ABCD1234")
    ok.append(("parse_chunk", p["chars"] == 14 and p["nonce_ok"] and not p["term"]))
    p2 = parse_ia_stream(R([{"accessDeniedException": {"message": "denied"}}]), "X")
    ok.append(("parse_inner_deny", p2["chars"] == 0 and any("accessDenied" in e for e in p2["stream_errs"])))
    p3 = parse_ia_stream(R([{"chunk": {"bytes": b"Session is terminated as 'endSession' flag is set in request."}}]), "X")
    ok.append(("parse_term", p3["term"] is True))
    # synthetic OptimizePrompt stream
    opr = {"optimizedPrompt": [
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "HELLO"}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": " WORLD"}}}},
    ]}
    op1 = parse_op_stream(opr)
    ok.append(("parse_op", op1["chars"] == 11 and op1["events"] == 2 and op1["text"] == "HELLO WORLD"))
    opr2 = {"optimizedPrompt": [{"validationException": {"message": "no"}}]}
    op2 = parse_op_stream(opr2)
    ok.append(("parse_op_exc", op2["chars"] == 0 and "validation" in op2["err"].lower()))
    # dedupe/merge
    rows = [{"stage": "S1", "acct_sha12": "a", "model": "m", "shape": "ILAG", "rep": "", "lane": 0,
             "ts": "t", "status": 200, "chars": 1}]
    ok.append(("dedupe", len(dedupe(rows + rows)) == 1))
    # metrics
    m = metrics([{"status": 200, "lat": 1.0, "chars": 10}, {"status": 429, "lat": 2.0, "chars": 0}])
    ok.append(("metrics", m["n"] == 2 and m["429pct"] == 50.0))
    # judge synthetic: live + independent
    base = {"acct_sha12": "a"}
    s0 = [dict(base, stage="S0", ok=True)]
    s05 = [dict(base, stage="S0_5", status=200, chars=10)]
    s1 = [dict(base, stage="S1", model="m", status=200, chars=20, live=True)]
    s2op = [dict(base, stage="S2OP", status=200, chars=5, lat=1.0)] * 10 + \
           [dict(base, stage="S2OP", status=429, chars=0, lat=1.0)] * 6
    s2ilag = [dict(base, stage="S2ILAG", status=200, chars=20, live=True, lat=1.0)] * 8 + \
             [dict(base, stage="S2ILAG", status=500, chars=0, live=False, lat=1.0)] * 2
    a = judge_account("a", s0, s05, s1, s2op, s2ilag, [])
    ok.append(("judge_independent", a["bucket"] == "INDEPENDENT"))
    print("SELFTEST", json.dumps(ok))
    bad = [k for k, v in ok if not v]
    print("SELFTEST_OK" if not bad else "SELFTEST_FAIL %s" % bad)
    return 0 if not bad else 1


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if mode == "selftest":
        return mode_selftest()
    if mode == "preflight":
        return mode_preflight()
    if mode == "wait":
        return mode_wait()
    if mode == "fire":
        return mode_fire()
    if mode == "sum":
        return mode_sum()
    print("unknown mode", mode)
    return 2


if __name__ == "__main__":
    import traceback
    sys.exit(main())
