#!/usr/bin/env python3
"""B2-INLINEQ-1 (intent 777311): does InvokeInlineAgent (IA) occupy an independent
quota bucket from OptimizePrompt (OP) on the same account in the same region?

Single-region us-east-1, single fresh OP-200 account, serial phases with >=2s stagger:
  S0   STS get_caller_identity -> Account exact match
  S0.5 OP-200 16K gate (chars>0 via textPrompt, no ThrottlingException)
  A    OP-only  0.7425 att/s x 40s   (positive control, single-region cap ~1.05)
  B    IA handshake (1 shot, model fallback opus-5-5 -> fable-5-2 -> nova...) then
       IA-only  0.7425 att/s x 40s
  C    OP 0.7425 + IA 0.7425 concurrently x 100s (1.485 att/s total, over single-region cap)
  IM   one InvokeModel opus-5-5 shot at us-east-1 (quarantine contrast; expect 403/deny)
"""
import json
import os
import random
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_inlineq_base_777311 as R  # noqa: E402

MY_ACCT = os.environ.get("INLINEQ_ACCT", "")
ROLE = os.environ.get("INLINEQ_ROLE", "primary")
REGION = "us-east-1"
MODEL_OP = R.MODEL_OPUS
CELL = float(os.environ.get("INLINEQ_CELL_RATE", "0.7425") or 0.7425)
LANES_OP = int(os.environ.get("INLINEQ_LANES_OP", "8") or 8)
LANES_IA = int(os.environ.get("INLINEQ_LANES_IA", "16") or 16)
DUR_A = float(os.environ.get("INLINEQ_DUR_A", "40") or 40)
DUR_B = float(os.environ.get("INLINEQ_DUR_B", "40") or 40)
DUR_C = float(os.environ.get("INLINEQ_DUR_C", "100") or 100)
CAP = int(os.environ.get("INLINEQ_CAP", "215") or 215)
STOP = threading.Event()
SEQ = [0]
SLK = threading.Lock()
GATES = {}


def log(m):
    print("%s %s" % (R.iso(), m), flush=True)


def nonce(phase):
    with SLK:
        SEQ[0] += 1
        n = SEQ[0]
    return "IQ%s-%04d-%04d" % (phase, n, random.randint(0, 9999))


def fired():
    with SLK:
        return SEQ[0]


class Gate(object):
    def __init__(self, rate):
        self.rate = max(0.05, min(float(rate), 4.0))
        self.nxt = 0.0
        self.lk = threading.Lock()

    def acquire(self, t_end):
        with self.lk:
            t = time.time()
            self.nxt = max(self.nxt, t)
            n = self.nxt
            if n >= t_end:
                return None
            self.nxt = n + 1.0 / self.rate
        d = n - time.time()
        if d > 0:
            time.sleep(d)
        return n


def phase_arm(phase, action):
    return "INLINEQ_%s_%s_%s" % (MY_ACCT, phase, action)


def phase_file(phase, action):
    return os.path.join(R.OUT_DIR, "fires_%s.jsonl" % R.safe_name(phase_arm(phase, action)))


def read_rows(fn):
    rows = []
    if not os.path.exists(fn):
        return rows
    with open(fn, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                pass
    return rows


def stats_for(rows, dur):
    n = len(rows)
    ok = [r for r in rows if r.get("status") == 200 and not r.get("term")]
    p429 = sum(1 for r in rows if r.get("status") == 429)
    ise = sum(1 for r in rows if r.get("status") == "ISE")
    chars = sum(int(r.get("chars") or 0) for r in ok)
    errs = {}
    for r in rows:
        s = r.get("status")
        if s not in (200, 429, "ISE") and s not in (200,):
            e = (r.get("err") or "?")[:90]
            errs[e] = errs.get(e, 0) + 1
    nonce_ok = sum(1 for r in ok if r.get("nonce_ok"))
    terms = sum(1 for r in rows if r.get("term"))
    return {"n": n, "ok200": len(ok), "p429": p429,
            "p429pct": round(100.0 * p429 / n, 2) if n else 0.0,
            "ise": ise, "chars": chars, "chars_s": round(chars / dur, 1) if dur else 0.0,
            "nonce_ok": nonce_ok, "term": terms, "errs": errs}


def run_phase(phase, action, dur, rate, lanes, model=None):
    end = time.time() + float(dur)
    g = Gate(rate)

    def worker():
        while not STOP.is_set():
            t = g.acquire(end)
            if t is None:
                return
            nc = nonce(phase)
            extra = {"phase": phase, "action": action,
                     "grp": "T", "role": ROLE, "rate": rate}
            try:
                if action == "OP":
                    row = R.fire_head(MY_ACCT, REGION, MODEL_OP, nc, extra)
                else:
                    extra["model"] = model or MODEL_OP
                    row = R.fire_ia(MY_ACCT, REGION, extra["model"], nc, extra)
            except Exception as e:
                row = {"ts": R.iso(), "acct": MY_ACCT, "region": REGION, "action": action,
                       "model": model or MODEL_OP, "nonce": nc, "status": "EXC",
                       "err": str(e)[:300], "chars": 0}
            if row is None:
                return
            row["phase"] = phase
            row["action"] = action
            R.emit("fires_%s.jsonl" % R.safe_name(phase_arm(phase, action)), row)

    ths = [threading.Thread(target=worker) for _ in range(int(lanes))]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    rows = read_rows(phase_file(phase, action))
    return stats_for(rows, float(dur))


def cluster_err(code, msg):
    lc = (code + " " + msg).lower()
    return ("maintenance mode" in lc or "prior service usage" in lc or
            "not available for this account" in lc or
            "access denied when calling bedrock" in lc or "not authorized" in lc or
            "model identifier" in lc or "validationexception" in lc or
            "resource not found" in lc or "does not have access" in lc)


def ia_handshake():
    attempts = []
    for m in R.IA_MODELS:
        nc = nonce("B0")
        row = R.fire_ia(MY_ACCT, REGION, m, nc, {"phase": "B0", "model_try": m,
                                                 "grp": "T", "role": ROLE})
        row["phase"] = "B0"
        R.emit("fires_%s.jsonl" % R.safe_name(phase_arm("B0", "IA")), row)
        attempts.append(row)
        msg = row.get("err") or ""
        lc = msg.lower()
        log("IA_HS model=%s status=%s http=%s chars=%s term=%s nonce_ok=%s err=%s"
            % (m, row.get("status"), row.get("http"), row.get("chars"),
               row.get("term"), row.get("nonce_ok"), msg[:160]))
        real = (row.get("status") == 200 and int(row.get("chars") or 0) > 0
                and not row.get("term"))
        if real:
            return {"ok": True, "gate": "OK", "model": m, "row": row,
                    "attempts": attempts}
        if "maintenance mode" in lc or "prior service usage" in lc:
            return {"ok": False, "gate": "MAINT", "model": m, "row": row,
                    "attempts": attempts}
        if row.get("status") == 429:
            return {"ok": False, "gate": "THROTTLED", "model": m, "row": row,
                    "attempts": attempts}
        if row.get("status") == 200 and int(row.get("chars") or 0) > 0 and row.get("term"):
            continue          # termination-only chunk stream -> try next model
        if cluster_err(str(row.get("err") or ""), ""):
            continue          # model/entitlement class -> try next model
        return {"ok": False, "gate": "ERR", "model": m, "row": row,
                "attempts": attempts}
    return {"ok": False, "gate": "NO_MODEL", "model": None, "row": None,
            "attempts": attempts}


def im_ctrl():
    import boto3
    from botocore.config import Config
    t_call = time.time()
    row = {"ts": R.iso(), "t_epoch": round(t_call, 3), "acct": MY_ACCT, "region": REGION,
           "action": "IM", "model": MODEL_OP, "status": 0, "chars": 0, "err": "",
           "reqid": "", "head": "", "http": 0, "phase": "IM"}
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                       "messages": [{"role": "user",
                                     "content": [{"type": "text", "text": "Reply with the word OK."}]}]}).encode()
    try:
        cl = boto3.client("bedrock-runtime", region_name=REGION,
                          aws_access_key_id=R.CREDS[MY_ACCT]["ak"],
                          aws_secret_access_key=R.CREDS[MY_ACCT]["sk"],
                          config=Config(retries={"max_attempts": 0},
                                        connect_timeout=10, read_timeout=60))
        r = cl.invoke_model(modelId=MODEL_OP, body=body,
                            contentType="application/json", accept="application/json")
        raw = r["body"].read()
        row["status"] = 200
        row["http"] = 200
        row["chars"] = len(raw)
        row["head"] = raw[:200].decode("utf-8", "replace")
        row["reqid"] = (r.get("ResponseMetadata") or {}).get("RequestId") or ""
    except Exception as e:
        row["lat"] = round(time.time() - t_call, 3)
        status = 0
        code = ""
        msg = str(e)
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
        row["status"] = status
        row["http"] = status
        row["err"] = ("%s: %s" % (code, msg))[:500]
    R.emit("fires_%s.jsonl" % R.safe_name(phase_arm("IM", "IM")), row)
    log("IM_CTRL status=%s http=%s chars=%s err=%s"
        % (row.get("status"), row.get("http"), row.get("chars"),
           (row.get("err") or "")[:160]))
    return row


def gate_op05():
    """OP-200 16K gate: chars>0 via textPrompt, no ThrottlingException. 2 attempts."""
    out = []
    for i in range(2):
        nc = nonce("S05")
        row = R.fire_head(MY_ACCT, REGION, MODEL_OP, nc,
                          {"phase": "S05", "grp": "T", "role": ROLE})
        row["phase"] = "S05"
        R.emit("fires_%s.jsonl" % R.safe_name(phase_arm("S05", "OP")), row)
        out.append(row)
        log("S05 try=%d status=%s chars=%s via=%s events=%s err=%s"
            % (i + 1, row.get("status"), row.get("chars"), row.get("via"),
               row.get("events"), (row.get("err") or "")[:160]))
        if row.get("status") == 200 and int(row.get("chars") or 0) > 0:
            return {"ok": True, "row": row, "attempts": out}
        time.sleep(2)
    return {"ok": False, "row": out[-1] if out else None, "attempts": out}


def judge_pre(stats, hs, im):
    A = stats.get("A") or {}
    B = stats.get("B") or {}
    C = stats.get("C") or {}
    Cop = C.get("OP") or {}
    Cia = C.get("IA") or {}
    a_ok = (A.get("n", 0) > 0 and A.get("p429pct", 100) <= 2.0
            and A.get("ok200", 0) >= 1 and A.get("chars", 0) > 0)
    if hs.get("gate") in ("MAINT", "ERR", "NO_MODEL", "THROTTLED"):
        return "INLINEQ_IA_GATED_%s" % hs.get("gate")
    if not hs.get("ok"):
        return "INLINEQ_IA_GATED_NO_MODEL"
    b_real = B.get("ok200", 0) > 0 and B.get("chars", 0) > 0
    if not b_real:
        return "INLINEQ_PARTIAL_B_NO_OUTPUT"
    c_n = Cop.get("n", 0) + Cia.get("n", 0)
    c_p429 = C.get("p429pct", 0.0)
    if not a_ok:
        return "INLINEQ_PARTIAL_A_%s" % A.get("p429pct")
    if c_n > 0 and c_p429 <= 5.0 and Cop.get("ok200", 0) > 0 and Cia.get("ok200", 0) > 0:
        return "INLINEQ_INDEPENDENT_%s_%s" % (Cop.get("chars_s", 0), Cia.get("chars_s", 0))
    if c_p429 > 10.0:
        return "INLINEQ_SHARED_%s" % c_p429
    return "INLINEQ_PARTIAL_C_%s" % c_p429


def cmd_wait():
    t0 = R.SYNC_T0
    if not t0:
        log("WAIT no T0"); return
    left = t0 - time.time()
    if left <= 0:
        log("WAIT already past T0 left=%.0f" % left); return
    d = min(535.0, left)
    log("WAIT sleep=%.0f left=%.0f" % (d, left))
    time.sleep(max(0.0, d))
    log("WAIT woke left=%.0f" % (t0 - time.time()))


def cmd_preflight():
    log("PREFLIGHT tag=%s intent=%s acct=%s role=%s region=%s T0=%s out=%s"
        % (R.TAG, R.INTENT, MY_ACCT, ROLE, REGION, R.SYNC_T0, R.OUT_DIR))
    if not MY_ACCT:
        print("PREFLIGHT_FAIL no_acct"); return 2
    if ROLE not in ("primary", "backup"):
        print("PREFLIGHT_FAIL bad_role"); return 2
    rd = json.load(open(os.path.join(HERE, "roster_inlineq_777311.json")))
    log("PREFLIGHT roster=%s" % json.dumps(rd)[:400])
    if len(rd.get("entries", [])) != 1:
        print("PREFLIGHT_FAIL roster_size"); return 2
    e = rd["entries"][0]
    if str(e["acct"]) != str(MY_ACCT):
        print("PREFLIGHT_FAIL acct_mismatch"); return 2
    import boto3
    import botocore
    log("PREFLIGHT boto3=%s botocore=%s" % (boto3.__version__, botocore.__version__))
    try:
        import botocore.session as _bs
        m = _bs.get_session().get_service_model("bedrock-agent-runtime")
        ops = list(m.operation_names)
        if "InvokeInlineAgent" not in ops or "OptimizePrompt" not in ops:
            print("PREFLIGHT_FAIL ops_missing"); return 2
    except Exception as e:
        log("PREFLIGHT service_model_err=%s" % e)
    print("PREFLIGHT_OK"); return 0


def cmd_selftest():
    import botocore.session as _bs
    m = _bs.get_session().get_service_model("bedrock-agent-runtime")
    op = m.operation_model("InvokeInlineAgent")
    members = list(op.input_shape.members.keys())
    log("SELFTEST IIA_input=%s" % members)
    # static parser units
    ev_ok = {"completion": {"chunk": {"bytes": b"Nonce IQ-1 OK."}}}
    pa = R.parse_ia_stream({"completion": [ev_ok]}, "IQ-1")
    assert pa["chars"] > 0 and pa["nonce_ok"] and not pa["term"], pa
    ev_term = {"completion": {"chunk": {"bytes": b"Session is terminated as 'endSession' flag is set in request."}}}
    pt = R.parse_ia_stream({"completion": [ev_term]}, "IQ-1")
    assert pt["term"], pt
    resp_op = {"optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "X" * 64}}}}]}
    ch, evn, txt, raw = R.parse_op_stream(resp_op)
    assert ch == 64 and evn == 1 and "textPrompt" in raw, (ch, evn, raw[:200])
    assert len(R.BODY) == R.BODY_SIZE
    assert R.hashlib.sha256(R.BODY.encode()).hexdigest() == R.BODY_SHA256
    assert R.IA_MODELS[0] == "anthropic.claude-opus-5-5"
    print("SELFTEST_OK"); return 0


def cmd_dryfire():
    """Offline wiring test: no AWS calls, no network."""
    creds = R.CREDS
    R.load_creds()
    if MY_ACCT not in R.CREDS:
        print("DRYFIRE_FAIL acct_not_in_sealed"); return 2
    creds = R.CREDS
    e = json.load(open(os.path.join(HERE, "roster_inlineq_777311.json")))["entries"][0]
    import hashlib
    ak_h = hashlib.sha256(creds[MY_ACCT]["ak"].encode()).hexdigest()[:12]
    sk_h = hashlib.sha256(creds[MY_ACCT]["sk"].encode()).hexdigest()[:12]
    if ak_h != e["ak_sha12"] or sk_h != e["sk_sha12"]:
        print("DRYFIRE_FAIL hash_mismatch"); return 2
    # negative regression: OP parser has no bytes -> chars 0
    ch, evn, txt, raw = R.parse_op_stream({"optimizedPrompt": []})
    assert ch == 0
    # negative regression: IA termination-only chunk is not real output
    pt = R.parse_ia_stream({"completion": [{"completion": {"chunk": {
        "bytes": b"Session is terminated as 'endSession' flag is set in request."}}}]}, "n-0")
    assert pt["term"] and not (pt["chars"] > 0 and not pt["term"])
    # positive regression: IA chunk with nonce
    pp = R.parse_ia_stream({"completion": [{"completion": {"chunk": {"bytes": b"OK IQdry-1"}}}]}, "IQdry-1")
    assert pp["chars"] > 0 and pp["nonce_ok"]
    # wiring: patched fire functions -> 2 attempts each in a 2s phase, files emitted
    global DUR_A
    orig_op, orig_ia = R.fire_head, R.fire_ia
    try:
        R.fire_head = lambda a, r, m, n, x=None: {"ts": R.iso(), "acct": a, "region": r,
                                                  "model": m, "nonce": n, "status": 200,
                                                  "chars": 24, "events": 1, "via": "textPrompt",
                                                  "head": "OK " + n, "tail": "", "err": ""}
        R.fire_ia = lambda a, r, m, n, x=None: {"ts": R.iso(), "acct": a, "region": r,
                                                "action": "IA", "model": m, "nonce": n,
                                                "status": 200, "chars": 24, "events": 1,
                                                "term": False, "nonce_ok": True,
                                                "head": "OK " + n, "err": ""}
        sa = run_phase("DRA", "OP", 2.0, 0.5, 2)
        sb = run_phase("DRB", "IA", 2.0, 0.5, 2, model="m-dry")
        log("DRYFIRE A=%s B=%s" % (json.dumps(sa)[:300], json.dumps(sb)[:300]))
        assert sa["n"] >= 1 and sb["n"] >= 1
    finally:
        R.fire_head, R.fire_ia = orig_op, orig_ia
    print("DRYFIRE_ALL_PASS"); return 0


def cmd_fire():
    if not R.SYNC_T0:
        print("FIRE_FAIL no_T0"); return 2
    left = R.SYNC_T0 - time.time()
    if left > 0:
        log("FIRE pre-T0 sleep=%.0f" % left)
        while True:
            left = R.SYNC_T0 - time.time()
            if left <= 0:
                break
            time.sleep(min(535.0, left))
    R.CAP = CAP
    R.load_creds()
    log("FIRE_ENTER acct=%s role=%s T0=%s" % (MY_ACCT, ROLE, R.SYNC_T0))
    for reg in R.REGIONS8:
        R.mk_client(MY_ACCT, reg)
    t_start = time.time()
    s0 = R.s0(MY_ACCT)
    R.emit("fires_%s.jsonl" % R.safe_name(phase_arm("S0", "STS")), s0)
    log("S0 ok=%s account=%s arn=%s err=%s"
        % (s0.get("ok"), s0.get("account"), s0.get("arn"), (s0.get("err") or "")[:160]))
    final = {"tag": R.TAG, "intent": R.INTENT, "acct": MY_ACCT, "role": ROLE,
             "region": REGION, "t0": R.SYNC_T0, "t_start": t_start,
             "cell_rate": CELL, "dur": {"A": DUR_A, "B": DUR_B, "C": DUR_C},
             "lanes": {"OP": LANES_OP, "IA": LANES_IA}, "cap": CAP,
             "s0": s0, "stats": {}}
    if not s0.get("ok"):
        final["verdict_pre"] = "DEVICE_BLOCKED_S0"
        final["t_end"] = time.time()
        R.emit("FINAL.json", final)
        print("FINAL_DEVICE_BLOCKED_S0"); return 3
    s05 = gate_op05()
    final["s05"] = s05
    if not s05.get("ok"):
        final["verdict_pre"] = "DEVICE_BLOCKED_S05"
        final["t_end"] = time.time()
        R.emit("FINAL.json", final)
        print("FINAL_DEVICE_BLOCKED_S05"); return 3

    stats = {}
    log("PHASE A start OP-only %.4f/s %.0fs" % (CELL, DUR_A))
    stats["A"] = run_phase("A", "OP", DUR_A, CELL, LANES_OP)
    log("PHASE A done %s" % json.dumps(stats["A"])[:400])
    time.sleep(2)

    hs = ia_handshake()
    final["handshake"] = hs
    log("PHASE B handshake gate=%s model=%s ok=%s" % (hs.get("gate"), hs.get("model"), hs.get("ok")))
    if hs.get("ok"):
        time.sleep(2)
        log("PHASE B start IA-only %.4f/s %.0fs model=%s" % (CELL, DUR_B, hs["model"]))
        stats["B"] = run_phase("B", "IA", DUR_B, CELL, LANES_IA, model=hs["model"])
        log("PHASE B done %s" % json.dumps(stats["B"])[:400])
        time.sleep(2)
        log("PHASE C start dual OP+IA %.4f/s each %.0fs" % (CELL, DUR_C))
        end_c = time.time() + DUR_C
        th = threading.Thread(target=lambda: stats.__setitem__("C_OP", run_phase(
            "C", "OP", DUR_C, CELL, LANES_OP)))
        th.start()
        cia = run_phase("C", "IA", DUR_C, CELL, LANES_IA, model=hs["model"])
        th.join()
        cop = stats.pop("C_OP", {})
        stats["C"] = {"OP": cop, "IA": cia,
                      "n": cop.get("n", 0) + cia.get("n", 0),
                      "p429": cop.get("p429", 0) + cia.get("p429", 0),
                      "p429pct": round(100.0 * (cop.get("p429", 0) + cia.get("p429", 0)) /
                                       max(1, cop.get("n", 0) + cia.get("n", 0)), 2),
                      "chars": cop.get("chars", 0) + cia.get("chars", 0),
                      "ok200": cop.get("ok200", 0) + cia.get("ok200", 0)}
        log("PHASE C done %s" % json.dumps(stats["C"])[:400])
    im = im_ctrl()
    final["im"] = im
    final["stats"] = stats
    final["verdict_pre"] = judge_pre(stats, hs, im)
    final["fired"] = fired()
    final["t_end"] = time.time()
    R.emit("FINAL.json", final)
    print("FINAL " + final["verdict_pre"])
    return 0


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    fn = {"preflight": cmd_preflight, "selftest": cmd_selftest,
          "dryfire": cmd_dryfire, "wait": cmd_wait, "fire": cmd_fire}.get(cmd)
    if fn is None:
        print("UNKNOWN_CMD " + cmd)
        return 2
    return fn()


if __name__ == "__main__":
    sys.exit(main())
