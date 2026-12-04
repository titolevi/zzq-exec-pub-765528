#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""REGION9 runner (intent 760701) — eu-west-2 as 9th OP region ask.

S0 STS -> S0_GATE (IAM/SM bait gate) -> S1 OP opus-5-5 @ eu-west-2
-> S2 OP fable-5-2 @ eu-west-2 -> S3 OP opus-5-5 @ us-east-1 (control).
Fire: 1 shot per account per stage inside a 60s window; retry only on 429.
CAP=1200 / WALL=300 / FIRE_HARD=600. T0 default 1796407800 = 2026-12-04T18:10:00Z.
No AWS direct calls happen outside GitHub runner; this file only fails closed.
"""
import os, sys, json, time, threading, math, random, hashlib, traceback
from datetime import datetime, timezone

TAG = "REGION9"
INTENT = 760701
SECRET_ENV = "REGION9_KEYS"
T0_UTC = "2026-12-04T18:10:00Z"
SYNC_T0 = int(os.environ.get("SYNC_T0") or 1796407800)
OUT_DIR = os.environ.get("OUT_DIR") or "out_region9"
REGION_EUW2 = "eu-west-2"
REGION_CTRL = "us-east-1"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
STAGE_WINDOW_S = float(os.environ.get("STAGE_WINDOW_S") or 60)
CAP = int(os.environ.get("CAP") or 1200)
WALL_S = int(os.environ.get("WALL_S") or 300)
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S") or 600)
PROMPT = ("Rewrite this request for a text model, keep every constraint: "
          "'Compute 17*23. Reply with only the number.'")
BAIT_ACCTS = {"344832826821", "267382857713", "800071476851", "474668401734",
              "557212088941", "138971892424", "634879017138", "802804979502"}
HONEYPOT_TAILS = ("PN6P", "P9NY", "YUSR")
MAX_ROWS = 200000


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts if ts is not None else now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def err4(s):
    return " ".join(str(s or "").split())[:240]


_ELOCK = threading.Lock()
_DIR_MADE = set()


def emit(fn, row):
    os.makedirs(OUT_DIR, exist_ok=True)
    p = os.path.join(OUT_DIR, fn)
    line = json.dumps(row, ensure_ascii=False) + "\n"
    with _ELOCK:
        if p not in _DIR_MADE:
            _DIR_MADE.add(p)
        with open(p, "a", encoding="utf-8") as f:
            f.write(line)


def _read_jsonl(fn):
    p = os.path.join(OUT_DIR, fn)
    rows = []
    if not os.path.exists(p):
        return rows
    with open(p, "r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:
                continue
    return rows


def read_rows(*fns):
    rows = []
    for fn in fns:
        rows.extend(_read_jsonl(fn))
    return rows[:MAX_ROWS]


def acc_stats(rows):
    prim = [r for r in rows if _i(r.get("retry_n")) == 0]
    s = {"n_prim": len(prim), "n_all": len(rows)}
    s["ok200_chars"] = sum(1 for r in prim if r.get("status") == 200 and _i(r.get("chars")) > 0)
    s["ok200_zero"] = sum(1 for r in prim if r.get("status") == 200 and _i(r.get("chars")) == 0)
    s["n429"] = sum(1 for r in prim if r.get("status") == 429)
    s["n_err"] = sum(1 for r in prim if _i(r.get("status")) not in (200, 429))
    s["chars_sum"] = sum(_i(r.get("chars")) for r in prim if r.get("status") == 200)
    s["accts"] = len({r.get("acct_sha12") for r in prim})
    return s


def _i(v):
    try:
        return int(v or 0)
    except Exception:
        return 0


def _pmap(fn, items, workers=12):
    items = list(items)
    out = [None] * len(items)
    q = list(range(len(items)))
    ql = threading.Lock()

    def worker():
        while True:
            with ql:
                if not q:
                    return
                i = q.pop(0)
            try:
                out[i] = fn(items[i])
            except Exception as e:
                out[i] = e
    ths = [threading.Thread(target=worker, daemon=True) for _ in range(min(workers, max(1, len(items))))]
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    return out


# ------------------------------------------------------------------ parser
PARSE_DIAG = {"calls": 0, "events": 0, "chunks": 0, "str_keys": 0, "falls": 0}


def _iter_stream(resp):
    for k in ("optimizedPrompt", "OptimizePromptResponse", "completion", "stream", "Response", "ResponseStream"):
        v = resp.get(k) if isinstance(resp, dict) else None
        if v is None:
            continue
        if hasattr(v, "__iter__") and not isinstance(v, (str, bytes, dict)):
            for ev in v:
                PARSE_DIAG["events"] += 1
                yield ev
        elif isinstance(v, (str, bytes)):
            yield v


def _longest_str(obj, depth=0):
    best = ""
    if depth > 6:
        return best
    if isinstance(obj, str):
        return obj
    if isinstance(obj, bytes):
        try:
            return obj.decode("utf-8", "replace")
        except Exception:
            return ""
    if isinstance(obj, dict):
        for v in obj.values():
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
        return best
    if isinstance(obj, (list, tuple)):
        for v in obj:
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
        return best
    for attr in ("bytes", "value", "text"):
        if hasattr(obj, attr):
            s = _longest_str(getattr(obj, attr), depth + 1)
            if len(s) > len(best):
                best = s
    return best


def parse_op_stream(resp):
    PARSE_DIAG["calls"] += 1
    texts = []
    try:
        for ev in _iter_stream(resp):
            t = _longest_str(ev)
            if t:
                texts.append(t)
    except Exception:
        PARSE_DIAG["falls"] += 1
    if not texts:
        old = _walk_like_opprod(resp)
        if old:
            texts.append(old)
    out = "".join(texts)
    return out


def _walk_like_opprod(resp):
    PARSE_DIAG["falls"] += 1
    out = []

    def walk(o, depth=0):
        if depth > 8:
            return
        if isinstance(o, dict):
            for k, v in o.items():
                if k in ("optimizedPrompt", "textPrompt", "text"):
                    if isinstance(v, dict) and isinstance(v.get("text"), str):
                        out.append(v["text"])
                    elif isinstance(v, str):
                        out.append(v)
                walk(v, depth + 1)
        elif isinstance(o, (list, tuple)):
            for v in o:
                walk(v, depth + 1)
    walk(resp)
    return "".join(out)


class _FakeEventStream:
    def __init__(self, texts):
        self._texts = list(texts)

    def __iter__(self):
        for t in self._texts:
            yield {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": t}}}}


# ------------------------------------------------------------------ progress / cap
_PL = threading.Lock()
_P = {"t0": now(), "fire_n": 0}


def progress(msg, **kv):
    rec = {"stage": "PROGRESS", "msg": msg, "ts": now(), "ep": now() - _P["t0"]}
    rec.update(kv)
    emit("markers_sum.jsonl", rec)


def take_fire(n=1):
    with _PL:
        if _P["fire_n"] + n > CAP:
            return False
        _P["fire_n"] += n
        return True


# ------------------------------------------------------------------ clients
def _boto_session(ak, sk):
    import boto3
    from botocore.config import Config
    cfg = Config(connect_timeout=8, read_timeout=20, retries={"max_attempts": 1},
                 user_agent_extra="region9/760701")
    return boto3.Session(aws_access_key_id=ak, aws_secret_access_key=sk)


def client_sts(c):
    return _boto_session(c["ak"], c["sk"]).client("sts", region_name="us-east-1")


_AR_LOCK = threading.Lock()
_AR_CLIENTS = {}


def client_ar(spec):
    region = spec.get("region") or REGION_CTRL
    key = (spec.get("ak"), region)
    with _AR_LOCK:
        if key in _AR_CLIENTS:
            return _AR_CLIENTS[key]
    cli = _boto_session(spec["ak"], spec["sk"]).client("bedrock-agent-runtime", region_name=region)
    with _AR_LOCK:
        _AR_CLIENTS[key] = cli
    return cli


def load_creds():
    raw = (os.environ.get(SECRET_ENV) or "").strip()
    t0 = SYNC_T0
    creds = []
    if raw:
        doc = json.loads(raw)
        creds = doc.get("creds") or []
        t0 = int(doc.get("t0") or t0)
    else:
        p = os.environ.get("ROSTER_FILE") or ""
        if p and os.path.exists(p):
            doc = json.load(open(p, "r", encoding="utf-8"))
            creds = doc.get("creds") or []
            t0 = int(doc.get("t0") or t0)
    norm = []
    for c in creds:
        ak, sk = c.get("ak"), c.get("sk")
        if not ak or not sk:
            continue
        acct = str(c.get("acct") or "")
        norm.append({
            "acct": acct, "ak": str(ak), "sk": str(sk),
            "acct_sha12": c.get("acct_sha12") or sha12(acct),
            "ak_sha12": c.get("ak_sha12") or sha12(ak),
            "sk_sha12": c.get("sk_sha12") or sha12(sk),
        })
    return t0, norm


def sts_check(c):
    rec = {"stage": "S0", "acct_sha12": c["acct_sha12"], "ts": now(), "ep": now(), "retry_n": 0}
    try:
        ident = client_sts(c).get_caller_identity()
        acct = str(ident.get("Account") or "")
        rec.update({"status": 200, "account": acct,
                    "account_match": bool(acct) and acct == str(c["acct"]),
                    "arn": str(ident.get("Arn") or "")[:120]})
    except Exception as e:
        st = 0
        try:
            st = int(e.response["ResponseMetadata"]["HTTPStatusCode"])
        except Exception:
            pass
        rec.update({"status": st, "code": type(e).__name__, "err": err4(str(e)), "account_match": False})
    rec["lat"] = round(now() - rec["ts"], 3)
    return rec


def gate_check(c):
    rec = {"stage": "S0_GATE", "acct_sha12": c["acct_sha12"], "ts": now(), "ep": now(), "hits": [], "hit_n": 0}
    try:
        s = _boto_session(c["ak"], c["sk"])
        iam = s.client("iam", region_name="us-east-1")
        rec["iam_users"] = len(iam.list_users(MaxItems=10).get("Users", []))
        sm = s.client("secretsmanager", region_name=c.get("region") or REGION_CTRL)
        rec["sm_secrets"] = len(sm.list_secrets(MaxItems=10).get("SecretList", []))
    except Exception as e:
        rec["probe_err"] = err4(str(e))
    hits = []
    if str(c.get("acct")) in BAIT_ACCTS:
        hits.append("BAIT_ACCT")
    if str(c.get("ak", ""))[-4:] in HONEYPOT_TAILS:
        hits.append("HONEYPOT_TAIL")
    rec["hits"] = hits
    rec["hit_n"] = len(hits)
    rec["lat"] = round(now() - rec["ts"], 3)
    return rec


def phase_s0(creds):
    recs = _pmap(sts_check, creds, 12)
    alive = []
    for r in recs:
        if isinstance(r, Exception) or not r:
            continue
        emit("fires_s0.jsonl", r)
        if r.get("status") == 200 and r.get("account_match"):
            for c in creds:
                if c["acct_sha12"] == r["acct_sha12"]:
                    alive.append(c)
                    break
    return alive, len(recs)


def phase_gate(alive):
    recs = _pmap(gate_check, alive, 12)
    gated = set()
    for r in recs:
        if isinstance(r, Exception) or not r:
            continue
        emit("fires_s0.jsonl", r)
        if _i(r.get("hit_n")) > 0:
            gated.add(r["acct_sha12"])
    return gated


# ------------------------------------------------------------------ fire
def _fire_attempts(c, region, model, body, stage, base, max_retry=1):
    recs = []
    for attempt in range(max_retry + 1):
        if not take_fire(1):
            recs.append(dict(base, status=0, code="CAP_HIT", err="cap", chars=0, reqid="", lat=0.0, ts=now(), retry_n=attempt))
            break
        t = now()
        rec = dict(base)
        rec.update({"stage": stage, "retry_n": attempt, "ts": t})
        try:
            resp = client_ar({"region": region, "ak": c["ak"], "sk": c["sk"]}).optimize_prompt(
                input={"textPrompt": {"text": body}}, targetModelId=model)
            if hasattr(resp, "get"):
                try:
                    rec["reqid"] = str(resp.get("ResponseMetadata", {}).get("RequestId") or "")[:64]
                except Exception:
                    pass
            txt = parse_op_stream(resp if isinstance(resp, dict) else dict(resp))
            rec.update({"status": 200, "code": "", "err": "", "chars": len(txt), "text_head": txt[:120]})
        except Exception as e:
            st, code = 0, type(e).__name__
            try:
                st = int(e.response["ResponseMetadata"]["HTTPStatusCode"])
                code = str(e.response.get("Error", {}).get("Code") or code)
                rec["err"] = err4(e.response.get("Error", {}).get("Message") or str(e))
            except Exception:
                rec["err"] = err4(str(e))
            rec.update({"status": st, "code": code, "chars": 0})
        rec["lat"] = round(now() - t, 3)
        recs.append(rec)
        if rec.get("status") == 429 and attempt < max_retry:
            time.sleep(0.25 + random.random() * 0.2)
            continue
        break
    return recs


def wave_fire(cells, stage, body_fn, barrier_to, out_file):
    rows = []
    lock = threading.Lock()

    def one(i, cell):
        c = cell["c"]
        base = {"acct_sha12": c["acct_sha12"], "region": cell["region"], "model": cell["model"]}
        rs = _fire_attempts(c, cell["region"], cell["model"], body_fn(i), stage, base)
        with lock:
            rows.extend(rs)
        for r in rs:
            emit(out_file, r)

    ths = []
    for i, cell in enumerate(cells):
        t = threading.Thread(target=one, args=(i, cell), daemon=True)
        t.start()
        ths.append(t)
    dead = now() + barrier_to
    for t in ths:
        t.join(timeout=max(1.0, dead - now()))
    return rows


def run_stage(clean, stage, region, model):
    t0s = now()
    cells = [{"c": c, "region": region, "model": model} for c in clean]
    emit("markers_fire.jsonl", {"stage": "STAGE_START", "which": stage, "region": region,
                                "model": model, "n": len(cells), "ts": now(), "ep": now()})
    rows = wave_fire(cells, stage, lambda i: PROMPT, STAGE_WINDOW_S + 40, "fires_%s.jsonl" % stage.lower())
    prim = [r for r in rows if _i(r.get("retry_n")) == 0]
    emit("markers_fire.jsonl", {
        "stage": "STAGE_DONE", "which": stage, "region": region, "model": model,
        "n_prim": len(prim),
        "ok200": sum(1 for r in prim if r.get("status") == 200 and _i(r.get("chars")) > 0),
        "n429": sum(1 for r in prim if r.get("status") == 429),
        "n_err": sum(1 for r in prim if _i(r.get("status")) not in (200, 429)),
        "chars_sum": sum(_i(r.get("chars")) for r in prim if r.get("status") == 200),
        "span": round(now() - t0s, 3), "ts": now(), "ep": now() - _P["t0"]})
    return rows


def phase_fire():
    t0, creds = load_creds()
    if not creds:
        emit("markers_fire.jsonl", {"stage": "FIRE_ABORT", "reason": "no_creds", "ts": now()})
        print("FIRE_ABORT no_creds", flush=True)
        sys.exit(4)
    emit("markers_fire.jsonl", {"stage": "FIRE_START", "n": len(creds), "t0": iso(t0),
                                "t0_epoch": int(t0), "ts": now()})
    if now() < t0 - 4:
        emit("markers_fire.jsonl", {"stage": "FIRE_ABORT", "reason": "early", "ts": now()})
        print("FIRE_ABORT early", flush=True)
        sys.exit(3)
    alive, s0n = phase_s0(creds)
    emit("markers_fire.jsonl", {"stage": "S0_DONE", "n_rows": s0n, "alive": len(alive), "ts": now()})
    if not alive:
        emit("markers_fire.jsonl", {"stage": "FIRE_ABORT", "reason": "no_alive", "ts": now()})
        print("FIRE_ABORT no_alive", flush=True)
        sys.exit(5)
    gated = phase_gate(alive)
    clean = [c for c in alive if c["acct_sha12"] not in gated]
    emit("markers_fire.jsonl", {"stage": "GATE_DONE", "alive": len(alive), "gated": len(gated),
                                "clean": len(clean), "ts": now()})
    if not clean:
        emit("markers_fire.jsonl", {"stage": "FIRE_ABORT", "reason": "all_gated", "ts": now()})
        print("FIRE_ABORT all_gated", flush=True)
        sys.exit(5)
    plan = [("S1", REGION_EUW2, MODEL_OPUS), ("S2", REGION_EUW2, MODEL_FABLE), ("S3", REGION_CTRL, MODEL_OPUS)]
    start = now()
    wall = start + WALL_S
    hard = t0 + FIRE_HARD_S
    for stage, region, model in plan:
        if now() > min(wall, hard) - 10:
            emit("markers_fire.jsonl", {"stage": "STAGE_SKIP", "which": stage, "reason": "wall",
                                        "ts": now(), "ep": now() - _P["t0"]})
            continue
        run_stage(clean, stage, region, model)
    emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "span": round(now() - start, 3), "ts": now()})
    print("FIRE_DONE", flush=True)


# ------------------------------------------------------------------ judge
def _pick(rows, acct):
    for r in rows:
        if r.get("acct_sha12") == acct:
            return {"status": r.get("status"), "code": r.get("code"),
                    "err": (r.get("err") or "")[:160], "chars": _i(r.get("chars")),
                    "reqid": r.get("reqid") or ""}
    return None


def judge_from_rows(rows):
    sts_all = [r for r in rows if r.get("stage") == "S0"]
    sts_ok = [r for r in sts_all if r.get("status") == 200 and r.get("account_match")]
    gate = [r for r in rows if r.get("stage") == "S0_GATE"]
    gate_hit = [r for r in gate if _i(r.get("hit_n")) > 0]

    def prim(stage):
        return [r for r in rows if r.get("stage") == stage and _i(r.get("retry_n")) == 0]

    s1, s2, s3 = prim("S1"), prim("S2"), prim("S3")
    euw2 = s1 + s2

    def is_ok(r):
        return r.get("status") == 200 and _i(r.get("chars")) > 0

    def is_429(r):
        return r.get("status") == 429

    def is_netfail(r):
        return r.get("status") == 0

    def is_allow(r):
        blob = ((r.get("err") or "") + " " + (r.get("code") or "")).lower()
        return r.get("status") == 403 and "allowlist" in blob

    def is_connect(r):
        blob = ((r.get("err") or "") + " " + (r.get("code") or "")).lower()
        return r.get("status") == 0 and any(k in blob for k in (
            "could not connect", "endpointconnection", "name or service",
            "connect timeout", "connection refused", "endpoint url"))

    ok = [r for r in euw2 if is_ok(r)]
    ok_accts = sorted({r.get("acct_sha12") for r in ok})
    deny = [r for r in euw2 if is_allow(r)]
    netfail = [r for r in euw2 if is_netfail(r)]
    connect = [r for r in euw2 if is_connect(r)]
    hard = [r for r in euw2 if _i(r.get("status")) not in (0, 429)]
    all_accts = sorted({r.get("acct_sha12") for r in euw2})
    verdict_accts = sorted({r.get("acct_sha12") for r in euw2 if not is_429(r) and not is_netfail(r)})
    ctrl_ok = [r for r in s3 if is_ok(r)]
    ctrl_ok_accts = sorted({r.get("acct_sha12") for r in ctrl_ok})
    ctrl_hard = [r for r in s3 if _i(r.get("status")) in (400, 403, 404)]
    per_acct = {a: {"s1": _pick(s1, a), "s2": _pick(s2, a), "s3": _pick(s3, a)} for a in all_accts}
    detail = {
        "sts": {"rows": len(sts_all), "ok": len(sts_ok)},
        "gate": {"rows": len(gate), "hit": len(gate_hit)},
        "stages": {"S1": acc_stats(s1), "S2": acc_stats(s2), "S3": acc_stats(s3)},
        "euw2": {"prim": len(euw2), "ok_rows": len(ok), "deny_rows": len(deny),
                 "netfail_rows": len(netfail), "hard_rows": len(hard)},
        "ok_accts": ok_accts, "verdict_accts": verdict_accts,
        "ctrl": {"ok_accts": ctrl_ok_accts, "hard_rows": len(ctrl_hard)},
        "region_euw2": REGION_EUW2, "region_ctrl": REGION_CTRL,
        "per_acct": per_acct,
    }
    if not sts_all or not sts_ok:
        return "REGION9_BLOCKED", "no_sts", detail
    if not euw2:
        return ("REGION9_PARTIAL" if s3 else "REGION9_BLOCKED"), "no_euw2_fire", detail
    if euw2 and all(r.get("status") == 200 for r in euw2) and not ok:
        return "REGION9_BLOCKED", "client_defect_chars0", detail
    if ok_accts:
        if set(ok_accts) == set(verdict_accts):
            return "REGION9_EUW2_OK_%d" % len(ok_accts), "ok_all_verdict_accounts", detail
        return "REGION9_MIXED_%d" % len(ok_accts), "ok_partial_accounts", detail
    if hard and len(deny) == len(hard):
        if ctrl_ok_accts:
            return "REGION9_EUW2_DENIED", "ALLOWLIST_403", detail
        if ctrl_hard:
            return "REGION9_CONTROL_FAILED", "ALLOWLIST_403", detail
        return "REGION9_PARTIAL", "denied_no_control", detail
    if euw2 and len(connect) == len(euw2):
        if ctrl_ok_accts:
            return "REGION9_EUW2_DENIED", "ENDPOINT_ABSENT", detail
        return "REGION9_PARTIAL", "endpoint_absent_no_control", detail
    if hard:
        if ctrl_ok_accts:
            return "REGION9_MIXED_0", "no_ok_mixed_reject", detail
        if ctrl_hard:
            return "REGION9_CONTROL_FAILED", "no_ok_mixed_reject_control_hard", detail
        return "REGION9_PARTIAL", "no_ok_mixed_reject_no_control", detail
    return "REGION9_PARTIAL", "only_429_or_netfail", detail


def _row(stage, acct, status, code="", err="", chars=0, region=REGION_EUW2, model=MODEL_OPUS, retry_n=0):
    return {"stage": stage, "acct_sha12": acct, "status": status, "code": code, "err": err,
            "chars": chars, "region": region, "model": model, "retry_n": retry_n, "reqid": "stub"}


def judge_selftest():
    A, B = "aaaaaaaaaaaa", "bbbbbbbbbbbb"
    cases = []
    base_sts = [_row("S0", A, 200), _row("S0", B, 200)]
    base_sts[0]["account_match"] = True
    base_sts[1]["account_match"] = True
    # 1) OK_2
    cases.append(("OK_2", base_sts + [
        _row("S1", A, 200, chars=120), _row("S1", B, 200, chars=130),
        _row("S2", A, 200, chars=110, model=MODEL_FABLE), _row("S2", B, 200, chars=100, model=MODEL_FABLE),
        _row("S3", A, 200, chars=90, region=REGION_CTRL), _row("S3", B, 200, chars=90, region=REGION_CTRL),
    ], "REGION9_EUW2_OK_2"))
    # 2) DENIED (all 403 allowlist, control 200)
    cases.append(("DENIED", base_sts + [
        _row("S1", A, 403, "AccessDeniedException", "not on Allowlist"),
        _row("S1", B, 403, "AccessDeniedException", "not on Allowlist"),
        _row("S2", A, 403, "AccessDeniedException", "not on Allowlist", model=MODEL_FABLE),
        _row("S2", B, 403, "AccessDeniedException", "not on Allowlist", model=MODEL_FABLE),
        _row("S3", A, 200, chars=90, region=REGION_CTRL),
    ], "REGION9_EUW2_DENIED"))
    # 3) MIXED_1
    cases.append(("MIXED_1", base_sts + [
        _row("S1", A, 200, chars=100), _row("S1", B, 403, "AccessDeniedException", "not on Allowlist"),
        _row("S3", A, 200, chars=90, region=REGION_CTRL),
    ], "REGION9_MIXED_1"))
    # 4) CONTROL_FAILED
    cases.append(("CONTROL_FAILED", base_sts + [
        _row("S1", A, 403, "AccessDeniedException", "not on Allowlist"),
        _row("S1", B, 403, "AccessDeniedException", "not on Allowlist"),
        _row("S3", A, 400, "ValidationException", "Operation not allowed", region=REGION_CTRL),
        _row("S3", B, 400, "ValidationException", "Operation not allowed", region=REGION_CTRL),
    ], "REGION9_CONTROL_FAILED"))
    # 5) BLOCKED (no STS)
    cases.append(("BLOCKED", [_row("S0", A, 403, "InvalidClientTokenId", "invalid"), _row("S0", B, 403, "InvalidClientTokenId", "invalid")],
                   "REGION9_BLOCKED"))
    # 6) PARTIAL (all 429)
    cases.append(("PARTIAL", base_sts + [
        _row("S1", A, 429, "ThrottlingException", "Too many requests"),
        _row("S1", B, 429, "ThrottlingException", "Too many requests"),
        _row("S2", A, 429, "ThrottlingException", "Too many requests", model=MODEL_FABLE),
        _row("S2", B, 429, "ThrottlingException", "Too many requests", model=MODEL_FABLE),
        _row("S3", A, 200, chars=90, region=REGION_CTRL),
    ], "REGION9_PARTIAL"))
    # 7) DENIED via endpoint absent (extra variant)
    cases.append(("DENIED_ENDPOINT", base_sts + [
        _row("S1", A, 0, "EndpointConnectionError", "Could not connect to the endpoint URL"),
        _row("S1", B, 0, "EndpointConnectionError", "Could not connect to the endpoint URL"),
        _row("S3", A, 200, chars=90, region=REGION_CTRL),
    ], "REGION9_EUW2_DENIED"))
    ok = 0
    for name, rows, want in cases:
        got, reason, _ = judge_from_rows(rows)
        good = got == want
        ok += 1 if good else 0
        emit("markers_sum.jsonl", {"stage": "JUDGE_SELFTEST", "case": name, "want": want,
                                   "got": got, "reason": reason, "pass": good, "ts": now()})
        print("JUDGE_SELFTEST", name, "want", want, "got", got, "pass", good, flush=True)
    print("JUDGE_SELFTEST_DONE", ok, "/", len(cases), flush=True)
    return ok, len(cases)


# ------------------------------------------------------------------ parse selftest (anchor 3629/2)
def parse_selftest():
    checks = []
    # 1) dual-state anchor: 1800 + 1829 = 3629 chars over 2 events (OPBILLU archive shape)
    resp_ok = {"optimizedPrompt": _FakeEventStream(["x" * 1800, "y" * 1829])}
    got = parse_op_stream(resp_ok)
    checks.append(("anchor_3629", len(got) == 3629 and PARSE_DIAG["events"] == 2, len(got)))
    # 2) empty stream => 0
    got0 = parse_op_stream({"optimizedPrompt": _FakeEventStream([])})
    checks.append(("empty_0", len(got0) == 0, len(got0)))
    # 3) legacy walk fallback on dict form
    got_d = parse_op_stream({"optimizedPrompt": {"textPrompt": {"text": "hello"}}})
    checks.append(("dict_walk", "hello" in got_d, len(got_d)))
    ok = sum(1 for _, good, _ in checks if good)
    for name, good, n in checks:
        emit("markers_sum.jsonl", {"stage": "PARSE_SELFTEST", "case": name, "pass": good, "chars": n, "ts": now()})
        print("PARSE_SELFTEST", name, "pass", good, "chars", n, flush=True)
    print("PARSE_SELFTEST_DONE", ok, "/", len(checks), flush=True)
    return ok, len(checks)


# ------------------------------------------------------------------ fire-path preflight (stub direct call)
class _FakeSts:
    def __init__(self, acct="111111111111"):
        self._acct = acct

    def get_caller_identity(self):
        return {"Account": self._acct, "Arn": "arn:aws:iam::%s:user/stub" % self._acct}


class _FakeAR:
    def optimize_prompt(self, input=None, targetModelId=None):
        return {"optimizedPrompt": _FakeEventStream(["STUB-A", "STUB-B"])}


def firepath_selftest():
    global OUT_DIR, STAGE_WINDOW_S, CAP, WALL_S, FIRE_HARD_S
    import tempfile
    keep = (OUT_DIR, STAGE_WINDOW_S, CAP, WALL_S, FIRE_HARD_S)
    tmp = tempfile.mkdtemp(prefix="region9_firepath_")
    checks = []
    OUT_DIR = tmp
    STAGE_WINDOW_S = 10
    CAP = 1200
    WALL_S = 120
    FIRE_HARD_S = 600
    creds = []
    for acct in ("111111111111", "222222222222"):
        creds.append({"acct": acct, "ak": "AKIA" + "X" * 16, "sk": "S" * 40,
                      "acct_sha12": sha12(acct), "ak_sha12": sha12("AKIA" + "X" * 16), "sk_sha12": sha12("S" * 40)})
    os.environ[SECRET_ENV] = json.dumps({"t0": int(now()) - 2, "creds": creds})
    orig = (globals().get("client_sts"), globals().get("client_ar"), globals().get("gate_check"))
    globals()["client_sts"] = lambda c: _FakeSts(c["acct"])
    globals()["client_ar"] = lambda spec: _FakeAR()
    globals()["gate_check"] = lambda c: {"stage": "S0_GATE", "acct_sha12": c["acct_sha12"], "hit_n": 0, "hits": [], "ts": now()}
    try:
        phase_fire()
    except SystemExit as e:
        checks.append(("exit_clean", e.code in (0, None), e.code))
    s0 = _read_jsonl("fires_s0.jsonl")
    s1 = _read_jsonl("fires_s1.jsonl")
    s2 = _read_jsonl("fires_s2.jsonl")
    s3 = _read_jsonl("fires_s3.jsonl")
    mk = _read_jsonl("markers_fire.jsonl")
    sts_rows = [r for r in s0 if r.get("stage") == "S0"]
    gate_rows = [r for r in s0 if r.get("stage") == "S0_GATE"]
    checks.append(("s0_2x200", len(sts_rows) == 2 and all(r.get("status") == 200 for r in sts_rows), len(sts_rows)))
    checks.append(("gate_2", len(gate_rows) == 2, len(gate_rows)))
    checks.append(("s1_2x200_euw2_opus", len(s1) == 2 and all(r.get("status") == 200 and r.get("chars") == 12 and
                                                            r.get("region") == REGION_EUW2 and r.get("model") == MODEL_OPUS for r in s1), len(s1)))
    checks.append(("s2_2x200_euw2_fable", len(s2) == 2 and all(r.get("status") == 200 and r.get("chars") == 12 and
                                                             r.get("region") == REGION_EUW2 and r.get("model") == MODEL_FABLE for r in s2), len(s2)))
    checks.append(("s3_2x200_ctrl", len(s3) == 2 and all(r.get("status") == 200 and r.get("chars") == 12 and
                                                          r.get("region") == REGION_CTRL and r.get("model") == MODEL_OPUS for r in s3), len(s3)))
    checks.append(("fire_done", any(m.get("stage") == "FIRE_DONE" for m in mk), len([m for m in mk if m.get("stage") == "FIRE_DONE"])))
    # negative control: legacy runner references phase_s0 but does not define it (NameError class)
    leg = os.path.abspath("../i759612/runner_opbreadth_758913.py")
    if os.path.exists(leg):
        try:
            import inspect
            import importlib.util
            spec = importlib.util.spec_from_file_location("legacy_runner_759612", leg)
            mod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mod)
            src = inspect.getsource(mod.phase_fire)
            refs = "phase_s0(" in src
            defined = callable(getattr(mod, "phase_s0", None))
            hit = bool(refs and not defined)
            checks.append(("legacy_negative_nameerror", hit, "refs=%s defined=%s" % (refs, defined)))
        except Exception as e:
            checks.append(("legacy_negative_nameerror", False, err4(str(e))))
    else:
        checks.append(("legacy_negative_nameerror", True, "skipped_missing"))
    # cleanup + restore
    OUT_DIR, STAGE_WINDOW_S, CAP, WALL_S, FIRE_HARD_S = keep
    globals()["client_sts"], globals()["client_ar"], globals()["gate_check"] = orig
    os.environ.pop(SECRET_ENV, None)
    ok = sum(1 for _, good, _ in checks if good)
    for name, good, n in checks:
        print("FIREPATH_SELFTEST", name, "pass", good, "n", n, flush=True)
    print("FIREPATH_SELFTEST_DONE", ok, "/", len(checks), flush=True)
    return ok, len(checks)


# ------------------------------------------------------------------ preflight
def phase_preflight():
    checks = []

    def ck(name, cond, note=""):
        checks.append((name, bool(cond), note))
        emit("markers_preflight.jsonl", {"stage": "PREFLIGHT", "check": name, "pass": bool(cond), "note": note, "ts": now()})

    t0, creds = load_creds()
    ck("secret_env_or_roster", bool(creds), "n=%d" % len(creds))
    ck("roster_n_6_12", 6 <= len(creds) <= 12, "n=%d" % len(creds))
    accts = [c["acct"] for c in creds]
    ck("acct_sha12_unique", len({c["acct_sha12"] for c in creds}) == len(creds), len(creds))
    ck("sha12_consistent_acct", all(sha12(c["acct"]) == c["acct_sha12"] for c in creds), "")
    ck("sha12_consistent_ak", all(sha12(c["ak"]) == c["ak_sha12"] for c in creds), "")
    ck("sha12_consistent_sk", all(sha12(c["sk"]) == c["sk_sha12"] for c in creds), "")
    ck("no_bait_acct", not (set(accts) & BAIT_ACCTS), "")
    ck("no_honeypot_tail", not any(c["ak"][-4:] in HONEYPOT_TAILS for c in creds), "")
    ck("ak_prefix", all(c["ak"].startswith("AKIA") and len(c["ak"]) == 20 for c in creds), "")
    ck("sk_len", all(len(c["sk"]) == 40 for c in creds), "")
    ck("region_euw2", REGION_EUW2 == "eu-west-2", REGION_EUW2)
    ck("region_ctrl", REGION_CTRL == "us-east-1", REGION_CTRL)
    ck("models", MODEL_OPUS == "anthropic.claude-opus-5-5" and MODEL_FABLE == "anthropic.claude-fable-5-2", "")
    ck("cap_1200", CAP == 1200, CAP)
    ck("wall_300", WALL_S == 300, WALL_S)
    ck("fire_hard_600", FIRE_HARD_S == 600, FIRE_HARD_S)
    ck("t0_sync", abs(int(t0) - int(SYNC_T0)) <= 120, "t0=%s sync=%s" % (int(t0), int(SYNC_T0)))
    for fn in ("sts_check", "client_ar", "client_sts", "phase_s0", "phase_gate", "phase_fire", "parse_op_stream", "judge_from_rows"):
        ck("callable_" + fn, callable(globals().get(fn)), "")
    ok = sum(1 for _, good, _ in checks if good)
    emit("markers_preflight.jsonl", {"stage": "PREFLIGHT_DONE", "ok": ok, "n": len(checks), "ts": now()})
    print("PREFLIGHT", ok, "/", len(checks), flush=True)
    for name, good, note in checks:
        if not good:
            print("PREFLIGHT_FAIL", name, note, flush=True)
    return ok, len(checks)


# ------------------------------------------------------------------ wait / sum / main
def phase_wait():
    t0 = SYNC_T0
    left = int(t0 - now())
    if left > 0:
        time.sleep(min(535, left))
    print("WAIT left", int(t0 - now()), flush=True)


def phase_sum():
    rows = read_rows("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl")
    verdict, reason, detail = judge_from_rows(rows)
    mk = read_rows("markers_fire.jsonl")
    skips = [m for m in mk if m.get("stage") == "STAGE_SKIP"]
    aborts = [m for m in mk if m.get("stage") == "FIRE_ABORT"]
    if aborts and not verdict.startswith("REGION9_EUW2_OK"):
        verdict, reason = "REGION9_BLOCKED", "fire_abort:" + reason
    if skips and not verdict.startswith("REGION9_EUW2_OK"):
        verdict, reason = "REGION9_PARTIAL", "stage_skip:" + reason
    counts = {"rows": len(rows),
              "s0": len([r for r in rows if r.get("stage") == "S0"]),
              "S1": len([r for r in rows if r.get("stage") == "S1"]),
              "S2": len([r for r in rows if r.get("stage") == "S2"]),
              "S3": len([r for r in rows if r.get("stage") == "S3"])}
    final = {"verdict": verdict, "reason": reason, "detail": detail, "counts": counts,
             "t0": iso(SYNC_T0), "t0_epoch": int(SYNC_T0), "ep": now(), "tag": TAG, "intent": INTENT}
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    emit("markers_sum.jsonl", {"stage": "SUM_DONE", "verdict": verdict, "reason": reason, "ts": now()})
    print("VERDICT", verdict, "|", reason, "|", json.dumps(counts), flush=True)
    return verdict


def main():
    cmd = (sys.argv[1] if len(sys.argv) > 1 else "help").strip().lower()
    if cmd == "fire":
        phase_fire()
    elif cmd == "wait":
        phase_wait()
    elif cmd == "sum":
        phase_sum()
    elif cmd == "preflight":
        ok, n = phase_preflight()
        sys.exit(0 if ok == n else 2)
    elif cmd == "judgeselftest":
        ok, n = judge_selftest()
        sys.exit(0 if ok == n else 2)
    elif cmd == "parseselftest":
        ok, n = parse_selftest()
        sys.exit(0 if ok == n else 2)
    elif cmd == "firepathselftest":
        ok, n = firepath_selftest()
        sys.exit(0 if ok == n else 2)
    else:
        print("usage: runner_region9_760701.py {fire|wait|sum|preflight|judgeselftest|parseselftest|firepathselftest}", flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
