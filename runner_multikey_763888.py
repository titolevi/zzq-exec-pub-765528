#!/usr/bin/env python3
"""MULTIKEY-AMP runner (task intent 763888).

Question: does a second access key of the SAME AWS account (different IAM
principal, same region/model bucket) get an independent Bedrock quota bucket?

Design (fire, at T0):
  S0   : STS get_caller_identity for key-A and key-B -> Account must be equal,
         AK must differ; ARN recorded (principal provenance).
  LADDER primary : S1 = A x depth8 (8 in-flight on one bucket)
                   S2 = A4 + B4     (same total 8 in-flight, split across keys)
                   S3 = A8 + B8     (16 in-flight)
  LADDER fallback (only if S1 rate429 >= 30%): S1D2 = A2, S2D2 = A1+B1,
                   S3D2 = A2+B2
  Each stage sustains 300 s.  Body = 16K OPFUSION, sha256 8119a90a... (asserted).

Verdicts: MULTIKEY_LINEAR / MULTIKEY_PARTIAL / MULTIKEY_FLAT /
          MULTIKEY_INCONCLUSIVE / MULTIKEY_MIXED_n / BLOCKED / PARTIAL.
"""
import json
import os
import sys
import time
import random
import hashlib
import threading
import datetime
import traceback
import collections

import boto3
from botocore.config import Config

# ---------------------------------------------------------------- constants
INTENT = 763888
TAG = "MULTIKEY"
SECRET_ENV = "MULTIKEY_KEYS"

REGION = "us-east-1"
MODEL = "anthropic.claude-opus-5-5"
OUT_DIR = os.environ.get("OUT_DIR", "out_multikey")

T0_UTC = "2026-12-05T05:40:00Z"
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796449200"))   # 2026-12-05T05:40:00Z

CAP = int(os.environ.get("CAP", "45000"))                # global fire budget
STAGE_WALL_S = int(os.environ.get("STAGE_WALL_S", "300"))  # sustain per stage
STAGE_HARD_S = int(os.environ.get("STAGE_HARD_S", "420"))  # stage hard stop
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "900"))    # per-stage absolute guard
READ_TO = int(os.environ.get("READ_TO", "120"))
FALLBACK_RATE429 = float(os.environ.get("FALLBACK_RATE429", "30.0"))

BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"

PRIMARY_LADDER = [("S1", {"A": 8}), ("S2", {"A": 4, "B": 4}), ("S3", {"A": 8, "B": 8})]
FALLBACK_LADDER = [("S1D2", {"A": 2}), ("S2D2", {"A": 1, "B": 1}), ("S3D2", {"A": 2, "B": 2})]

_lock = threading.Lock()
_fire_count = {"n": 0}
_parse_diag = threading.local()


def build_prompt(size=BODY_SIZE):
    """Byte-for-byte OPFUSION 16K body (sha256 == BODY_SHA256)."""
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


PROMPT = build_prompt(BODY_SIZE)


# ---------------------------------------------------------------- helpers
def now():
    return time.time()


def iso(t=None):
    return datetime.datetime.fromtimestamp(t if t else now(), datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(name, rec):
    os.makedirs(OUT_DIR, exist_ok=True)
    rec = dict(rec)
    rec.setdefault("ts", iso())
    with _lock:
        with open(os.path.join(OUT_DIR, name), "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


def read_rows(name):
    p = os.path.join(OUT_DIR, name)
    if not os.path.exists(p):
        return []
    out = []
    for ln in open(p, encoding="utf-8", errors="replace"):
        ln = ln.strip()
        if not ln:
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            pass
    return out


def err4(msg):
    if not msg:
        return ""
    parts = [x.strip() for x in str(msg).splitlines() if x.strip()]
    return (parts[-1] if parts else str(msg))[:300]


def take_fire():
    with _lock:
        if _fire_count["n"] >= CAP:
            return False
        _fire_count["n"] += 1
        return True


def fire_count():
    with _lock:
        return _fire_count["n"]


# ---------------------------------------------------------------- EventStream parse (verbatim i750311)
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
    """OptimizePromptResponse.optimizedPrompt EventStream -> text.

    Event 'optimizedPromptEvent' carries OptimizedPrompt.textPrompt.text;
    generic events fall back to the longest string in the chunk.
    """
    _parse_diag.n_events = 0
    _parse_diag.via = "none"
    stream = (resp or {}).get("optimizedPrompt") or {}
    chunks = []
    for ev in _iter_stream(stream):
        _parse_diag.n_events += 1
        if isinstance(ev, dict):
            for key in ("optimizedPromptEvent", "optimizedPrompt"):
                if key in ev:
                    inner = ev[key]
                    t = _longest_str(inner)
                    if t:
                        chunks.append(t)
                        _parse_diag.via = "event:" + key
                    break
            else:
                t = _longest_str(ev)
                if t:
                    chunks.append(t)
                    _parse_diag.via = _parse_diag.via if _parse_diag.via != "none" else "longest"
        elif isinstance(ev, str):
            chunks.append(ev)
            _parse_diag.via = "raw"
    return "".join(chunks)


def parse_diag():
    return {"n_events": getattr(_parse_diag, "n_events", 0), "via": getattr(_parse_diag, "via", "none")}


# ---------------------------------------------------------------- clients
def _cfg():
    return Config(retries={"max_attempts": 1, "mode": "standard"},
                  read_timeout=READ_TO, connect_timeout=15,
                  max_pool_connections=64)


def client_ar(c):
    return boto3.client("bedrock-agent-runtime", region_name=c["region"],
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=_cfg())


def client_sts(c):
    return boto3.client("sts", region_name=c["region"],
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=_cfg())


# ---------------------------------------------------------------- creds
def load_creds():
    """Sealed JSON from GH secret env (or local path for preflight)."""
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        local = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sealed_multikey_%d.json" % INTENT)
        if os.path.exists(local):
            raw = open(local, encoding="utf-8").read()
    if not raw:
        raise RuntimeError("no sealed payload in %s" % SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    out = []
    for i, c in enumerate(creds):
        ak, sk = c["ak"], c["sk"]
        out.append({"slot": c.get("slot") or ("A" if i == 0 else "B"),
                    "acct": str(c.get("acct") or ""),
                    "ak": ak, "sk": sk, "ak_sha12": sha12(ak),
                    "fleet": c.get("fleet", TAG)})
    return d, out


# ---------------------------------------------------------------- S0
def phase_s0(creds):
    rows = []
    for c in creds:
        rec = {"stage": "S0", "slot": c["slot"], "acct_hint": c["acct"],
               "ak_sha12": c["ak_sha12"], "ep": now()}
        try:
            ident = client_sts({"region": REGION, "ak": c["ak"], "sk": c["sk"]}).get_caller_identity()
            rec.update({"status": 200, "acct": str(ident.get("Account")),
                        "arn": ident.get("Arn", ""), "user_id": ident.get("UserId", "")})
            c["acct"] = rec["acct"]
            c["arn"] = rec["arn"]
            c["sts_ok"] = True
        except Exception as e:
            rec.update({"status": 0, "err": err4(str(e))})
            c["sts_ok"] = False
        rows.append(rec)
        emit("fires_s0.jsonl", rec)
    ok = [r for r in rows if r.get("status") == 200]
    pair = {"stage": "S0_PAIR", "n": len(rows), "n_ok": len(ok),
            "pair_ok": False, "acct_equal": False, "ak_differ": False,
            "acct": "", "principals": [r.get("arn", "") for r in rows]}
    if len(ok) == 2:
        pair["acct_equal"] = ok[0]["acct"] == ok[1]["acct"]
        pair["ak_differ"] = ok[0]["ak_sha12"] != ok[1]["ak_sha12"]
        pair["acct"] = ok[0]["acct"]
        pair["acct_sha12"] = sha12(ok[0]["acct"])
        pair["pair_ok"] = bool(pair["acct_equal"] and pair["ak_differ"])
    emit("markers_fire.jsonl", pair)
    return pair


# ---------------------------------------------------------------- metrics / judge
def metrics(rows):
    prim = [r for r in rows if r.get("retry_n") == 0]
    n = len(prim)
    ok = [r for r in prim if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    r429 = [r for r in prim if r.get("status") == 429]
    net = [r for r in prim if r.get("status") == 0]
    lats = sorted(float(r.get("lat") or 0) for r in ok)
    eps = sorted(float(r["ep"]) for r in prim if r.get("ep"))
    span = (eps[-1] - eps[0]) if len(eps) >= 2 else 0.0
    chars = sum(int(r.get("chars") or 0) for r in ok)
    p50 = lats[len(lats) // 2] if lats else 0.0
    p95 = lats[min(len(lats) - 1, int(len(lats) * 0.95))] if lats else 0.0
    buckets = collections.defaultdict(lambda: {"n": 0, "n429": 0, "chars": 0})
    for r in prim:
        b = buckets[int(r.get("soak_bucket") or 0)]
        b["n"] += 1
        if r.get("status") == 429:
            b["n429"] += 1
        if r.get("status") == 200:
            b["chars"] += int(r.get("chars") or 0)
    led = [{"bucket": k, "n": v["n"], "n429": v["n429"],
            "rate429": round(100.0 * v["n429"] / max(1, v["n"]), 2), "chars": v["chars"]}
           for k, v in sorted(buckets.items())]
    return {"n": n, "ok200": len(ok), "n429": len(r429),
            "rate429": round(100.0 * len(r429) / max(1, n), 2),
            "netfail": len(net), "chars": chars,
            "span_s": round(span, 2), "chars_s": round(chars / span, 1) if span > 1 else 0.0,
            "chars_req": round(chars / max(1, len(ok)), 1),
            "p50_lat": round(p50, 2), "p95_lat": round(p95, 2), "ledger60s": led}


def judge_ladder(name, rows1, rows2, rows3):
    m1, m2, m3 = metrics(rows1), metrics(rows2), metrics(rows3)
    out = {"ladder": name, "S1": m1, "S2": m2, "S3": m3}
    if m1["n"] == 0 or m1["chars"] == 0:
        out.update({"verdict": "BLOCKED", "why": "S1 no 200 text"})
        return out
    if m1["netfail"] > max(3, int(0.3 * m1["n"])):
        out.update({"verdict": "BLOCKED", "why": "S1 net failures >30%"})
        return out
    if m1["rate429"] >= FALLBACK_RATE429:
        out.update({"verdict": "INCONCLUSIVE", "why": "S1 rate429 %.2f >= %.1f" % (m1["rate429"], FALLBACK_RATE429)})
        return out
    g2 = (m2["chars_s"] / m1["chars_s"]) if m1["chars_s"] > 0 else 0.0
    g3 = (m3["chars_s"] / m1["chars_s"]) if m1["chars_s"] > 0 else 0.0
    cond2 = (m2["rate429"] <= m1["rate429"] / 2.0) and (g2 >= 1.5)
    cond3 = (g3 >= 1.7) and (m3["rate429"] <= 10.0)
    out.update({"gain_s2": round(g2, 3), "gain_s3": round(g3, 3),
                "cond_s2": bool(cond2), "cond_s3": bool(cond3)})
    if cond2 or cond3:
        out.update({"verdict": "LINEAR"})
    elif g2 >= 1.2 or g3 >= 1.2:
        out.update({"verdict": "PARTIAL", "n": round(max(g2, g3), 3)})
    elif abs(g2 - 1.0) <= 0.15 and abs(g3 - 1.0) <= 0.15:
        out.update({"verdict": "FLAT"})
    else:
        out.update({"verdict": "MIXED", "n": round(max(g2, g3), 3)})
    return out


def final_verdict(primary, fallback):
    def conclusive(v):
        return v and v.get("verdict") in ("LINEAR", "PARTIAL", "FLAT")
    if conclusive(primary):
        return primary["verdict"], primary["ladder"], primary
    if conclusive(fallback):
        return fallback["verdict"], fallback["ladder"], fallback
    if primary and primary.get("verdict") == "INCONCLUSIVE" and fallback:
        return "INCONCLUSIVE", fallback["ladder"], fallback
    if primary and primary.get("verdict") == "BLOCKED":
        return "BLOCKED", "primary", primary
    return (primary or {}).get("verdict", "PARTIAL"), "primary", primary


# ---------------------------------------------------------------- fire
def _stage_deadline(t0):
    return t0 + STAGE_WALL_S


def run_stage(stage, slots, creds_by_slot):
    """slots: {"A": depth, "B": depth}. Returns rows (also appended to file)."""
    t0 = now()
    total_depth = sum(slots.values())
    rows = []
    progress = collections.defaultdict(int)
    threads = []

    def worker(slot, wid):
        c = dict(creds_by_slot[slot])
        c["region"] = REGION
        base = {"stage": stage, "key_slot": slot, "worker": wid,
                "acct_sha12": sha12(c["acct"]) if c.get("acct") else "",
                "ak_sha12": c["ak_sha12"], "arn": c.get("arn", ""),
                "region": REGION, "model": MODEL,
                "depth_slot": slots[slot], "depth_total": total_depth,
                "prompt_sha": hashlib.sha256(PROMPT.encode()).hexdigest(),
                "soak_t0": t0}
        r = client_ar(c)
        while now() < _stage_deadline(t0):
            if not take_fire():
                break
            t = now()
            rec = dict(base)
            rec["ep"] = t
            rec["soak_bucket"] = int(max(0.0, t - t0) // 60)
            rec["retry_n"] = 0
            try:
                resp = r.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                         targetModelId=MODEL)
                diag = parse_diag()
                text = parse_op_stream(resp)
                rec.update({"status": 200, "chars": len(text),
                            "events": diag["n_events"], "via": diag["via"],
                            "reqid": (resp or {}).get("ResponseMetadata", {}).get("RequestId", "")})
            except Exception as e:
                code = None
                try:
                    code = e.response["ResponseMetadata"]["HTTPStatusCode"]
                except Exception:
                    pass
                rec.update({"status": int(code) if code else 0, "code": code, "err": err4(str(e))})
            rec["lat"] = round(now() - t, 3)
            with _lock:
                rows.append(rec)
                progress[stage] += 1
            emit("fires_%s.jsonl" % stage, rec)
            if rec.get("status") == 429:
                time.sleep(random.uniform(0.2, 0.4))
                continue
        return

    wid = 0
    for slot, depth in slots.items():
        for _ in range(depth):
            wid += 1
            th = threading.Thread(target=worker, args=(slot, wid), daemon=False)
            th.start()
            threads.append(th)
    hard = t0 + STAGE_HARD_S
    for th in threads:
        left = max(0.5, hard - now())
        th.join(timeout=left)
    alive = [t for t in threads if t.is_alive()]
    if alive:
        emit("markers_fire.jsonl", {"stage": stage, "marker": "STAGE_HARD_JOIN_TIMEOUT", "n_alive": len(alive)})
    return rows


def phase_fire():
    os.makedirs(OUT_DIR, exist_ok=True)
    sealed, creds = load_creds()
    if len(creds) != 2:
        emit("markers_fire.jsonl", {"stage": "ABORT", "why": "need exactly 2 creds, got %d" % len(creds)})
        return 2
    t_sync = int(sealed.get("t0") or SYNC_T0)
    wait_s = max(0, t_sync - int(now()))
    if wait_s > 0:
        # wf waits should make this a no-op guard; keep margin small
        time.sleep(min(wait_s, 60))
    if int(now()) < t_sync - 30:
        emit("markers_fire.jsonl", {"stage": "ABORT", "why": "too early vs T0", "now": iso(), "t0": iso(t_sync)})
        return 3
    emit("markers_fire.jsonl", {"stage": "FIRE_START", "now": iso(), "t0": iso(t_sync),
                                "body_len": len(PROMPT), "body_sha256": hashlib.sha256(PROMPT.encode()).hexdigest(),
                                "cap": CAP, "stage_wall_s": STAGE_WALL_S})
    pair = phase_s0(creds)
    if not pair.get("pair_ok"):
        emit("markers_fire.jsonl", {"stage": "ABORT", "why": "S0 pair check failed", "pair": pair})
        phase_sum()
        return 4
    by_slot = {c["slot"]: c for c in creds}
    fire_start = now()
    primary = {}
    a_rows = []
    for stage, slots in PRIMARY_LADDER:
        if now() - fire_start > FIRE_HARD_S * 3:
            emit("markers_fire.jsonl", {"stage": stage, "marker": "LADDER_TIME_GUARD"})
            break
        a_rows.append((stage, run_stage(stage, slots, by_slot)))
    if len(a_rows) == 3:
        primary = judge_ladder("depth8", a_rows[0][1], a_rows[1][1], a_rows[2][1])
        emit("markers_fire.jsonl", {"stage": "LADDER_DONE", "ladder": "depth8", "verdict": primary.get("verdict"),
                                    "s1_rate429": primary["S1"]["rate429"], "s1_chars_s": primary["S1"]["chars_s"]})
    fallback = {}
    s1_rate = primary.get("S1", {}).get("rate429") if primary else None
    if s1_rate is None or s1_rate >= FALLBACK_RATE429:
        b_rows = []
        for stage, slots in FALLBACK_LADDER:
            if now() - fire_start > FIRE_HARD_S * 3:
                emit("markers_fire.jsonl", {"stage": stage, "marker": "LADDER_TIME_GUARD"})
                break
            b_rows.append((stage, run_stage(stage, slots, by_slot)))
        if len(b_rows) == 3:
            fallback = judge_ladder("depth2", b_rows[0][1], b_rows[1][1], b_rows[2][1])
            emit("markers_fire.jsonl", {"stage": "LADDER_DONE", "ladder": "depth2",
                                        "verdict": fallback.get("verdict"),
                                        "s1_rate429": fallback["S1"]["rate429"],
                                        "s1_chars_s": fallback["S1"]["chars_s"]})
    verdict, ladder, chosen = final_verdict(primary, fallback)
    emit("markers_fire.jsonl", {"stage": "FINAL", "verdict": verdict, "ladder": ladder,
                                "chosen": chosen, "primary": primary, "fallback": fallback})
    phase_sum()
    return 0


# ---------------------------------------------------------------- sum
def phase_sum():
    gold = {}
    for stage, _ in PRIMARY_LADDER + FALLBACK_LADDER:
        gold[stage] = read_rows("fires_%s.jsonl" % stage)
    s0 = read_rows("fires_s0.jsonl")
    pair = None
    for m in read_rows("markers_fire.jsonl"):
        if m.get("stage") == "S0_PAIR":
            pair = m
    primary = judge_ladder("depth8", gold["S1"], gold["S2"], gold["S3"]) if gold["S1"] else {}
    fallback = judge_ladder("depth2", gold["S1D2"], gold["S2D2"], gold["S3D2"]) if gold["S1D2"] else {}
    verdict, ladder, chosen = final_verdict(primary, fallback)
    final = {"intent": INTENT, "tag": TAG, "ts": iso(), "t0": iso(SYNC_T0),
             "body_len": len(PROMPT), "body_sha256": hashlib.sha256(PROMPT.encode()).hexdigest(),
             "s0": s0, "s0_pair": pair,
             "verdict": verdict, "ladder": ladder, "chosen": chosen,
             "primary": primary, "fallback": fallback,
             "fire_count": fire_count(), "cap": CAP,
             "stage_wall_s": STAGE_WALL_S, "stage_hard_s": STAGE_HARD_S}
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False, indent=1, default=str)
    print(json.dumps({"verdict": verdict, "ladder": ladder, "fire_count": fire_count(),
                      "s0_pair_ok": bool(pair and pair.get("pair_ok"))}, ensure_ascii=False))
    return final


# ---------------------------------------------------------------- selftests
def selftest_parse():
    # synthetic EventStream
    class ES:
        def __iter__(self):
            yield {"optimizedPromptEvent": {"textPrompt": {"text": "hello "}}}
            yield {"optimizedPromptEvent": {"textPrompt": {"text": "world"}}}
    resp = {"optimizedPrompt": ES()}
    t = parse_op_stream(resp)
    assert t == "hello world", t
    assert parse_diag()["n_events"] == 2
    # dict Events shape
    resp2 = {"optimizedPrompt": {"Events": [{"optimizedPromptEvent": {"textPrompt": {"text": "abc"}}}]}}
    assert parse_op_stream(resp2) == "abc"
    print("SELFTEST_PARSE_OK")


def _mk(stage, slot, status, chars, ep, retry=0, lat=10.0):
    return {"stage": stage, "key_slot": slot, "status": status, "chars": chars,
            "ep": ep, "retry_n": retry, "lat": lat, "soak_bucket": int(ep) // 60}


def selftest_judge():
    base = 1000.0
    def rows(stage, n, status, chars, step=15.0):
        return [_mk(stage, "A", status, chars, base + i * step) for i in range(n)]
    # 1 LINEAR via S2: S1 100 chars/15s=6.7 chars/s (429 in 30%? no -> 0)
    r1 = rows("S1", 20, 200, 5000, step=15.0)
    r2 = rows("S2", 40, 200, 5000, step=7.5)
    r3 = rows("S3", 60, 200, 5000, step=5.0)
    j = judge_ladder("t", r1, r2, r3)
    assert j["verdict"] == "LINEAR", j["verdict"]
    # 2 FLAT: same rate all stages
    j = judge_ladder("t", r1, rows("S2", 20, 200, 5000), rows("S3", 20, 200, 5000))
    assert j["verdict"] == "FLAT", j["verdict"]
    # 3 INCONCLUSIVE: S1 40% 429
    r1i = rows("S1", 10, 429, 0) + rows("S1", 15, 200, 100)
    j = judge_ladder("t", r1i, r2, r3)
    assert j["verdict"] == "INCONCLUSIVE", j["verdict"]
    # 4 BLOCKED: S1 all netfail
    j = judge_ladder("t", rows("S1", 10, 0, 0), r2, r3)
    assert j["verdict"] == "BLOCKED", j["verdict"]
    # 5 PARTIAL: gain 1.3x
    r1p = rows("S1", 20, 200, 5000, step=15.0)
    r2p = [_mk("S2", "A", 200, 5000, base + i * 11.5) for i in range(20)]
    j = judge_ladder("t", r1p, r2p, r2p)
    assert j["verdict"] == "PARTIAL", (j["verdict"], j["S1"]["chars_s"], j["S2"]["chars_s"])
    # 6 PARTIAL_n name
    assert "n" in j
    # 7 metrics chars_req
    assert metrics(r1)["chars_req"] == 5000.0
    # 8 final_verdict preference
    v, lad, _ = final_verdict({"verdict": "INCONCLUSIVE"}, {"verdict": "FLAT", "ladder": "depth2"})
    assert (v, lad) == ("FLAT", "depth2")
    v2, _, _ = final_verdict({"verdict": "LINEAR", "ladder": "depth8"}, {"verdict": "FLAT", "ladder": "depth2"})
    assert v2 == "LINEAR"
    print("SELFTEST_JUDGE_OK")


def selftest_firepath():
    """Offline fire-path simulation with a stub client (no AWS calls)."""
    global client_ar, OUT_DIR, STAGE_WALL_S, STAGE_HARD_S
    import tempfile
    tmp = tempfile.mkdtemp(prefix="mk_selftest_")
    old = (OUT_DIR, STAGE_WALL_S, STAGE_HARD_S)
    OUT_DIR, STAGE_WALL_S, STAGE_HARD_S = tmp, 1.5, 6
    calls = collections.Counter()
    lock = threading.Lock()

    class StubClient:
        def optimize_prompt(self, input=None, targetModelId=None):
            with lock:
                calls[targetModelId] += 1
            time.sleep(0.05)
            class ES:
                def __iter__(self_inner):
                    yield {"optimizedPromptEvent": {"textPrompt": {"text": "x" * 100}}}
            return {"optimizedPrompt": ES(), "ResponseMetadata": {"RequestId": "r"}}

    orig = client_ar
    client_ar = lambda c: StubClient()
    try:
        creds = [{"slot": "A", "acct": "111122223333", "ak": "AKIA" + "A" * 16, "sk": "x", "ak_sha12": "a"},
                 {"slot": "B", "acct": "111122223333", "ak": "AKIA" + "B" * 16, "sk": "y", "ak_sha12": "b"}]
        by = {c["slot"]: c for c in creds}
        rows = run_stage("TEST1", {"A": 2, "B": 2}, by)
        assert len(rows) > 0
        slots = {r["key_slot"] for r in rows}
        assert slots == {"A", "B"}, slots
        assert all(r["depth_total"] == 4 and r["depth_slot"] == 2 for r in rows)
        assert all(r["status"] == 200 and r["chars"] == 100 for r in rows)
        print("SELFTEST_FIREPATH_OK n=%d" % len(rows))
    finally:
        client_ar = orig
        OUT_DIR, STAGE_WALL_S, STAGE_HARD_S = old


def phase_wait():
    nowt = now()
    left = SYNC_T0 - nowt
    emit("markers_wait.jsonl", {"stage": "WAIT", "now": iso(), "left": round(left, 1), "ep": nowt})
    if left <= 0:
        print("WAIT_DONE left=%.0f" % left)
        return
    d = min(535.0, left)
    print("WAIT_SLEEP %.1fs left=%.1fs" % (d, left))
    time.sleep(d)
    emit("markers_wait.jsonl", {"stage": "WAIT_SLEEP", "slept": round(d, 1), "ep": now()})


def phase_preflight():
    sealed, creds = load_creds()
    assert len(creds) == 2 and {c["slot"] for c in creds} == {"A", "B"}, creds
    assert hashlib.sha256(PROMPT.encode()).hexdigest() == BODY_SHA256
    t_sync = int(sealed.get("t0") or SYNC_T0)
    nowi = int(now())
    print(json.dumps({"ok": True, "n_creds": len(creds),
                      "slots": [c["slot"] for c in creds],
                      "acct_hint_equal": creds[0]["acct"] == creds[1]["acct"],
                      "ak_sha12": [c["ak_sha12"] for c in creds],
                      "body_len": len(PROMPT), "body_sha256": hashlib.sha256(PROMPT.encode()).hexdigest(),
                      "t0": iso(t_sync), "now": iso(nowi), "secs_to_t0": t_sync - nowi,
                      "stage_plan": {"primary": PRIMARY_LADDER, "fallback": FALLBACK_LADDER},
                      "cap": CAP, "stage_wall_s": STAGE_WALL_S}, ensure_ascii=False))
    return 0


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    if cmd == "preflight":
        return phase_preflight()
    if cmd == "selftest":
        selftest_parse()
        selftest_judge()
        return 0
    if cmd == "firepathselftest":
        selftest_firepath()
        return 0
    if cmd == "wait":
        phase_wait()
        return 0
    if cmd == "fire":
        return phase_fire()
    if cmd == "sum":
        phase_sum()
        return 0
    raise SystemExit("unknown cmd %s" % cmd)


if __name__ == "__main__":
    try:
        rc = main()
    except Exception:
        traceback.print_exc()
        rc = 1
    sys.exit(rc)
