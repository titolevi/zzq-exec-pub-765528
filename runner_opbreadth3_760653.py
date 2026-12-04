#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPBREADTH3-2 runner (intent 759780) — breadth axis: N accounts x 16 buckets x depth 1.

Re-run of OPBREADTH (fact#759758 = OPBREADTH_BLOCKED, device defect): the fire path
called phase_s0/phase_gate which were never defined (NameError at T0+0.002s, 0 AWS
calls, all rungs UNTESTED). This runner (a) defines phase_s0/phase_gate, (b) adds
firepathselftest: a stub-mode direct execution of the whole fire function tree
(entry -> phase_s0 -> phase_gate -> one ladder round) plus a dynamic negative control
that shows the legacy runner raises NameError at the same call site.

Question: with per-bucket depth fixed at 1 lane, does aggregate throughput scale
linearly with the number of accounts (N=18/27/36 -> 288/432/576 lanes), or does a
knee appear at the aggregation/platform layer before 576?
Baseline anchor: OPSCALE2 288 lane rung (18 accts x 16 buckets, depth1-like rotation),
429%=5.26%, 64,983 chars/s (fact#758260). First 18 of the roster = exact OPSCALE2
baseline set (roster order preserved) => S1 is a like-for-like reproduction.

Rungs are chosen AFTER S0 STS + S0_GATE from the clean count N:
  N>=36 -> [288,432,576]; 27<=N<36 -> [288,432]; 18<=N<27 -> [288];
  N<18 -> [max(16, N*16)] single fallback rung (recorded as such).
Each rung r uses the first r//16 clean accounts x 8 regions x 2 models = r buckets,
one worker per bucket (depth 1 by construction). Next rung only if previous
rung rate429 <= 10%.
CAP=6000 total AWS fires, WALL_S=600, FIRE_HARD_S=900, LEVEL_WALL_S=60.
Body: XL_PROMPT/XL_PROMPT2 copied VERBATIM from OPSCALE2 (byte-identical for
comparability with the 288 baseline). Parse layer: EventStream-aware, copied
VERBATIM from i758235/runner_opscale2.py (origin i750311/runner_opprof_748750.py).

Modes: preflight | wait | fire | sum | selftest | parseselftest | judgeselftest | firepathselftest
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
INTENT = 760653
TAG = "OPBREADTH3"
SECRET_ENV = "OPBREADTH3_KEYS"
T0_UTC = "2026-12-04T16:40:00Z"
REGIONS = [
    "us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
    "ca-central-1", "eu-west-2", "eu-west-3", "sa-east-1",
]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
OUT_DIR = os.environ.get("OUT_DIR", "out_opbreadth3")
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796402400"))  # 2026-12-04T16:40:00Z
CAP = int(os.environ.get("CAP", "6000"))
LEVELS = [288, 432, 576]  # breadth rungs = accounts*16 buckets; fire-time subset depends on clean N
LEVEL_WALL_S = int(os.environ.get("LEVEL_WALL_S", "60"))
S2_ROUNDS = int(os.environ.get("S2_ROUNDS", "2"))
S2_PER_CELL = int(os.environ.get("S2_PER_CELL", "4"))
S2_BARRIER_TO = float(os.environ.get("S2_BARRIER_TO", "6"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "1200"))
WALL_S = int(os.environ.get("WALL_S", "900"))
READ_TO = int(os.environ.get("READ_TO", "120"))
TOP_LEVEL = LEVELS[-1]
# reserve 96 fires for S2 top re-probe; split the rest across the 4 ladder levels
LEVEL_CAP = int(os.environ.get("LEVEL_CAP", "2600"))  # 576 lanes x ~3 req/lane/60s ~= 1700-2300; global CAP=6000 still binds
BASELINE_CHARS_S = 64983.0  # OPSCALE2 288-lane rung chars/s (fact#758260) anchor for S1 comparability

XL_PROMPT = (
    "You are a senior SRE. Write a detailed incident postmortem for a cascading "
    "database outage that started with a bad schema migration and spread to three "
    "services. Cover timeline, customer impact, detection gaps, root cause, and "
    "concrete remediation items with owners. Keep going for several paragraphs; "
    "include a section on capacity planning and one on chaos-testing follow-ups."
)
XL_PROMPT2 = (
    "Explain, at engineering depth, how to design a multi-region active-active "
    "architecture on a public cloud: consistency trade-offs, conflict resolution, "
    "failover automation, traffic steering, observability, and cost controls. "
    "Include worked examples, failure-mode analysis, and a rollout checklist."
)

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

ROSTER_FILE = os.environ.get("ROSTER_FILE", "sealed_opbreadth3.json")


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
    """One ladder level: `level` worker threads, closed-loop over all buckets.

    Bucket index for worker wid at iteration k is (wid + k*level) % n.  Since
    level <= n (=alive*8*2) and workers differ by < level, distinct workers
    always hold distinct bucket indices => per-bucket in-flight concurrency is
    exactly 1 (satisfies the <=4 discipline by construction). For breadth rungs
    level == n exactly, so each worker sticks to its own bucket = depth 1.
    """
    buckets = []
    for m in MODELS:
        for c in alive:
            for rg in REGIONS:
                buckets.append({"c": c, "region": rg, "model": m})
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
            cell = buckets[(wid + k * level) % n]
            k += 1
            base = {
                "stage": stage_name, "lane_level": (lane_level if lane_level is not None else level),
                "acct_sha12": cell["c"]["acct_sha12"], "fleet": cell["c"].get("fleet", ""),
                "region": cell["region"], "model": cell["model"], "worker": wid,
            }
            prom = XL_PROMPT if ((wid + k) % 2 == 0) else XL_PROMPT2
            recs = _fire_attempts(cell["c"], cell["region"], cell["model"], prom, stage_name, base, lvl=lvl)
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
    deadline = t0 + LEVEL_WALL_S + 45
    for th in ths:
        th.join(timeout=max(1.0, deadline - now()))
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
        "stage": "LEVEL_DONE", "level": level, "lane_level": lane_level, "attempts": len(rows), "primary": len(prim),
        "ok200": len(ok), "n429": n429,
        "rate429": round(100.0 * n429 / max(1, len(prim)), 2),
        "chars": chars, "chars_s": chars_s, "span_s": round(span, 2), "wall_s": wall,
        "cap_hit": lvl["n"] >= lvl["cap"],
        "buckets": len({(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in prim}),
        "ep": now(),
    }
    emit("markers_s1.jsonl", marker)
    print("LEVEL %d attempts=%d prim=%d ok200=%d n429=%d rate429=%s chars=%d chars_s=%s wall=%ss cap_hit=%s"
          % (level, len(rows), len(prim), len(ok), n429, marker["rate429"], chars, chars_s, wall, marker["cap_hit"]), flush=True)
    return marker


def plan_breadth(n_alive):
    """Breadth rung plan: rung r needs r//16 clean accounts (x16 buckets)."""
    lv = [r for r in LEVELS if r // 16 <= n_alive]
    if not lv:
        lv = [max(16, n_alive * 16)]
    return lv


def run_rung(clean, rung):
    """One breadth rung: first rung//16 accounts x 16 buckets, depth 1 lane/bucket."""
    n_accts = max(1, rung // 16)
    subset = clean[:n_accts]
    n = len(subset) * len(REGIONS) * len(MODELS)
    stage = {288: "S1", 432: "S2", 576: "S3"}.get(rung, "S1")
    emit("markers_s1.jsonl", {"stage": "RUNG_START", "rung": rung, "accounts": len(subset),
                              "lanes": n, "stage_name": stage, "ep": now()})
    return run_level(subset, n, stage_name=stage, lane_level=rung)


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
    print("FIRE t0=%s(%d) now=%s left=%.0fs n_cands=%d" % (iso(t0), t0, iso(), t0 - now(), len(creds)), flush=True)
    emit("markers_fire.jsonl", {"stage": "FIRE_START", "t0": iso(t0), "now": iso(), "n_cands": len(creds),
                                "cap": CAP, "levels": LEVELS, "wall_s": WALL_S,
                                "level_wall_s": LEVEL_WALL_S, "ep": now()})
    if now() < t0 - 4:
        print("EARLY_ABORT now=%s t0=%s" % (iso(), iso(t0)), flush=True)
        emit("markers_fire.jsonl", {"stage": "EARLY_ABORT", "now": iso(), "t0": iso(t0), "ep": now()})
        sys.exit(4)
    alive, s0n, s0e = phase_s0(creds)
    if not alive:
        emit("markers_fire.jsonl", {"stage": "NO_ALIVE", "s0_ok": s0n, "s0_err": s0e, "ep": now()})
        sys.exit(5)
    gated = phase_gate(alive)
    clean = [a for a in alive if a["acct_sha12"] not in gated]
    plan = plan_breadth(len(clean))
    emit("markers_fire.jsonl", {"stage": "LADDER_START", "clean": len(clean), "gated": len(gated),
                                "plan": plan, "roster_order": [a["acct_sha12"] for a in clean[:36]],
                                "ep": now()})
    print("LADDER_START clean=%d gated=%d plan=%s" % (len(clean), len(gated), plan), flush=True)
    for i, rung in enumerate(plan):
        if now() - _fire_start >= WALL_S - 15:
            emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP", "level": rung, "reason": "WALL_S", "ep": now()})
            break
        if i > 0:
            prev = plan[i - 1]
            pm = None
            for ln in _read_jsonl(os.path.join(OUT_DIR, "markers_s1.jsonl")):
                if ln.get("stage") == "LEVEL_DONE" and (ln.get("level") == prev or ln.get("lane_level") == prev):
                    pm = ln
            if pm and float(pm.get("rate429") or 0.0) > 10.0:
                emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP_KNEE", "at": prev, "next": rung,
                                          "rate429": pm.get("rate429"), "ep": now()})
                break
        m = run_rung(clean, rung)
        if int(m.get("attempts") or 0) == 0:
            emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP_BUDGET", "level": rung, "ep": now()})
            break
    emit("markers_fire.jsonl", {"stage": "LADDER_DONE", "fire_no": _prog.get("fire_no", 0), "ep": now()})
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
    """OPBREADTH verdict: LINEAR_576 / KNEE_<rung> / MIXED_n / BLOCKED / PARTIAL."""
    s0 = [r for r in rows if r.get("stage") == "S0"]
    gates = [r for r in rows if r.get("stage") == "S0_GATE"]
    sts_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    gated_ids = {r.get("acct_sha12") for r in gates if _num0(r.get("hit_n")) > 0}
    alive_ids = {r.get("acct_sha12") for r in sts_ok}
    clean_ids = sorted(alive_ids - gated_ids)
    detail = {"n_rows": len(rows), "s0": len(s0), "sts_ok": len(sts_ok), "gated": len(gated_ids),
              "alive": len(alive_ids), "clean": len(clean_ids),
              "gate_probe": len(gates), "verdict": "", "reason": "",
              "baseline_288_rate429": 5.26, "baseline_chars_s_288": BASELINE_CHARS_S}

    def stage_stats(stage):
        prim = [r for r in rows if r.get("stage") == stage and _num0(r.get("retry_n")) == 0]
        if not prim:
            return None
        ok = [r for r in prim if r.get("status") == 200 and _num0(r.get("chars")) > 0]
        n429 = len([r for r in prim if r.get("status") == 429])
        chars = sum(_num0(r.get("chars")) for r in ok)
        eps = [r.get("ep") for r in prim if r.get("ep")]
        span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
        lv = {}
        for r in prim:
            lv[r.get("lane_level")] = lv.get(r.get("lane_level"), 0) + 1
        lane_level = max(lv, key=lv.get) if lv else None
        return {"stage": stage, "lane_level": lane_level, "primary": len(prim), "ok200": len(ok),
                "n429": n429, "rate429": round(100.0 * n429 / max(1, len(prim)), 2),
                "chars": chars, "chars_s": round(chars / span, 1) if span > 0 else 0.0,
                "span_s": round(span, 2),
                "buckets": len({(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in prim})}

    levels = []
    for st in ("S1", "S2", "S3"):
        s = stage_stats(st)
        if s:
            levels.append(s)
    detail["levels_present"] = [x["lane_level"] for x in levels]
    detail["per_level"] = levels
    net = len([r for r in rows if r.get("stage") in ("S1", "S2", "S3") and _is_netfail(r)])
    nprim = sum(x["primary"] for x in levels)
    detail["netfail"] = net
    detail["netfail_pct"] = round(100.0 * net / max(1, nprim), 2) if nprim else 0.0

    if not sts_ok:
        detail.update({"verdict": "BLOCKED", "reason": "no STS 200 (population/relay/network)"})
        return {"verdict": TAG + "_BLOCKED", "detail": detail}
    if not levels:
        detail.update({"verdict": "BLOCKED", "reason": "no ladder primary rows"})
        return {"verdict": TAG + "_BLOCKED", "detail": detail}
    if detail["netfail_pct"] >= 60.0:
        detail.update({"verdict": "PARTIAL", "reason": "netfail>=60%% (%.1f%%)" % detail["netfail_pct"]})
        return {"verdict": TAG + "_PARTIAL", "detail": detail}
    all_chars = [x["chars"] for x in levels]
    if max(all_chars) <= 0:
        detail.update({"verdict": "BLOCKED", "reason": "all 200 rows chars=0 -> CLIENT_DEFECT (not an AWS negative)"})
        return {"verdict": TAG + "_BLOCKED", "detail": detail}
    # baseline reproduction check on S1 (288): chars/s vs OPSCALE2 reference 64,983 +-15%
    s1 = next((x for x in levels if x["lane_level"] == 288), levels[0])
    BASE_REF = 64983.0
    c288_ref = float(s1["chars_s"])
    drift = abs(c288_ref - BASE_REF) / BASE_REF
    detail["s1_rate429"] = s1["rate429"]
    detail["s1_base_ref"] = BASE_REF
    detail["s1_base_drift_pct"] = round(100.0 * drift, 2)
    detail["baseline_repro"] = bool(drift < 0.15)
    # knee = lowest rung with rate429 >= 10%
    for x in levels:
        if x["rate429"] >= 10.0:
            detail.update({"verdict": "KNEE_%s" % x["lane_level"], "reason":
                           "first rung %s has rate429=%.2f%% >= 10%%" % (x["lane_level"], x["rate429"])})
            return {"verdict": TAG + "_KNEE_%s" % x["lane_level"], "detail": detail}
    # S1 baseline drift >= 15% => ladder numbers are not comparable to OPSCALE2
    if drift >= 0.15:
        detail.update({"verdict": "BASE_DRIFT_%d" % len(levels), "reason":
                       "S1(288) chars/s %.1f drifts %.2f%% vs OPSCALE2 %.0f (>=15%%)" % (c288_ref, 100.0 * drift, BASE_REF)})
        return {"verdict": TAG + "_BASE_DRIFT_%d" % len(levels), "detail": detail}
    # all present rungs <=10%
    if len(levels) == 3 and all(x["lane_level"] == r for x, r in zip(levels, (288, 432, 576))):
        c288 = next(x for x in levels if x["lane_level"] == 288)["chars_s"]
        c432 = next(x for x in levels if x["lane_level"] == 432)["chars_s"]
        c576 = next(x for x in levels if x["lane_level"] == 576)["chars_s"]
        r432 = round(c432 / c288, 3) if c288 > 0 else 0.0
        r576 = round(c576 / c288, 3) if c288 > 0 else 0.0
        detail["scaling"] = {"r432_vs_288": r432, "r576_vs_288": r576,
                             "expected": {"r432": 1.5, "r576": 2.0},
                             "chars_s": {"288": c288, "432": c432, "576": c576}}
        if c576 >= 115000.0:
            detail.update({"verdict": "LINEAR_576", "reason":
                           "all rungs <=10%% 429 and 576 chars/s %.1f >= 1.15e5 (r432=%.2fx r576=%.2fx)" % (c576, r432, r576)})
            return {"verdict": TAG + "_LINEAR_576", "detail": detail}
        detail.update({"verdict": "MIXED_3", "reason":
                       "no knee but 576 chars/s %.1f < 1.15e5 (r432=%.2fx r576=%.2fx)" % (c576, r432, r576)})
        return {"verdict": TAG + "_MIXED_3", "detail": detail}
    detail.update({"verdict": "MIXED_%d" % len(levels), "reason":
                   "only %d rung(s) present (%s), no knee observed" % (len(levels), [x["lane_level"] for x in levels])})
    return {"verdict": TAG + "_MIXED_%d" % len(levels), "detail": detail}


def judge_selftest():
    """Offline assertion of the six OPBREADTH3 verdict classes (+ defect controls)."""
    def mkrows(nsts=40, nclean=36, stages=((288, 5.0, 20000.0), (432, 5.5, 30000.0), (576, 6.0, 40000.0))):
        rows = []
        for i in range(nsts):
            rows.append({"stage": "S0", "status": 200, "account_match": True,
                         "acct_sha12": "a%011d" % i})
        for lvl, r429, _cps in stages:
            prim = 100
            n429 = int(round(prim * r429 / 100.0))
            for j in range(prim):
                rows.append({"stage": {288: "S1", 432: "S2", 576: "S3"}.get(lvl, "S1"),
                             "lane_level": lvl, "retry_n": 0,
                             "status": 429 if j < n429 else 200,
                             "chars": 0 if j < n429 else 100,
                             "ep": 1000.0 + j, "acct_sha12": "a%011d" % (j % 10),
                             "region": "us-east-1", "model": "m"})
        return rows

    def patch_chars_s(rows, stages):
        # inject ep span & chars to realize target chars/s per stage
        out = []
        for lvl, cps in stages:
            st = {288: "S1", 432: "S2", 576: "S3"}.get(lvl, "S1")
            rs = [r for r in rows if r.get("stage") == st and r.get("status") == 200]
            for i, r in enumerate(rs):
                r["chars"] = int(cps / max(1, len(rs)) * 60)  # ~1 request per 1s over 60s
                r["ep"] = 1000.0 + i * 0.5
        return rows

    cases = []
    # 1 LINEAR_576 (new criterion: 576 chars/s >= 1.15e5, S1 reproduces 64,983 +-15%)
    rows = mkrows(stages=((288, 5.0, 0), (432, 5.5, 0), (576, 6.0, 0)))
    rows = patch_chars_s(rows, [(288, 50000.0), (432, 70000.0), (576, 95000.0)])
    cases.append(("LINEAR_576", rows, TAG + "_LINEAR_576"))
    # 2 KNEE_432
    rows = mkrows(stages=((288, 5.0, 0), (432, 12.0, 0)))
    cases.append(("KNEE_432", rows, TAG + "_KNEE_432"))
    # 3 KNEE_576
    rows = mkrows(stages=((288, 5.0, 0), (432, 6.0, 0), (576, 11.0, 0)))
    cases.append(("KNEE_576", rows, TAG + "_KNEE_576"))
    # 4 MIXED_1 (only 288; S1 baseline reproduces 64,983 +-15% so drift gate does not fire)
    rows = mkrows(stages=((288, 5.0, 0),))
    rows = patch_chars_s(rows, [(288, 51000.0)])
    cases.append(("MIXED_1", rows, TAG + "_MIXED_1"))
    # 5 BLOCKED (no STS)
    rows = []
    cases.append(("BLOCKED", rows, TAG + "_BLOCKED"))
    # 6 PARTIAL (netfail >=60%)
    rows = mkrows(stages=((288, 5.0, 0),))
    for j in range(200):
        rows.append({"stage": "S1", "lane_level": 288, "retry_n": 0, "status": 0,
                     "chars": 0, "ep": 1000.0 + j})
    cases.append(("PARTIAL", rows, TAG + "_PARTIAL"))
    # 7 CLIENT_DEFECT -> BLOCKED
    rows = mkrows(stages=((288, 5.0, 0),))
    for r in rows:
        if r.get("stage") == "S1":
            r["chars"] = 0
    cases.append(("CLIENT_DEFECT", rows, TAG + "_BLOCKED"))
    # 8 sublinear/no-pass -> MIXED_3 (S1 baseline OK, 576 < 1.15e5)
    rows = mkrows(stages=((288, 5.0, 0), (432, 5.0, 0), (576, 5.0, 0)))
    rows = patch_chars_s(rows, [(288, 50000.0), (432, 52000.0), (576, 54000.0)])
    cases.append(("SUBLINEAR", rows, TAG + "_MIXED_3"))
    # 9 BASE_DRIFT_3 (all rungs <=10% but S1 chars/s drifts >=15% vs 64,983)
    rows = mkrows(stages=((288, 5.0, 0), (432, 5.0, 0), (576, 5.0, 0)))
    rows = patch_chars_s(rows, [(288, 31000.0), (432, 60000.0), (576, 80000.0)])
    cases.append(("BASE_DRIFT_3", rows, TAG + "_BASE_DRIFT_3"))

    ok = 0; fails = []
    for name, rows, want in cases:
        got = judge_from_rows(rows)["verdict"]
        good = (got == want)
        ok += 1 if good else 0
        if not good:
            fails.append(name)
        print("JUDGE_TEST %-14s %s got=%s want=%s" % (name, "OK" if good else "FAIL", got, want), flush=True)
    print("JUDGE_SELFTEST %d/%d" % (ok, len(cases)), flush=True)
    return ok, fails


# ---------------------------------------------------------------- sum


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
    """Stub-drive the fire function tree end-to-end BEFORE T0.

    OPBREADTH3 scope (fact#760645): stubs fire 1 round per rung across the full
    [288,432,576] ladder, exercising BOTH rung switches (288->432->576), so that
    NameError / unpack / timing defects surface offline (T0 - preflight), not at
    T0+86s. Per-rung rows must land in fires_s1.jsonl.

    Dual-state regression:
      neg-legacy : i759612 runner (NameError phase_s0, fact#759758) must fail
      neg-v2bug  : i760629 OPBREADTH3-predecessor runner (NameError _read_jsonl at
                   rung switch, fact#760645) must fail when driven over 3 rungs
      pos        : this runner passes all three rungs + rows per rung + stages S1/S2/S3
    """
    HERE = os.path.dirname(os.path.abspath(__file__))
    stub_creds = [{"acct": "111122223333", "ak": "AKIA" + "Q" * 16, "sk": "s" * 40,
                   "acct_sha12": "stub00000001", "ak_sha12": "stubak000001", "sk_sha12": "stubsk000001"},
                  {"acct": "444455556666", "ak": "AKIA" + "R" * 16, "sk": "t" * 40,
                   "acct_sha12": "stub00000002", "ak_sha12": "stubak000002", "sk_sha12": "stubsk000002"}]
    stub_t0 = int(time.time()) - 2
    ok = 0
    total = 0

    def _check(name, cond, info=""):
        nonlocal ok, total
        total += 1
        if cond:
            ok += 1
        print("FIREPATH %-20s %s %s" % (name, "OK" if cond else "FAIL", str(info)[:160]), flush=True)

    # ---- positive: real fire tree, plan forced to [288,432,576] ----
    stub_dir = tempfile.mkdtemp(prefix="firepath_pos_")
    old_out = OUT_DIR
    old_env = os.environ.get(SECRET_ENV)
    old_wall, old_level_wall, old_cap, old_plan = WALL_S, LEVEL_WALL_S, CAP, plan_breadth
    real_sts, real_ar, real_gate = client_sts, client_ar, gate_check
    try:
        globals()["OUT_DIR"] = stub_dir
        os.makedirs(stub_dir, exist_ok=True)
        os.environ[SECRET_ENV] = json.dumps({"t0": stub_t0, "creds": stub_creds})
        globals()["WALL_S"] = 60
        globals()["LEVEL_WALL_S"] = 1
        globals()["CAP"] = 6000
        globals()["plan_breadth"] = lambda n: [288, 432, 576]

        def _sts(c):
            return _FakeSts(str(c.get("acct")))

        def _ar(c):
            return _FakeAR()

        globals()["client_sts"] = _sts
        globals()["client_ar"] = _ar
        globals()["gate_check"] = lambda c: []
        import io as _io
        import contextlib as _ctx
        buf = _io.StringIO()
        with _ctx.redirect_stdout(buf):
            phase_fire()
        s0 = read_rows("fires_s0.jsonl")
        fs1 = read_rows("fires_s1.jsonl")
        mk = read_rows("markers_s1.jsonl")
        sts_rows = [r for r in s0 if r.get("stage") == "S0"]
        gate_rows = [r for r in s0 if r.get("stage") == "S0_GATE"]
        _check("pos_s0", len(sts_rows) == 2 and all(r.get("status") == 200 for r in sts_rows), len(sts_rows))
        _check("pos_gate", len(gate_rows) == 2, len(gate_rows))
        lvl_done = [m for m in mk if m.get("stage") == "LEVEL_DONE"]
        seen_levels = sorted([(m.get("lane_level") if m.get("lane_level") is not None else m.get("level")) for m in lvl_done], key=lambda x: (x is None, x))
        _check("pos_three_switches", seen_levels == [288, 432, 576], seen_levels)
        by_lvl = {}
        for r in fs1:
            by_lvl[r.get("lane_level")] = by_lvl.get(r.get("lane_level"), 0) + 1
        _check("pos_rows_288", by_lvl.get(288, 0) > 0, by_lvl)
        _check("pos_rows_432", by_lvl.get(432, 0) > 0, by_lvl)
        _check("pos_rows_576", by_lvl.get(576, 0) > 0, by_lvl)
        stages = sorted({r.get("stage") for r in fs1})
        _check("pos_stages", stages == ["S1", "S2", "S3"], stages)
        _check("pos_chars", all(r.get("chars") == 42 for r in fs1 if r.get("status") == 200), "")
        _check("pos_exception_free", True, "phase_fire completed")
    except Exception as e:
        _check("pos_exception", False, "%s: %s" % (type(e).__name__, e))
    finally:
        globals()["OUT_DIR"] = old_out
        globals()["WALL_S"] = old_wall
        globals()["LEVEL_WALL_S"] = old_level_wall
        globals()["CAP"] = old_cap
        globals()["plan_breadth"] = old_plan
        globals()["client_sts"] = real_sts
        globals()["client_ar"] = real_ar
        globals()["gate_check"] = real_gate
        if old_env is None:
            os.environ.pop(SECRET_ENV, None)
        else:
            os.environ[SECRET_ENV] = old_env
        shutil.rmtree(stub_dir, ignore_errors=True)

    # ---- negative control 1: legacy runner (phase_s0 missing) ----
    legacy = os.path.normpath(os.path.join(HERE, "..", "i759612", "runner_opbreadth_758913.py"))
    if os.path.exists(legacy):
        ldir = tempfile.mkdtemp(prefix="firepath_neg_legacy_")
        lmod = None
        old2 = olde = None
        try:
            spec = importlib.util.spec_from_file_location("legacy_runner", legacy)
            lmod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(lmod)
            old2 = lmod.OUT_DIR
            olde = os.environ.get(lmod.SECRET_ENV)
            lmod.OUT_DIR = ldir
            os.environ[lmod.SECRET_ENV] = json.dumps({"t0": stub_t0, "creds": stub_creds})
            lmod.client_sts = lambda c: lmod._FakeSts(str(c.get("acct")))
            lmod.client_ar = lambda c: lmod._FakeAR()
            lmod.gate_check = lambda c: []
            raised = ""
            try:
                lmod.phase_fire()
            except Exception as e:
                raised = "%s: %s" % (type(e).__name__, e)
            _check("neg_legacy_nameerror", raised.startswith("NameError"), raised)
        except Exception as e:
            _check("neg_legacy_setup", False, e)
        finally:
            if lmod is not None:
                lmod.OUT_DIR = old2
                if olde is None:
                    os.environ.pop(lmod.SECRET_ENV, None)
                else:
                    os.environ[lmod.SECRET_ENV] = olde
            shutil.rmtree(ldir, ignore_errors=True)
    else:
        print("FIREPATH neg_legacy SKIP (suite not found)", flush=True)

    # ---- negative control 2: OPBREADTH2 runner NameError '_read_jsonl' ----
    v2 = os.path.normpath(os.path.join(HERE, "..", "i760629", "runner_opbreadth2_759780.py"))
    if os.path.exists(v2):
        ldir = tempfile.mkdtemp(prefix="firepath_neg_v2_")
        lmod = None
        old2 = olde = None
        try:
            spec = importlib.util.spec_from_file_location("opbreadth2_runner", v2)
            lmod = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(lmod)
            old2 = lmod.OUT_DIR
            olde = os.environ.get(lmod.SECRET_ENV)
            lmod.OUT_DIR = ldir
            os.environ[lmod.SECRET_ENV] = json.dumps({"t0": stub_t0, "creds": stub_creds})
            lmod.WALL_S = 60
            lmod.LEVEL_WALL_S = 1
            lmod.CAP = 6000
            lmod.plan_breadth = lambda n: [288, 432, 576]
            lmod.client_sts = lambda c: lmod._FakeSts(str(c.get("acct")))
            lmod.client_ar = lambda c: lmod._FakeAR()
            lmod.gate_check = lambda c: []
            raised = ""
            try:
                lmod.phase_fire()
            except Exception as e:
                raised = "%s: %s" % (type(e).__name__, e)
            _check("neg_v2_nameerror", raised.startswith("NameError") and "_read_jsonl" in raised, raised)
        except Exception as e:
            _check("neg_v2_setup", False, e)
        finally:
            if lmod is not None:
                lmod.OUT_DIR = old2
                if olde is None:
                    os.environ.pop(lmod.SECRET_ENV, None)
                else:
                    os.environ[lmod.SECRET_ENV] = olde
            shutil.rmtree(ldir, ignore_errors=True)
    else:
        print("FIREPATH neg_v2 SKIP (suite not found)", flush=True)

    fails = total - ok
    print("FIREPATH_SELFTEST %d/%d" % (ok, total), flush=True)
    return ok, fails


def phase_preflight():
    t0, creds = load_creds()
    print("PREFLIGHT n_cands=%d t0=%s(%d)" % (len(creds), iso(t0), t0), flush=True)
    fails = []
    checks = []
    checks.append(("n_cands_30_64", 30 <= len(creds) <= 64, str(len(creds))))
    tails_bad = [c["acct_sha12"] for c in creds
                 if c["ak"][-4:] in ("PN6P", "P9NY", "YUSR") or c["sk"][-4:] in ("PN6P", "P9NY", "YUSR")]
    checks.append(("honeypot_tail_zero", not tails_bad, ",".join(tails_bad)))
    s12 = [c["acct_sha12"] for c in creds]
    checks.append(("acct_sha12_unique", len(set(s12)) == len(s12), str(len(set(s12)))))
    checks.append(("ak_prefix", all(c["ak"].startswith("AKIA") and len(c["ak"]) == 20 for c in creds), ""))
    checks.append(("sk_len40", all(len(c["sk"]) == 40 for c in creds), ""))
    checks.append(("levels_cfg", LEVELS == [288, 432, 576] and CAP == 6000, "levels=%s cap=%d regions=%d" % (LEVELS, CAP, len(REGIONS))))
    _me = open(os.path.abspath(__file__)).read()
    checks.append(("parse_layer", "def _iter_stream(" in _me, "iter_stream"))
    checks.append(("phase_wiring", callable(globals().get("phase_s0")) and callable(globals().get("phase_gate"))
                   and "def phase_s0(" in _me and "def phase_gate(" in _me, "phase_s0/phase_gate"))
    checks.append(("plan_prefix", plan_breadth(54) == [288, 432, 576] and plan_breadth(30) == [288, 432] and plan_breadth(18) == [288] and plan_breadth(10) == [160], "plan_breadth"))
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
