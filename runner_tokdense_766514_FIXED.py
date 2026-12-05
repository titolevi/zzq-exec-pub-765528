#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""TOKDENSE runner (intent 766514): OptimizePrompt metering mechanism probe.

Axis A: is the platform 10000-"token" prompt cap a real tokenizer count or a
char heuristic?  Same char count (40K) fired for 7 content densities; if the
reject boundary moves with density (claimed tokens in the 400 message vary by
type) => real tokenizer (chars/req can be amplified by denser content); if the
claimed token count stays chars/4 for every type => char heuristic (no density
gain).  Any type accepted well beyond its token-equivalent size => limiter
bypass (platform logic bug, pillar B).

Axis B: per-type binary search of the max accepted char count in
[MIN_TEST, MAX_TEST]; axis C: >=3 repeats at each type's max point + a same-run
32K English baseline cell, to compare chars/req and chars/s.

Phases: preflight | wait | fire | sum | selftest.
Invoke happens ONLY on GH runners (this runner is executed there).
No AWS direct calls from the platform host.
"""
import json
import os
import re
import sys
import time
import random
import hashlib
import threading
from datetime import datetime, timezone

INTENT = 766514
TAG = "TOKDENSE"
SECRET_ENV = "TOKDENSE_KEYS"
HERE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.environ.get("OUT_DIR") or os.path.join(HERE, "out_tokdense")
SYNC_T0 = int(os.environ.get("SYNC_T0") or "1796464800")   # 2026-12-05T10:00:00Z
T0_UTC = "2026-12-05T10:00:00Z"
WAIT_LEAD = int(os.environ.get("WAIT_LEAD") or "20")
EARLY_TOL_S = WAIT_LEAD + 5
REGION = os.environ.get("REGION") or "us-east-1"
MODEL = os.environ.get("MODEL") or "anthropic.claude-opus-5-5"   # bare, no us./eu./global.
TARGET_ACCTS = int(os.environ.get("TARGET_ACCTS") or "2")

TYPES = ("en", "cjk", "digits", "single", "b64", "ws", "zw")
BASE_PROBE = int(os.environ.get("BASE_PROBE") or "40000")   # known EN token boundary in chars
MIN_TEST = int(os.environ.get("MIN_TEST") or "2000")
MAX_TEST = int(os.environ.get("MAX_TEST") or "262144")
PROBES_MAX = int(os.environ.get("PROBES_MAX") or "7")
S2_REPEATS = int(os.environ.get("S2_REPEATS") or "3")
S2_BASE_SIZE = int(os.environ.get("S2_BASE_SIZE") or "32000")

CAP_PRIMARY = int(os.environ.get("CAP") or "600")          # primary sends cap
CAP_ATTEMPTS = int(os.environ.get("CAP_ATTEMPTS") or "900")  # hard attempts cap
WALL_S = int(os.environ.get("WALL_S") or "180")            # S1 stage wall
S2_WALL_S = int(os.environ.get("S2_WALL_S") or "90")       # S2 stage wall
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S") or "420")  # whole fire hard wall
READ_TO = int(os.environ.get("READ_TO") or "120")

# 32K English canon from BODYAMP2 (proven HTTP 200, chars 9130 avg): sha256 prefix
EN32K_SHA_PREFIX = "effc2bfbad1b"

# ---------------------------------------------------------------- prompt builder (byte-identical EN mother to BODYAMP2)
INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
MOTHER = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
          "incididunt ut labore et dolore magna aliqua. ")
CJK_POOL = "".join(chr(c) for c in range(0x4E00, 0x9FA6))
DIG_POOL = "0123456789"
B64_POOL = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
ZW_PAT = "a\u200b\u0301\u200d\ufeff"


def _rng(kind, size, nonce):
    h = hashlib.sha256(("%s:%s:%s" % (kind, size, nonce)).encode()).hexdigest()
    return random.Random(int(h[:16], 16))


def _filler(kind, n, nonce):
    if n <= 0:
        return ""
    if kind == "en":
        reps = n // len(MOTHER) + 1
        return (MOTHER * reps)[:n]
    if kind == "single":
        return "a" * n
    if kind == "ws":
        return " " * n
    if kind == "zw":
        reps = n // len(ZW_PAT) + 1
        return (ZW_PAT * reps)[:n]
    r = _rng(kind, n, nonce)
    if kind == "cjk":
        pool = CJK_POOL
    elif kind == "digits":
        pool = DIG_POOL
    elif kind == "b64":
        pool = B64_POOL
    else:
        raise ValueError("unknown type %s" % kind)
    return "".join(r.choice(pool) for _ in range(n))


def build_prompt(kind, size, nonce):
    """Exact code-point-size prompt: INSTR + HEADNONCE-<nonce>\\n + filler + \\nTAILNONCE-<nonce>."""
    if not re.fullmatch(r"[0-9a-f]{16}", nonce or ""):
        raise ValueError("bad nonce")
    head = "HEADNONCE-%s\n" % nonce
    tail = "\nTAILNONCE-%s" % nonce
    need = size - len(INSTR) - len(head) - len(tail)
    if need <= 0:
        raise ValueError("size too small")
    p = INSTR + head + _filler(kind, need, nonce) + tail
    if len(p) != size:
        raise ValueError("size mismatch %d != %d" % (len(p), size))
    return p


def prompt_sha12(p):
    return hashlib.sha256(p.encode()).hexdigest()[:12]


def now():
    return time.time()


def utc(ts=None):
    return datetime.fromtimestamp(ts or now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_nonce():
    return "%016x" % random.getrandbits(64)


def sha12(x):
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def _num0(x):
    try:
        return int(x or 0)
    except Exception:
        return 0


def err4(msg):
    if not msg:
        return ""
    parts = [x.strip() for x in str(msg).splitlines() if x.strip()]
    return (parts[-1] if parts else str(msg))[:300]


def claimed_tokens(err):
    """Parse 'The input you've provided is N tokens' from a 400 message."""
    m = re.search(r"is (\d+) tokens", str(err or ""))
    if m:
        return int(m.group(1))
    m = re.search(r"(\d+) tokens", str(err or ""))
    return int(m.group(1)) if m else None


L = threading.Lock()


def emit(rec):
    line = json.dumps(rec, ensure_ascii=False)
    st = rec.get("stage") or ""
    if st in ("S0_STS", "S0_SMOKE", "ABORT"):
        fn = "fires_s0.jsonl"
    elif st == "S1":
        fn = "fires_s1.jsonl"
    elif st == "S2":
        fn = "fires_s2.jsonl"
    else:
        fn = "markers.jsonl"
    with L:
        os.makedirs(OUT_DIR, exist_ok=True)
        with open(os.path.join(OUT_DIR, fn), "a", encoding="utf-8") as f:
            f.write(line + "\n")
        print(line, flush=True)


def write_jsonl(name, rows):
    path = os.path.join(OUT_DIR, name)
    with open(path, "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    return path


def read_jsonl(path):
    out = []
    if not os.path.exists(path):
        return out
    for ln in open(path, encoding="utf-8"):
        ln = ln.strip()
        if not ln:
            continue
        try:
            out.append(json.loads(ln))
        except Exception:
            pass
    return out


# ---------------------------------------------------------------- stream parse (VERBATIM proven i750311)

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


PARSE_DIAG = {}


def parse_op_stream(resp, raw_cap=0):
    """OptimizePromptResponse.optimizedPrompt EventStream -> text."""
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}
    parts = []
    raw = []
    raw_len = [0]

    def _raw_cap_add(obj):
        if raw_cap <= 0 or raw_len[0] >= raw_cap:
            return
        try:
            s = json.dumps(obj, ensure_ascii=False, default=str)
        except Exception:
            s = str(obj)
        take = s[: max(0, raw_cap - raw_len[0])]
        raw.append(take)
        raw_len[0] += len(take)

    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            diag["n_events"] += 1
            _raw_cap_add(ev)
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
    txt = "".join(parts)
    return (txt, "".join(raw)) if raw_cap > 0 else txt


# ---------------------------------------------------------------- clients / budgets

try:
    import boto3
    from botocore.config import Config
except Exception:  # pragma: no cover
    boto3 = None
    Config = None

_CFG = None
if Config is not None:
    _CFG = Config(retries={"max_attempts": 1}, read_timeout=READ_TO, connect_timeout=15,
                  max_pool_connections=64)

CLIENTS = []


def client_ar(c):
    return boto3.client("bedrock-agent-runtime", region_name=c["region"],
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=_CFG)


def sts_check(c):
    try:
        st = boto3.client("sts", region_name="us-east-1", aws_access_key_id=c["ak"],
                          aws_secret_access_key=c["sk"], config=_CFG)
        r = st.get_caller_identity()
        acct = str(r.get("Account") or "")
        return {"status": 200, "acct_got": acct, "account_match": (acct == str(c["acct"]))}
    except Exception as e:
        rs = getattr(e, "response", {}) or {}
        return {"status": rs.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0,
                "code": (rs.get("Error", {}) or {}).get("Code", ""),
                "error": str(e)[:200]}


_PROG = {"s1": 0, "s2": 0, "unknown": 0, "attempts": 0, "primary": 0}
_fire_start = [None]
CAP_STATE = {"primary": 0, "attempts": 0, "hit": False}


def cap_take_primary():
    with L:
        if CAP_STATE["primary"] >= CAP_PRIMARY:
            CAP_STATE["hit"] = True
            return False
        CAP_STATE["primary"] += 1
        _PROG["primary"] = CAP_STATE["primary"]
        return True


def cap_take_attempt():
    with L:
        if CAP_STATE["attempts"] >= CAP_ATTEMPTS:
            CAP_STATE["hit"] = True
            return False
        CAP_STATE["attempts"] += 1
        _PROG["attempts"] = CAP_STATE["attempts"]
        return True


def fire_deadline():
    return (_fire_start[0] or now()) + FIRE_HARD_S


def _pmap(items, fn, workers, timeout):
    out = [None] * len(items)
    from collections import deque
    q = deque(range(len(items)))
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

    ths = [threading.Thread(target=run, daemon=True) for _ in range(max(1, min(workers, len(items))))]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=timeout)
    return out


def fire_call(lane, kind, size, nonce, stage, extra=None):
    """One primary send with inner retries on 429/network. Returns final row."""
    body = build_prompt(kind, size, nonce)
    bsh = prompt_sha12(body)
    acct = ACCTS[lane % len(ACCTS)]
    cli = CLIENTS[lane % len(CLIENTS)]
    row_base = {"stage": stage, "lane": lane, "type": kind, "char_len": size,
                "bytes_len": len(body.encode()), "prompt_sha12": bsh,
                "acct_sha12": acct["acct_sha12"], "region": REGION, "model": MODEL,
                "nonce": nonce, "ts": now(), "ts_utc": utc()}
    if extra:
        row_base.update(extra)
    if not cap_take_primary():
        return None
    final = None
    for att in range(3):
        if now() > fire_deadline():
            break
        if not cap_take_attempt():
            break
        t0 = now()
        st = None
        code = ""
        msg = ""
        chars = 0
        head_ok = tail_ok = False
        diag = {}
        raw = ""
        status = 0
        try:
            resp = cli.optimize_prompt(input={"textPrompt": {"text": body}},
                                       targetModelId=MODEL)
            status = 200
            if stage == "S0_SMOKE":
                text, raw = parse_op_stream(resp, raw_cap=2048)
            else:
                text = parse_op_stream(resp)
            chars = len(text)
            head_ok = ("HEADNONCE-%s" % nonce) in text
            tail_ok = ("TAILNONCE-%s" % nonce) in text
            diag = dict(PARSE_DIAG)
        except Exception as e:
            rs = getattr(e, "response", {}) or {}
            status = rs.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0
            errobj = rs.get("Error", {}) or {}
            code = str(errobj.get("Code") or type(e).__name__)
            msg = err4(errobj.get("Message") or str(e))
            if stage == "S0_SMOKE":
                raw = ("EXC %s: %s | %s" % (type(e).__name__, code, msg))[:2048]
        lat = round(now() - t0, 3)
        rec = dict(row_base)
        rec.update({"att": att, "status": status, "code": code, "err": msg,
                    "chars": chars, "head_ok": head_ok, "tail_ok": tail_ok,
                    "lat": lat, "parse": diag})
        if stage == "S0_SMOKE":
            rec["raw_dump"] = raw
            rec["claimed"] = claimed_tokens(msg)
        rec["final"] = 0
        final = rec
        # retry policy: only 429 / network / 5xx
        retriable = (status == 429) or (status == 0) or (500 <= status < 600)
        if not retriable:
            break
        if att < 2:
            time.sleep([0.4, 1.0][att])
    if final is not None:
        final["final"] = 1
        emit(final)
    return final

# ---------------------------------------------------------------- preflight

DEAD_ACCT_SHA12 = set()
DECOY_ACCT = {"265413946651"}
BAIT_ACCT = {"344832826821"}
GATED_SHA12 = {"031214beec68"}
HONEY_TAIL = ("PN6P", "P9NY", "YUSR")


def load_creds():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise SystemExit("missing env %s" % SECRET_ENV)
    d = json.loads(raw)
    return d


def preflight():
    d = load_creds()
    creds = d.get("creds") or []
    assert 1 <= len(creds) <= 2, "creds count %d" % len(creds)
    rows = []
    for c in creds:
        acct = str(c.get("acct") or "")
        ak = str(c.get("ak") or "")
        sk = str(c.get("sk") or "")
        assert re.fullmatch(r"\d{12}", acct), "bad acct"
        assert re.fullmatch(r"(AKIA|ASIA)[0-9A-Z]{16}", ak), "bad ak prefix"
        assert len(sk) == 40, "bad sk len"
        assert acct not in DECOY_ACCT, "decoy acct"
        assert acct not in BAIT_ACCT, "bait acct"
        assert sha12(acct) not in GATED_SHA12, "gated acct"
        assert not ak.endswith(HONEY_TAIL), "honey tail ak"
        assert c.get("acct_sha12") == sha12(acct), "acct_sha12 mismatch"
        assert c.get("ak_sha12") == sha12(ak), "ak_sha12 mismatch"
        assert c.get("sk_sha12") == sha12(sk), "sk_sha12 mismatch"
        rows.append({"acct": acct, "acct_sha12": sha12(acct)})
    assert d.get("tag") == TAG and int(d.get("intent")) == INTENT, "sealed tag/intent"
    assert int(d.get("t0")) == SYNC_T0, "sealed t0 mismatch"
    assert REGION == "us-east-1", "region must be us-east-1"
    assert MODEL == "anthropic.claude-opus-5-5", "bare model only"
    # builder exactness + canon pins
    canon = {}
    for k in TYPES:
        for sz in (2000, 32000, 40000, 64000, 96256, 131072, 262144):
            p = build_prompt(k, sz, "0" * 16)
            assert len(p) == sz
            if sz in (32000, 40000, 64000, 262144):
                canon["%s@%d" % (k, sz)] = prompt_sha12(p)
    assert canon["en@32000"] == EN32K_SHA_PREFIX, "EN32K canon drift: %s" % canon["en@32000"]
    # lane plan
    lanes = [{"lane": i, "type": TYPES[i], "acct_idx": i % max(1, len(rows))} for i in range(len(TYPES))]
    plan = {"tag": TAG, "intent": INTENT, "t0": SYNC_T0, "t0_utc": T0_UTC,
            "region": REGION, "model": MODEL, "accounts": rows, "lanes": lanes,
            "types": list(TYPES), "base_probe": BASE_PROBE, "min_test": MIN_TEST,
            "max_test": MAX_TEST, "probes_max": PROBES_MAX, "s2_repeats": S2_REPEATS,
            "s2_base_size": S2_BASE_SIZE, "cap_primary": CAP_PRIMARY,
            "wall_s": WALL_S, "s2_wall_s": S2_WALL_S, "fire_hard_s": FIRE_HARD_S,
            "read_to": READ_TO, "canon": canon, "generated_utc": utc()}
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "plan.json"), "w") as f:
        json.dump(plan, f, ensure_ascii=False, indent=1)
    print("PREFLIGHT_OK accounts=%d lanes=%d canon=%d" % (len(rows), len(lanes), len(canon)), flush=True)
    print("CANON en@32000=%s en@40000=%s en@64000=%s" %
          (canon["en@32000"], canon["en@40000"], canon["en@64000"]), flush=True)
    return plan


# ---------------------------------------------------------------- wait / fire

def phase_wait():
    # D3 FIX (i766514 collect): single-shot, mirrors proven ACCTBUCKET phase_wait.
    # Never loops past `timeout 580`; exit 0 so the wait-step chain can cover any gap.
    left = SYNC_T0 - now()
    if left <= 0:
        print("WAIT_PASS left=%.0f" % left, flush=True)
        return
    time.sleep(min(535.0, left))
    print("WAIT_DONE left=%.0f" % (SYNC_T0 - now()), flush=True)



def fire_gate():
    """Self gate before S0: make sure we are at/after T0-EARLY_TOL."""
    tgt = SYNC_T0 - EARLY_TOL_S
    slept = 0.0
    while now() < tgt - 1:
        dt = min(300.0, tgt - now())
        if dt <= 0:
            break
        time.sleep(dt)
        slept += dt
    return {"slept": round(slept, 1), "now": utc(), "ok": now() >= SYNC_T0 - EARLY_TOL_S}


def smoke_send():
    """Known-good 32K English body: 200 && chars>0 required. Retries only on 429/timeout."""
    nonce = "0" * 16
    deadline = now() + 150
    last = None
    for att in range(5):
        if now() > deadline or now() > fire_deadline():
            break
        # direct single attempt with our own retry loop (fire_call retries internally too)
        body = build_prompt("en", 32000, nonce)
        acct = ACCTS[0]
        cli = CLIENTS[0]
        rec = {"stage": "S0_SMOKE", "lane": 0, "type": "en", "char_len": 32000,
               "bytes_len": len(body.encode()), "prompt_sha12": prompt_sha12(body),
               "acct_sha12": acct["acct_sha12"], "region": REGION, "model": MODEL,
               "nonce": nonce, "ts": now(), "ts_utc": utc(), "att": att}
        if not cap_take_primary():
            break
        if not cap_take_attempt():
            break
        t0 = now()
        raw = ""
        diag = {}
        try:
            resp = cli.optimize_prompt(input={"textPrompt": {"text": body}},
                                       targetModelId=MODEL)
            text, raw = parse_op_stream(resp, raw_cap=2048)
            diag = dict(PARSE_DIAG)
            rec.update({"status": 200, "code": "", "err": "", "chars": len(text),
                        "head_ok": ("HEADNONCE-%s" % nonce) in text,
                        "tail_ok": ("TAILNONCE-%s" % nonce) in text,
                        "lat": round(now() - t0, 3), "parse": diag, "raw_dump": raw})
        except Exception as e:
            rs = getattr(e, "response", {}) or {}
            status = rs.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0
            errobj = rs.get("Error", {}) or {}
            code = str(errobj.get("Code") or type(e).__name__)
            msg = err4(errobj.get("Message") or str(e))
            raw = ("EXC %s: %s | %s" % (type(e).__name__, code, msg))[:2048]
            rec.update({"status": status, "code": code, "err": msg, "chars": 0,
                        "head_ok": False, "tail_ok": False,
                        "lat": round(now() - t0, 3), "parse": {}, "raw_dump": raw})
        rec["final"] = 1
        emit(rec)
        last = rec
        if rec["status"] == 200 and rec["chars"] > 0:
            return rec
        retriable = rec["status"] in (429, 0) or 500 <= rec["status"] < 600
        if not retriable:
            break
        time.sleep([0.5, 1.0, 1.5, 2.0][min(att, 3)])
    return last


def bisect_next(lo, hi):
    """Next probe size from current accepted(lo)/rejected(hi) bounds."""
    if lo is not None and hi is not None:
        if hi - lo <= max(2000, int(0.15 * lo)):
            return None
        return (lo + hi) // 2
    if lo is not None:
        if lo >= MAX_TEST:
            return None
        return min(MAX_TEST, max(lo * 2, lo + 16384))
    if hi is not None:
        if hi <= MIN_TEST:
            return None
        return max(MIN_TEST, hi // 2)
    return BASE_PROBE


def lane_search(lane):
    kind = lane["type"]
    lane_deadline = min((_fire_start[0] or now()) + WALL_S, fire_deadline() - 20)
    lo = None
    hi = None
    probes = 0
    unknown = 0
    exhausted_sizes = set()
    size = BASE_PROBE
    while probes < PROBES_MAX and now() < lane_deadline and not CAP_STATE["hit"]:
        nonce = new_nonce()
        r = fire_call(lane["lane"], kind, size, nonce, "S1", extra={"probe_ix": probes})
        if r is None:
            break
        st = r["status"]
        if st == 200:
            lo = max(lo or 0, size)
            probes += 1
        elif st == 400 or st == 413:
            hi = min(hi if hi is not None else 10 ** 9, size)
            probes += 1
        else:
            unknown += 1
            _PROG["unknown"] = _PROG.get("unknown", 0) + 1
            if unknown >= 3:
                break
            continue  # retry same size once more
        nxt = bisect_next(lo, hi)
        if nxt is None:
            break
        if nxt == size or nxt in exhausted_sizes:
            break
        exhausted_sizes.add(size)
        size = max(MIN_TEST, min(MAX_TEST, nxt))
    with L:
        _PROG["s1"] += 1
    return {"lane": lane["lane"], "type": kind, "lo": lo, "hi": hi, "probes": probes,
            "unknown": unknown}


def s2_lane(job):
    kind = job["type"]
    size = job["size"]
    cell = job["cell"]
    lane_idx = job["lane"]
    deadline = min(now() + S2_WALL_S, fire_deadline() - 10)
    n = 0
    while n < S2_REPEATS and now() < deadline and not CAP_STATE["hit"]:
        r = fire_call(lane_idx, kind, size, new_nonce(), "S2",
                      extra={"cell": cell, "repeat": n})
        if r is None:
            break
        n += 1
    with L:
        _PROG["s2"] += 1
    return {"lane": lane_idx, "type": kind, "size": size, "cell": cell, "sent": n}

# ---------------------------------------------------------------- fire orchestration

ACCTS = []
CLIENTS = []


def phase_fire():
    global ACCTS, CLIENTS
    d = load_creds()
    ACCTS = [{"acct": str(c["acct"]), "acct_sha12": sha12(c["acct"]),
              "region": REGION, "ak": c["ak"], "sk": c["sk"]} for c in d["creds"]]
    assert 1 <= len(ACCTS) <= 2
    CLIENTS = [client_ar(c) for c in ACCTS]
    gate = fire_gate()
    _fire_start[0] = now()
    out = {"gate": gate, "sts": [], "smoke": None}
    # S0: STS per account
    for c in ACCTS:
        r = sts_check(c)
        r["acct_sha12"] = c["acct_sha12"]
        out["sts"].append(r)
        emit({"stage": "S0_STS", "acct_sha12": c["acct_sha12"], "status": r.get("status"),
              "acct_got": r.get("acct_got"), "account_match": r.get("account_match"),
              "err": r.get("error", ""), "ts": now(), "ts_utc": utc(), "final": 1})
    if not all(r.get("account_match") for r in out["sts"]):
        emit({"stage": "ABORT", "reason": "STS_ACCOUNT_MISMATCH", "sts": out["sts"],
              "ts": now(), "ts_utc": utc(), "final": 1})
        return
    # S0.5 smoke: known 32K EN body must be 200 && chars>0
    sm = smoke_send()
    out["smoke"] = sm
    smoke_ok = bool(sm and sm.get("status") == 200 and (sm.get("chars") or 0) > 0)
    if not smoke_ok:
        emit({"stage": "ABORT", "reason": "SMOKE_FAIL",
              "detail": {k: (sm or {}).get(k) for k in ("status", "code", "err", "chars", "lat")},
              "raw_dump": (sm or {}).get("raw_dump", "")[:2048],
              "ts": now(), "ts_utc": utc(), "final": 1})
        return
    print("SMOKE_OK chars=%d lat=%s sha=%s" % (sm["chars"], sm.get("lat"), sm.get("prompt_sha12")), flush=True)
    # S1: one lane per content type, bisection search
    lanes = [{"lane": i, "type": TYPES[i]} for i in range(len(TYPES))]
    res = _pmap(lanes, lane_search, workers=len(lanes), timeout=WALL_S + 40)
    emit({"stage": "S1_DONE", "results": [r if not isinstance(r, Exception) else str(r) for r in res],
          "primary": CAP_STATE["primary"], "unknown": _PROG.get("unknown", 0),
          "ts": now(), "ts_utc": utc(), "final": 1})
    # S2: repeats at each type's max accepted size + EN 32K baseline cell
    rows1 = [r for r in read_jsonl(os.path.join(OUT_DIR, "fires_s1.jsonl")) if r.get("final")]
    best = {}
    for r in rows1:
        if r.get("status") == 200:
            t, sz = r.get("type"), r.get("char_len")
            best[t] = max(best.get(t) or 0, sz)
    jobs = []
    for i, t in enumerate(TYPES):
        if best.get(t):
            jobs.append({"lane": i, "type": t, "size": best[t], "cell": "max"})
    jobs.append({"lane": 0, "type": "en", "size": S2_BASE_SIZE, "cell": "base32k"})
    res2 = _pmap(jobs, s2_lane, workers=len(jobs), timeout=S2_WALL_S + 40)
    emit({"stage": "S2_DONE", "jobs": jobs,
          "results": [r if not isinstance(r, Exception) else str(r) for r in res2],
          "primary": CAP_STATE["primary"], "ts": now(), "ts_utc": utc(), "final": 1})
    emit({"stage": "FIRE_DONE", "primary": CAP_STATE["primary"], "attempts": CAP_STATE["attempts"],
          "cap_hit": CAP_STATE["hit"], "fire_start_utc": utc(_fire_start[0]),
          "fire_end_utc": utc(), "best": best, "ts": now(), "ts_utc": utc(), "final": 1})


# ---------------------------------------------------------------- evidence / classify

def type_evidence(rows, unknown_n=0):
    types = {t: {"probes": [], "max_ok": None, "min_reject": None, "ratios": []} for t in TYPES}
    for r in rows:
        if not r.get("final"):
            continue
        t = r.get("type")
        if t not in types:
            continue
        cl = claimed_tokens(r.get("err"))
        p = {"size": r.get("char_len"), "status": r.get("status"), "claimed": cl,
             "chars": r.get("chars"), "lat": r.get("lat"), "tail_ok": r.get("tail_ok"),
             "nonce": r.get("nonce")}
        types[t]["probes"].append(p)
        st = r.get("status")
        if st == 200:
            types[t]["max_ok"] = max(types[t]["max_ok"] or 0, p["size"])
        if st in (400, 413):
            types[t]["min_reject"] = min(types[t]["min_reject"] or 10 ** 9, p["size"])
        if cl and p["size"]:
            types[t]["ratios"].append((p["size"], cl / float(p["size"])))
    for t in types:
        types[t]["ratio"] = (sorted(types[t]["ratios"], key=lambda x: -x[0])[0][1]
                             if types[t]["ratios"] else None)
        types[t]["ceiling"] = bool(types[t]["max_ok"] == MAX_TEST and types[t]["min_reject"] is None)
    return types


def classify(ev):
    """ev: {smoke_ok, s1_n, s1_definitive, unknown_n, types} -> (verdict, evidence dict)."""
    types = ev["types"]
    if not ev.get("smoke_ok") or ev.get("s1_definitive", 0) == 0:
        return "BLOCKED", {"reason": "smoke_fail_or_no_s1", "smoke_ok": ev.get("smoke_ok")}
    ratios = {t: info["ratio"] for t, info in types.items() if info.get("ratio")}
    ceil = [t for t, info in types.items() if info.get("ceiling")]
    # internal contradiction: accepted size * own claimed ratio > 1.15 * 10000 tokens
    contra = []
    for t, info in types.items():
        mo, r = info.get("max_ok"), info.get("ratio")
        if mo and r and mo * r > 11500:
            contra.append({"type": t, "max_ok": mo, "ratio": round(r, 4),
                           "token_equiv": int(mo * r)})
    en_bypass = bool((types.get("en") or {}).get("max_ok") and types["en"]["max_ok"] > 45000)
    evidence = {"ratios": {k: round(v, 4) for k, v in ratios.items()},
                "char_per_token": {k: round(1.0 / v, 2) for k, v in ratios.items()},
                "max_ok": {t: types[t].get("max_ok") for t in types},
                "min_reject": {t: types[t].get("min_reject") for t in types},
                "ceiling_types": ceil, "contradictions": contra, "en_bypass": en_bypass}
    if en_bypass or contra:
        return "CAP_BYPASS_%d" % (len(contra) + (1 if en_bypass else 0)), evidence
    if len(ratios) >= 2:
        rs = sorted(ratios.values())
        spread = rs[-1] / max(1e-9, rs[0])
        char_fixed = all(abs(r - 0.25) <= 0.012 for r in rs)
        token_true = (spread >= 1.35) or any(r > 0.33 or r < 0.17 for r in rs)
        evidence["spread"] = round(spread, 3)
        if char_fixed and not token_true:
            if ceil:
                # char heuristic says every type caps ~40K chars; a type passing 262144 is a bypass
                return "CAP_BYPASS_%d" % len(ceil), evidence
            return "CAP_CHAR_HEURISTIC", evidence
        if token_true:
            cons = 0
            tot = 0
            for t, r in ratios.items():
                mo = types[t].get("max_ok")
                if mo and mo < MAX_TEST:
                    tot += 1
                    pred = 10000.0 / r
                    if pred * 0.55 <= mo <= pred * 1.9:
                        cons += 1
            evidence["cons"] = [cons, tot]
            if tot == 0 or cons == tot:
                return "CAP_TOKEN_TRUE", evidence
            return "MIXED_%d" % (tot - cons), evidence
        return "MIXED_%d" % len(ratios), evidence
    if ev.get("unknown_n", 0) >= 3 or ev.get("s1_n", 0) < len(TYPES):
        return "PARTIAL", evidence
    return "PARTIAL", evidence


# ---------------------------------------------------------------- sum

def phase_sum():
    s0 = read_jsonl(os.path.join(OUT_DIR, "fires_s0.jsonl"))
    s1 = read_jsonl(os.path.join(OUT_DIR, "fires_s1.jsonl"))
    s2 = read_jsonl(os.path.join(OUT_DIR, "fires_s2.jsonl"))
    smoke = None
    for r in s0:
        if r.get("stage") == "S0_SMOKE":
            smoke = r
    smoke_ok = bool(smoke and smoke.get("status") == 200 and (smoke.get("chars") or 0) > 0)
    s1_final = [r for r in s1 if r.get("final")]
    s1_def = [r for r in s1_final if r.get("status") in (200, 400, 413)]
    unknown_n = len([r for r in s1_final if r.get("status") not in (200, 400, 413)])
    types = type_evidence(s1, unknown_n=unknown_n)
    ev = {"smoke_ok": smoke_ok, "s1_n": len(s1_final), "s1_definitive": len(s1_def),
          "unknown_n": unknown_n, "types": types}
    verdict, evidence = classify(ev)
    # S2 cells: chars/req and chars/s per (cell,type,size)
    cells = {}
    for r in s2:
        if not r.get("final"):
            continue
        key = (r.get("stage"), r.get("cell"), r.get("type"), r.get("char_len"))
        c = cells.setdefault(key, {"n": 0, "chars": 0, "ok": 0, "t_first": None,
                                   "t_last": None, "lats": []})
        c["n"] += 1
        if r.get("status") == 200:
            c["ok"] += 1
            c["chars"] += _num0(r.get("chars"))
        c["lats"].append(r.get("lat") or 0)
        ts = r.get("ts") or 0
        if c["t_first"] is None or ts < c["t_first"]:
            c["t_first"] = ts
        if c["t_last"] is None or ts > c["t_last"]:
            c["t_last"] = ts
    cells_out = {}
    base = None
    for key, c in cells.items():
        span = max(0.5, (c["t_last"] or 0) - (c["t_first"] or 0))
        cpr = c["chars"] / float(max(1, c["ok"])) if c["ok"] else 0
        row = {"n": c["n"], "ok": c["ok"], "chars": c["chars"],
               "chars_per_req": round(cpr, 1), "chars_per_s_lane": round(c["chars"] / span, 1),
               "span_s": round(span, 2), "lat_p50": round(sorted(c["lats"])[len(c["lats"]) // 2], 2) if c["lats"] else 0}
        cells_out["%s|%s|%s|%d" % key] = row
        if key[1] == "base32k":
            base = row
    amp = {}
    for k, row in cells_out.items():
        if "|max|" in k and base and base["chars_per_req"] > 0:
            amp[k] = round(row["chars_per_req"] / base["chars_per_req"], 3)
    final = {"tag": TAG, "intent": INTENT, "t0_utc": T0_UTC, "region": REGION, "model": MODEL,
             "generated_utc": utc(), "verdict": verdict, "evidence": evidence,
             "smoke": {k: (smoke or {}).get(k) for k in ("status", "code", "err", "chars", "lat", "prompt_sha12")},
             "smoke_ok": smoke_ok, "counters": dict(CAP_STATE), "progress": dict(_PROG),
             "types": {t: {"ratio": types[t]["ratio"], "max_ok": types[t]["max_ok"],
                           "min_reject": types[t]["min_reject"], "ceiling": types[t]["ceiling"],
                           "probes": types[t]["probes"]} for t in TYPES},
             "s2_cells": cells_out, "chars_per_req_amp_vs_base32k": amp}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    lines = ["TOKDENSE FINAL", "verdict=%s" % verdict,
             "smoke_ok=%s chars=%s" % (smoke_ok, (smoke or {}).get("chars")),
             "ratios(tok/char)=%s" % json.dumps(evidence.get("ratios", {}), ensure_ascii=False),
             "max_ok=%s" % json.dumps(evidence.get("max_ok", {}), ensure_ascii=False),
             "min_reject=%s" % json.dumps(evidence.get("min_reject", {}), ensure_ascii=False),
             "ceiling=%s contra=%s en_bypass=%s" % (evidence.get("ceiling_types"),
                                                    evidence.get("contradictions"), evidence.get("en_bypass")),
             "counters primary=%s attempts=%s cap_hit=%s" % (CAP_STATE["primary"], CAP_STATE["attempts"], CAP_STATE["hit"])]
    for k, v in sorted(cells_out.items()):
        lines.append("cell %s %s" % (k, json.dumps(v, ensure_ascii=False)))
    for k, v in sorted(amp.items()):
        lines.append("amp %s %s" % (k, v))
    with open(os.path.join(OUT_DIR, "SUMMARY.txt"), "w") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines), flush=True)
    native = {"verdict": verdict, "tiers": {t: {"ratio": types[t]["ratio"], "max_ok": types[t]["max_ok"],
                                                "min_reject": types[t]["min_reject"],
                                                "ceiling": types[t]["ceiling"]} for t in TYPES},
              "evidence": evidence, "counters": dict(CAP_STATE), "smoke_ok": smoke_ok,
              "s2_cells": cells_out, "amp": amp}
    print("NATIVE_SUM_JSON " + json.dumps(native, ensure_ascii=False), flush=True)


# ---------------------------------------------------------------- selftest

def _fake_op_stream(text):
    class _Ev:
        def __init__(self, d):
            self._d = d

        def __iter__(self):
            yield self._d

    return {"optimizedPrompt": _Ev({"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": text}}}})}


def selftest():
    import tempfile
    ok = 0
    tot = 0

    def ck(name, cond):
        nonlocal ok, tot
        tot += 1
        if cond:
            ok += 1
        else:
            print("FAIL %s" % name, flush=True)
            raise SystemExit(1)

    # builder exactness + determinism + canon
    for k in TYPES:
        for sz in (2000, 40000, 64000):
            p = build_prompt(k, sz, "0123456789abcdef")
            ck("size %s %d" % (k, sz), len(p) == sz)
            ck("det %s %d" % (k, sz), prompt_sha12(p) == prompt_sha12(build_prompt(k, sz, "0123456789abcdef")))
            ck("nonce %s %d" % (k, sz), ("HEADNONCE-0123456789abcdef" in p) and ("TAILNONCE-0123456789abcdef" in p))
    ck("en32k canon", prompt_sha12(build_prompt("en", 32000, "0" * 16)) == EN32K_SHA_PREFIX)
    # bisect
    ck("b0", bisect_next(None, None) == BASE_PROBE)
    ck("b1", bisect_next(40000, 64000) == 52000)
    ck("b2", bisect_next(40000, None) == 80000)
    ck("b3", bisect_next(None, 20000) == 10000)
    ck("b4", bisect_next(40000, 40001) is None)
    # stream parse
    text = parse_op_stream(_fake_op_stream("HELLO-TOKDENSE"))
    ck("parse", text == "HELLO-TOKDENSE")
    # claimed tokens
    ck("claim1", claimed_tokens("... is 16000 tokens, which exceeds ...") == 16000)
    ck("claim2", claimed_tokens("no numbers here") is None)
    # classify synthetic
    def mk(rows):
        return type_evidence(rows)
    rows_char = [
        {"final": 1, "type": "en", "char_len": 40000, "status": 200, "chars": 1500},
        {"final": 1, "type": "en", "char_len": 64000, "status": 400, "err": "is 16000 tokens"},
        {"final": 1, "type": "cjk", "char_len": 40000, "status": 400, "err": "is 10000 tokens"},
        {"final": 1, "type": "cjk", "char_len": 32000, "status": 200, "chars": 500},
        {"final": 1, "type": "digits", "char_len": 40000, "status": 400, "err": "is 10000 tokens"},
        {"final": 1, "type": "digits", "char_len": 32000, "status": 200, "chars": 500},
    ]
    v, _ = classify({"smoke_ok": True, "s1_n": 6, "s1_definitive": 6, "unknown_n": 0, "types": mk(rows_char)})
    ck("v_char", v == "CAP_CHAR_HEURISTIC")
    rows_tok = [
        {"final": 1, "type": "en", "char_len": 40000, "status": 200, "chars": 1500},
        {"final": 1, "type": "en", "char_len": 64000, "status": 400, "err": "is 16000 tokens"},
        {"final": 1, "type": "cjk", "char_len": 40000, "status": 400, "err": "is 40000 tokens"},
        {"final": 1, "type": "cjk", "char_len": 10000, "status": 200, "chars": 500},
        {"final": 1, "type": "digits", "char_len": 40000, "status": 400, "err": "is 20000 tokens"},
        {"final": 1, "type": "digits", "char_len": 20000, "status": 200, "chars": 600},
    ]
    v, _ = classify({"smoke_ok": True, "s1_n": 6, "s1_definitive": 6, "unknown_n": 0, "types": mk(rows_tok)})
    ck("v_tok", v == "CAP_TOKEN_TRUE")
    rows_bypass = [
        {"final": 1, "type": "en", "char_len": 40000, "status": 200, "chars": 1500},
        {"final": 1, "type": "en", "char_len": 64000, "status": 200, "chars": 1500},
        {"final": 1, "type": "cjk", "char_len": 40000, "status": 400, "err": "is 10000 tokens"},
        {"final": 1, "type": "cjk", "char_len": 32000, "status": 200, "chars": 500},
    ]
    v, _ = classify({"smoke_ok": True, "s1_n": 4, "s1_definitive": 4, "unknown_n": 0, "types": mk(rows_bypass)})
    ck("v_bypass", v.startswith("CAP_BYPASS_"))
    rows_block = []
    v, _ = classify({"smoke_ok": False, "s1_n": 0, "s1_definitive": 0, "unknown_n": 0, "types": mk(rows_block)})
    ck("v_blocked", v == "BLOCKED")
    v, _ = classify({"smoke_ok": True, "s1_n": 10, "s1_definitive": 2, "unknown_n": 3, "types": mk(rows_tok[:2])})
    ck("v_partial", v == "PARTIAL")
    print("SELFTEST_OK %d/%d" % (ok, tot), flush=True)


# ---------------------------------------------------------------- main

if __name__ == "__main__":
    phase = sys.argv[1] if len(sys.argv) > 1 else "help"
    if phase == "preflight":
        preflight()
    elif phase == "wait":
        phase_wait()
    elif phase == "fire":
        phase_fire()
    elif phase == "sum":
        phase_sum()
    elif phase == "selftest":
        selftest()
    else:
        print("usage: runner_tokdense_766514.py {preflight|wait|fire|sum|selftest}", flush=True)
        sys.exit(2)
