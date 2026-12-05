#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""FANOUT-MODEL-1 (intent 767221) runner.

Question: within one account+region, are the bedrock-agent-runtime
OptimizePrompt quota buckets per-model (opus-5-5 vs fable-5-2) or shared?
All AWS calls happen on this GH runner; the platform never calls AWS.
"""
import base64
import collections
import hashlib
import json
import math
import os
import random
import threading
import time
from datetime import datetime, timezone

try:
    import boto3
    from botocore.config import Config
except Exception as e:  # noqa: BLE001
    print("IMPORT_ERR", e)
    boto3 = None
    Config = None

TAG = "FANOUTMODEL2"
INTENT = 767569
SYNC_T0 = int(os.environ.get("SYNC_T0", "0"))
OUT_DIR = os.environ.get("FANOUTMODEL2_OUT") or "out_fanoutmodel2"
REPO = "titolevi/zzq-exec-pub-765528"
BRANCH = "fanoutmodel2/767569"
WF = "fanoutmodel2_767569.yml"
SECRET_ENV = "FANOUTMODEL2_KEYS"
EXPECT_ACCT = "087448814821"
EXPECT_PRINCIPAL = "arn:aws:iam::087448814821:root"
ACCT_SHA12 = "b01ae2e9c718"
AK_SHA12 = "eaf8b4e428ef"
SK_SHA12 = "427ac77e42ce"

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGION_MAIN = "us-east-1"
REGIONS_X = ["us-west-2", "eu-west-1"]

# same 16K OPFUSION body as FANOUT-DEEP (fact#767152) / OPFUSION / OPBILLAMP2 families
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


PROMPT = build_prompt(BODY_SIZE)
PROMPT_SHA = hashlib.sha256(PROMPT.encode()).hexdigest()
PROMPT_SHA12 = PROMPT_SHA[:12]

WALL_S = int(os.environ.get("FANOUTMODEL_WALL_S", "120"))
HARD_S = int(os.environ.get("FANOUTMODEL_HARD_S", "150"))
COOLDOWN_S = int(os.environ.get("FANOUTMODEL_COOLDOWN_S", "40"))
CAP = int(os.environ.get("CAP", "30000"))
INCONCLUSIVE_RATE429 = 30.0
S03_RATE429_ABSENT = 30.0

LEVELS = [
    ("base", 8, {"S1": "S1", "S2": "S2", "S3": "S3"}),
    ("deep", 16, {"S1": "S1D", "S2": "S2D", "S3": "S3D"}),
    ("max", 32, {"S1": "S1E", "S2": "S2E", "S3": "S3E"}),
]


def now():
    return time.time()


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def ts_iso(t=None):
    t = time.time() if t is None else t
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ensure_out():
    os.makedirs(OUT_DIR, exist_ok=True)


_EMIT_LOCK = threading.Lock()


def emit(fname, rec):
    ensure_out()
    path = os.path.join(OUT_DIR, fname)
    line = json.dumps(rec, ensure_ascii=False, default=str)
    with _EMIT_LOCK:
        with open(path, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    print(line[:2000], flush=True)


def marker(name, **kw):
    rec = {"marker": name, "ts": ts_iso(), "ep": round(now(), 3)}
    rec.update(kw)
    emit("markers_fire.jsonl", rec)


def load_sealed():
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        raise SystemExit("SECRET_ABSENT: env %s" % SECRET_ENV)
    d = json.loads(raw)
    if not isinstance(d, dict):
        raise SystemExit("SECRET_BAD_JSON")
    return d


def make_client(region, cred):
    import boto3 as _b3
    from botocore.config import Config as _Cfg
    return _b3.client(
        "bedrock-agent-runtime",
        region_name=region,
        aws_access_key_id=cred["ak"],
        aws_secret_access_key=cred["sk"],
        config=_Cfg(retries={"max_attempts": 0}, max_pool_connections=96,
                    connect_timeout=10, read_timeout=90),
    )


def parse_exc(e):
    resp = getattr(e, "response", None) or {}
    meta = resp.get("ResponseMetadata") or {}
    code = meta.get("HTTPStatusCode") or 0
    err = resp.get("Error") or {}
    msg = "%s: %s" % (err.get("Code", ""), err.get("Message", ""))
    return int(code), msg.strip()[:400]


OP_DIAG = {"n_events": 0, "event_keys": [], "via": "none", "errs": []}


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
    """Mature OptimizePrompt EventStream parser (D1, per i765908:150-217).

    boto3 returns resp['optimizedPrompt'] as a lazy EventStream; each event is
    {'optimizedPromptEvent': {'optimizedPrompt': {'textPrompt': {'text': '...'}}}}
    or an error event key (accessDeniedException / throttlingException / ...).
    Captures diag: n_events / event_keys / via / errs / raw_first(2KB) / resp_keys.
    """
    diag = {"n_events": 0, "event_keys": [], "via": "none", "errs": [],
            "raw_first": "", "resp_keys": sorted([str(k) for k in (resp or {}).keys()])}
    parts = []
    try:
        stream = (resp or {}).get("optimizedPrompt")
        if stream is None:
            diag["errs"].append("no_optimizedPrompt_member")
        for ev in _iter_stream(stream):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                diag["errs"].append("non_dict_event:%s" % type(ev).__name__)
                continue
            keys = [str(k) for k in ev.keys()]
            if len(diag["event_keys"]) < 8:
                diag["event_keys"].append("/".join(keys)[:120])
            if not diag["raw_first"]:
                diag["raw_first"] = repr(ev)[:2048]
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:200]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:  # noqa: BLE001
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:200]))
    OP_DIAG.clear()
    OP_DIAG.update(diag)
    return "".join(parts)


def fire_one(client, model):
    t1 = now()
    try:
        r = client.optimize_prompt(
            input={"textPrompt": {"text": PROMPT}},
            targetModelId=model,
        )
    except Exception as e:  # noqa: BLE001
        status, err = parse_exc(e)
        return status, 0, 0, "", err, round(now() - t1, 3), ""
    lat = round(now() - t1, 3)
    text = parse_op_stream(r)
    events = OP_DIAG.get("n_events", 0)
    reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
    err = ""
    if not text and OP_DIAG.get("errs"):
        err = ("stream:" + ";".join(OP_DIAG["errs"]))[:400]
    return 200, len(text), events, text, err, lat, reqid


def take(counter, arm_counter, max_fires):
    with counter["lock"]:
        if counter["n"] >= CAP:
            return False
    if max_fires:
        with arm_counter["lock"]:
            if arm_counter["n"] >= max_fires:
                return False
            arm_counter["n"] += 1
    with counter["lock"]:
        counter["n"] += 1
    return True


def lane_worker(stage, lane, region, model, arm_t0, wall_s,
                cred, meta, counter, arm_counter, max_fires, rows, rows_lock):
    client = None
    while now() < arm_t0 + wall_s:
        if not take(counter, arm_counter, max_fires):
            break
        if client is None:
            try:
                client = make_client(region, cred)
            except Exception as e:  # noqa: BLE001
                rec = dict(stage=stage, lane=lane, region=region, model=model,
                           status=0, chars=0, events=0, reqid="",
                           err=("client_init: %s" % e)[:300], lat=0.0,
                           ts=ts_iso(), ep=round(now(), 3), retry_n=0,
                           acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"],
                           prompt_sha=PROMPT_SHA)
                with rows_lock:
                    rows.append(rec)
                emit("fires_%s.jsonl" % stage, rec)
                time.sleep(0.5)
                continue
        status, chars, events, text, err, lat, reqid = fire_one(client, model)
        ep = now()
        rec = dict(stage=stage, lane=lane, region=region, model=model,
                   status=status, chars=chars, events=events,
                   reqid=reqid, err=err, lat=lat,
                   ts=ts_iso(), ep=round(ep, 3), retry_n=0,
                   acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"],
                   prompt_sha=PROMPT_SHA)
        if status == 200:
            rec["head"] = text[:60]
            rec["tail"] = text[-40:] if text else ""
            rec["body_len"] = len(PROMPT)
        with rows_lock:
            rows.append(rec)
        emit("fires_%s.jsonl" % stage, rec)
        if status == 429:
            time.sleep(random.uniform(0.5, 1.0))
        elif status != 200:
            time.sleep(random.uniform(0.3, 0.6))


def run_arm(stage, specs, cred, meta, counter, wall_s=None, hard_s=None,
            max_fires=None, extra=None):
    wall_s = WALL_S if wall_s is None else wall_s
    hard_s = HARD_S if hard_s is None else hard_s
    extra = dict(extra or {})
    rows, rows_lock = [], threading.Lock()
    lanes_total = sum(d for _, _, d in specs)
    max_fires = lanes_total * wall_s * 2 if max_fires is None else max_fires
    arm_counter = {"n": 0, "lock": threading.Lock()}
    arm_t0 = now()
    marker("ARM_START", stage=stage, lanes=lanes_total, wall_s=wall_s,
           max_fires=max_fires)
    threads = []
    lane = 0
    for region, model, depth in specs:
        for _ in range(depth):
            lane += 1
            th = threading.Thread(target=lane_worker,
                                  args=(stage, lane, region, model, arm_t0, wall_s,
                                        cred, meta, counter, arm_counter, max_fires,
                                        rows, rows_lock),
                                  daemon=True)
            th.start()
            threads.append(th)
    deadline = arm_t0 + hard_s
    for th in threads:
        left = deadline - now()
        if left > 0:
            th.join(timeout=left)
    with rows_lock:
        snapshot = list(rows)
    m = metrics(snapshot)
    mk = dict(marker="ARM_DONE", stage=stage, ep=round(now(), 3), ts=ts_iso(),
              n=m["n"], ok200=m["ok200"], rate429=m["rate429"],
              chars_s=m["chars_s"], ok_req_s=m["ok_req_s"])
    mk.update(extra)
    emit("markers_fire.jsonl", mk)
    return snapshot, m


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
    return {"n": n, "ok200": len(ok), "n429": len(r429),
            "rate429": round(100.0 * len(r429) / max(1, n), 2),
            "netfail": len(net), "chars": chars,
            "span_s": round(span, 2),
            "chars_s": round(chars / span, 1) if span > 1 else 0.0,
            "ok_req_s": round(len(ok) / span, 4) if span > 1 else 0.0,
            "chars_req": round(chars / max(1, len(ok)), 1),
            "p50_lat": round(p50, 2), "p95_lat": round(p95, 2)}


def split_metrics(rows, key):
    groups = collections.defaultdict(list)
    for r in rows:
        groups[str(r.get(key))].append(r)
    return {k: metrics(v) for k, v in sorted(groups.items())}


def sts_account(cred):
    import boto3 as _b3
    try:
        c = _b3.client("sts", region_name=REGION_MAIN,
                       aws_access_key_id=cred["ak"],
                       aws_secret_access_key=cred["sk"],
                       config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                     read_timeout=30))
        r = c.get_caller_identity()
        return {"ok": r.get("Account") == EXPECT_ACCT, "account": r.get("Account"),
                "arn": r.get("Arn"), "user_id": r.get("UserId"),
                "expect": EXPECT_ACCT, "ts": ts_iso()}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "err": ("STS_EXC: %s" % e)[:300], "ts": ts_iso()}


def op_smoke(cred, model):
    client = make_client(REGION_MAIN, cred)
    t1 = now()
    events = []
    err = ""
    try:
        r = client.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                   targetModelId=model)
    except Exception as e:  # noqa: BLE001
        status, err = parse_exc(e)
        return {"model": model, "status": status, "chars": 0, "events": 0,
                "reqid": "", "err": err, "lat": round(now() - t1, 3),
                "ts": ts_iso(), "ok": False, "raw": []}
    try:
        for ev in _iter_stream(r.get("optimizedPrompt")):
            events.append(ev)
            if len(events) >= 80:
                break
    except Exception as e:  # noqa: BLE001
        err = ("stream_exc: %s" % e)[:300]
    text = parse_op_stream({"optimizedPrompt": events})
    if not text and OP_DIAG.get("errs"):
        err = ("stream:" + ";".join(OP_DIAG["errs"]))[:400]
    reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
    rec = {"model": model, "status": 200, "chars": len(text), "events": len(events),
           "reqid": reqid, "err": err, "lat": round(now() - t1, 3), "ts": ts_iso(),
           "ok": (len(text) > 0), "via": OP_DIAG.get("via"),
           "event_keys": OP_DIAG.get("event_keys")}
    rec["raw"] = events[:20]
    return rec


def judge3(m1, m2, m3, split3=None):
    """Return dict with verdict (INDEPENDENT/SHARED/MIXED_x/INCONCLUSIVE/BLOCKED)."""
    res = {"verdict": None, "reason": "", "ratio_sum": None, "ratio_max": None,
           "s1_ok_req_s": m1.get("ok_req_s"), "s2_ok_req_s": m2.get("ok_req_s"),
           "s3_ok_req_s": m3.get("ok_req_s"),
           "s1_rate429": m1.get("rate429"), "s2_rate429": m2.get("rate429"),
           "s3_rate429": m3.get("rate429"), "shapes": None,
           "thresholds": {"indep_min_ratio_sum": 0.75, "shared_max_ratio": 1.3,
                          "rate429_jump_1p5x": True, "rate429_tol_pp": 10.0}}
    if not m1.get("n") or not m2.get("n") or not m3.get("n"):
        res["verdict"] = "BLOCKED"
        res["reason"] = "ARM_EMPTY"
        return res
    if not m1.get("ok200") or not m2.get("ok200"):
        res["verdict"] = "BLOCKED"
        res["reason"] = "NO_OK200_IN_BASELINE"
        return res
    s1 = float(m1.get("ok_req_s") or 0.0)
    s2 = float(m2.get("ok_req_s") or 0.0)
    s3 = float(m3.get("ok_req_s") or 0.0)
    r1 = float(m1.get("rate429") or 0.0)
    r2 = float(m2.get("rate429") or 0.0)
    r3 = float(m3.get("rate429") or 0.0)
    tot = s1 + s2
    mx = max(s1, s2)
    m429 = max(r1, r2)
    ratio_sum = (s3 / tot) if tot > 0 else 0.0
    ratio_max = (s3 / mx) if mx > 0 else 0.0
    res["ratio_sum"] = round(ratio_sum, 4)
    res["ratio_max"] = round(ratio_max, 4)
    shared_by_rate = (m429 > 0 and r3 >= 1.5 * m429 and (r3 - m429) >= 15.0)
    if m3.get("n") and s3 <= 1.3 * mx:
        res["verdict"] = "SHARED"
        res["reason"] = "S3_OK_RATE_LE_1.3X_MAX"
    elif shared_by_rate:
        res["verdict"] = "SHARED"
        res["reason"] = "S3_RATE429_GE_1.5X_MAX_AND_GE_15PP"
    elif ratio_sum >= 0.75 and r3 <= m429 + 10.0:
        res["verdict"] = "INDEPENDENT"
        res["reason"] = "S3_SUM_GE_0.75_AND_429_NOT_UP"
    else:
        res["verdict"] = "MIXED_%.2f" % round(ratio_sum, 2)
        res["reason"] = "PARTIAL_ADDITIVITY"
    if split3:
        op = split3.get(MODEL_OPUS) or {}
        fa = split3.get(MODEL_FABLE) or {}
        so = (float(op.get("ok_req_s") or 0.0) / s1) if s1 > 0 else None
        sf = (float(fa.get("ok_req_s") or 0.0) / s2) if s2 > 0 else None
        res["shapes"] = {"opus_shape": round(so, 3) if so is not None else None,
                         "fable_shape": round(sf, 3) if sf is not None else None,
                         "s3_opus": op, "s3_fable": fa}
        if res["verdict"] == "INDEPENDENT" and so is not None and sf is not None \
                and min(so, sf) < 0.6:
            res["verdict"] = "MIXED_%.2f" % round(ratio_sum, 2)
            res["reason"] = "TOTAL_ADDITIVE_BUT_ONE_MODEL_SHAPE_LT_0.6"
    return res


def selftest():
    assert PROMPT_SHA == BODY_SHA256, "BODY_SHA_MISMATCH %s" % PROMPT_SHA
    assert len(PROMPT) == BODY_SIZE
    # stub client shape + parse
    class StubClient:
        def __init__(self):
            self.n = 0

        def optimize_prompt(self, input=None, targetModelId=None, **kw):
            self.n += 1
            assert isinstance(input, dict) and isinstance(input.get("textPrompt"), dict)
            assert isinstance(input["textPrompt"].get("text"), str)
            assert targetModelId in (MODEL_OPUS, MODEL_FABLE)
            assert set(kw.keys()) == set(), "unexpected kwargs %s" % kw
            evs = [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "AAA"}}}},
                   {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "BBB"}}}}]
            return {"optimizedPrompt": evs, "ResponseMetadata": {"RequestId": "stub-req-1"}}
    st, chars, events, text, err, lat, rid = fire_one(StubClient(), MODEL_OPUS)
    assert st == 200 and chars == 6 and text == "AAABBB" and not err, (st, chars, text, err)
    assert rid == "stub-req-1"
    # metrics
    rows = [dict(status=200, chars=100, ep=1e9, lat=1.0, retry_n=0),
            dict(status=429, chars=0, ep=1e9+1, lat=0.2, retry_n=0),
            dict(status=200, chars=0, ep=1e9+2, lat=0.4, retry_n=0),
            dict(status=400, chars=0, ep=1e9+3, lat=0.3, retry_n=0)]
    m = metrics(rows)
    assert m["n"] == 4 and m["ok200"] == 1 and abs(m["rate429"] - 25.0) < 1e-6, m
    assert abs(m["ok_req_s"] - round(1.0 / 3.0, 4)) < 1e-6, m
    # judge synthetic
    good = {"n": 100, "ok200": 20, "ok_req_s": 1.13, "rate429": 86.9, "chars_s": 19000}
    ind = judge3(good, good, {"n": 200, "ok200": 40, "ok_req_s": 2.26, "rate429": 87.0})
    assert ind["verdict"] == "INDEPENDENT", ind
    sh = judge3(good, good, {"n": 200, "ok200": 20, "ok_req_s": 1.13, "rate429": 96.0})
    assert sh["verdict"] == "SHARED", sh
    mx = judge3(good, good, {"n": 200, "ok200": 30, "ok_req_s": 1.50, "rate429": 90.0})
    assert mx["verdict"] == "MIXED_0.66", mx
    empt = judge3(good, good, {"n": 0})
    assert empt["verdict"] == "BLOCKED", empt
    # split-shape demotion
    split = {MODEL_OPUS: {"ok_req_s": 1.1}, MODEL_FABLE: {"ok_req_s": 0.3}}
    dem = judge3(good, good, {"n": 200, "ok200": 40, "ok_req_s": 2.26, "rate429": 87.0}, split)
    assert dem["verdict"].startswith("MIXED_"), dem
    # D2 negative regression: the OLD call pattern must raise TypeError ...
    tsy = {"ok": True, "account": EXPECT_ACCT, "arn": "arn:aws:iam::%s:root" % EXPECT_ACCT,
           "user_id": "AIDAEXAMPLE", "expect": EXPECT_ACCT, "ts": "2026-12-05T13:05:00Z"}
    try:
        dict(stage="S0", ts=ts_iso(), **tsy)
        raise AssertionError("D2_REGRESSION_OLD_PATTERN_DID_NOT_RAISE")
    except TypeError:
        pass
    # ... and the new explicit-key builders must not raise, must keep the source ts.
    r0 = s0_record(tsy)
    assert r0["stage"] == "S0" and r0["ts"] == "2026-12-05T13:05:00Z", r0
    assert "ok" in r0 and "account" in r0
    json.dumps(r0)
    tsy2 = {"model": MODEL_OPUS, "status": 200, "chars": 3, "events": 2, "reqid": "r1",
            "err": "", "lat": 0.5, "ts": "2026-12-05T13:05:01Z", "ok": True,
            "via": "model_chain"}
    r05 = s05_record(tsy2)
    assert r05["stage"] == "S0_5" and r05["ts"] == "2026-12-05T13:05:01Z", r05
    assert r05["model"] == MODEL_OPUS and r05["status"] == 200
    json.dumps(r05)
    print("SELFTEST_OK body=%s n_assert=%d d2_regression=OK" % (PROMPT_SHA[:12], 17), flush=True)


def preflight():
    d = load_sealed()
    creds = d.get("creds") or []
    if len(creds) != 1:
        raise SystemExit("PREFLIGHT_CREDS_COUNT_%d" % len(creds))
    c = creds[0]
    t0 = int(d.get("t0") or 0)
    if t0 != SYNC_T0:
        raise SystemExit("PREFLIGHT_T0_MISMATCH sealed=%s env=%s" % (t0, SYNC_T0))
    if c.get("acct") != EXPECT_ACCT:
        raise SystemExit("PREFLIGHT_ACCT_MISMATCH %s" % c.get("acct"))
    if sha12(c.get("ak")) != AK_SHA12 or sha12(c.get("sk")) != SK_SHA12:
        raise SystemExit("PREFLIGHT_SHA12_MISMATCH ak=%s sk=%s" % (sha12(c.get("ak")), sha12(c.get("sk"))))
    if sha12(EXPECT_ACCT) != ACCT_SHA12:
        raise SystemExit("PREFLIGHT_ACCT_SHA12_CONST_BAD")
    if int(time.time()) > t0 + 3600:
        raise SystemExit("PREFLIGHT_TOO_LATE now=%s t0=%s" % (int(time.time()), t0))
    print("PREFLIGHT_OK tag=%s intent=%s acct=%s ak12=%s t0=%s(%s) now=%s left_min=%.1f wall=%s"
          % (TAG, INTENT, EXPECT_ACCT, AK_SHA12, t0, ts_iso(t0), ts_iso(),
             (t0 - time.time()) / 60.0, WALL_S), flush=True)
    return d


def wait_phase():
    t0 = int(os.environ.get("SYNC_T0") or 0)
    if not t0:
        raise SystemExit("SYNC_T0_ABSENT")
    left = t0 - now()
    if left > 0:
        time.sleep(min(535.0, left))
    print("WAIT_OK t0=%s now=%s left_s=%.1f" % (ts_iso(t0), ts_iso(), t0 - now()), flush=True)


def s0_record(s0, ep=None):
    """D1 fix: explicit-key S0 record. Never dict(ts=..., **s0) — s0 already has ts."""
    rec = {"stage": "S0", "ts": s0.get("ts") or ts_iso(),
           "ep": round(now() if ep is None else ep, 3)}
    for k, v in s0.items():
        if k == "ts":
            continue
        rec[k] = v
    return rec


def s05_record(r, ep=None):
    """D1 fix: explicit-key S0.5 record (same ts-collision hazard as S0)."""
    rec = {"stage": "S0_5", "ts": r.get("ts") or ts_iso(),
           "ep": round(now() if ep is None else ep, 3)}
    for k, v in r.items():
        if k == "ts":
            continue
        rec[k] = v
    return rec


def fire():
    ensure_out()
    d = load_sealed()
    cred = d["creds"][0]
    meta = {"acct_sha12": sha12(cred["acct"]), "ak_sha12": sha12(cred["ak"])}
    t0 = int(d["t0"])
    marker("FIRE_ENTER", t0=t0, t0_iso=ts_iso(t0), now_iso=ts_iso(),
           left_s=round(t0 - now(), 1), prompt_sha=PROMPT_SHA, body_len=len(PROMPT))
    left = t0 - now()
    if left > 0:
        time.sleep(min(900.0, left))
    marker("FIRE_WINDOW_OPEN", now_iso=ts_iso(), left_s=round(t0 - now(), 1))
    # ---- S0 STS ----
    s0 = sts_account(cred)
    emit("fires_S0.jsonl", s0_record(s0))
    marker("S0_DONE", ok=s0.get("ok"), account=s0.get("account"), arn=s0.get("arn"))
    if not s0.get("ok"):
        marker("ABORT_S0", err=s0.get("err"), account=s0.get("account"))
        return
    # ---- S0.5 dual-model smoke ----
    for model, tag in ((MODEL_OPUS, "opus"), (MODEL_FABLE, "fable")):
        r = op_smoke(cred, model)
        raw = r.pop("raw", [])
        rec = s05_record(r)
        emit("fires_S0_5.jsonl", rec)
        with open(os.path.join(OUT_DIR, "s0_5_%s_raw.txt" % tag), "w", encoding="utf-8") as f:
            f.write(json.dumps(raw, ensure_ascii=False, default=str)[:2048])
        marker("S0_5_%s" % tag.upper(), model=model, status=r["status"], chars=r["chars"],
               events=r["events"], reqid=r["reqid"], err=r["err"][:180])
        if not r["ok"]:
            marker("ABORT_S0_5", absent=("OPUS_ABSENT" if model == MODEL_OPUS else "FABLE_ABSENT"),
                   model=model, status=r["status"], err=r["err"][:300])
            return
    # ---- arm ladder ----
    counter = {"n": 0, "lock": threading.Lock()}
    level_res = {}
    t_fire0 = now()
    chosen = None
    for lname, lanes, stages in LEVELS:
        if lname != "base" and chosen is not None:
            break
        if lname != "base" and (now() - t_fire0) > 1500:
            marker("LEVEL_SKIP_TIME", level=lname, elapsed_s=round(now() - t_fire0, 1))
            break
        s1s, s2s, s3s = stages["S1"], stages["S2"], stages["S3"]
        r1, m1 = run_arm(s1s, [(REGION_MAIN, MODEL_OPUS, lanes)], cred, meta, counter,
                         extra={"level": lname, "model_role": "opus_only"})
        time.sleep(COOLDOWN_S)
        r2, m2 = run_arm(s2s, [(REGION_MAIN, MODEL_FABLE, lanes)], cred, meta, counter,
                         extra={"level": lname, "model_role": "fable_only"})
        time.sleep(COOLDOWN_S)
        r3, m3 = run_arm(s3s, [(REGION_MAIN, MODEL_OPUS, lanes), (REGION_MAIN, MODEL_FABLE, lanes)],
                         cred, meta, counter, extra={"level": lname, "model_role": "mixed"})
        level_res[lname] = {"lanes": lanes, "stages": stages,
                            "S1": m1, "S2": m2, "S3": m3,
                            "S1_rows": r1, "S2_rows": r2, "S3_rows": r3}
        sat = (m1.get("rate429", 0) >= INCONCLUSIVE_RATE429
               and m2.get("rate429", 0) >= INCONCLUSIVE_RATE429
               and m1.get("ok200", 0) > 0 and m2.get("ok200", 0) > 0)
        marker("LEVEL_DONE", level=lname, lanes=lanes, saturated=bool(sat),
               s1_rate429=m1.get("rate429"), s2_rate429=m2.get("rate429"),
               s3_rate429=m3.get("rate429"), s1_ok_req_s=m1.get("ok_req_s"),
               s2_ok_req_s=m2.get("ok_req_s"), s3_ok_req_s=m3.get("ok_req_s"))
        if sat:
            chosen = lname
            break
        time.sleep(COOLDOWN_S)
    # ---- cross-region S3 ----
    if chosen:
        lanes = level_res[chosen]["lanes"]
        for stage, rg in zip(("S3B", "S3C"), REGIONS_X):
            rb, mb = run_arm(stage, [(rg, MODEL_OPUS, lanes), (rg, MODEL_FABLE, lanes)],
                             cred, meta, counter,
                             extra={"level": chosen, "model_role": "mixed", "cross_region": rg})
            level_res.setdefault("cross", {})[stage] = {"region": rg, "metrics": mb,
                                                        "lanes": lanes}
            time.sleep(10)
    else:
        marker("CROSS_SKIP", reason="NO_SATURATED_LEVEL")
    marker("FIRE_DONE", chosen=chosen, total_fires=counter["n"],
           elapsed_s=round(now() - t_fire0, 1))


def _read_rows(stage):
    path = os.path.join(OUT_DIR, "fires_%s.jsonl" % stage)
    rows = []
    if not os.path.exists(path):
        return rows
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except Exception:  # noqa: BLE001
                continue
    return rows


def sum_phase():
    ensure_out()
    res = {"tag": TAG, "intent": INTENT, "generated_at": ts_iso(), "t0": SYNC_T0,
           "t0_iso": ts_iso(SYNC_T0), "body_sha256": PROMPT_SHA, "body_len": len(PROMPT)}
    s0rows = _read_rows("S0")
    s05rows = _read_rows("S0_5")
    res["s0"] = {k: s0rows[0][k] for k in ("account", "arn", "ok", "err") if k in s0rows[0]} if s0rows else None
    res["s0_5"] = {str(r.get("model")): {k: r.get(k) for k in
                   ("status", "chars", "events", "reqid", "err", "lat", "via")}
                   for r in s05rows}
    stages = {}
    for lname, lanes, st in LEVELS:
        one = {}
        for _, stage in st.items():
            rows = _read_rows(stage)
            one[stage] = metrics(rows)
            if stage == st["S3"]:
                one[stage + "_split"] = split_metrics(rows, "model")
        stages[lname] = {"lanes": lanes, "stages": st, "metrics": one}
    cross = {}
    for stage in ("S3B", "S3C"):
        rows = _read_rows(stage)
        cross[stage] = {"metrics": metrics(rows), "split": split_metrics(rows, "model")}
    res["levels"] = stages
    res["cross"] = cross

    s05_ok = {str(r.get("model")): bool(r.get("ok")) for r in s05rows}
    opus_ok = s05_ok.get(MODEL_OPUS, False)
    fable_ok = s05_ok.get(MODEL_FABLE, False)
    verdict = None
    detail = {}
    if not s0rows or not res["s0"] or not res["s0"].get("ok"):
        verdict = "BLOCKED_S0"
    elif not opus_ok:
        verdict = "OPUS_ABSENT"
    elif not fable_ok:
        verdict = "FABLE_ABSENT"
    else:
        chosen = None
        for lname, _, _ in LEVELS:
            m1 = stages[lname]["metrics"].get(stages[lname]["stages"]["S1"]) or {}
            m2 = stages[lname]["metrics"].get(stages[lname]["stages"]["S2"]) or {}
            if (m1.get("rate429", 0) >= INCONCLUSIVE_RATE429
                    and m2.get("rate429", 0) >= INCONCLUSIVE_RATE429
                    and m1.get("ok200", 0) > 0 and m2.get("ok200", 0) > 0):
                chosen = lname
                break
        if chosen is None:
            verdict = "INCONCLUSIVE"
            detail["reason"] = "NO_LEVEL_SATURATED"
        else:
            st = stages[chosen]
            m1 = st["metrics"].get(st["stages"]["S1"]) or {}
            m2 = st["metrics"].get(st["stages"]["S2"]) or {}
            m3 = st["metrics"].get(st["stages"]["S3"]) or {}
            split3 = st["metrics"].get(st["stages"]["S3"] + "_split")
            j = judge3(m1, m2, m3, split3)
            verdict = j["verdict"]
            detail = j
            detail["chosen_level"] = chosen
            detail["chosen_lanes"] = st["lanes"]
            cross_summary = {}
            for cstage, cdata in cross.items():
                cm = cdata["metrics"]
                ratio = (cm.get("ok_req_s") or 0) / (m3.get("ok_req_s") or 1)
                cross_summary[cstage] = {"region": REGIONS_X[0] if cstage == "S3B" else REGIONS_X[1],
                                         "ok_req_s": cm.get("ok_req_s"),
                                         "rate429": cm.get("rate429"),
                                         "ratio_vs_main": round(ratio, 3),
                                         "generalizes": bool(0.7 <= ratio <= 1.3
                                                             and (cm.get("rate429") or 0) <= (m3.get("rate429") or 0) + 15)}
            detail["cross_region"] = cross_summary
            detail["cross_generalizes"] = all(v["generalizes"] for v in cross_summary.values()) if cross_summary else None
    res["verdict"] = verdict
    res["verdict_full"] = "FANOUTMODEL2_%s" % verdict
    res["detail"] = detail
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(res, f, ensure_ascii=False, indent=2, default=str)
    print(json.dumps({"verdict": res["verdict_full"], "detail": detail,
                      "levels": {k: {sk: {kk: vv for kk, vv in sv.items()
                                          if kk in ("n", "ok200", "rate429", "ok_req_s", "chars_s")}
                                     for sk, sv in v["metrics"].items() if not sk.endswith("_split")}
                                 for k, v in stages.items()}},
                     ensure_ascii=False)[:4000], flush=True)


def main():
    if len(os.sys.argv) < 2 or os.sys.argv[1] not in ("selftest", "preflight", "wait", "fire", "sum"):
        print("usage: runner.py selftest|preflight|wait|fire|sum")
        raise SystemExit(2)
    cmd = os.sys.argv[1]
    if cmd == "selftest":
        selftest()
    elif cmd == "preflight":
        preflight()
    elif cmd == "wait":
        wait_phase()
    elif cmd == "fire":
        fire()
    elif cmd == "sum":
        sum_phase()


if __name__ == "__main__":
    main()
