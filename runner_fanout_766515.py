#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""FANOUT-DEEP runner (intent 766515).

Single account 087448814821 (pool_id 97604), OptimizePrompt only,
body == {"input":{"textPrompt":{"text":<16K OPFUSION>}},"targetModelId":<model>}.

Arms:
  S0   STS identity (Account must equal 087448814821)
  S0.5 smoke: ONE 16K bare us-east-1 fire; status!=200 or chars<=0 -> dump raw
       event stream first 2KB into artifact and ABORT the whole fire phase.
  S1   us-east-1 x bare x 8 lanes x 300s   (baseline, calibrate ~11.2K chars/s 0% 429)
  S2   us-east-1 x bare x 16 lanes x 300s  (depth, calibrate ~19K chars/s high 429)
  S3   10 live regions x 6 lanes = 60 lanes x 300s (decisive deep load, offered ~2-5 req/s)
  S4   profile alias acceptance map:
       model in {bare, us., eu., global.} x region in {us-east-1,us-west-2,eu-west-1,eu-central-1}
       x 2 lanes x 60s each (max 16 fires/combo), per-shot status/err/chars/reqid
  S5   conditional: for each accepted alias (max 2): 4 regions x 4 lanes x 120s
       (independent-bucket probe)

Phases: selftest | preflight | wait | fire | sum. Artifacts:
  FINAL.json, fires_s0.jsonl, fires_s0_5.jsonl, fires_S1..S5.jsonl, markers_fire.jsonl
"""
import collections
import json
import math
import os
import random
import subprocess
import sys
import threading
import time
import traceback
import uuid

try:
    import boto3
    from botocore.config import Config
except Exception as e:  # noqa: BLE001
    print("IMPORT_ERR", e)
    boto3 = None
    Config = None

INTENT = 766515
TAG = "FANOUT"
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796468400"))       # deploy fills actual T0
OUT = None
CREDS_PATH = os.environ.get("FANOUT_CREDS") or "creds.json"
REPO = "titolevi/zzq-exec-pub-765528"
BRANCH = "fanout/766515"
WF = "fanout_766515.yml"
SECRET_ENV = "FANOUT_KEYS"
EXPECT_ACCT = "087448814821"
EXPECT_ACCT_SHA12 = "b01ae2e9c718"
EXPECT_AK_SHA12 = "eaf8b4e428ef"
EXPECT_SK_SHA12 = "427ac77e42ce"

def sha12(s):
    import hashlib
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]

# ---- OPFUSION 16K body (byte-identical to arms OPFUSION/OPBILLAMP2/FLEET800/ACCTBUCKET) ----
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"

def build_prompt(size=BODY_SIZE):
    """Byte-for-byte OPFUSION 16K body (verified sha256 == BODY_SHA256)."""
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


PROMPT = build_prompt(BODY_SIZE)
PROMPT_SHA = __import__("hashlib").sha256(PROMPT.encode()).hexdigest()
PROMPT_SHA12 = PROMPT_SHA[:12]

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "eu-west-3",
           "eu-north-1", "ap-south-1", "ap-northeast-1", "ap-southeast-2", "ca-central-1"]
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
ALIAS = {
    "us": "us." + MODEL_OPUS,
    "eu": "eu." + MODEL_OPUS,
    "global": "global." + MODEL_OPUS,
}
ALLOWED_MODELS = [MODEL_OPUS, MODEL_FABLE, ALIAS["us"], ALIAS["eu"], ALIAS["global"]]

STAGE_WALL_S = int(os.environ.get("STAGE_WALL_S", "300"))
STAGE_HARD_S = int(os.environ.get("STAGE_HARD_S", "345"))
S4_WALL_S = 60
S4_HARD_S = 95
S4_MAX_FIRES = 16
S5_WALL_S = 120
S5_HARD_S = 160
S5_MAX_FIRES = 48
WALL_S = int(os.environ.get("FANOUT_WALL_S") or 3000)
CAP = int(os.environ.get("CAP", "30000"))
INCONCLUSIVE_RATE429 = 30.0

# static arm plan (shape assertions + S1/S2/S3 execution)
ARM_PLAN = [
    ("S1", [("us-east-1", MODEL_OPUS, 8)]),
    ("S2", [("us-east-1", MODEL_OPUS, 16)]),
    ("S3", [(rg, MODEL_OPUS, 6) for rg in REGIONS]),
]
S4_REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
S4_KINDS = ["bare", "us", "eu", "global"]
S5_REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]

META = dict(acct_sha12=EXPECT_ACCT_SHA12, ak_sha12=EXPECT_AK_SHA12)

OUTDIR = None
EMIT_LOCK = threading.Lock()


def now():
    return time.time()


OUTDIR_LOCK = threading.Lock()


def out_dir():
    global OUTDIR
    if OUTDIR is None:
        with OUTDIR_LOCK:
            if OUTDIR is None:
                d = os.environ.get("OUT_DIR", "out_fanout")
                os.makedirs(d, exist_ok=True)
                OUTDIR = d
    return OUTDIR


def emit(name, obj):
    try:
        p = os.path.join(out_dir(), name)
        with EMIT_LOCK:
            with open(p, "a", encoding="utf-8") as f:
                f.write(json.dumps(obj, ensure_ascii=False, default=str) + "\n")
    except Exception:  # noqa: BLE001
        traceback.print_exc()


def write_json(name, obj):
    p = os.path.join(out_dir(), name)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=str)


def load_sealed():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw.strip():
        raise SystemExit("missing env %s" % SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if len(creds) != 1:
        raise SystemExit("FANOUT isolation requires exactly 1 credential, got %d" % len(creds))
    c = creds[0]
    if c.get("acct_sha12") != EXPECT_ACCT_SHA12:
        raise SystemExit("sealed account sha12 %s != expected %s" % (c.get("acct_sha12"), EXPECT_ACCT_SHA12))
    if sha12(c["ak"]) != EXPECT_AK_SHA12 or sha12(c["sk"]) != EXPECT_SK_SHA12:
        raise SystemExit("sealed ak/sk sha12 mismatch")
    return d


def _read_jsonl(name):
    p = os.path.join(out_dir(), name)
    out = []
    if not os.path.exists(p):
        return out
    with open(p, encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except Exception:  # noqa: BLE001
                continue
    return out


def make_client(region, cred):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime",
        region_name=region,
        aws_access_key_id=cred["ak"],
        aws_secret_access_key=cred["sk"],
        config=Config(retries={"max_attempts": 0}, max_pool_connections=96,
                      connect_timeout=10, read_timeout=60),
    )


def parse_exc(e):
    """Return (status_code, err_string) from a botocore ClientError-like exception."""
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
                    diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:  # noqa: BLE001
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    OP_DIAG.clear()
    OP_DIAG.update(diag)
    return "".join(parts)


def fire_one(client, model, arn):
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
    return 200, len(text), events, text, "", lat, reqid


def take(counter, arm_counter=None, max_fires=None):
    with counter["lock"]:
        if counter["n"] >= CAP:
            return False
    if arm_counter is not None and max_fires:
        with arm_counter["lock"]:
            if arm_counter["n"] >= max_fires:
                return False
            arm_counter["n"] += 1
    with counter["lock"]:
        counter["n"] += 1
    return True


def lane_worker(stage, lane, region, model, depth_group, depth_total, arm_t0, wall_s,
                cred, meta, counter, arm_counter, max_fires, extra, rows, rows_lock):
    client = None
    while now() < arm_t0 + wall_s:
        if not take(counter, arm_counter, max_fires):
            break
        if client is None:
            try:
                client = make_client(region, cred)
            except Exception as e:  # noqa: BLE001
                rec = dict(stage=stage, lane=lane, region=region, model=model,
                           depth_group=depth_group, depth_total=depth_total,
                           arn="", status=0, chars=0, events=0, reqid="",
                           err=("client_init: %s" % e)[:300], lat=0.0,
                           ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                           ep=round(now(), 3), soak_bucket=0, retry_n=0,
                           acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"],
                           prompt_sha=PROMPT_SHA)
                rec.update(extra)
                with rows_lock:
                    rows.append(rec)
                emit("fires_%s.jsonl" % stage, rec)
                time.sleep(0.5)
                continue
        status, chars, events, text, err, lat, reqid = fire_one(client, model, "")
        ep = now()
        bucket = int((ep - arm_t0) // 60)
        rec = dict(stage=stage, lane=lane, region=region, model=model,
                   depth_group=depth_group, depth_total=depth_total,
                   arn="", status=status, chars=chars, events=events,
                   reqid=reqid, err=err, lat=lat,
                   ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   ep=round(ep, 3), soak_bucket=bucket, retry_n=0,
                   acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"],
                   prompt_sha=PROMPT_SHA)
        rec.update(extra)
        if status == 200:
            rec["head"] = text[:60]
            rec["tail"] = text[-40:] if text else ""
            rec["body_len"] = len(PROMPT)
        with rows_lock:
            rows.append(rec)
        emit("fires_%s.jsonl" % stage, rec)
        if status == 429:
            time.sleep(random.uniform(0.2, 0.4))
        elif status != 200:
            time.sleep(random.uniform(0.15, 0.3))


def run_arm(stage, specs, cred, meta, counter, wall_s=None, hard_s=None,
            max_fires=None, extra=None):
    wall_s = STAGE_WALL_S if wall_s is None else wall_s
    hard_s = STAGE_HARD_S if hard_s is None else hard_s
    extra = dict(extra or {})
    rows, rows_lock = [], threading.Lock()
    arm_counter = {"n": 0, "lock": threading.Lock()} if max_fires else None
    arm_t0 = now()
    threads = []
    lane = 0
    depth_total = sum(d for _, _, d in specs)
    for region, model, depth in specs:
        for _ in range(depth):
            lane += 1
            th = threading.Thread(target=lane_worker,
                                  args=(stage, lane, region, model, depth, depth_total,
                                        arm_t0, wall_s, cred, meta, counter, arm_counter,
                                        max_fires, extra, rows, rows_lock),
                                  daemon=True)
            th.start()
            threads.append(th)
    deadline = arm_t0 + hard_s
    for th in threads:
        left = deadline - now()
        if left > 0:
            th.join(timeout=left)
    alc = time.time()
    with rows_lock:
        snapshot = list(rows)
    m = metrics(snapshot)
    marker = dict(marker="ARM_DONE", stage=stage, ep=round(alc, 3),
                  ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                  n=m["n"], ok200=m["ok200"], rate429=m["rate429"], chars_s=m["chars_s"])
    marker.update(extra)
    emit("markers_fire.jsonl", marker)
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


def split_metrics(rows, key):
    groups = collections.defaultdict(list)
    for r in rows:
        groups[str(r.get(key))].append(r)
    return {k: metrics(v) for k, v in sorted(groups.items())}


def judge_fanout(m1, m2, m3, s4_by_kind=None):
    """Fixed bucket/profile judgment (reused by FANOUT-DEEP-COLLECT).
    Bucket verdicts:
      BLOCKED              -- S1 missing/no 200, or S2/S3 missing
      INCONCLUSIVE         -- S1 rate429 >= 30 (bucket already hot / client-bound)
      GLOBAL               -- ratio_s3_s2 <= 1.3 AND S3 rate429 >= 30
      REGION_INDEPENDENT   -- ratio_s3_s2 >= 1.4 AND S3 rate429 <= S2 rate429 / 2
      MIXED_<ratio>        -- otherwise
    Profile verdicts: PROFILE_ACCEPTED_<k1_k2...> / PROFILE_REJECTED / PROFILE_UNTESTED
    """
    res = {"bucket_verdict": None, "profile_verdict": None,
           "aliases_accepted": [], "aliases_rejected": [], "aliases_untested": [],
           "ratio_s3_s2": None, "s1_rate429": None, "s2_rate429": None, "s3_rate429": None,
           "thresholds": {"global_max_ratio": 1.3, "global_min_429": 30.0,
                          "ri_min_ratio": 1.4, "ri_429_half_of_s2": True},
           "notes": []}
    m1 = m1 or {}
    m2 = m2 or {}
    m3 = m3 or {}
    res["s1_rate429"] = m1.get("rate429")
    if not m1.get("n"):
        res["bucket_verdict"] = "BLOCKED"
        res["notes"].append("S1_EMPTY")
    elif not m1.get("ok200"):
        res["bucket_verdict"] = "BLOCKED"
        res["notes"].append("S1_NO200")
    elif (m1.get("rate429") or 0) >= INCONCLUSIVE_RATE429:
        res["bucket_verdict"] = "INCONCLUSIVE"
        res["notes"].append("S1_RATE429_GE_30")
    elif not m2.get("n") or not m3.get("n") or not m2.get("ok200"):
        res["bucket_verdict"] = "BLOCKED"
        res["notes"].append("S2_OR_S3_MISSING")
    else:
        ratio = (m3.get("chars_s") or 0) / max(0.001, (m2.get("chars_s") or 0))
        res["ratio_s3_s2"] = round(ratio, 3)
        res["s2_rate429"] = m2.get("rate429")
        res["s3_rate429"] = m3.get("rate429")
        if ratio <= 1.3 and (m3.get("rate429") or 0) >= INCONCLUSIVE_RATE429:
            res["bucket_verdict"] = "GLOBAL"
        elif ratio >= 1.4 and (m3.get("rate429") or 0) <= (m2.get("rate429") or 0) / 2.0:
            res["bucket_verdict"] = "REGION_INDEPENDENT"
        else:
            res["bucket_verdict"] = "MIXED_%s" % ("%.3f" % ratio)
    s4 = s4_by_kind or {}
    for kind in ("us", "eu", "global"):
        m = s4.get(kind) or {}
        if not m.get("n"):
            res["aliases_untested"].append(kind)
        elif m.get("ok200") and (m.get("chars") or 0) > 0:
            res["aliases_accepted"].append(kind)
        else:
            res["aliases_rejected"].append(kind)
    if res["aliases_accepted"]:
        res["profile_verdict"] = "PROFILE_ACCEPTED_" + "_".join(res["aliases_accepted"])
    elif res["aliases_rejected"]:
        res["profile_verdict"] = "PROFILE_REJECTED"
    else:
        res["profile_verdict"] = "PROFILE_UNTESTED"
    return res


class StubClient:
    """selftest stub: verifies params shape == {input,targetModelId} and stream parse."""

    def __init__(self, region):
        self.region = region

    def optimize_prompt(self, **kw):
        assert set(kw.keys()) == {"input", "targetModelId"}, sorted(kw.keys())
        assert isinstance(kw["input"], dict) and "textPrompt" in kw["input"], kw["input"]
        assert len(kw["input"]["textPrompt"]["text"]) == BODY_SIZE

        def gen():
            yield {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "OPT-"}}}}
            yield {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "TEXT"}}}}

        return {"optimizedPrompt": gen(),
                "ResponseMetadata": {"RequestId": "stub-req-1", "HTTPStatusCode": 200}}


class ErrClient:
    def __init__(self, region):
        self.region = region

    def optimize_prompt(self, **kw):
        from botocore.exceptions import ClientError
        raise ClientError({"Error": {"Code": "ValidationException",
                                     "Message": "Operation not allowed"},
                           "ResponseMetadata": {"HTTPStatusCode": 400}}, "OptimizePrompt")


def preflight_report(d):
    c = d["creds"][0]
    return ("PREFLIGHT_OK tag=%s t0=%s acct=%s acct_sha12=%s ak_sha12=%s sk_sha12=%s principal=%s" % (
        d.get("tag"), d.get("t0"), c.get("acct"), sha12(c.get("acct", "")),
        sha12(c["ak"]), sha12(c["sk"]), (c.get("principal") or "")[:48]))


def phase_preflight():
    d = load_sealed()
    if int(d.get("t0", 0)) != SYNC_T0:
        raise SystemExit("sealed t0 %s != SYNC_T0 %s" % (d.get("t0"), SYNC_T0))
    c = d["creds"][0]
    assert sha12(c["ak"]) == EXPECT_AK_SHA12, "AK sha12 mismatch"
    assert sha12(c["sk"]) == EXPECT_SK_SHA12, "SK sha12 mismatch"
    assert sha12(str(c.get("acct"))) == EXPECT_ACCT_SHA12, "acct sha12 mismatch"
    print(preflight_report(d))


def phase_s0(cred, meta):
    import boto3
    from botocore.config import Config
    sts = boto3.client("sts", region_name="us-east-1",
                       aws_access_key_id=cred["ak"], aws_secret_access_key=cred["sk"],
                       config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=20))
    try:
        r = sts.get_caller_identity()
        rec = dict(stage="S0", status=200, Account=r.get("Account"), Arn=r.get("Arn"),
                   UserId=r.get("UserId"), acct_sha12=sha12(r.get("Account", "")),
                   ak_sha12=meta["ak_sha12"],
                   ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), ep=round(now(), 3))
        ok = (r.get("Account") == EXPECT_ACCT)
    except Exception as e:  # noqa: BLE001
        status, err = parse_exc(e)
        rec = dict(stage="S0", status=status, err=err,
                   acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"],
                   ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), ep=round(now(), 3))
        ok = False
    emit("fires_s0.jsonl", rec)
    return ok, rec


SMOKE_STAGE = "S0_5"


def _dump_stream_2kb(events, name="s0_5_raw.txt", cap=2048):
    try:
        blob = json.dumps(events, ensure_ascii=False, default=str)
    except Exception:  # noqa: BLE001
        blob = repr(events)
    p = os.path.join(out_dir(), name)
    with open(p, "w", encoding="utf-8") as f:
        f.write(blob[:cap])
    return p


def phase_s0_5(cred, meta):
    """ONE real OptimizePrompt on the production 16K body. status!=200 or chars<=0
    -> dump raw event stream (first 2KB) into the artifact and abort S1-S5."""
    client = make_client("us-east-1", cred)
    t1 = now()
    events = []
    status, err, reqid, text = 0, "", "", ""
    try:
        r = client.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                   targetModelId=MODEL_OPUS)
        status = 200
        reqid = (r.get("ResponseMetadata") or {}).get("RequestId", "")
        try:
            for ev in (r.get("optimizedPrompt") or []):
                events.append(ev)
                if len(events) >= 50:
                    break
        except Exception as e:  # noqa: BLE001
            err = "stream_iter: %s: %s" % (type(e).__name__, str(e)[:160])
        text = parse_op_stream({"optimizedPrompt": events})
    except Exception as e:  # noqa: BLE001
        status, err = parse_exc(e)
    chars = len(text)
    ok = (status == 200 and chars > 0)
    rec = dict(stage=SMOKE_STAGE, lane=0, region="us-east-1", model=MODEL_OPUS,
               status=status, chars=chars, events=len(events), reqid=reqid, err=err,
               lat=round(now() - t1, 3), prompt_sha=PROMPT_SHA, body_len=len(PROMPT),
               ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), ep=round(now(), 3),
               head=text[:60], tail=text[-40:] if text else "", retry_n=0, soak_bucket=0,
               op_diag=dict(OP_DIAG),
               acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"])
    emit("fires_s0_5.jsonl", rec)
    print("S0_5 status=%s chars=%d events=%d reqid=%s err=%s" % (
        status, chars, len(events), reqid, err))
    if not ok:
        dump = _dump_stream_2kb(events)
        emit("markers_fire.jsonl", dict(marker="ABORT_S0_5", ep=round(now(), 3),
                                        ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                        status=status, chars=chars, err=err, reqid=reqid,
                                        raw_dump=os.path.basename(dump),
                                        raw_head=(events[:2] if events else None),
                                        op_diag=dict(OP_DIAG)))
        print("S0_5_FAIL raw_dump=%s %s" % (dump, json.dumps(rec, ensure_ascii=False)[:600]))
    return ok, rec


def phase_fire():
    d = load_sealed()
    cred = d["creds"][0]
    meta = dict(acct_sha12=EXPECT_ACCT_SHA12, ak_sha12=EXPECT_AK_SHA12)
    t_sync = int(d.get("t0") or SYNC_T0)
    emit("markers_fire.jsonl", dict(marker="FIRE_ENTER", ep=round(now(), 3),
                                    ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                    t0=t_sync, now=round(now(), 3)))
    gate_deadline = now() + 900
    while now() < t_sync and now() < gate_deadline:
        time.sleep(min(30, max(0.2, t_sync - now())))
    if now() < t_sync - 30:
        emit("markers_fire.jsonl", dict(marker="ABORT_TOO_EARLY", ep=round(now(), 3),
                                        ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                        t0=t_sync))
        print("ABORT_TOO_EARLY now=%d t0=%d" % (now(), t_sync))
        return
    ok, rec = phase_s0(cred, meta)
    emit("markers_fire.jsonl", dict(marker="S0", ep=round(now(), 3),
                                    ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                    ok=ok, rec=rec))
    if not ok:
        print("S0_FAIL %s" % json.dumps(rec, ensure_ascii=False))
        emit("markers_fire.jsonl", dict(marker="ABORT_S0", ep=round(now(), 3)))
        return
    smoke_ok, smoke_rec = phase_s0_5(cred, meta)
    emit("markers_fire.jsonl", dict(marker="S0_5", ep=round(now(), 3),
                                    ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                    ok=smoke_ok, status=smoke_rec.get("status"),
                                    chars=smoke_rec.get("chars"), events=smoke_rec.get("events"),
                                    reqid=smoke_rec.get("reqid"), err=smoke_rec.get("err")))
    if not smoke_ok:
        print("ABORT_S0_5 %s" % json.dumps(smoke_rec, ensure_ascii=False)[:600])
        return
    counter = {"n": 0, "lock": threading.Lock()}
    fire_t0 = now()
    aborted = False
    for stage, specs in ARM_PLAN:
        if now() > fire_t0 + WALL_S:
            emit("markers_fire.jsonl", dict(marker="ABORT_WALL", stage=stage, ep=round(now(), 3)))
            aborted = True
            break
        rows, m = run_arm(stage, specs, cred, meta, counter)
        print("ARM %s n=%d ok200=%d rate429=%.2f chars_s=%.1f chars=%d" % (
            stage, m["n"], m["ok200"], m["rate429"], m["chars_s"], m["chars"]))
        if stage == "S1" and m["ok200"] == 0:
            emit("markers_fire.jsonl", dict(marker="ABORT_NO200", stage=stage, ep=round(now(), 3)))
            aborted = True
            break
    # ---- S4 profile alias acceptance map (sequential per combo; 2 lanes x 60 s) ----
    s4_rows_all = []
    if not aborted:
        for kind in S4_KINDS:
            model = MODEL_OPUS if kind == "bare" else ALIAS[kind]
            for region in S4_REGIONS:
                if now() > fire_t0 + WALL_S:
                    emit("markers_fire.jsonl", dict(marker="ABORT_WALL", stage="S4",
                                                    combo="%s@%s" % (kind, region), ep=round(now(), 3)))
                    aborted = True
                    break
                combo = "%s@%s" % (kind, region)
                rows, m = run_arm("S4", [(region, model, 2)], cred, meta, counter,
                                  wall_s=S4_WALL_S, hard_s=S4_HARD_S,
                                  max_fires=S4_MAX_FIRES,
                                  extra=dict(combo=combo, model_kind=kind))
                s4_rows_all.extend(rows)
                print("S4 %s n=%d ok200=%d rate429=%.2f chars=%d err0=%s" % (
                    combo, m["n"], m["ok200"], m["rate429"], m["chars"],
                    (rows[0].get("err") if rows else "")[:80]))
            if aborted:
                break
    # ---- S5 conditional: first <=2 accepted aliases, 4 regions x 4 lanes x 120 s ----
    if not aborted:
        s4_by_kind = split_metrics(s4_rows_all, "model_kind")
        accepted = [k for k in ("us", "eu", "global")
                    if (s4_by_kind.get(k) or {}).get("ok200") and (s4_by_kind.get(k) or {}).get("chars")]
        emit("markers_fire.jsonl", dict(marker="S4_ACCEPTED", ep=round(now(), 3),
                                        accepted=accepted,
                                        by_kind={k: {"n": (s4_by_kind.get(k) or {}).get("n", 0),
                                                     "ok200": (s4_by_kind.get(k) or {}).get("ok200", 0),
                                                     "chars": (s4_by_kind.get(k) or {}).get("chars", 0)}
                                                 for k in ("bare", "us", "eu", "global")}))
        for kind in accepted[:2]:
            if now() > fire_t0 + WALL_S:
                emit("markers_fire.jsonl", dict(marker="ABORT_WALL", stage="S5", combo=kind,
                                                ep=round(now(), 3)))
                break
            specs = [(rg, ALIAS[kind], 4) for rg in S5_REGIONS]
            rows, m = run_arm("S5", specs, cred, meta, counter,
                              wall_s=S5_WALL_S, hard_s=S5_HARD_S,
                              max_fires=S5_MAX_FIRES,
                              extra=dict(combo=kind, model_kind=kind))
            print("S5 %s n=%d ok200=%d rate429=%.2f chars_s=%.1f" % (
                kind, m["n"], m["ok200"], m["rate429"], m["chars_s"]))
    else:
        emit("markers_fire.jsonl", dict(marker="S5_SKIPPED", ep=round(now(), 3),
                                        reason="aborted_before_s4"))
    emit("markers_fire.jsonl", dict(marker="FIRE_DONE", ep=round(now(), 3),
                                    ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                    total_fires=counter["n"], wall_s=WALL_S))


def phase_sum():
    res = {"intent": INTENT, "tag": TAG, "t0": SYNC_T0,
           "t0_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(SYNC_T0)),
           "body_len": len(PROMPT), "body_sha256": PROMPT_SHA,
           "regions": REGIONS, "bucket_regions_s3": REGIONS,
           "arms": {}, "splits": {}, "s4": {}, "s5": {}}
    s0 = _read_jsonl("fires_s0.jsonl")
    res["s0"] = s0[-1] if s0 else None
    s05 = _read_jsonl("fires_s0_5.jsonl")
    res["s0_5"] = s05[-1] if s05 else None
    res["s0_5_ok"] = bool(res["s0_5"] and res["s0_5"].get("status") == 200
                          and int(res["s0_5"].get("chars") or 0) > 0)
    for stage in ("S1", "S2", "S3"):
        rows = _read_jsonl("fires_%s.jsonl" % stage)
        res["arms"][stage] = metrics(rows)
        if stage == "S3" and rows:
            res["splits"]["S3"] = {"by_region": split_metrics(rows, "region"),
                                   "by_model": split_metrics(rows, "model"),
                                   "by_bucket": split_metrics(rows, "soak_bucket")}
    s4rows = _read_jsonl("fires_S4.jsonl")
    res["s4"] = {"combos": split_metrics(s4rows, "combo"),
                 "by_kind": split_metrics(s4rows, "model_kind")} if s4rows else {"combos": {}, "by_kind": {}}
    s5rows = _read_jsonl("fires_S5.jsonl")
    res["s5"] = {"by_kind": split_metrics(s5rows, "model_kind"),
                 "by_region": split_metrics(s5rows, "region"),
                 "by_combo_region": split_metrics(s5rows, "combo")} if s5rows else {}
    j = judge_fanout(res["arms"].get("S1"), res["arms"].get("S2"), res["arms"].get("S3"),
                     res["s4"].get("by_kind") if res["s4"] else None)
    res["verdict"] = j["bucket_verdict"]
    res["profile_verdict"] = j["profile_verdict"]
    res["judge"] = j
    fire_eps = [r["ep"] for r in _read_jsonl("markers_fire.jsonl")
                if r.get("marker") == "FIRE_ENTER"]
    res["fire_enter_ep"] = fire_eps[-1] if fire_eps else None
    write_json("FINAL.json", res)
    print("VERDICT=%s PROFILE=%s ratio_s3_s2=%s s1_429=%s s2_429=%s s3_429=%s" % (
        res["verdict"], res["profile_verdict"], j.get("ratio_s3_s2"),
        j.get("s1_rate429"), j.get("s2_rate429"), j.get("s3_rate429")))


def phase_wait():
    # wait steps do NOT receive the sealed secret (opsec); SYNC_T0 comes from job env
    t_sync = SYNC_T0
    left = t_sync - now()
    if left <= 0:
        print("WAIT_PASS left=%.0f" % left)
        return
    time.sleep(min(535.0, left))
    print("WAIT_DONE left=%.0f" % (t_sync - now()))


def phase_selftest():
    ok = 0
    # 1) body bytes
    assert len(PROMPT) == BODY_SIZE, len(PROMPT)
    assert PROMPT_SHA == BODY_SHA256, (PROMPT_SHA, BODY_SHA256)
    ok += 1
    # 2) arm shapes
    for stage, specs in ARM_PLAN:
        if stage == "S1":
            assert len(specs) == 1 and specs[0][2] == 8, specs
        if stage == "S2":
            assert len(specs) == 1 and specs[0][2] == 16, specs
        if stage == "S3":
            assert len(specs) == 10 and sum(d for _, _, d in specs) == 60, specs
            assert all(m == MODEL_OPUS for _, m, _ in specs)
    assert len(S4_KINDS) * len(S4_REGIONS) == 16
    assert len(S5_REGIONS) * 4 == 16
    ok += 1
    # 3) judge matrix
    base = dict(n=200, ok200=200, chars=3_200_000, chars_s=11200.0, rate429=0.0)
    m2 = dict(base, chars_s=19000.0, rate429=50.0)
    g = judge_fanout(dict(base), m2, dict(m2, chars_s=19000.0 * 1.2, rate429=40.0))
    assert g["bucket_verdict"] == "GLOBAL", g
    ri = judge_fanout(dict(base), m2, dict(m2, chars_s=19000.0 * 1.5, rate429=10.0))
    assert ri["bucket_verdict"] == "REGION_INDEPENDENT", ri
    mx = judge_fanout(dict(base), m2, dict(m2, chars_s=19000.0 * 1.35, rate429=10.0))
    assert mx["bucket_verdict"].startswith("MIXED_"), mx
    ic = judge_fanout(dict(base, rate429=35.0), m2, m2)
    assert ic["bucket_verdict"] == "INCONCLUSIVE", ic
    bl = judge_fanout(dict(base, ok200=0), m2, m2)
    assert bl["bucket_verdict"] == "BLOCKED", bl
    pf = judge_fanout(dict(base), m2, m2,
                      {"us": dict(base), "eu": dict(base, ok200=0, chars=0), "global": dict(n=0)})
    assert pf["profile_verdict"] == "PROFILE_ACCEPTED_us", pf
    assert pf["aliases_rejected"] == ["eu"] and pf["aliases_untested"] == ["global"], pf
    pr = judge_fanout(dict(base), m2, m2,
                      {"us": dict(base, ok200=0, chars=0), "eu": dict(base, ok200=0, chars=0),
                       "global": dict(base, ok200=0, chars=0)})
    assert pr["profile_verdict"] == "PROFILE_REJECTED", pr
    ok += 1
    # 4) preflight report formatting (catches format-slot defects without the real secret)
    fake = {"tag": TAG, "t0": SYNC_T0,
            "creds": [{"acct": EXPECT_ACCT, "ak": "AKIA" + "A" * 16, "sk": "B" * 40,
                       "principal": "p"}]}
    line = preflight_report(fake)
    assert line.startswith("PREFLIGHT_OK") and "acct_sha12=" in line and "principal=p" in line, line
    ok += 1
    # 5) firepath stub: params shape {input,targetModelId} + stream parse + S4 extra fields
    global make_client
    real_make = make_client
    make_client = lambda region, cred: StubClient(region)
    global STAGE_WALL_S, STAGE_HARD_S
    real_wall, real_hard = STAGE_WALL_S, STAGE_HARD_S
    STAGE_WALL_S, STAGE_HARD_S = 1.2, 6
    try:
        counter = {"n": 0, "lock": threading.Lock()}
        meta = dict(acct_sha12=EXPECT_ACCT_SHA12, ak_sha12=EXPECT_AK_SHA12)
        rows2, m2b = run_arm("S4", [("us-east-1", MODEL_OPUS, 2)], {"ak": "x", "sk": "y"},
                             meta, counter, wall_s=1.2, hard_s=6, max_fires=8,
                             extra=dict(combo="bare@us-east-1", model_kind="bare"))
        assert m2b["n"] >= 2, m2b
        assert m2b["chars"] > 0, ("expected chars>0 with optimizedPrompt stream, got %s" % m2b)
        assert all(r.get("combo") == "bare@us-east-1" and r.get("model_kind") == "bare" for r in rows2)
    finally:
        make_client = real_make
        STAGE_WALL_S, STAGE_HARD_S = real_wall, real_hard
    ok += 1
    # 6) error path parse + D1 regression (forbidden member must be absent)
    make_client = lambda region, cred: ErrClient(region)
    try:
        status, chars, events, text, err, lat, reqid = fire_one(ErrClient("us-east-1"), MODEL_OPUS, "")
        assert status == 400 and "ValidationException" in err and "Operation not allowed" in err, (status, err)
    finally:
        make_client = real_make
    src = open(os.path.abspath(__file__), encoding="utf-8").read()
    assert "inference" + "Config" not in src, "D1 regression: forbidden param present"
    ok += 1
    print("SELFTEST_OK %d/6 PROMPT_SHA=%s LEN=%d" % (ok, PROMPT_SHA, len(PROMPT)))


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "selftest":
        phase_selftest()
    elif cmd == "preflight":
        phase_preflight()
    elif cmd == "fire":
        phase_fire()
    elif cmd == "sum":
        phase_sum()
    elif cmd == "wait":
        phase_wait()
    else:
        raise SystemExit("usage: runner_fanout_766515.py selftest|preflight|wait|fire|sum")


if __name__ == "__main__":
    main()
