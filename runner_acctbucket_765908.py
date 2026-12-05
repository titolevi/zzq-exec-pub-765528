#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ACCTBUCKET-ISO runner (intent 765908, FIX-DEPLOY: D1 params {input,targetModelId} + D2 parse_op_stream + S0.5 smoke).

Question: is a single AWS account's per-account Bedrock OptimizePrompt quota
bucket GLOBAL across regions, or per-account x per-region?

Single account, single key (isolation prerequisite), bare model IDs, 16K
OPFUSION body byte-identical (sha256 == BODY_SHA256), sustain 300 s per arm,
arms fire sequentially from T0=2026-12-05T08:10:00Z:

  S1 us-east-1 x opus x 8 lane      (baseline, expect ~11.2K chars/s, 0% 429)
  S2 us-east-1 x opus x 16 lane     (same-region depth, expect ~19K chars/s, high 429)
  S3 10 regions x 2 lane = 20 lane  (opus, cross-region spread)
  S4 10 regions x 1 lane = 10 lane  (literal "same key cross-region >=10 fires" 429%)
  S5 us-east-1 opus8 + fable-5-2 8 = 16 lane (model separation probe)

All invokes run INSIDE GitHub Actions only. Runner never called from platform.
"""
import collections
import glob
import hashlib
import json
import os
import random
import sys
import threading
import time

INTENT = 765908
TAG = "ACCTBUCKET"
SECRET_ENV = "ACCTBUCKET_KEYS"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
ALLOWED_MODELS = (MODEL_OPUS, MODEL_FABLE)

# 10-region OP allowlist used by FLEET800 (all measured alive: 710,286.7 chars/s @ 760 lane)
REGIONS = [
    "us-east-1", "us-west-2", "ca-central-1", "eu-west-1", "eu-west-2",
    "eu-central-1", "eu-west-3", "sa-east-1", "ap-south-1", "ap-southeast-2",
]

BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
EXPECT_ACCT_SHA12 = "b01ae2e9c718"   # 087448814821 (MULTIKEY-clean single account)
EXPECT_AK_SHA12 = "eaf8b4e428ef"
EXPECT_SK_SHA12 = "427ac77e42ce"

SYNC_T0 = int(os.environ.get("SYNC_T0", "1796458200"))       # 2026-12-05T08:10:00Z
STAGE_WALL_S = int(os.environ.get("STAGE_WALL_S", "300"))    # sustain per arm
STAGE_HARD_S = int(os.environ.get("STAGE_HARD_S", "420"))    # per-arm hard join cap
CAP = int(os.environ.get("CAP", "60000"))                    # global fire cap
WALL_S = int(os.environ.get("WALL_S", "2400"))               # fire phase hard cap
INCONCLUSIVE_RATE429 = 30.0

ARMS = [
    ("S1", [("us-east-1", MODEL_OPUS, 8)]),
    ("S2", [("us-east-1", MODEL_OPUS, 16)]),
    ("S3", [(rg, MODEL_OPUS, 2) for rg in REGIONS]),
    ("S4", [(rg, MODEL_OPUS, 1) for rg in REGIONS]),
    ("S5", [("us-east-1", MODEL_OPUS, 8), ("us-east-1", MODEL_FABLE, 8)]),
]


def now():
    return time.time()


def out_dir():
    d = os.environ.get("OUT_DIR", "out_acctbucket")
    os.makedirs(d, exist_ok=True)
    return d


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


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
PROMPT_SHA = hashlib.sha256(PROMPT.encode()).hexdigest()


def emit(name, obj):
    p = os.path.join(out_dir(), name)
    with open(p, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def write_json(name, obj):
    p = os.path.join(out_dir(), name)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def load_sealed():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw.strip():
        raise SystemExit("missing env %s" % SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if len(creds) != 1:
        raise SystemExit("ACCTBUCKET isolation requires exactly 1 credential, got %d" % len(creds))
    c = creds[0]
    if c.get("acct_sha12") != EXPECT_ACCT_SHA12:
        raise SystemExit("sealed account sha12 %s != expected %s" % (c.get("acct_sha12"), EXPECT_ACCT_SHA12))
    if sha12(c["ak"]) != EXPECT_AK_SHA12 or sha12(c["sk"]) != EXPECT_SK_SHA12:
        raise SystemExit("sealed ak/sk sha12 mismatch")
    return d


def make_client(region, cred):
    import boto3
    from botocore.config import Config
    return boto3.client(
        "bedrock-agent-runtime",
        region_name=region,
        aws_access_key_id=cred["ak"],
        aws_secret_access_key=cred["sk"],
        config=Config(retries={"max_attempts": 0}, max_pool_connections=64,
                      connect_timeout=10, read_timeout=60),
    )


STATUS_RE = None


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
                    diag["via"] = "model_chain" if diag["via"] != "model_chain" else diag["via"]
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


def take(counter):
    with counter["lock"]:
        if counter["n"] >= CAP:
            return False
        counter["n"] += 1
        return True


def lane_worker(stage, lane, region, model, depth_group, depth_total, arm_t0, cred, meta, counter, rows, rows_lock):
    client = None
    while now() < arm_t0 + STAGE_WALL_S:
        if not take(counter):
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


def run_arm(stage, specs, cred, meta, counter):
    rows = []
    rows_lock = threading.Lock()
    arm_t0 = now()
    emit("markers_fire.jsonl", dict(marker="ARM_START", stage=stage, ep=round(arm_t0, 3),
                                    ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                    lanes=sum(d for _, _, d in specs)))
    threads = []
    lane = 0
    for region, model, depth in specs:
        for _ in range(depth):
            lane += 1
            th = threading.Thread(target=lane_worker,
                                  args=(stage, lane, region, model, depth, sum(d for _, _, d in specs),
                                        arm_t0, cred, meta, counter, rows, rows_lock),
                                  daemon=True)
            th.start()
            threads.append(th)
    deadline = arm_t0 + STAGE_HARD_S
    for th in threads:
        left = deadline - now()
        if left > 0:
            th.join(timeout=left)
    alc = time.time()
    with rows_lock:
        snapshot = list(rows)
    m = metrics(snapshot)
    emit("markers_fire.jsonl", dict(marker="ARM_DONE", stage=stage, ep=round(alc, 3),
                                    ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                    n=m["n"], ok200=m["ok200"], rate429=m["rate429"],
                                    chars_s=m["chars_s"]))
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


def judge_acctbucket(m1, m2, m3, m4, m5=None):
    """Fixed verdict rules for ACCTBUCKET-ISO-COLLECT reuse."""
    res = {"s1_rate429": (m1 or {}).get("rate429"),
           "s2_rate429": (m2 or {}).get("rate429"),
           "s3_rate429": (m3 or {}).get("rate429"),
           "s4_rate429": (m4 or {}).get("rate429"),
           "s2_chars_s": (m2 or {}).get("chars_s"),
           "s3_chars_s": (m3 or {}).get("chars_s")}
    if not m1 or m1.get("n", 0) == 0 or m1.get("chars", 0) == 0:
        res.update(verdict="BLOCKED", why="S1 produced no 200 text (dead key / client failure)")
        return res
    if m1["rate429"] >= INCONCLUSIVE_RATE429:
        res.update(verdict="INCONCLUSIVE",
                   why="S1 rate429 %.2f >= %.1f (bucket hot or client-limited)" % (m1["rate429"], INCONCLUSIVE_RATE429))
        return res
    if not m2 or not m2.get("chars_s") or not m3 or not m3.get("chars_s"):
        res.update(verdict="BLOCKED", why="S2/S3 throughput missing")
        return res
    ratio = m3["chars_s"] / max(0.001, m2["chars_s"])
    res["ratio_s3_s2"] = round(ratio, 3)
    if abs(ratio - 1.0) <= 0.15 and m3["rate429"] >= 30.0:
        res.update(verdict="ACCTBUCKET_GLOBAL",
                   why="S3 chars/s within 15%% of S2 (ratio=%.3f) and S3 rate429=%.2f>=30 => "
                       "per-account GLOBAL bucket; cross-region does not scale; "
                       "multiplier = account x ~19K chars/s" % (ratio, m3["rate429"]))
    elif ratio >= 1.4 and m3["rate429"] <= m2["rate429"] / 2.0:
        res.update(verdict="ACCTBUCKET_REGION_INDEPENDENT",
                   why="S3 chars/s >= 1.4x S2 (ratio=%.3f) and S3 rate429=%.2f <= half S2 (%.2f) => "
                       "per-account x region independent buckets; multiplier = account x region" %
                       (ratio, m3["rate429"], m2["rate429"] / 2.0))
    else:
        res.update(verdict="ACCTBUCKET_MIXED_%.3f" % ratio,
                   why="S3 chars/s ratio=%.3f vs S2, S3 rate429=%.2f none of the two clean regimes" %
                       (ratio, m3["rate429"]))
    s4 = m4 or {}
    if s4.get("n"):
        res["s4_note"] = ("S4_LITERAL_PASS_UNDERLOAD" if s4.get("rate429") == 0
                          else "S4_429_%.2f" % s4.get("rate429", 0))
        res["s4_chars_s"] = s4.get("chars_s")
    if m5 and m5.get("n"):
        res["s5_note"] = "opus8+fable8 same region; see splits"
    return res


def phase_selftest():
    ok = 0
    # 1) body shape
    assert len(PROMPT) == BODY_SIZE, len(PROMPT)
    assert PROMPT_SHA == BODY_SHA256, PROMPT_SHA
    assert not any(m.startswith(("us.", "eu.", "global.")) for m in ALLOWED_MODELS)
    ok += 1
    # 2) arms shape
    assert [a for a, _ in ARMS] == ["S1", "S2", "S3", "S4", "S5"], ARMS
    want = {"S1": 8, "S2": 16, "S3": 20, "S4": 10, "S5": 16}
    for name, specs in ARMS:
        assert sum(d for _, _, d in specs) == want[name], (name, specs)
        for rg, model, _ in specs:
            assert rg in REGIONS, (name, rg)
            assert model in ALLOWED_MODELS, (name, model)
    s3 = dict(ARMS)["S3"]
    s4 = dict(ARMS)["S4"]
    assert len(s3) == 10 and all(d == 2 for _, _, d in s3), s3
    assert len(s4) == 10 and all(d == 1 for _, _, d in s4), s4
    ok += 1
    # 3) judge self-test
    base = {"n": 100, "ok200": 100, "n429": 0, "rate429": 0.0, "netfail": 0,
            "chars": 1000, "span_s": 300.0, "chars_s": 11155.0, "chars_req": 6000.0,
            "p50_lat": 1.0, "p95_lat": 2.0, "ledger60s": []}
    s1 = dict(base)
    s2 = dict(base, chars_s=19000.0, rate429=66.0, n429=66)
    s3g = dict(base, chars_s=18500.0, rate429=60.0, n429=60)     # within 15%, >=30% => GLOBAL
    s3r = dict(base, chars_s=28000.0, rate429=3.0, n429=3)       # >=1.4x, <=half => REGION_INDEPENDENT
    s3m = dict(base, chars_s=22000.0, rate429=20.0, n429=20)     # neither => MIXED
    s4u = dict(base, chars_s=14000.0, rate429=0.0)
    v = judge_acctbucket(s1, s2, s3g, s4u)
    assert v["verdict"] == "ACCTBUCKET_GLOBAL", v
    v = judge_acctbucket(s1, s2, s3r, s4u)
    assert v["verdict"] == "ACCTBUCKET_REGION_INDEPENDENT", v
    v = judge_acctbucket(s1, s2, s3m, s4u)
    assert v["verdict"].startswith("ACCTBUCKET_MIXED_"), v
    hot = dict(base, rate429=40.0, n429=40)
    v = judge_acctbucket(hot, s2, s3g, s4u)
    assert v["verdict"] == "INCONCLUSIVE", v
    dead = dict(base, n=0, ok200=0, chars=0, chars_s=0.0)
    v = judge_acctbucket(dead, s2, s3g, s4u)
    assert v["verdict"] == "BLOCKED", v
    ok += 1
    # 4) metrics/topology self-test on synthetic rows
    rows = []
    for i in range(12):
        rows.append(dict(stage="T", lane=i % 3, region=REGIONS[i % 10],
                         model=MODEL_OPUS if i % 2 else MODEL_FABLE,
                         status=200 if i % 4 else 429, chars=100 if i % 4 else 0,
                         ep=1000.0 + i, soak_bucket=0, retry_n=0, lat=1.0))
    m = metrics(rows)
    assert m["n"] == 12 and m["ok200"] == 9 and m["n429"] == 3, m
    sp = split_metrics(rows, "model")
    assert set(sp) == {MODEL_OPUS, MODEL_FABLE}, sp
    ok += 1
    # 5) firepath self-test with a stub client (no AWS)
    class StubClient:
        def __init__(self, region):
            self.region = region

        class _StubStream:
            def __iter__(self):
                return iter([{"optimizedPromptEvent": {"optimizedPrompt": {
                    "textPrompt": {"text": "x" * 128}}}}])

        def optimize_prompt(self, **kw):
            assert kw["targetModelId"] in ALLOWED_MODELS
            assert set(kw) == {"input", "targetModelId"}, sorted(kw)  # D1 net
            return {"optimizedPrompt": self._StubStream(),
                    "ResponseMetadata": {"RequestId": "stub"}}

    global make_client
    real_make = make_client
    make_client = lambda region, cred: StubClient(region)
    global STAGE_WALL_S, STAGE_HARD_S
    real_wall, real_hard = STAGE_WALL_S, STAGE_HARD_S
    STAGE_WALL_S, STAGE_HARD_S = 1.2, 6
    try:
        counter = {"n": 0, "lock": threading.Lock()}
        meta = dict(acct_sha12=EXPECT_ACCT_SHA12, ak_sha12=EXPECT_AK_SHA12)
        rows2, m2 = run_arm("STEST", [("us-east-1", MODEL_OPUS, 2), ("us-west-2", MODEL_FABLE, 1)],
                            {"ak": "x", "sk": "y"}, meta, counter)
        assert m2["n"] >= 2, m2
        assert m2["chars"] > 0, ("D2 net: expected chars>0 with optimizedPrompt stream, got %s" % m2)
        assert all(r["stage"] == "STEST" for r in rows2)
        assert len(set(r["region"] for r in rows2)) >= 1
    finally:
        make_client = real_make
        STAGE_WALL_S, STAGE_HARD_S = real_wall, real_hard
    ok += 1
    # 6) preflight report formatting (catches format-slot defects without the real secret)
    fake = {"tag": "ACCTBUCKET", "t0": SYNC_T0,
            "creds": [{"acct": "087448814821", "ak": "AKIA" + "A" * 16,
                       "sk": "B" * 40, "principal": "p"}]}
    line = preflight_report(fake)
    assert line.startswith("PREFLIGHT_OK") and "acct_sha12=" in line and "principal=p" in line, line
    ok += 1
    print("SELFTEST_OK %d/6 PROMPT_SHA=%s LEN=%d" % (ok, PROMPT_SHA, len(PROMPT)))


def preflight_report(d):
    c = d["creds"][0]
    return ("PREFLIGHT_OK tag=%s t0=%s acct=%s acct_sha12=%s ak_sha12=%s sk_sha12=%s principal=%s" % (
        d.get("tag"), d.get("t0"), c.get("acct"), sha12(c.get("acct", "")), sha12(c["ak"]), sha12(c["sk"]),
        c.get("principal", "")[:48]))


def phase_preflight():
    d = load_sealed()
    if int(d.get("t0", 0)) != SYNC_T0:
        raise SystemExit("sealed t0 %s != SYNC_T0 %s" % (d.get("t0"), SYNC_T0))
    c = d["creds"][0]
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
                   ak_sha12=meta["ak_sha12"], ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                   ep=round(now(), 3))
        ok = (r.get("Account") == "087448814821")
    except Exception as e:  # noqa: BLE001
        status, err = parse_exc(e)
        rec = dict(stage="S0", status=status, err=err,
                   acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"],
                   ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), ep=round(now(), 3))
        ok = False
    emit("fires_s0.jsonl", rec)
    return ok, rec


SMOKE_STAGE = "S0.5"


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
    """D2 regression net: ONE real OptimizePrompt on the production 16K body.
    If status != 200 or chars <= 0 -> dump the raw event stream (first 2KB) into
    the artifact and abort the whole fire phase (prevents burning S1-S5 blind)."""
    client = make_client("us-east-1", cred)
    t1 = now()
    events = []
    status, err, reqid, text = 0, "", "", ""
    try:
        r = client.optimize_prompt(
            input={"textPrompt": {"text": PROMPT}},
            targetModelId=MODEL_OPUS,
        )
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
               head=text[:60], tail=text[-40:] if text else "",
               retry_n=0, soak_bucket=0,
               acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"])
    emit("fires_s0_5.jsonl", rec)
    print("S0_5 status=%s chars=%d events=%d reqid=%s err=%s" % (
        status, chars, len(events), reqid, err))
    if not ok:
        dump = _dump_stream_2kb(events)
        emit("markers_fire.jsonl", dict(marker="ABORT_S0_5", ep=round(now(), 3),
                                        ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                        status=status, chars=chars, err=err,
                                        reqid=reqid, raw_dump=os.path.basename(dump),
                                        raw_head=(events[:2] if events else None)))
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
    # internal gate: wait until T0 (cap 900 s; the wf wait chain normally lands us at T0)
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
    all_rows = {}
    for stage, specs in ARMS:
        if now() > fire_t0 + WALL_S:
            emit("markers_fire.jsonl", dict(marker="ABORT_WALL", stage=stage, ep=round(now(), 3)))
            break
        rows, m = run_arm(stage, specs, cred, meta, counter)
        all_rows[stage] = rows
        print("ARM %s n=%d ok200=%d rate429=%.2f chars_s=%.1f" % (
            stage, m["n"], m["ok200"], m["rate429"], m["chars_s"]))
        if stage == "S1" and m["ok200"] == 0:
            emit("markers_fire.jsonl", dict(marker="ABORT_NO200", stage=stage, ep=round(now(), 3)))
            break
    emit("markers_fire.jsonl", dict(marker="FIRE_DONE", ep=round(now(), 3),
                                    ts=time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                                    fired=len(all_rows), total_fires=counter["n"]))


def phase_sum():
    res = {"intent": INTENT, "tag": TAG, "t0": SYNC_T0,
           "t0_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(SYNC_T0)),
           "body_len": len(PROMPT), "body_sha256": PROMPT_SHA,
           "regions": REGIONS, "arms": {}, "splits": {}}
    s0 = []
    for line in _read_jsonl("fires_s0.jsonl"):
        s0.append(line)
    res["s0"] = s0[-1] if s0 else None
    s05 = _read_jsonl("fires_s0_5.jsonl")
    res["s0_5"] = s05[-1] if s05 else None
    res["s0_5_ok"] = bool(res["s0_5"] and res["s0_5"].get("status") == 200
                          and int(res["s0_5"].get("chars") or 0) > 0)
    arm_rows = {}
    for stage, _ in ARMS:
        rows = _read_jsonl("fires_%s.jsonl" % stage)
        arm_rows[stage] = rows
        res["arms"][stage] = metrics(rows)
        if stage in ("S3", "S4", "S5") and rows:
            res["splits"][stage] = {"by_region": split_metrics(rows, "region"),
                                    "by_model": split_metrics(rows, "model")}
    j = judge_acctbucket(res["arms"].get("S1"), res["arms"].get("S2"), res["arms"].get("S3"),
                         res["arms"].get("S4"), res["arms"].get("S5"))
    res["verdict"] = j["verdict"]
    res["judge"] = j
    fire_eps = [r["ep"] for r in _read_jsonl("markers_fire.jsonl")
                if r.get("marker") == "FIRE_ENTER"]
    res["fire_enter_ep"] = fire_eps[-1] if fire_eps else None
    write_json("FINAL.json", res)
    print("VERDICT=%s ratio_s3_s2=%s" % (res["verdict"], j.get("ratio_s3_s2")))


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


def phase_wait():
    # NB: wait steps do NOT receive the sealed secret (opsec); SYNC_T0 comes from job env.
    t_sync = SYNC_T0
    left = t_sync - now()
    if left <= 0:
        print("WAIT_PASS left=%.0f" % left)
        return
    time.sleep(min(535.0, left))
    print("WAIT_DONE left=%.0f" % (t_sync - now()))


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
        raise SystemExit("usage: runner_acctbucket_765576.py selftest|preflight|wait|fire|sum")


if __name__ == "__main__":
    main()
