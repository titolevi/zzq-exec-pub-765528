#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OP-DERATE-SOAK-4 (intent 786466) runner.

Downgraded OP production schedule on the 4 OP-200 accounts released by
opfxreg/785861 (CLEAN_FULL_OK fact#786357): 847644790717 / 353378146685 /
190828287475 / 767397811651.

Schedule under test (from intent; opfleet2 S4 measured opus 7.99% / fable 2.28% p429
at opus 0.965 att/s/cell + acct in-flight 10):
  Phase A: fable-5-2 16K OptimizePrompt, <=0.5 att/s/cell, <=2 lanes/cell,
           acct in-flight cap 6 (5-7 band, opfexpand burst ceiling), T_on=120s
  Phase B: opus-5-5  16K OptimizePrompt, <=0.7 att/s/cell, same lanes/sem, T_on=120s
  2 rounds each; per-account slot stagger IDX*120s; phase B starts TON after phase A
  (slot offset 120s); duty T_on/(T_on+T_off)=120/(120+600)=1/6.
8 regions (us-east-2 excluded: known Allowlist 400). ca-central-1 included, low-output
noted. Zero config writes; no CreateAccessKey; no ABSK; no retention.
"""
import json
import os
import statistics
import sys
import threading
import time
import traceback

TAG = "OPDERATE"
JOB = os.environ.get("OPDERATE_JOB", "J01")
ACCT = os.environ.get("OPDERATE_ACCT", "")
IDX = int(os.environ.get("OPDERATE_IDX", "0"))
MODE = os.environ.get("OPDERATE_MODE", "all")
T0 = int(os.environ.get("OPDERATE_T0", "0") or "0")
OUTDIR = os.environ.get("OPDERATE_OUT", "out_opderate_786466_" + JOB)
os.makedirs(OUTDIR, exist_ok=True)
FIRES_PATH = os.path.join(OUTDIR, "fires.jsonl")

MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
           "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]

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


BODY = build_prompt(BODY_SIZE)
import hashlib
assert hashlib.sha256(BODY.encode()).hexdigest() == BODY_SHA256, "BODY drift"
assert len(BODY) == BODY_SIZE

TON = 120            # seconds per on-block
TOFF = 600           # duty off (declared)
SLOT = 120           # per-account slot stagger (seconds)
LANES = 2            # lanes per cell (<=2 concurrency/cell)
SEM_ACCT = 6         # account-level in-flight cap (intent: 5-7)
RATE_FABLE = 0.5     # att/s/cell cap
RATE_OPUS = 0.7      # att/s/cell cap
ROUNDS = 2           # rounds per phase
FIRED_HARD_CAP = 850  # per-job guard (whole-arm <=3,500)

LOCK = threading.Lock()
FIRED = [0]
_tls = threading.local()


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def load_creds():
    raw = os.environ.get("OPDERATE_KEYS", "")
    if not raw:
        raise SystemExit("no OPDERATE_KEYS secret")
    d = json.loads(raw)
    out = {}
    for e in d.get("creds", []):
        out[e["acct"]] = {"ak": e["ak"], "sk": e["sk"]}
    return out


def new_client(c, region, read_timeout=300):
    import boto3
    from botocore.config import Config
    g = getattr(_tls, "cli", None)
    if g is not None and getattr(_tls, "region", None) == region:
        return g
    cli = boto3.client("bedrock-agent-runtime", region_name=region,
                       aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                       config=Config(retries={"max_attempts": 0},
                                     connect_timeout=10, read_timeout=read_timeout))
    _tls.cli = cli
    _tls.region = region
    return cli


def _append_row(row):
    with LOCK:
        with open(FIRES_PATH, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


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


def _longest_str(o):
    best = [None]

    def walk(v):
        if isinstance(v, str):
            if best[0] is None or len(v) > len(best[0]):
                best[0] = v
        elif isinstance(v, dict):
            for vv in v.values():
                walk(vv)
        elif isinstance(v, (list, tuple, set)):
            for vv in v:
                walk(vv)
    walk(o)
    return best[0]


def parse_op_stream(resp):
    chars, events, parts, raws = 0, 0, [], []
    for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
        events += 1
        if not isinstance(ev, dict):
            if len(raws) < 4:
                raws.append(repr(ev)[:400])
            continue
        if len(raws) < 4:
            raws.append(repr(ev)[:400])
        keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
        if [k for k in keys if k.lower().endswith("exception")]:
            raise RuntimeError("err_event:" + ",".join(keys) + ":" + "".join(raws)[:800])
        ev2 = ev.get("optimizedPromptEvent")
        if isinstance(ev2, dict):
            tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
            t = tp.get("text")
            if isinstance(t, str) and t:
                chars += len(t)
                parts.append(t)
                continue
        t2 = _longest_str(ev)
        if isinstance(t2, str) and len(t2) >= 20:
            chars += len(t2)
            parts.append(t2)
    return chars, events, "".join(parts), "".join(raws)[:1200]


def classify_exc(e):
    name = type(e).__name__
    resp = getattr(e, "response", None) or {}
    code = ((resp.get("Error") or {}).get("Code") or "")
    msg = ((resp.get("Error") or {}).get("Message") or "")[:300]
    if code in ("ThrottlingException", "TooManyRequestsException") or "Throttling" in code:
        return 429, code, msg
    if name in ("ReadTimeoutError", "ConnectTimeoutError", "ConnectionError", "EndpointConnectionError"):
        return 0, name, str(e)[:200]
    if code:
        return 400, code, msg
    return 0, name, str(e)[:200]


def fire(c, region, stage, model, client=None, round_=0, blk=""):
    t0 = time.time()
    row = {"stage": stage, "region": region, "model": model, "t": utc(),
           "job": JOB, "acct": ACCT, "round": round_, "blk": blk}
    if FIRED[0] >= FIRED_HARD_CAP:
        row.update({"code": -9, "err_code": "HARD_CAP", "chars": 0, "lat": 0})
        return row
    with LOCK:
        FIRED[0] += 1
    cli = client
    for attempt in (1, 2):
        try:
            if cli is None:
                cli = new_client(c, region, read_timeout=(240 if attempt == 1 else 300))
            resp = cli.optimize_prompt(input={"textPrompt": {"text": BODY}},
                                       targetModelId=model)
            chars, events, text, raw = parse_op_stream(resp)
            row.update({"code": 200, "chars": chars, "events": events,
                        "text_head": text[:120], "lat": round(time.time() - t0, 3),
                        "retried": attempt - 1})
            _append_row(row)
            return row
        except Exception as e:  # noqa
            code, ec, em = classify_exc(e)
            row.update({"code": code, "err_code": ec, "err_msg": em,
                        "lat": round(time.time() - t0, 3), "retried": attempt - 1})
            if code == 0 and attempt == 1:
                cli = None
                continue
            break
    _append_row(row)
    return row


def sts_check(c):
    import boto3
    from botocore.config import Config
    try:
        cli = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                           config=Config(retries={"max_attempts": 0},
                                         connect_timeout=10, read_timeout=30))
        r = cli.get_caller_identity()
        return {"ok": r.get("Account") == c["acct"], "account": r.get("Account"),
                "arn": r.get("Arn")}
    except Exception as e:  # noqa
        return {"ok": False, "err": type(e).__name__ + ":" + str(e)[:200]}


def run_prep(c):
    res = {"job": JOB, "acct": ACCT, "sts": sts_check(c),
           "base_opus": [], "base_fable": [], "started": utc()}
    print("S0", json.dumps(res["sts"])[:300])
    r = fire(c, "us-east-1", "base_opus", MODEL_OP)
    res["base_opus"].append(r)
    print("S1 base_opus", r.get("code"), r.get("chars"), r.get("err_code") or "", r.get("err_msg", "")[:160])
    r = fire(c, "us-east-1", "base_fable", MODEL_FABLE)
    res["base_fable"].append(r)
    print("S1 base_fable", r.get("code"), r.get("chars"), r.get("err_code") or "", r.get("err_msg", "")[:160])
    res["finished"] = utc()
    res["fired_prep"] = FIRED[0]
    with open(os.path.join(OUTDIR, "prep_%s.json" % JOB), "w") as f:
        json.dump(res, f, indent=1)
    return res


def lane(c, model, region, lane_i, rate, sem, start, end, round_, blk):
    interval = LANES / max(rate, 0.01)            # per lane; cell aggregate = rate att/s
    next_t = start + lane_i * (interval / LANES)  # lanes interleave inside the cell
    if region in REGIONS:
        next_t += 0.07 * REGIONS.index(region)
    cli = None
    try:
        cli = new_client(c, region, read_timeout=300)
    except Exception:
        cli = None
    while True:
        now2 = time.time()
        if now2 >= end:
            return
        if next_t > now2:
            time.sleep(min(next_t - now2, end - now2))
            if time.time() >= end:
                return
        got = sem.acquire(timeout=max(0.5, end - time.time()))
        if not got:
            return
        try:
            if time.time() >= end:
                return
            fire(c, region, "soak", model, client=cli, round_=round_, blk=blk)
        finally:
            sem.release()
        now3 = time.time()
        next_t += interval
        if next_t < now3:
            next_t = now3 + interval  # no burst catch-up


def run_soak(c):
    slot = IDX * SLOT
    now = time.time()
    if T0 <= 0:
        print("SOAK_SKIP no T0")
        return {"skipped": "no_t0"}
    startA = max(now + 5, T0 + slot)
    if now > T0 + slot + 600:
        print("SOAK_SKIP late now=%d t0=%d slot=%d" % (int(now), T0, slot))
        return {"skipped": "late", "now": int(now), "t0": T0, "slot": slot}

    sem_fable = threading.Semaphore(SEM_ACCT)
    sem_opus = threading.Semaphore(SEM_ACCT)
    cells = list(REGIONS)
    blocks = []
    plan = []  # (round, blk, model, start)
    for r in range(ROUNDS):
        base = startA + r * (TON + TOFF)
        plan.append((r, "A", MODEL_FABLE, base))            # phase A: fable
        plan.append((r, "B", MODEL_OP, base + TON))         # phase B: opus, slot offset 120s
    for (r, blk, model, start) in plan:
        end = start + TON
        t_sleep = start - time.time()
        if t_sleep > 0:
            time.sleep(t_sleep)
        if time.time() > end:
            print("PHASE_SKIP r=%d blk=%s late" % (r, blk))
            continue
        rate = RATE_FABLE if model == MODEL_FABLE else RATE_OPUS
        sem = sem_fable if model == MODEL_FABLE else sem_opus
        threads = []
        for region in cells:
            for li in range(LANES):
                threads.append(threading.Thread(
                    target=lane, args=(c, model, region, li, rate, sem, start, end, r, blk),
                    daemon=True))
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=TON + 240)
        rec = {"round": r, "blk": blk, "model": model, "start": int(start),
               "end": int(end), "fired_total": FIRED[0]}
        blocks.append(rec)
        print("BLOCK_DONE", json.dumps(rec))
        time.sleep(1)
    summary = {"blocks": blocks, "cells": cells, "slot": slot, "t0": T0,
               "startA": int(startA), "ton": TON, "toff": TOFF,
               "rate_fable": RATE_FABLE, "rate_opus": RATE_OPUS,
               "lanes": LANES, "sem_acct": SEM_ACCT, "rounds": ROUNDS, "finished": utc()}
    with open(os.path.join(OUTDIR, "soak_%s.json" % JOB), "w") as f:
        json.dump(summary, f, indent=1)
    return summary


def main():
    t_start = time.time()
    creds = load_creds()
    if ACCT not in creds:
        raise SystemExit("acct %s not in secret" % ACCT)
    c = creds[ACCT]
    print("START", TAG, "job=%s acct=%s mode=%s t0=%d idx=%d cap=%d" %
          (JOB, ACCT, MODE, T0, IDX, FIRED_HARD_CAP))
    prep = {}
    if MODE in ("all", "prep"):
        prep = run_prep(c)
    if MODE in ("all", "soak"):
        if not prep:
            try:
                prep = json.load(open(os.path.join(OUTDIR, "prep_%s.json" % JOB)))
            except Exception:
                prep = {}
        soak = run_soak(c)
        print("SOAK", json.dumps(soak)[:400])
    rows = []
    try:
        for line in open(FIRES_PATH):
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    except Exception:
        pass
    stats = {"job": JOB, "acct": ACCT, "n_fired": FIRED[0],
             "wall_s": round(time.time() - t_start, 1), "ts": utc(), "stages": {}}
    for r in rows:
        st = stats["stages"].setdefault(r.get("stage"), {"n": 0, "n200": 0, "n429": 0,
                                                        "n_other": 0, "chars": 0})
        st["n"] += 1
        if r.get("code") == 200:
            st["n200"] += 1
            st["chars"] += r.get("chars", 0) or 0
        elif r.get("code") == 429:
            st["n429"] += 1
        else:
            st["n_other"] += 1
    lats = [r["lat"] for r in rows if r.get("lat")]
    stats["lat_med"] = round(statistics.median(lats), 2) if lats else None
    with open(os.path.join(OUTDIR, "summary_%s.json" % JOB), "w") as f:
        json.dump(stats, f, indent=1)
    print("DONE", json.dumps(stats)[:700])


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
