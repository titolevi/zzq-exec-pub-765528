#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OP-FLEET-2MODEL-SUSTAIN-1 (intent 785894) runner. AWS calls ONLY inside GH Actions runner.

MODE=all (default) per matrix account job:
  S0 STS exact match
  S1 fable gate: 16K textPrompt targetModelId=anthropic.claude-fable-5-2 on 8 regions
     (us-east-2 only J01: 1 fire to confirm Allowlist refusal)
  S2 fable cap: each passing cell 2-concurrent barrier x1
  S3 (N group only) opus gate+cap2 on 4 untested proven regions
     {us-west-2,eu-west-2,eu-west-3,sa-east-1}
  S4 dual-model 2-phase duty soak at absolute T0+slot:
     opus 0.965 att/s/cell (2 lanes/cell, acct in-flight<=10)
     fable <=0.5 att/s/cell (1 lane/cell, acct in-flight<=4)
     T_on=120s x2 phases, T_off=600s
Zero config writes, no CreateAccessKey, no ABSK mint.
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback
from datetime import datetime, timezone

TAG = "OPFLEET2"
INTENT = 785894
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS_ALL = ["us-east-1", "us-west-2", "eu-west-2", "eu-west-3", "sa-east-1",
               "eu-west-1", "eu-central-1", "ca-central-1"]
REGIONS_N4 = ["us-west-2", "eu-west-2", "eu-west-3", "sa-east-1"]
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
MODE = os.environ.get("OPFLEET2_MODE", "all")
OUT = os.environ.get("OPFLEET2_OUT", "out_opfleet2_785894")
ACCT = os.environ.get("OPFLEET2_ACCT", "")
JOB = os.environ.get("OPFLEET2_JOB", "")
GRP = os.environ.get("OPFLEET2_GRP", "")
IDX = int(os.environ.get("OPFLEET2_IDX", "0") or 0)
T0 = int(os.environ.get("OPFLEET2_T0", "0") or 0)
ACCT_CAP = int(os.environ.get("OPFLEET2_ACCT_CAP", "1900") or 1900)
TON = int(os.environ.get("OPFLEET2_TON", "120") or 120)
TOFF = int(os.environ.get("OPFLEET2_TOFF", "600") or 600)
SLOT = int(os.environ.get("OPFLEET2_SLOT", "120") or 120)
RATE_OPUS = float(os.environ.get("OPFLEET2_RATE_OPUS", "0.965") or 0.965)
RATE_FABLE = float(os.environ.get("OPFLEET2_RATE_FABLE", "0.5") or 0.5)
LANES_OPUS = int(os.environ.get("OPFLEET2_LANES_OPUS", "2") or 2)
LANES_FABLE = int(os.environ.get("OPFLEET2_LANES_FABLE", "1") or 1)
SEM_OPUS = int(os.environ.get("OPFLEET2_SEM_OPUS", "10") or 10)
SEM_FABLE = int(os.environ.get("OPFLEET2_SEM_FABLE", "4") or 4)

LOCK = threading.Lock()
FIRED = [0]
OUTDIR = OUT
os.makedirs(OUTDIR, exist_ok=True)
FIRES_PATH = os.path.join(OUTDIR, "fires.jsonl")


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(b):
    return hashlib.sha256(b if isinstance(b, bytes) else b.encode()).hexdigest()[:12]


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt(BODY_SIZE)
assert hashlib.sha256(BODY.encode()).hexdigest() == BODY_SHA256, "BODY drift"
assert len(BODY) == BODY_SIZE


def load_creds():
    raw = os.environ.get("OPFLEET2_KEYS", "")
    if not raw.strip():
        raise SystemExit("OPFLEET2_KEYS empty")
    j = json.loads(raw)
    creds = {}
    for c in j["creds"]:
        ak, sk = c["ak"], c["sk"]
        if sha12(ak) != c.get("ak_sha12", sha12(ak)) or sha12(sk) != c.get("sk_sha12", sha12(sk)):
            raise SystemExit("cred sha12 mismatch for %s" % c.get("job"))
        creds[c["acct"]] = c
    return creds


def new_client(c, region, read_timeout=240):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=Config(retries={"max_attempts": 0},
                                      connect_timeout=10, read_timeout=read_timeout))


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


def _append_row(row):
    with LOCK:
        with open(FIRES_PATH, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def fire(c, region, stage, model, retry_timeout=True, client=None):
    """One OptimizePrompt fire. Returns row dict."""
    with LOCK:
        if FIRED[0] >= ACCT_CAP:
            return {"stage": stage, "region": region, "model": model, "code": -1,
                    "err_code": "CAP", "lat": 0, "chars": 0}
        FIRED[0] += 1
    t0 = time.time()
    row = {"stage": stage, "region": region, "model": model, "t": utc(),
           "job": JOB, "acct": ACCT}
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
            if code == 0 and retry_timeout and attempt == 1:
                cli = None
                continue  # one fresh-client retry on transport timeout
            break
    _append_row(row)
    return row


def sts_check(c):
    import boto3
    from botocore.config import Config
    try:
        cli = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                           config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=30))
        r = cli.get_caller_identity()
        return {"ok": r.get("Account") == c["acct"], "account": r.get("Account"),
                "arn": r.get("Arn")}
    except Exception as e:  # noqa
        return {"ok": False, "err": type(e).__name__ + ":" + str(e)[:200]}


def barrier_fires(c, region, stage, model, n):
    """n fires launched simultaneously (barrier), return rows."""
    rows = [None] * n
    barrier = threading.Barrier(n)

    def worker(i):
        try:
            cli = new_client(c, region, read_timeout=300)
            barrier.wait(timeout=30)
            rows[i] = fire(c, region, stage, model, client=cli)
        except Exception as e:  # noqa
            rows[i] = {"stage": stage, "region": region, "model": model,
                       "code": 0, "err_code": type(e).__name__, "err_msg": str(e)[:200],
                       "lat": 0, "chars": 0}

    ts = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=420)
    return [r for r in rows if r is not None]


def run_prep(c, meta):
    res = {"job": JOB, "acct": ACCT, "grp": GRP, "sts": sts_check(c),
           "fable_gate": [], "fable_cap": [], "opus_newreg": [], "started": utc()}
    print("S0", json.dumps(res["sts"])[:300])
    cells = list(REGIONS_ALL)
    if JOB == "J01":
        cells.append("us-east-2")  # single sample to confirm Allowlist refusal
    q = list(cells)
    qlock = threading.Lock()
    gate_rows = []

    def gw():
        while True:
            with qlock:
                if not q:
                    return
                region = q.pop(0)
            r = fire(c, region, "fable_gate", MODEL_FABLE)
            with LOCK:
                gate_rows.append(r)
            print("S1", region, r.get("code"), r.get("chars"), r.get("err_code") or "")

    ts = [threading.Thread(target=gw, daemon=True) for _ in range(2)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=1800)
    res["fable_gate"] = gate_rows

    passing = [r["region"] for r in gate_rows
               if r.get("code") == 200 and r.get("chars", 0) > 0]
    for region in passing:
        rows = barrier_fires(c, region, "fable_cap", MODEL_FABLE, 2)
        res["fable_cap"].append({"region": region, "rows": rows})
        print("S2", region, [(x.get("code"), x.get("chars"), x.get("lat")) for x in rows])

    if GRP == "N":
        for region in REGIONS_N4:
            g = fire(c, region, "opus_newreg_gate", MODEL_OP)
            entry = {"region": region, "gate": g, "cap": []}
            if g.get("code") == 200 and g.get("chars", 0) > 0:
                entry["cap"] = barrier_fires(c, region, "opus_newreg_cap", MODEL_OP, 2)
            res["opus_newreg"].append(entry)
            print("S3", region, g.get("code"), g.get("chars"), g.get("err_code") or "")

    res["finished"] = utc()
    res["fired_prep"] = FIRED[0]
    with open(os.path.join(OUTDIR, "prep_%s.json" % JOB), "w") as f:
        json.dump(res, f, indent=1)
    return res


def run_soak(c, prep):
    slot = IDX * SLOT
    now = time.time()
    if T0 <= 0:
        print("SOAK_SKIP no T0")
        return {"skipped": "no_t0"}
    startA = max(now + 5, T0 + slot)
    if now > T0 + slot + 600:
        print("SOAK_SKIP late now=%d t0=%d slot=%d" % (int(now), T0, slot))
        return {"skipped": "late", "now": int(now), "t0": T0, "slot": slot}

    # opus cells: M all 8; N us-east-1 + 3 EXPAND regions + S3 passing regions
    opus_cells = []
    for r in REGIONS_ALL:
        if GRP == "M":
            opus_cells.append(r)
        else:
            if r in ("us-east-1", "eu-west-1", "eu-central-1", "ca-central-1"):
                opus_cells.append(r)
            elif r in REGIONS_N4:
                ent = [e for e in prep.get("opus_newreg", []) if e["region"] == r]
                if ent and ent[0]["gate"].get("code") == 200 and ent[0]["gate"].get("chars", 0) > 0:
                    opus_cells.append(r)
    fable_cells = [x["region"] for x in prep.get("fable_cap", [])
                   if any(r.get("code") == 200 for r in x["rows"])]
    print("SOAK cells opus=%s fable=%s startA=%d" % (opus_cells, fable_cells, int(startA)))

    sem_opus = threading.Semaphore(SEM_OPUS)
    sem_fable = threading.Semaphore(SEM_FABLE)
    phase_rows = []

    def lane(model, region, lane_i, rate, sem, start, end):
        interval = 1.0 / max(rate, 0.01)
        next_t = start + lane_i * (interval / max(1, LANES_OPUS if model == MODEL_OP else LANES_FABLE))
        next_t += 0.07 * (REGIONS_ALL.index(region) if region in REGIONS_ALL else 0)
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
                fire(c, region, "soak", model, client=cli)
            finally:
                sem.release()
            now3 = time.time()
            next_t += interval
            if next_t < now3:
                next_t = now3 + interval  # no burst catch-up

    for ph in range(2):
        start = startA + ph * (TON + TOFF)
        end = start + TON
        t_sleep = start - time.time()
        if t_sleep > 0:
            time.sleep(t_sleep)
        if time.time() > end:
            print("PHASE_SKIP ph=%d late" % ph)
            continue
        threads = []
        for region in opus_cells:
            for li in range(LANES_OPUS):
                threads.append(threading.Thread(
                    target=lane, args=(MODEL_OP, region, li, RATE_OPUS, sem_opus, start, end),
                    daemon=True))
        for region in fable_cells:
            for li in range(LANES_FABLE):
                threads.append(threading.Thread(
                    target=lane, args=(MODEL_FABLE, region, li, RATE_FABLE, sem_fable, start, end),
                    daemon=True))
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=TON + 240)
        phase_rows.append({"phase": ph, "start": int(start), "end": int(end),
                           "fired_total": FIRED[0]})
        print("PHASE_DONE", ph, int(start), "fired=%d" % FIRED[0])
        # cleanup leftover threads guard (daemon) - they exit at end
        time.sleep(1)
    summary = {"phases": phase_rows, "opus_cells": opus_cells, "fable_cells": fable_cells,
               "slot": slot, "t0": T0, "startA": int(startA),
               "ton": TON, "toff": TOFF, "rate_opus": RATE_OPUS, "rate_fable": RATE_FABLE,
               "lanes_opus": LANES_OPUS, "lanes_fable": LANES_FABLE,
               "sem_opus": SEM_OPUS, "sem_fable": SEM_FABLE, "finished": utc()}
    with open(os.path.join(OUTDIR, "soak_%s.json" % JOB), "w") as f:
        json.dump(summary, f, indent=1)
    return summary


def main():
    t_start = time.time()
    creds = load_creds()
    if ACCT not in creds:
        raise SystemExit("acct %s not in secret" % ACCT)
    c = creds[ACCT]
    print("START", TAG, "job=%s acct=%s grp=%s mode=%s t0=%d idx=%d cap=%d" %
          (JOB, ACCT, GRP, MODE, T0, IDX, ACCT_CAP))
    prep = {}
    if MODE in ("all", "prep"):
        prep = run_prep(c, {})
    if MODE in ("all", "soak"):
        if not prep:
            try:
                prep = json.load(open(os.path.join(OUTDIR, "prep_%s.json" % JOB)))
            except Exception:
                prep = {}
        soak = run_soak(c, prep)
        print("SOAK", json.dumps(soak)[:400])
    # aggregate quick stats
    rows = []
    try:
        for line in open(FIRES_PATH):
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    except Exception:
        pass
    stats = {"job": JOB, "acct": ACCT, "grp": GRP, "n_fired": FIRED[0],
             "wall_s": round(time.time() - t_start, 1), "ts": utc(),
             "stages": {}}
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
    with open(os.path.join(OUTDIR, "summary_%s.json" % JOB), "w") as f:
        json.dump(stats, f, indent=1)
    print("DONE", json.dumps(stats)[:600])


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
