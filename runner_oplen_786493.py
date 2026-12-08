#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OP-LENLADDER-1 (intent 786493) runner. AWS calls ONLY inside GH Actions runner.

Per matrix account job:
  S0  STS exact match
  S0b opus 16K baseline gate (us-east-1)  [roster regression]
  S1  length ladder (J01-J04): us-east-1 16K/32K/48K/64K sequential, stop on first hard reject;
      J05/J06: single 32K probe to pick their own L; others: no ladder
  S2  8-region gate at L (J01-J06) + us-east-2 allowlist sample (J01) + 16K controls (3 regions)
  S3  fable-5-2 16K controls (J01-J03: us-east-1/eu-west-1/us-west-2) + fable L sample (J01)
  S4  cap2 barrier on up to 2 best passing cells (J01-J04)
  S5  sustained: J01 phase A (rate 0.965 att/s/cell), J02 phase B (rate 1.5 att/s/cell),
      4 cells x 2 lanes, account in-flight <= 7 (SEM), T_on=120s, absolute T0+slot
Zero config writes, no CreateAccessKey, no ABSK mint, no retention write.
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback

TAG = "OPLEN"
INTENT = 786493
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS8 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
            "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
CONTROL3 = ["us-east-1", "eu-west-1", "us-west-2"]
SOAK_CELLS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
SIZES = [16000, 32000, 48000, 64000]
BODY_SHA256_16K = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
MODE = os.environ.get("OPLEN_MODE", "all")
OUT = os.environ.get("OPLEN_OUT", "out_oplen_786493")
ACCT = os.environ.get("OPLEN_ACCT", "")
JOB = os.environ.get("OPLEN_JOB", "")
GRP = os.environ.get("OPLEN_GRP", "")
IDX = int(os.environ.get("OPLEN_IDX", "0") or 0)
T0 = int(os.environ.get("OPLEN_T0", "0") or 0)
ACCT_CAP = int(os.environ.get("OPLEN_ACCT_CAP", "2200") or 2200)
TON = int(os.environ.get("OPLEN_TON", "120") or 120)
SLOT = int(os.environ.get("OPLEN_SLOT", "120") or 120)
RATE_A = float(os.environ.get("OPLEN_RATE_A", "0.965") or 0.965)
RATE_B = float(os.environ.get("OPLEN_RATE_B", "1.5") or 1.5)
LANES = int(os.environ.get("OPLEN_LANES", "2") or 2)
SEM = int(os.environ.get("OPLEN_SEM", "7") or 7)

LOCK = threading.Lock()
FIRED = [0]
OUTDIR = OUT
os.makedirs(OUTDIR, exist_ok=True)
FIRES_PATH = os.path.join(OUTDIR, "fires.jsonl")
LADDER_JOBS = {"J01", "J02", "J03", "J04"}
REG_JOBS = {"J01", "J02", "J03", "J04", "J05", "J06"}
FABLE_JOBS = {"J01", "J02", "J03"}
CAP_JOBS = {"J01", "J02", "J03", "J04"}


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(b):
    return hashlib.sha256(b if isinstance(b, bytes) else b.encode()).hexdigest()[:12]


def build_prompt(size):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODIES = {s: build_prompt(s) for s in SIZES}
assert hashlib.sha256(BODIES[16000].encode()).hexdigest() == BODY_SHA256_16K, "16K BODY drift"
assert all(len(b) == s for s, b in BODIES.items())


def load_creds():
    raw = os.environ.get("OPLEN_KEYS", "")
    if not raw.strip():
        raise SystemExit("OPLEN_KEYS empty")
    j = json.loads(raw)
    creds = {}
    for c in j["creds"]:
        if sha12(c["ak"]) != c.get("ak_sha12", sha12(c["ak"])) or \
           sha12(c["sk"]) != c.get("sk_sha12", sha12(c["sk"])):
            raise SystemExit("cred sha12 mismatch for %s" % c.get("job"))
        creds[c["acct"]] = c
    return creds


def new_client(c, region, read_timeout=420):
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
    msg = ((resp.get("Error") or {}).get("Message") or "")[:400]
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


def fire(c, region, stage, model, body, client=None, noretry=False):
    """One OptimizePrompt fire. Returns row dict."""
    with LOCK:
        if FIRED[0] >= ACCT_CAP:
            return {"stage": stage, "region": region, "model": model, "code": -1,
                    "err_code": "CAP", "lat": 0, "chars": 0, "blen": len(body)}
        FIRED[0] += 1
    t0 = time.time()
    row = {"stage": stage, "region": region, "model": model, "t": utc(),
           "job": JOB, "acct": ACCT, "blen": len(body)}
    cli = client
    for attempt in (1, 2):
        try:
            if cli is None:
                cli = new_client(c, region, read_timeout=(420 if len(body) <= 48000 else 540))
            resp = cli.optimize_prompt(input={"textPrompt": {"text": body}},
                                       targetModelId=model)
            chars, events, text, raw = parse_op_stream(resp)
            row.update({"code": 200, "chars": chars, "events": events,
                        "text_head": text[:120], "text_tail": text[-80:],
                        "lat": round(time.time() - t0, 3), "retried": attempt - 1})
            _append_row(row)
            return row
        except Exception as e:  # noqa
            code, ec, em = classify_exc(e)
            row.update({"code": code, "err_code": ec, "err_msg": em,
                        "lat": round(time.time() - t0, 3), "retried": attempt - 1})
            if code == 0 and attempt == 1 and not noretry:
                cli = None
                continue
            if code == 429 and attempt == 1 and not noretry:
                time.sleep(5)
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


def barrier_fires(c, region, stage, model, body, n):
    rows = [None] * n
    barrier = threading.Barrier(n)

    def worker(i):
        try:
            cli = new_client(c, region, read_timeout=420)
            barrier.wait(timeout=30)
            rows[i] = fire(c, region, stage, model, body, client=cli)
        except Exception as e:  # noqa
            rows[i] = {"stage": stage, "region": region, "model": model,
                       "code": 0, "err_code": type(e).__name__, "err_msg": str(e)[:200],
                       "lat": 0, "chars": 0, "blen": len(body)}

    ts = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=600)
    return [r for r in rows if r is not None]


def fm(v):
    return "%s" % (v() if callable(v) else v)


def run_ladder(c):
    """Deterministic per-account max_len in us-east-1. Returns dict."""
    res = {"job": JOB, "sizes": [], "max_len": 16000}
    if JOB not in LADDER_JOBS:
        if JOB in REG_JOBS:
            r = fire(c, "us-east-1", "probe32", MODEL_OP, BODIES[32000],
                     client=new_client(c, "us-east-1", read_timeout=480))
            res["sizes"].append({"size": 32000, "row": r})
            if r.get("code") == 200 and r.get("chars", 0) > 0:
                res["max_len"] = 32000
            print("PROBE32", JOB, r.get("code"), r.get("chars"), r.get("err_code") or "")
        return res
    rejected = False
    for s in SIZES:
        if rejected:
            break
        r = fire(c, "us-east-1", "ladder", MODEL_OP, BODIES[s],
                 client=new_client(c, "us-east-1", read_timeout=(420 if s <= 48000 else 540)))
        res["sizes"].append({"size": s, "row": r})
        print("LADDER", JOB, s, r.get("code"), r.get("chars"), r.get("err_code") or "",
              (r.get("err_msg") or "")[:120])
        if r.get("code") == 200 and r.get("chars", 0) > 0:
            res["max_len"] = s
        else:
            rejected = True
    return res


def pick_max_len(ladder):
    """Highest size with code==200 and chars>0 (same body class)."""
    best = 16000
    for e in ladder.get("sizes", []):
        r = e.get("row") or {}
        if r.get("code") == 200 and r.get("chars", 0) > 0 and e["size"] > best:
            best = e["size"]
    return best


def run_regions(c, L):
    res = {"L": L, "cells": [], "ctrl16k": [], "use2": None}
    q = list(REGIONS8)
    qlock = threading.Lock()
    rows = []

    def gw():
        while True:
            with qlock:
                if not q:
                    return
                region = q.pop(0)
            r = fire(c, region, "reg_L", MODEL_OP, BODIES[L],
                     client=new_client(c, region, read_timeout=(420 if L <= 48000 else 540)))
            with LOCK:
                rows.append(r)
            print("REGL", JOB, region, L, r.get("code"), r.get("chars"), r.get("err_code") or "")

    ts = [threading.Thread(target=gw, daemon=True) for _ in range(2)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=2400)
    res["cells"] = rows
    if JOB == "J01":
        r = fire(c, "us-east-2", "reg_use2", MODEL_OP, BODIES[L],
                 client=new_client(c, "us-east-2", read_timeout=120))
        res["use2"] = r
        print("USE2", r.get("code"), (r.get("err_code") or "")[:60], (r.get("err_msg") or "")[:120])
    if L != 16000:
        for region in CONTROL3:
            r = fire(c, region, "ctrl16k", MODEL_OP, BODIES[16000],
                     client=new_client(c, region, read_timeout=420))
            res["ctrl16k"].append(r)
            print("CTRL16K", JOB, region, r.get("code"), r.get("chars"))
    return res


def run_fable(c, L):
    res = {"L": L, "ctrl16k": [], "fable_L": None}
    for region in CONTROL3:
        r = fire(c, region, "fable_gate16k", MODEL_FABLE, BODIES[16000],
                 client=new_client(c, region, read_timeout=420))
        res["ctrl16k"].append(r)
        print("FABLE16K", JOB, region, r.get("code"), r.get("chars"), r.get("err_code") or "")
    if JOB == "J01" and L > 16000:
        r = fire(c, "us-east-1", "fable_L", MODEL_FABLE, BODIES[L],
                 client=new_client(c, "us-east-1", read_timeout=540))
        res["fable_L"] = r
        print("FABLE_L", L, r.get("code"), r.get("chars"), r.get("err_code") or "")
    return res


def run_caps(c, L, reg):
    """cap2 barrier on up to 2 passing cells, sorted by chars desc."""
    passing = [r for r in reg.get("cells", [])
               if r.get("code") == 200 and r.get("chars", 0) > 0]
    passing.sort(key=lambda r: -(r.get("chars", 0) or 0))
    res = []
    for r in passing[:2]:
        region = r["region"]
        rows = barrier_fires(c, region, "cap2", MODEL_OP, BODIES[L], 2)
        res.append({"region": region, "rows": rows})
        print("CAP2", JOB, region, [(x.get("code"), x.get("chars"), x.get("lat")) for x in rows])
    return res


def run_soak(c, L):
    """J01 phase A (rate 0.965), J02 phase B (rate 1.5). 4 cells x 2 lanes, acct in-flight<=SEM."""
    if T0 <= 0 or JOB not in ("J01", "J02"):
        return {"skipped": "na"}
    phase = 0 if JOB == "J01" else 1
    rate = RATE_A if JOB == "J01" else RATE_B
    slot = phase * SLOT
    now = time.time()
    start = max(now + 5, T0 + slot)
    if now > T0 + slot + 600:
        print("SOAK_SKIP late")
        return {"skipped": "late"}
    end = start + TON
    sem = threading.Semaphore(SEM)
    body = BODIES[L]
    print("SOAK %s phase=%d rate=%.3f cells=%s start=%d end=%d sem=%d L=%d"
          % (JOB, phase, rate, SOAK_CELLS, int(start), int(end), SEM, L))
    t_sleep = start - time.time()
    if t_sleep > 0:
        time.sleep(t_sleep)

    def lane(region, lane_i):
        interval = 1.0 / max(rate, 0.01)
        next_t = start + lane_i * (interval / max(1, LANES))
        next_t += 0.05 * SOAK_CELLS.index(region)
        cli = None
        try:
            cli = new_client(c, region, read_timeout=(420 if L <= 48000 else 540))
        except Exception:
            cli = None
        while True:
            now2 = time.time()
            if now2 >= end:
                return
            if next_t > now2:
                time.sleep(min(next_t - now2, max(0.0, end - now2)))
                if time.time() >= end:
                    return
            got = sem.acquire(timeout=max(0.5, end - time.time()))
            if not got:
                return
            try:
                if time.time() >= end:
                    return
                fire(c, region, "soak_%s" % ("A" if phase == 0 else "B"), MODEL_OP, body,
                     client=cli)
            finally:
                sem.release()
            now3 = time.time()
            next_t += interval
            if next_t < now3:
                next_t = now3 + interval

    threads = []
    for region in SOAK_CELLS:
        for li in range(LANES):
            threads.append(threading.Thread(target=lane, args=(region, li), daemon=True))
    t_start = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=TON + 300)
    return {"phase": phase, "rate": rate, "cells": SOAK_CELLS, "sem": SEM, "L": L,
            "start": int(start), "end": int(end), "ton": TON,
            "fired": FIRED[0], "wall": round(time.time() - t_start, 1)}


def main():
    t_start = time.time()
    creds = load_creds()
    if ACCT not in creds:
        raise SystemExit("acct %s not in secret" % ACCT)
    c = creds[ACCT]
    print("START", TAG, "job=%s acct=%s grp=%s mode=%s t0=%d idx=%d cap=%d"
          % (JOB, ACCT, GRP, MODE, T0, IDX, ACCT_CAP))
    res = {"job": JOB, "acct": ACCT, "grp": GRP, "started": utc(), "sts": None,
           "base": None, "ladder": None, "L": 16000, "regions": None,
           "fable": None, "caps": None, "soak": None, "degraded": False}
    try:
        res["sts"] = sts_check(c)
        print("S0", json.dumps(res["sts"])[:300])
        if not res["sts"].get("ok"):
            res["degraded"] = True
            raise RuntimeError("STS mismatch")
        res["base"] = fire(c, "us-east-1", "base16k", MODEL_OP, BODIES[16000],
                           client=new_client(c, "us-east-1", read_timeout=420))
        print("S0b", res["base"].get("code"), res["base"].get("chars"),
              res["base"].get("err_code") or "")
        if not (res["base"].get("code") == 200 and res["base"].get("chars", 0) > 0):
            res["degraded"] = True
            print("BASE_GATE_FAIL -> heavy stages skipped")
        if not res["degraded"] and MODE in ("all", "prep"):
            res["ladder"] = run_ladder(c)
            L = pick_max_len(res["ladder"]) if res["ladder"] else 16000
            res["L"] = L
            print("MAXLEN", JOB, L)
            if JOB in REG_JOBS:
                res["regions"] = run_regions(c, L)
            if JOB in FABLE_JOBS:
                res["fable"] = run_fable(c, L)
            if JOB in CAP_JOBS and res["regions"]:
                res["caps"] = run_caps(c, L, res["regions"])
        if not res["degraded"] and MODE in ("all", "soak") and JOB in ("J01", "J02"):
            L = res["L"] or 16000
            res["soak"] = run_soak(c, L)
    except Exception:
        res["error"] = traceback.format_exc()[-1500:]
        print("STAGE_ERROR", res["error"][-600:])
    res["finished"] = utc()
    res["n_fired"] = FIRED[0]
    res["wall_s"] = round(time.time() - t_start, 1)
    with open(os.path.join(OUTDIR, "prep_%s.json" % JOB), "w") as f:
        json.dump(res, f, indent=1)
    rows = []
    try:
        for line in open(FIRES_PATH):
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    except Exception:
        pass
    stats = {"job": JOB, "acct": ACCT, "grp": GRP, "n_fired": FIRED[0],
             "wall_s": res["wall_s"], "ts": utc(), "stages": {}}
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
