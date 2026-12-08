#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OPFLEET-EXPAND-1 (intent 785772) runner. AWS calls ONLY inside GH Actions runner.

MODE=acct: one matrix job per account (13):
  S0  STS GetCallerIdentity -> account exact match
  G0  us-east-1 16K OptimizePrompt gate (enrollment; chars>0)
  R4  for R in {eu-west-1, eu-central-1, us-east-2, ca-central-1}:
        gate 1 fire (16K) -> if pass: cap2 barrier (2 concurrent fires)
  DR  drift recheck: J01/N01 -> 1 fire us-west-2 (proven-region control)
MODE=farm: 8 mergefleet accounts x 5 proven regions x 2 concurrent barrier wave (80 fires).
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

TAG = "OPFEXPAND"
INTENT = 785772
MODEL_OP = "anthropic.claude-opus-5-5"
REGIONS_NEW = ["eu-west-1", "eu-central-1", "us-east-2", "ca-central-1"]
REGIONS_PROVEN = ["us-east-1", "us-west-2", "eu-west-2", "eu-west-3", "sa-east-1"]
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
MODE = os.environ.get("OPFEXPAND_MODE", "acct")
OUT = os.environ.get("OPFEXPAND_OUT", "out_opfexpand_785772")
ACCT = os.environ.get("OPFEXPAND_ACCT", "")
JOB = os.environ.get("OPFEXPAND_JOB", "")
GRP = os.environ.get("OPFEXPAND_GRP", "")
GLOBAL_CAP = 350
ACCT_CAP = 24
PROVEN_SAMPLE = ("J01", "N01")
LOCK = threading.Lock()
FIRED = [0]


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
    raw = os.environ.get("OPFEXPAND_KEYS", "")
    if not raw.strip():
        raise SystemExit("OPFEXPAND_KEYS empty")
    j = json.loads(raw)
    creds = {}
    for c in j["creds"]:
        ak, sk = c["ak"], c["sk"]
        if sha12(ak) != c.get("ak_sha12", sha12(ak)) or sha12(sk) != c.get("sk_sha12", sha12(sk)):
            raise SystemExit("cred sha12 mismatch for %s" % c.get("job"))
        creds[c["acct"]] = c
    return creds


def new_client(c, region, read_timeout=180):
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


def op_fire(c, region, stage, nonce, retry_timeout=True):
    """One OptimizePrompt fire. Returns row dict."""
    with LOCK:
        if FIRED[0] >= GLOBAL_CAP:
            return {"stage": stage, "region": region, "nonce": nonce, "code": -1,
                    "err_code": "CAP", "lat": 0, "chars": 0}
        FIRED[0] += 1
    t0 = time.time()
    row = {"stage": stage, "region": region, "nonce": nonce, "t": utc()}
    for attempt in (1, 2):
        try:
            cli = new_client(c, region, read_timeout=(180 if attempt == 1 else 240))
            resp = cli.optimize_prompt(input={"textPrompt": {"text": BODY}},
                                       targetModelId=MODEL_OP)
            chars, events, text, raw = parse_op_stream(resp)
            row.update({"code": 200, "chars": chars, "events": events, "text_head": text[:200],
                        "nonce_ok": nonce in text, "lat": round(time.time() - t0, 3),
                        "retried": attempt - 1})
            return row
        except Exception as e:  # noqa
            code, ec, em = classify_exc(e)
            row.update({"code": code, "err_code": ec, "err_msg": em,
                        "lat": round(time.time() - t0, 3), "retried": attempt - 1})
            if code == 0 and retry_timeout and attempt == 1:
                continue  # one fresh-client retry on transport timeout
            return row
    return row


def sts_check(c):
    import boto3
    from botocore.config import Config
    try:
        cli = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                           config=Config(retries={"max_attempts": 1}, connect_timeout=10, read_timeout=30))
        ident = cli.get_caller_identity()
        return {"ok": True, "acct": ident.get("Account"), "arn": ident.get("Arn"),
                "match": ident.get("Account") == c["acct"]}
    except Exception as e:  # noqa
        code, ec, em = classify_exc(e)
        return {"ok": False, "err_code": ec, "err_msg": em}


def barrier_fire(c, jobs, stage):
    """jobs: list of dicts {acct, region, nonce, cred}. Barrier-synced concurrent fires."""
    out = [None] * len(jobs)
    bar = threading.Barrier(len(jobs))

    def run(i, j):
        try:
            bar.wait(timeout=120)
        except Exception:
            pass
        out[i] = op_fire(j["cred"], j["region"], stage, j["nonce"])

    th = [threading.Thread(target=run, args=(i, j)) for i, j in enumerate(jobs)]
    for t in th:
        t.start()
    for t in th:
        t.join(timeout=300)
    return out


def write_out(rows, summary, final_name):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
    json.dump(summary, open(os.path.join(OUT, final_name), "w"), indent=1)
    print(json.dumps(summary, indent=1)[:2200])


def agg(rows, stage):
    rows = [r for r in rows if isinstance(r, dict)]
    rs = [r for r in rows if r.get("stage") == stage]
    n = len(rs)
    n200 = sum(1 for r in rs if r.get("code") == 200)
    n429 = sum(1 for r in rs if r.get("code") == 429)
    chars = sum(int(r.get("chars") or 0) for r in rs)
    lats = sorted(r["lat"] for r in rs if r.get("code") == 200)
    med = lats[len(lats) // 2] if lats else None
    return {"n": n, "n200": n200, "n429": n429, "chars": chars,
            "med_lat": med, "chars_s": round(chars / sum(r["lat"] for r in rs), 1) if rs and sum(r["lat"] for r in rs) > 0 else 0}


def mode_acct(creds):
    c = creds.get(ACCT)
    if not c:
        raise SystemExit("acct %s not in sealed creds" % ACCT)
    rows = []
    s0 = sts_check(c)
    rows.append({"stage": "S0", "region": "us-east-1", "t": utc(), "code": 200 if s0.get("match") else 400,
                 "chars": 0, "lat": 0, "sts": s0})
    summary = {"tag": TAG, "intent": INTENT, "mode": "acct", "job": JOB, "acct": ACCT,
               "grp": c.get("grp"), "ak_sha12": sha12(c["ak"]), "s0": s0,
               "generated": utc(), "x": []}
    if not s0.get("match"):
        summary["verdict"] = "STS_MISMATCH"
        write_out(rows, summary, "FINAL_%s_%s.json" % (TAG, JOB))
        return
    # G0 enrollment gate us-east-1
    nonce = "OPE-%s-0-%s" % (JOB, os.urandom(3).hex())
    r = op_fire(c, "us-east-1", "G0", nonce)
    rows.append(r)
    enrolled = (r.get("code") == 200 and int(r.get("chars") or 0) > 0)
    summary["g0"] = {k: r.get(k) for k in ("code", "chars", "lat", "nonce_ok", "err_code", "err_msg", "retried")}
    summary["enrolled"] = enrolled
    if enrolled:
        # R4: four untested regions, gate then cap2
        for R in REGIONS_NEW:
            nonce = "OPE-%s-%s-%s" % (JOB, R[:6], os.urandom(3).hex())
            g = op_fire(c, R, "GATE_" + R, nonce)
            rows.append(g)
            gok = (g.get("code") == 200 and int(g.get("chars") or 0) > 0)
            summary["x"].append({"region": R, "gate": {k: g.get(k) for k in ("code", "chars", "lat", "nonce_ok", "err_code", "err_msg", "retried")}, "gate_ok": gok, "cap2": None})
            if gok:
                jobs = [{"acct": ACCT, "region": R, "nonce": "OPE-%s-%s-c2-%s" % (JOB, R[:6], os.urandom(3).hex()), "cred": c},
                        {"acct": ACCT, "region": R, "nonce": "OPE-%s-%s-c2-%s" % (JOB, R[:6], os.urandom(3).hex()), "cred": c}]
                caps = [x for x in barrier_fire(c, jobs, "CAP2_" + R) if x]
                rows.extend(caps)
                summary["x"][-1]["cap2"] = agg(caps, "CAP2_" + R)
        # drift recheck on one proven region for 2 sampled accounts
        if JOB in PROVEN_SAMPLE:
            nonce = "OPE-%s-DR-%s" % (JOB, os.urandom(3).hex())
            d = op_fire(c, "us-west-2", "DRIFT", nonce)
            rows.append(d)
            summary["drift"] = {k: d.get(k) for k in ("code", "chars", "lat", "nonce_ok", "err_code", "err_msg")}
    summary["n_fired"] = FIRED[0]
    summary["agg"] = {s: agg(rows, s) for s in sorted({r.get("stage") for r in rows})}
    summary["verdict"] = "ACCT_%s_%s" % ("ENROLLED" if enrolled else "GATE0_FAIL",
                                         "X_OK_%d" % sum(1 for x in summary["x"] if x["gate_ok"]))
    write_out(rows, summary, "FINAL_%s_%s.json" % (TAG, JOB))


def mode_farm(creds):
    m8 = sorted([c for c in creds.values() if c.get("grp") == "M"], key=lambda x: x["job"])
    if len(m8) != 8:
        raise SystemExit("farm needs 8 M-group creds, got %d" % len(m8))
    plan = []
    for c in m8:
        for R in REGIONS_PROVEN:
            for k in range(2):
                plan.append({"acct": c["acct"], "region": R,
                             "nonce": "OPEF-%s-%s-%d-%s" % (c["job"], R[:6], k, os.urandom(3).hex()),
                             "cred": c, "job": c["job"]})
    t0 = time.time()
    rows = barrier_fire(None, plan, "FARM")
    wall = round(time.time() - t0, 2)
    rows = [r for r in rows if r]
    for r, p in zip(rows, plan):
        r["job"] = p["job"]
        r["acct"] = p["acct"]
    cells = {}
    for r in rows:
        key = "%s|%s" % (r.get("job"), r.get("region"))
        cell = cells.setdefault(key, {"n": 0, "n200": 0, "n429": 0, "chars": 0})
        cell["n"] += 1
        if r.get("code") == 200:
            cell["n200"] += 1
            cell["chars"] += int(r.get("chars") or 0)
        elif r.get("code") == 429:
            cell["n429"] += 1
    n200 = sum(1 for r in rows if r.get("code") == 200)
    n429 = sum(1 for r in rows if r.get("code") == 429)
    chars = sum(int(r.get("chars") or 0) for r in rows)
    summary = {"tag": TAG, "intent": INTENT, "mode": "farm", "generated": utc(),
               "plan_n": len(plan), "n_ok": len(rows), "n200": n200, "n429": n429,
               "chars": chars, "wall": wall, "chars_s": round(chars / wall, 1) if wall else 0,
               "cells": cells, "agg": agg(rows, "FARM")}
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
    json.dump(summary, open(os.path.join(OUT, "FINAL_%s_FARM.json" % TAG), "w"), indent=1)
    print(json.dumps({k: summary[k] for k in ("plan_n", "n_ok", "n200", "n429", "chars", "wall", "chars_s")}, indent=1))


def main():
    base = {"tag": TAG, "intent": INTENT, "mode": MODE, "t0": utc(),
            "host": os.environ.get("GITHUB_RUN_ID", "local")}
    try:
        creds = load_creds()
        print("CREDS_OK n=%d" % len(creds))
        if MODE == "acct":
            mode_acct(creds)
        else:
            mode_farm(creds)
    except SystemExit:
        raise
    except Exception as e:  # noqa
        os.makedirs(OUT, exist_ok=True)
        json.dump({**base, "error": repr(e)[:800], "tb": traceback.format_exc()[-1500:]},
                  open(os.path.join(OUT, "summary.json"), "w"), indent=1)
        print("FATAL", repr(e))
        raise


if __name__ == "__main__":
    main()
