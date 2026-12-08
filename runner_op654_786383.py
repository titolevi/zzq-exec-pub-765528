#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OP654-ONBOARD-1 (intent 786383) runner. AWS calls ONLY inside GH Actions runner.

Single account 654654257321 (key_pool#512056450).
  S0  STS GetCallerIdentity -> account exact match
  G0  us-east-1 16K OptimizePrompt opus gate (enrollment + drift recheck vs fact#786311 chars=15,387)
  G1  8 remaining gate regions {us-west-2, eu-west-1, eu-central-1, eu-west-2, eu-west-3,
      ca-central-1, sa-east-1} + us-east-2 (expected Allowlist 400) x 1 fire each
  FG  fable-5-2 16K target gate, 1 fire per opus-passing region
  C2  cap2 for passing cells: 2-concurrent barrier x 1 round
Pacing: account in-flight <=5 (only cap2 has 2 concurrent), >=1.15s spacing between fires,
no instantaneous 9-region fan-out. Budget <=120 fires, wall <=60min. Zero config writes.
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback

TAG = "OP654"
INTENT = 786383
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS_GATE = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
                "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
REGION_USEAST2 = "us-east-2"
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
MODE = os.environ.get("OP654_MODE", "acct")
OUT = os.environ.get("OP654_OUT", "out_op654_786383")
ACCT = os.environ.get("OP654_ACCT", "654654257321")
JOB = os.environ.get("OP654_JOB", "654")
GLOBAL_CAP = 120
SPACING = 1.15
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
    raw = os.environ.get("OP654_KEYS", "")
    if not raw.strip():
        raise SystemExit("OP654_KEYS empty")
    j = json.loads(raw)
    items = j.get("keys") or j.get("creds") or []
    creds = {}
    for c in items:
        ak, sk = c["ak"], c["sk"]
        if sha12(ak) != c.get("ak_sha12", sha12(ak)) or sha12(sk) != c.get("sk_sha12", sha12(sk)):
            raise SystemExit("cred sha12 mismatch for %s" % c.get("acct"))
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


def op_fire(c, region, stage, nonce, model=MODEL_OP, retry_timeout=True):
    """One OptimizePrompt fire. Returns row dict."""
    with LOCK:
        if FIRED[0] >= GLOBAL_CAP:
            return {"stage": stage, "region": region, "nonce": nonce, "code": -1,
                    "err_code": "CAP", "lat": 0, "chars": 0}
        FIRED[0] += 1
    t0 = time.time()
    row = {"stage": stage, "region": region, "nonce": nonce, "model": model, "t": utc()}
    for attempt in (1, 2):
        try:
            cli = new_client(c, region, read_timeout=(180 if attempt == 1 else 240))
            resp = cli.optimize_prompt(input={"textPrompt": {"text": BODY}},
                                       targetModelId=model)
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
                continue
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
    out = [None] * len(jobs)
    bar = threading.Barrier(len(jobs))

    def run(i, j):
        try:
            bar.wait(timeout=120)
        except Exception:
            pass
        out[i] = op_fire(j["cred"], j["region"], stage, j["nonce"], model=j.get("model", MODEL_OP))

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
    print(json.dumps(summary, indent=1)[:2600])


def agg(rows, stage=None):
    rs = [r for r in rows if isinstance(r, dict) and (stage is None or r.get("stage") == stage)]
    n = len(rs)
    n200 = sum(1 for r in rs if r.get("code") == 200)
    n429 = sum(1 for r in rs if r.get("code") == 429)
    chars = sum(int(r.get("chars") or 0) for r in rs)
    lats = sorted(r["lat"] for r in rs if r.get("code") == 200)
    med = lats[len(lats) // 2] if lats else None
    tot_lat = sum(r["lat"] for r in rs)
    return {"n": n, "n200": n200, "n429": n429, "chars": chars,
            "med_lat": med,
            "chars_s": round(chars / tot_lat, 1) if tot_lat > 0 else 0}


def mode_acct(creds):
    c = creds.get(ACCT)
    if not c:
        raise SystemExit("acct %s not in sealed creds" % ACCT)
    rows = []
    wall_start = time.time()
    s0 = sts_check(c)
    rows.append({"stage": "S0", "region": "us-east-1", "t": utc(),
                 "code": 200 if s0.get("match") else 400, "chars": 0, "lat": 0, "sts": s0})
    summary = {"tag": TAG, "intent": INTENT, "mode": "acct", "job": JOB, "acct": ACCT,
               "ak_sha12": sha12(c["ak"]), "s0": s0, "generated": utc(),
               "body_sha256": BODY_SHA256, "regions": {}}
    if not s0.get("match"):
        summary["verdict"] = "STS_MISMATCH"
        summary["n_fired"] = FIRED[0]
        write_out(rows, summary, "FINAL_%s_%s.json" % (TAG, JOB))
        return

    def cell(R):
        return summary["regions"].setdefault(R, {"opus_gate": None, "opus_ok": False,
                                                "fable_gate": None, "fable_ok": False,
                                                "cap2": None, "cap2_clean": False})

    # G0: us-east-1 drift recheck (counts as the us-east-1 gate cell)
    t0 = time.time()
    nonce = "OP654-%s-use1-%s" % (JOB, os.urandom(3).hex())
    g0 = op_fire(c, "us-east-1", "GATE_us-east-1", nonce)
    rows.append(g0)
    g0ok = (g0.get("code") == 200 and int(g0.get("chars") or 0) > 0)
    cell("us-east-1")["opus_gate"] = {k: g0.get(k) for k in
                                      ("code", "chars", "events", "lat", "nonce_ok", "err_code", "err_msg", "retried")}
    cell("us-east-1")["opus_ok"] = g0ok
    cell("us-east-1")["drift_recheck"] = True
    cell("us-east-1")["drift_expect_chars"] = 15387
    summary["g0"] = cell("us-east-1")["opus_gate"]
    summary["g0_drift_ok"] = bool(g0ok and int(g0.get("chars") or 0) >= 15000)
    summary["enrolled"] = g0ok

    if g0ok:
        # G1: remaining 7 accepted regions + us-east-2 (expected Allowlist 400)
        for R in REGIONS_GATE[1:] + [REGION_USEAST2]:
            time.sleep(SPACING)
            nonce = "OP654-%s-%s-%s" % (JOB, R[:6], os.urandom(3).hex())
            g = op_fire(c, R, "GATE_" + R, nonce)
            rows.append(g)
            gok = (g.get("code") == 200 and int(g.get("chars") or 0) > 0)
            cell(R)["opus_gate"] = {k: g.get(k) for k in
                                    ("code", "chars", "events", "lat", "nonce_ok", "err_code", "err_msg", "retried")}
            cell(R)["opus_ok"] = gok
        # FG: fable-5-2 16K gate on opus-passing regions
        for R in REGIONS_GATE:
            if not cell(R).get("opus_ok"):
                continue
            time.sleep(SPACING)
            nonce = "OP654F-%s-%s-%s" % (JOB, R[:6], os.urandom(3).hex())
            fg = op_fire(c, R, "FABLE_" + R, nonce, model=MODEL_FABLE)
            rows.append(fg)
            fok = (fg.get("code") == 200 and int(fg.get("chars") or 0) > 0)
            cell(R)["fable_gate"] = {k: fg.get(k) for k in
                                     ("code", "chars", "events", "lat", "nonce_ok", "err_code", "err_msg", "retried")}
            cell(R)["fable_ok"] = fok
        # C2: cap2 for passing cells (2 concurrent barrier x 1 round)
        for R in REGIONS_GATE:
            if not (cell(R).get("opus_ok") and cell(R).get("fable_ok")):
                continue
            time.sleep(SPACING)
            jobs = [{"acct": ACCT, "region": R, "model": MODEL_FABLE,
                     "nonce": "OP654C-%s-%s-%d-%s" % (JOB, R[:6], k, os.urandom(3).hex()), "cred": c}
                    for k in range(2)]
            caps = [x for x in barrier_fire(c, jobs, "CAP2_" + R) if x]
            rows.extend(caps)
            a = agg(caps)
            cell(R)["cap2"] = a
            cell(R)["cap2_clean"] = bool(a["n"] == 2 and a["n200"] == 2 and a["n429"] == 0)

    n_reg_opus200 = sum(1 for x in summary["regions"].values() if x.get("opus_ok"))
    n_reg_fable200 = sum(1 for x in summary["regions"].values() if x.get("fable_ok"))
    n_cell_cap2 = sum(1 for x in summary["regions"].values() if x.get("cap2_clean"))
    allagg = agg([r for r in rows if r.get("stage") != "S0"])
    p429 = round(100.0 * allagg["n429"] / allagg["n"], 2) if allagg["n"] else 0.0
    summary["n_fired"] = FIRED[0]
    summary["agg"] = allagg
    summary["agg_by_stage"] = {s: agg(rows, s) for s in sorted({r.get("stage") for r in rows})}
    summary["p429"] = p429
    summary["verdict"] = "OP654_%d_%d_%d_%d_%s_%s" % (
        1 if s0.get("match") else 0, n_reg_opus200, n_reg_fable200, n_cell_cap2,
        p429, allagg["chars_s"])
    summary["wall_s"] = round(time.time() - wall_start, 1)
    write_out(rows, summary, "FINAL_%s_%s.json" % (TAG, JOB))


def main():
    base = {"tag": TAG, "intent": INTENT, "mode": MODE, "t0": utc(),
            "host": os.environ.get("GITHUB_RUN_ID", "local")}
    try:
        creds = load_creds()
        print("CREDS_OK n=%d" % len(creds))
        if MODE == "acct":
            mode_acct(creds)
        else:
            raise SystemExit("unknown mode %s" % MODE)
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
