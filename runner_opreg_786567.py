#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OP-REGION-SWEEP-1 (intent 786567) runner. AWS calls ONLY inside GH Actions runner.

MODE=sweep (single job, sequential paced fires; per-account in-flight <=3 => 1):
  S0  STS GetCallerIdentity for 3 accounts -> exact match
  G0  us-east-1 opus 16K OP gate 1 fire/acct (drift baseline)
  NEW 7 untested regions x 3 accts x opus 16K 1 fire  (interval >=1.2s)
  E2  us-east-2 control 1 fire (known 400 not on Allowlist)
  SUP for each accepted region (>=1 acct 200): 2 accts x opus 1 fire + 1 fable-5-2 16K fire
  CAP2 for each accepted region: 2-concurrent barrier 1 round (opus 16K)
Zero config writes, no CreateAccessKey, no ABSK mint, no retention writes.
"""
import hashlib
import json
import os
import sys
import threading
import time
import traceback

TAG = "OPREG"
INTENT = 786567
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS_NEW = ["us-west-1", "ca-west-1", "eu-north-1", "eu-south-1",
               "eu-south-2", "eu-central-2", "mx-central-1"]
REGION_CTRL = "us-east-2"
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
MODE = os.environ.get("OPREG_MODE", "sweep")
OUT = os.environ.get("OPREG_OUT", "out_opreg_786567")
GLOBAL_CAP = 150
WALL_SOFT = 2280  # seconds; stop starting new fires after this
FIRE_GAP = 1.2
T0 = time.time()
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
    raw = os.environ.get("OPREG_KEYS", "")
    if not raw.strip():
        raise SystemExit("OPREG_KEYS empty")
    j = json.loads(raw)
    creds = []
    for c in j["creds"]:
        ak, sk = c["ak"], c["sk"]
        if sha12(ak) != c.get("ak_sha12", sha12(ak)) or sha12(sk) != c.get("sk_sha12", sha12(sk)):
            raise SystemExit("cred sha12 mismatch for %s" % c.get("job"))
        creds.append(c)
    creds.sort(key=lambda x: x["job"])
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
    if time.time() - T0 > WALL_SOFT:
        return {"stage": stage, "region": region, "job": c["job"], "model": model,
                "nonce": nonce, "code": -1, "err_code": "WALL_SKIP", "lat": 0, "chars": 0}
    with LOCK:
        if FIRED[0] >= GLOBAL_CAP:
            return {"stage": stage, "region": region, "job": c["job"], "model": model,
                    "nonce": nonce, "code": -1, "err_code": "CAP", "lat": 0, "chars": 0}
        FIRED[0] += 1
    t0 = time.time()
    row = {"stage": stage, "region": region, "job": c["job"], "acct": c["acct"],
           "model": model, "nonce": nonce, "t": utc()}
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


def barrier_fire(jobs, stage):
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
        t.join(timeout=360)
    return out


def agg(rows):
    rows = [r for r in rows if isinstance(r, dict) and r.get("code", 0) not in (0,)]
    rs = [r for r in rows if r.get("code") not in (-1,)]
    n = len(rs)
    n200 = sum(1 for r in rs if r.get("code") == 200)
    n429 = sum(1 for r in rs if r.get("code") == 429)
    chars = sum(int(r.get("chars") or 0) for r in rs)
    lat_sum = sum(float(r.get("lat") or 0) for r in rs)
    return {"n": n, "n200": n200, "n429": n429, "chars": chars,
            "chars_s": round(chars / lat_sum, 1) if lat_sum > 0 else 0}


def mode_sweep(creds):
    rows = []
    summary = {"tag": TAG, "intent": INTENT, "mode": "sweep", "t0": utc(),
               "host": os.environ.get("GITHUB_RUN_ID", "local"),
               "roster": [{"job": c["job"], "acct": c["acct"], "ak_sha12": c["ak_sha12"],
                           "sk_sha12": c["sk_sha12"], "tail": c["ak"][-4:]} for c in creds],
               "regions_new": REGIONS_NEW, "ctrl": REGION_CTRL,
               "generated": None, "s0": {}, "g0": {}, "regions": [], "ctrl_e2": None,
               "verdict": None}

    # S0
    for c in creds:
        s0 = sts_check(c)
        summary["s0"][c["job"]] = s0
        rows.append({"stage": "S0", "region": "us-east-1", "job": c["job"], "acct": c["acct"],
                     "model": "-", "code": 200 if s0.get("match") else 400, "chars": 0, "lat": 0,
                     "sts": s0, "t": utc()})
        print("S0 %s acct=%s match=%s" % (c["job"], s0.get("acct"), s0.get("match")), flush=True)
    live = [c for c in creds if summary["s0"][c["job"]].get("match")]
    if not live:
        summary["verdict"] = "ALL_STS_MISMATCH"
        return rows, summary

    # G0 us-east-1 drift baseline
    for c in live:
        r = op_fire(c, "us-east-1", "G0", "OPR-%s-G0-%s" % (c["job"], os.urandom(3).hex()))
        rows.append(r)
        summary["g0"][c["job"]] = {k: r.get(k) for k in
                                   ("code", "chars", "lat", "nonce_ok", "err_code", "err_msg", "retried")}
        print("G0 %s code=%s chars=%s" % (c["job"], r.get("code"), r.get("chars")), flush=True)
        time.sleep(FIRE_GAP)

    # NEW: 7 regions x 3 accounts opus 16K 1 fire
    for R in REGIONS_NEW:
        cell = {"region": R, "gates": [], "accepted": False, "sup": [], "fable": None, "cap2": None}
        for c in live:
            r = op_fire(c, R, "NEW_" + R, "OPR-%s-%s-%s" % (c["job"], R[:6], os.urandom(3).hex()))
            rows.append(r)
            cell["gates"].append({k: r.get(k) for k in
                                  ("job", "acct", "code", "chars", "lat", "nonce_ok",
                                   "err_code", "err_msg", "retried")})
            print("NEW %s %s code=%s chars=%s err=%s" % (
                R, c["job"], r.get("code"), r.get("chars"), r.get("err_code")), flush=True)
            time.sleep(FIRE_GAP)
        cell["accepted"] = any(g.get("code") == 200 and int(g.get("chars") or 0) > 0
                               for g in cell["gates"])
        summary["regions"].append(cell)

    # E2 control
    c0 = live[0]
    r = op_fire(c0, REGION_CTRL, "CTRL_E2", "OPR-E2-%s" % os.urandom(3).hex())
    rows.append(r)
    summary["ctrl_e2"] = {k: r.get(k) for k in
                          ("job", "code", "chars", "lat", "err_code", "err_msg")}
    print("E2 ctrl code=%s err=%s" % (r.get("code"), r.get("err_msg")), flush=True)
    time.sleep(FIRE_GAP)

    accepted = [x["region"] for x in summary["regions"] if x["accepted"]]
    by_region = {x["region"]: x for x in summary["regions"]}

    # SUP: per accepted region, 2 accts opus + 1 fable
    for R in accepted:
        cell = by_region[R]
        pass_jobs = [g["job"] for g in cell["gates"] if g.get("code") == 200 and int(g.get("chars") or 0) > 0]
        pick = [c for c in live if c["job"] in pass_jobs]
        rest = [c for c in live if c["job"] not in pass_jobs]
        pick2 = (pick + rest)[:2]
        for c in pick2:
            r = op_fire(c, R, "SUP_" + R, "OPR-%s-%s-sup-%s" % (c["job"], R[:6], os.urandom(3).hex()))
            rows.append(r)
            cell["sup"].append({k: r.get(k) for k in
                                ("job", "acct", "code", "chars", "lat", "nonce_ok",
                                 "err_code", "err_msg", "retried")})
            print("SUP %s %s code=%s chars=%s" % (R, c["job"], r.get("code"), r.get("chars")), flush=True)
            time.sleep(FIRE_GAP)
        fc = pick[0] if pick else (live[0] if live else None)
        if fc:
            r = op_fire(fc, R, "SUPF_" + R, "OPR-%s-%s-fab-%s" % (fc["job"], R[:6], os.urandom(3).hex()),
                        model=MODEL_FABLE)
            rows.append(r)
            cell["fable"] = {k: r.get(k) for k in
                             ("job", "acct", "code", "chars", "lat", "nonce_ok",
                              "err_code", "err_msg", "retried")}
            print("SUPF %s %s code=%s chars=%s" % (R, fc["job"], r.get("code"), r.get("chars")), flush=True)
            time.sleep(FIRE_GAP)

    # CAP2: per accepted region, 2-concurrent barrier 1 round
    for R in accepted:
        cell = by_region[R]
        pass_jobs = [g["job"] for g in cell["gates"] if g.get("code") == 200 and int(g.get("chars") or 0) > 0]
        cc = next((c for c in live if c["job"] in pass_jobs), live[0] if live else None)
        if not cc:
            continue
        jobs = [{"cred": cc, "region": R, "nonce": "OPR-%s-%s-c2a-%s" % (cc["job"], R[:6], os.urandom(3).hex())},
                {"cred": cc, "region": R, "nonce": "OPR-%s-%s-c2b-%s" % (cc["job"], R[:6], os.urandom(3).hex())}]
        caps = [x for x in barrier_fire(jobs, "CAP2_" + R) if x]
        rows.extend(caps)
        cell["cap2"] = {"n": len(caps),
                        "n200": sum(1 for x in caps if x.get("code") == 200),
                        "n429": sum(1 for x in caps if x.get("code") == 429),
                        "chars": sum(int(x.get("chars") or 0) for x in caps),
                        "med_lat": (sorted(float(x.get("lat") or 0) for x in caps)[len(caps) // 2] if caps else None),
                        "rows": [{k: x.get(k) for k in ("job", "code", "chars", "lat", "err_code", "err_msg")} for x in caps]}
        print("CAP2 %s n200=%d n429=%d" % (R, cell["cap2"]["n200"], cell["cap2"]["n429"]), flush=True)
        time.sleep(FIRE_GAP)

    # verdict
    n_sts = sum(1 for j in summary["s0"] if summary["s0"][j].get("match"))
    n_newreg = len(accepted)
    cells = set()
    for r in rows:
        if r.get("stage", "").startswith(("NEW_", "SUP_", "SUPF_")) and r.get("code") == 200 and int(r.get("chars") or 0) > 0:
            stage = r["stage"]
            if stage.startswith("NEW_"):
                kind = "opus_new"
            elif stage.startswith("SUP_"):
                kind = "opus_sup"
            else:
                kind = "fable"
            cells.add("%s|%s|%s" % (r["region"], r["acct"], "fable" if kind == "fable" else "opus"))
    n_cell = len(cells)
    op_rows = [r for r in rows if r.get("stage") not in (None, "S0")]
    n429 = sum(1 for r in op_rows if r.get("code") == 429)
    fired = sum(1 for r in op_rows if r.get("code") not in (-1,))
    p429 = round(100.0 * n429 / fired, 2) if fired else 0.0
    summary["verdict"] = "OPREG_%d_%d_%d_%s" % (n_sts, n_newreg, n_cell, p429)
    summary["agg"] = {"all": agg(rows), "per_region": {R: agg([r for r in rows if r.get("region") == R]) for R in REGIONS_NEW}}
    summary["n_fired"] = FIRED[0]
    summary["generated"] = utc()
    summary["wall_s"] = round(time.time() - T0, 1)
    return rows, summary


def write_out(rows, summary, final_name):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), indent=1)
    json.dump(summary, open(os.path.join(OUT, final_name), "w"), indent=1)
    print(json.dumps({k: summary.get(k) for k in ("verdict", "n_fired", "wall_s")}, indent=1))
    # compact region table to log
    for x in summary.get("regions", []):
        print("REGION %-14s accepted=%s gates=%s" % (
            x["region"], x["accepted"],
            ",".join("%s:%s/%s" % (g["job"], g["code"], g.get("chars")) for g in x["gates"])), flush=True)


def main():
    creds = load_creds()
    print("CREDS_OK n=%d jobs=%s" % (len(creds), ",".join(c["job"] for c in creds)))
    if MODE != "sweep":
        raise SystemExit("unknown mode %s" % MODE)
    try:
        rows, summary = mode_sweep(creds)
        write_out(rows, summary, "FINAL_%s.json" % TAG)
    except Exception as e:  # noqa
        os.makedirs(OUT, exist_ok=True)
        json.dump({"tag": TAG, "intent": INTENT, "error": repr(e)[:800],
                   "tb": traceback.format_exc()[-1500:]},
                  open(os.path.join(OUT, "summary.json"), "w"), indent=1)
        print("FATAL", repr(e))
        raise


if __name__ == "__main__":
    main()
