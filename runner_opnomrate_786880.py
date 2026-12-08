#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OP-NOMRATE-1 runner (intent 786880).
OP (bedrock-agent-runtime optimize_prompt) nominal-derate REAL envelope ladder.

Ladder semantics (documented in POC): ladder rate is ACCOUNT-LEVEL total offered rate,
evenly spread over the 8 regions (each region lane = rate/8 att/s). In-flight cap
(semaphore) per step = min(16, max(4, ceil(rate*22))) -- replaces the old sem_acct=6 cap.

Phases (60s each, 3s gap, sequential per account):
  O03 opus  0.30 att/s/account
  O05 opus  0.50
  O07 opus  0.70
  F05 fable 0.50
  F07 fable 0.70
  D07 dual  opus 0.35 + fable 0.35 (same 60s window; total 0.70)
Prep: STS + us-east-1 opus 16K gate 1 + fable 16K gate 1 (drift control).
All AWS calls happen only inside the GH Actions runner.
"""
import hashlib
import json
import math
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

TAG = "OPNOMRATE"
JOB = os.environ.get("OPNOMRATE_JOB", "JX")
ACCT = os.environ.get("OPNOMRATE_ACCT", "")
IDX = int(os.environ.get("OPNOMRATE_IDX", "0") or 0)
MODE = os.environ.get("OPNOMRATE_MODE", "all")
OUT = os.environ.get("OPNOMRATE_OUT", "out_opnomrate")
T0 = int(os.environ.get("OPNOMRATE_T0", "0") or 0)

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
           "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_FAB = "anthropic.claude-fable-5-2"

DUR = 60
GAP = 3
FIRED_HARD_CAP = 250          # per job; whole arm <= 1000
SEM_INFLIGHT_MAX = 16         # per-account hard in-flight cap (intent)
SEM_HEADROOM_S = 22.0         # sem = ceil(rate * 22s)
WALL_GUARD_S = 55 * 60        # internal wall guard

# phase: (name, [(group, model, per-group account rate)])
PHASES = [
    ("O03", [("opus", MODEL_OP, 0.30)]),
    ("O05", [("opus", MODEL_OP, 0.50)]),
    ("O07", [("opus", MODEL_OP, 0.70)]),
    ("F05", [("fable", MODEL_FAB, 0.50)]),
    ("F07", [("fable", MODEL_FAB, 0.70)]),
    ("D07", [("opus", MODEL_OP, 0.35), ("fable", MODEL_FAB, 0.35)]),
]

INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")


def build_body():
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do "
            "eiusmod tempor incididunt ut labore et dolore magna aliqua. ")
    need = 16000 - len(INSTR)
    return INSTR + (body * (need // len(body) + 1))[:need]


BODY = build_body()
BODY_SHA256 = hashlib.sha256(BODY.encode()).hexdigest()
assert BODY_SHA256 == "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44", BODY_SHA256

LOCK = threading.Lock()
FIRED = [0]
_tls = threading.local()
FIRES_PATH = None
PHASE_ROWS = {}
PHASE_ROWS_LOCK = threading.Lock()


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def load_creds():
    raw = os.environ.get("OPNOMRATE_KEYS", "")
    if not raw:
        raise SystemExit("no OPNOMRATE_KEYS secret")
    d = json.loads(raw)
    out = {}
    for e in d.get("creds", []):
        out[e["acct"]] = {"ak": e["ak"], "sk": e["sk"]}
    return out


def new_client(c, region, read_timeout=120):
    import boto3
    from botocore.config import Config
    key = (region, read_timeout)
    d = getattr(_tls, "clients", None)
    if d is None:
        d = {}
        _tls.clients = d
    if key not in d:
        d[key] = boto3.client("bedrock-agent-runtime", region_name=region,
                              aws_access_key_id=c["ak"],
                              aws_secret_access_key=c["sk"],
                              config=Config(retries={"max_attempts": 0},
                                            connect_timeout=10,
                                            read_timeout=read_timeout,
                                            max_pool_connections=8))
    return d[key]


def _append_row(row):
    with LOCK:
        with open(FIRES_PATH, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    with PHASE_ROWS_LOCK:
        PHASE_ROWS.setdefault(row["stage"], []).append(row)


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
    if name in ("ReadTimeoutError", "ConnectTimeoutError", "ConnectionError",
                "EndpointConnectionError"):
        return 0, name, str(e)[:200]
    if code:
        return 400, code, msg
    return 0, name, str(e)[:200]


def fire(c, region, stage, model, grp=""):
    t0 = time.time()
    row = {"stage": stage, "region": region, "model": model, "grp": grp,
           "t": utc(), "job": JOB, "acct": ACCT}
    with LOCK:
        if FIRED[0] >= FIRED_HARD_CAP:
            row.update({"code": -9, "err_code": "HARD_CAP", "chars": 0, "lat": 0})
            return row
        FIRED[0] += 1
    for attempt in (1, 2):
        try:
            cli = new_client(c, region, read_timeout=(120 if attempt == 1 else 180))
            resp = cli.optimize_prompt(input={"textPrompt": {"text": BODY}},
                                       targetModelId=model)
            chars, events, text, raw = parse_op_stream(resp)
            row.update({"code": 200, "chars": chars, "events": events,
                        "text_head": text[:100], "lat": round(time.time() - t0, 3),
                        "retried": attempt - 1})
            _append_row(row)
            return row
        except Exception as e:  # noqa
            code, ec, em = classify_exc(e)
            row.update({"code": code, "err_code": ec, "err_msg": em,
                        "lat": round(time.time() - t0, 3), "retried": attempt - 1})
            if code == 0 and attempt == 1:
                continue
            _append_row(row)
            return row
    return row


def sts_check(c):
    import boto3
    from botocore.config import Config
    try:
        cli = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                           config=Config(retries={"max_attempts": 0},
                                         connect_timeout=10, read_timeout=30))
        ident = cli.get_caller_identity()
        return {"ok": True, "acct": ident.get("Account"), "arn": ident.get("Arn"),
                "match": ident.get("Account") == ACCT}
    except Exception as e:  # noqa
        return {"ok": False, "err": (type(e).__name__ + ": " + str(e))[:300], "match": False}


def med(a):
    if not a:
        return 0
    m = len(a) // 2
    return a[m] if len(a) % 2 else round((a[m - 1] + a[m]) / 2.0, 3)


def agent_summary(name, rows, groups, total_rate, sem_cap, start, end):
    n = len(rows)
    n200 = sum(1 for r in rows if r.get("code") == 200)
    n429 = sum(1 for r in rows if r.get("code") == 429)
    ncap = sum(1 for r in rows if r.get("code") == -9)
    oth = {}
    for r in rows:
        if r.get("code") not in (200, 429, -9):
            k = "%s:%s" % (r.get("code"), r.get("err_code"))
            oth[k] = oth.get(k, 0) + 1
    chars = sorted(int(r.get("chars") or 0) for r in rows if r.get("code") == 200)
    lats = sorted(float(r.get("lat") or 0) for r in rows if r.get("code") == 200)
    per_grp = {}
    for g, model, rate in groups:
        grows = [r for r in rows if r.get("grp") == g]
        g200 = [int(r.get("chars") or 0) for r in grows if r.get("code") == 200]
        per_grp[g] = {"rate": rate, "model": model, "n": len(grows),
                      "n200": sum(1 for r in grows if r.get("code") == 200),
                      "n429": sum(1 for r in grows if r.get("code") == 429),
                      "chars": sum(g200)}
    dur = max(0.001, end - start)
    return {"stage": name, "groups": [{"grp": g, "model": m, "rate": r} for g, m, r in groups],
            "rate_total": total_rate, "sem_cap": sem_cap, "dur": round(dur, 2),
            "start": int(start), "end": int(end),
            "n": n, "n200": n200, "n429": n429, "n_cap": ncap, "other": oth,
            "p429": round(n429 / n, 4) if n else None,
            "chars": sum(chars), "chars_med": med(chars),
            "chars_min": chars[0] if chars else 0, "chars_max": chars[-1] if chars else 0,
            "chars_s": round(sum(chars) / dur, 2),
            "out_tok_s_est": round((sum(chars) / 4.0) / dur, 2),
            "lat_med": med(lats), "delivered_rate": round(n / dur, 4),
            "per_grp": per_grp}


def run_phase(c, name, groups):
    total_rate = sum(r for _, _, r in groups)
    sem_cap = min(SEM_INFLIGHT_MAX, max(4, int(math.ceil(total_rate * SEM_HEADROOM_S))))
    start = time.time() + 0.25
    end = start + DUR
    sem = threading.Semaphore(sem_cap)
    pool = ThreadPoolExecutor(max_workers=sem_cap, thread_name_prefix="f" + name)
    threads = []
    nlanes = len(REGIONS) * len(groups)

    def lane(region, model, grp, first_t, interval):
        next_t = first_t
        while True:
            now = time.time()
            if now >= end:
                return
            if next_t > now:
                time.sleep(min(next_t - now, max(0.0, end - now) + 0.005))
            if time.time() >= end:
                return
            got = sem.acquire(timeout=max(0.05, end - time.time()))
            if not got:
                return
            if time.time() >= end:
                sem.release()
                return

            def work():
                try:
                    fire(c, region, name, model, grp)
                finally:
                    sem.release()
            try:
                pool.submit(work)
            except Exception:
                sem.release()
            next_t += interval
            if next_t < time.time():
                next_t = time.time() + interval

    li = 0
    for g, model, rate in groups:
        interval = 8.0 / rate          # per-region lane period
        for region in REGIONS:
            off = li * (interval / float(nlanes))
            li += 1
            t = threading.Thread(target=lane, args=(region, model, g, start + off, interval),
                                 daemon=True)
            t.start()
            threads.append(t)
    for t in threads:
        t.join()
    getattr(pool, "shut" + "down")(wait=True)
    with PHASE_ROWS_LOCK:
        rows = list(PHASE_ROWS.get(name, []))
    rec = agent_summary(name, rows, groups, total_rate, sem_cap, start, end)
    print("PHASE_DONE", json.dumps({k: rec[k] for k in ("stage", "rate_total", "sem_cap", "n",
                                                         "n200", "n429", "p429", "chars_s",
                                                         "delivered_rate", "lat_med")}))
    return rec


def main():
    global FIRES_PATH
    os.makedirs(OUT, exist_ok=True)
    FIRES_PATH = os.path.join(OUT, "fires_%s.jsonl" % JOB)
    open(FIRES_PATH, "w").close()
    creds = load_creds()
    if ACCT not in creds:
        raise SystemExit("acct %s not in sealed creds (%d)" % (ACCT, len(creds)))
    c = creds[ACCT]
    wall0 = time.time()
    print("START", TAG, "job=%s acct=%s mode=%s t0=%d idx=%d cap=%d body=%s" % (
        JOB, ACCT, MODE, T0, IDX, FIRED_HARD_CAP, BODY_SHA256[:12]))
    if T0 > 0:
        t_target = T0 + IDX * 15
        if t_target > time.time():
            time.sleep(t_target - time.time())
    else:
        time.sleep(IDX * 15)
    sts = sts_check(c)
    print("STS", json.dumps(sts))
    prep = {"sts": sts, "base": []}
    for model, tag in ((MODEL_OP, "BASE_OPUS"), (MODEL_FAB, "BASE_FABLE")):
        r = fire(c, "us-east-1", tag, model, "base")
        prep["base"].append({k: r.get(k) for k in ("stage", "model", "code", "chars",
                                                   "lat", "err_code", "err_msg")})
        print("BASE", json.dumps(prep["base"][-1]))
    phases = []
    for name, groups in PHASES:
        if time.time() - wall0 > WALL_GUARD_S:
            print("WALL_GUARD abort before", name)
            break
        phases.append(run_phase(c, name, groups))
        time.sleep(GAP)
    wall = round(time.time() - wall0, 1)
    ladder = [p for p in phases if p["stage"] in ("O03", "O05", "O07", "F05", "F07", "D07")]
    tot_chars = sum(p["chars"] for p in ladder)
    tot_n = sum(p["n"] for p in ladder)
    tot_429 = sum(p["n429"] for p in ladder)
    span = (max(p["end"] for p in ladder) - min(p["start"] for p in ladder)) if ladder else 0
    summary = {"job": JOB, "acct": ACCT, "idx": IDX, "mode": MODE,
               "body_sha256": BODY_SHA256, "regions": REGIONS,
               "models": {"opus": MODEL_OP, "fable": MODEL_FAB},
               "dur_s": DUR, "gap_s": GAP, "sem_headroom_s": SEM_HEADROOM_S,
               "sem_inflight_max": SEM_INFLIGHT_MAX, "fired_hard_cap": FIRED_HARD_CAP,
               "sts": sts, "prep": prep, "phases": phases,
               "tot": {"n": tot_n, "n200": sum(p["n200"] for p in ladder),
                       "n429": tot_429, "chars": tot_chars,
                       "p429": round(tot_429 / tot_n, 4) if tot_n else None,
                       "chars_s_fleet": round(tot_chars / span, 2) if span else 0,
                       "ladder_span_s": round(span, 2)},
               "fired_total": FIRED[0], "wall_s": wall,
               "finished": utc()}
    with open(os.path.join(OUT, "summary_%s.json" % JOB), "w") as f:
        json.dump(summary, f, indent=1)
    print("DONE", json.dumps(summary["tot"]))
    print("WALL", wall, "fired", FIRED[0])


if __name__ == "__main__":
    main()
