#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OP-RATE-KNEE-1 runner (intent 787238).
OP (bedrock-agent-runtime optimize_prompt) real knee C** upshift stress.

Ladder semantics: rate is ACCOUNT-LEVEL total offered rate, evenly spread over the
8 regions (each region lane = rate/8 att/s). In-flight cap (semaphore) per step =
min(32, max(4, ceil(rate*22))) -- intent raised the cap to 32 so high tiers are
not sem-bound (0.7-tier proof used sem=min(16,ceil(rate*22))).

Phases (45s each, 3s gap, sequential per account):
  O10 opus  1.0 att/s/account   (unconditional)
  O14 opus  1.4                 (unconditional)
  O20 opus  2.0                 (unconditional)
  F10 fable 1.0                 (only if O10 held: p429<=2% and delivered>=0.85*nominal)
  F14 fable 1.4                 (only if O14 held: same criterion)
  D14 dual  opus 0.7 + fable 0.7 (same 45s window; total 1.4, unconditional)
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

TAG = "OPRATE"
JOB = os.environ.get("OPRATE_JOB", "JX")
ACCT = os.environ.get("OPRATE_ACCT", "")
IDX = int(os.environ.get("OPRATE_IDX", "0") or 0)
MODE = os.environ.get("OPRATE_MODE", "all")
OUT = os.environ.get("OPRATE_OUT", "out_oprate")
T0 = int(os.environ.get("OPRATE_T0", "0") or 0)

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
           "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_FAB = "anthropic.claude-fable-5-2"

DUR = 45
GAP = 3
FIRED_HARD_CAP = 450          # per job; whole arm 4*~371 <= 1800 (intent cap)
SEM_INFLIGHT_MAX = 32         # per-account hard in-flight cap (intent: raised to 32)
SEM_HEADROOM_S = 22.0         # sem = ceil(rate * 22s), capped at 32
WALL_GUARD_S = 55 * 60        # internal wall guard

# phase: (name, [(group, model, per-group account rate)])
PHASES = [
    ("O10", [("opus", MODEL_OP, 1.0)]),
    ("O14", [("opus", MODEL_OP, 1.4)]),
    ("O20", [("opus", MODEL_OP, 2.0)]),
    ("F10", [("fable", MODEL_FAB, 1.0)]),
    ("F14", [("fable", MODEL_FAB, 1.4)]),
    ("D14", [("opus", MODEL_OP, 0.7), ("fable", MODEL_FAB, 0.7)]),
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
    raw = os.environ.get("OPRATE_KEYS", "")
    if not raw:
        raise SystemExit("no OPRATE_KEYS secret")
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


def phase_ok(rec):
    """Tier held: p429<=2% AND delivered>=0.85*nominal (guards sem-bound inflation)."""
    if rec.get("n", 0) == 0:
        return False
    nominal = rec["rate_total"]
    return (rec["p429"] is not None and rec["p429"] <= 0.02
            and rec["delivered_rate"] >= 0.85 * nominal)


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
    print("START", TAG, "job=%s acct=%s mode=%s t0=%d idx=%d cap=%d semmax=%d dur=%d body=%s" % (
        JOB, ACCT, MODE, T0, IDX, FIRED_HARD_CAP, SEM_INFLIGHT_MAX, DUR, BODY_SHA256[:12]))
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
    by_name = {}
    cond = {}
    for name, groups in PHASES:
        if name in ("F10", "F14"):
            prereq = "O10" if name == "F10" else "O14"
            if not cond.get(prereq):
                print("SKIP", name, "prereq", prereq, "not held", json.dumps(cond.get(prereq + "_gate", {})))
                continue
        if time.time() - wall0 > WALL_GUARD_S:
            print("WALL_GUARD abort before", name)
            break
        rec = run_phase(c, name, groups)
        phases.append(rec)
        by_name[name] = rec
        if name in ("O10", "O14"):
            cond[name] = phase_ok(rec)
            cond[name + "_gate"] = {"p429": rec["p429"], "delivered": rec["delivered_rate"],
                                    "nominal": rec["rate_total"], "ok": cond[name]}
        time.sleep(GAP)
    wall = round(time.time() - wall0, 1)
    ladder = [p for p in phases if p["stage"] in ("O10", "O14", "O20", "F10", "F14", "D14")]
    tot_chars = sum(p["chars"] for p in ladder)
    tot_n = sum(p["n"] for p in ladder)
    tot_429 = sum(p["n429"] for p in ladder)
    span = (max(p["end"] for p in ladder) - min(p["start"] for p in ladder)) if ladder else 0
    summary = {"job": JOB, "acct": ACCT, "idx": IDX, "mode": MODE,
               "body_sha256": BODY_SHA256, "regions": REGIONS,
               "models": {"opus": MODEL_OP, "fable": MODEL_FAB},
               "dur_s": DUR, "gap_s": GAP, "sem_headroom_s": SEM_HEADROOM_S,
               "sem_inflight_max": SEM_INFLIGHT_MAX, "fired_hard_cap": FIRED_HARD_CAP,
               "sts": sts, "prep": prep, "phases": phases, "cond_gates": cond,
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
