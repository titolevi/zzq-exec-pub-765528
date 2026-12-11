#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""DAYBURN3 SEG3 full-rate runner (intent 799523, branch dayburn3/799523).

Purpose
-------
DAYBURN SEG1 (run 48542624484, intent 798317) ran the correct 7x8 @0.8125
att/s/region geometry for 19,800 s but DELIVERED only 0.5432 att/s/region
(9.55% of the 5.6875 nominal, agg 71,836.1 chars/s) because its runner fired
synchronously per region lane: every optimize_prompt call blocks the lane for
the full EventStream (~16.6 s), so lane rate = 1/16.6 s = 0.06 att/s/region.
FLEETSTFR-LONG (run 48516029349, 7 units x 8 regions, 7,200 s) fixed exactly
this defect with a pacing-lane + bounded-worker-pool engine and DELIVERED
5.6559/5.6875 att/s/region = 99.44% (agg 612,603.7 chars/s).

SEG3 = re-run the 19,800 s day-scale burn with the FLEETSTFR engine
(dayburn SEG3 arm), same 7 proven SEG1 accounts, same 8-region geometry:
  * per-account job (matrix), 8 region pacing lanes at 0.8125 att/s each
  * every lane fire is submitted to a bounded worker pool (MAX_INFLIGHT), so
    in-flight = rate x latency (~110 at 16.6s latency), not 1
  * 429 -> that region backs off 2 s, burn continues (no stop)
  * per-10s bucket per region: chars / n_att / n200 / n429 / first429 dt
  * 403 -> ABORT (auth-plane change), dump and exit 3
  * watchdog at WALL_S: dump summary with aborted=WALL and exit 7

DELIVERY_ENGINE: WORKER_POOL_V1 (pacing lanes -> bounded inflight pool)
POOL_MARKER: DAYBURN3_POOL_V1

All AWS calls happen inside the GitHub Actions runner (environment opscale).
Artifacts: summary.json / buckets.jsonl (per region x 10s bucket) /
fires_429.jsonl / run.log
"""
POOL_MARKER = "DAYBURN3_POOL_V1"

import hashlib
import json
import os
import queue
import random
import sys
import threading
import time

MODEL_OPUS = "anthropic.claude-opus-5-5"
REG8 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
        "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]

INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(INSTR)
BODY = INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
BODY_SHA = hashlib.sha256(BODY.encode("utf-8")).hexdigest()
assert len(BODY) == 16000, len(BODY)
assert BODY_SHA == "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44", BODY_SHA


def env(k, d=None):
    v = os.environ.get(k)
    return v if v is not None and v != "" else d


TAG = env("DAYBURN3_TAG", "")
ACCT = env("DAYBURN3_ACCT", "")
OUT = env("DAYBURN3_OUT", "dayburn3_out")
DUR_S = int(env("DAYBURN3_DUR", "19800"))
MODE = env("DAYBURN3_MODE", "short" if DUR_S <= 600 else "long")
RATE_PER_REGION = float(env("DAYBURN3_RATE", "0.8125"))
TOTAL_RATE = RATE_PER_REGION * len(REG8)
BACKOFF_S = float(env("DAYBURN3_BACKOFF", "2"))
DRAIN_WAIT = float(env("DAYBURN3_DRAIN", "90"))
GATE_RETRY = int(env("DAYBURN3_GATE_RETRY", "6"))
GATE_RETRY_WAIT = float(env("DAYBURN3_GATE_RETRY_WAIT", "60"))
SILENCE_UNTIL = int(env("DAYBURN3_SILENCE_UNTIL", "0"))
T0 = int(env("DAYBURN3_T0", "0"))
WALL_S = int(env("DAYBURN3_WALL", str(DUR_S + 500)))
MAX_INFLIGHT = int(env("DAYBURN3_INFLIGHT",
                       str(max(220, min(560, int(TOTAL_RATE * 60))))))
FIRED_CAP = int(env("DAYBURN3_CAP",
                    str(int(TOTAL_RATE * DUR_S * 1.5) + 1000)))

_LOCK = threading.Lock()
BUCKETS = {}          # (ri, bucket) -> [n_att, n200, n429, chars, first429_dt]
F429 = []
ERRS = []
STAT = {"fired": 0, "cap_hit": False, "submit_sat": 0, "nother": 0}
STAT["n_sat"] = 0
FIRST429 = {"t_epoch": None, "dt": None, "region": None}
REG_FIRST429 = {}
RECOVERY = {"first200_after_429_s": None}
ABORT = {"flag": False, "stage": None, "http": 0, "code": "", "err": "",
         "region": None, "t_epoch": None}
BURN_START = {"epoch": None}
T_BURN0_MONO = {"v": None}
DONE = {"flag": False}
BACKOFF = {}          # ri -> monotonic until
_Q = queue.Queue()
_INFLIGHT = threading.Semaphore(MAX_INFLIGHT)
_TLS = threading.local()


def log(msg):
    print("[%s] %s" % (time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), msg),
          flush=True)


def clip(s, n=300):
    s = str(s or "")
    return s if len(s) <= n else s[:n] + "..."


def mk_client(svc, region, read_timeout=90):
    import boto3
    from botocore.config import Config
    return boto3.client(
        svc, region_name=region,
        endpoint_url="https://%s.%s.amazonaws.com" % (svc, region),
        config=Config(retries={"max_attempts": 1, "mode": "standard"},
                      read_timeout=read_timeout, connect_timeout=10))


def client_for(region):
    d = getattr(_TLS, "clients", None)
    if d is None:
        d = {}
        _TLS.clients = d
    c = d.get(region)
    if c is None:
        c = mk_client("bedrock-agent-runtime", region, 90)
        d[region] = c
    return c


def err_info(e):
    info = {"http": 0, "code": "", "msg": clip(repr(e), 400)}
    try:
        meta = getattr(e, "response", None)
        if isinstance(meta, dict):
            info["http"] = int(meta.get("ResponseMetadata", {}).get(
                "HTTPStatusCode", 0) or 0)
            info["code"] = str(meta.get("Error", {}).get("Code", "") or "")
            info["msg"] = clip(meta.get("Error", {}).get("Message", "") or repr(e), 400)
    except Exception:
        pass
    return info


def _longest_str(ev, best):
    if isinstance(ev, str):
        if len(ev) > len(best[0]):
            return (ev,)
    elif isinstance(ev, dict):
        for v in ev.values():
            best = _longest_str(v, best)
    elif isinstance(ev, (list, tuple)):
        for v in ev:
            best = _longest_str(v, best)
    return best


def _iter_stream(stream):
    try:
        for ev in stream:
            yield ev, None
    except Exception as e:
        yield None, e


def rec_fire(ri, http, code, chars, err, t_epoch):
    global FIRST429
    bs = BURN_START["epoch"] or t_epoch
    b = int((t_epoch - bs) // 10.0)
    nb = int(DUR_S // 10.0)
    if b < 0:
        b = 0
    if b > nb:
        b = nb
    key = (ri, b)
    e = BUCKETS.get(key)
    if e is None:
        e = [0, 0, 0, 0, None]
        BUCKETS[key] = e
    e[0] += 1
    if http == 200:
        e[1] += 1
        e[3] += chars
        if FIRST429["t_epoch"] is not None and RECOVERY["first200_after_429_s"] is None:
            if t_epoch >= FIRST429["t_epoch"]:
                RECOVERY["first200_after_429_s"] = round(t_epoch - FIRST429["t_epoch"], 2)
    elif http == 429:
        e[2] += 1
        dt = round(t_epoch - bs, 2)
        if e[4] is None:
            e[4] = dt
        if ri not in REG_FIRST429:
            REG_FIRST429[ri] = {"region": REG8[ri], "dt": dt,
                                "t_epoch": round(t_epoch, 3), "err": clip(err, 160)}
        if FIRST429["t_epoch"] is None or t_epoch < FIRST429["t_epoch"]:
            FIRST429 = {"t_epoch": round(t_epoch, 3), "dt": dt, "region": REG8[ri]}
        if len(F429) < 20000:
            F429.append({"r": REG8[ri], "t_epoch": round(t_epoch, 3),
                         "dt": dt, "code": code, "err": clip(err, 200)})
    else:
        STAT["nother"] += 1
        if len(ERRS) < 40:
            ERRS.append({"r": REG8[ri], "http": http, "code": code,
                         "err": clip(err, 200), "t_epoch": round(t_epoch, 3)})


def op_fire(ri, t_epoch):
    region = REG8[ri]
    if STAT["fired"] >= FIRED_CAP:
        STAT["cap_hit"] = True
        return
    with _LOCK:
        STAT["fired"] += 1
    http, code, chars, err = 0, "", 0, ""
    for attempt in range(2):
        try:
            c = client_for(region)
            r = c.optimize_prompt(input={"textPrompt": {"text": BODY}},
                                  targetModelId=MODEL_OPUS)
            best = ("",)
            for ev, exc in _iter_stream(r.get("optimizedPrompt")):
                if exc is not None:
                    break
                if isinstance(ev, dict):
                    best = _longest_str(ev, best)
            chars = len(best[0])
            http, code = 200, ""
            break
        except Exception as e:
            info = err_info(e)
            http, code, err = info["http"], info["code"], info["msg"]
            if http == 0 and attempt == 0:
                time.sleep(0.3)
                continue
            break
    with _LOCK:
        rec_fire(ri, http, code, chars, err, t_epoch)
        if http == 429:
            BACKOFF[ri] = time.monotonic() + BACKOFF_S
        if http == 403 and not ABORT["flag"]:
            ABORT.update({"flag": True, "stage": "burn", "http": http,
                          "code": code, "err": clip(err, 600),
                          "region": region, "t_epoch": round(time.time(), 3)})


def worker():
    while True:
        fn = _Q.get()
        try:
            fn()
        except Exception:
            pass
        finally:
            _INFLIGHT.release()
            _Q.task_done()


def submit(ri):
    if not _INFLIGHT.acquire(timeout=1.0):
        with _LOCK:
            STAT["n_sat"] += 1
        return False
    _Q.put(lambda: op_fire(ri, time.time()))
    return True


def lane(ri, lane_rate, t_start, dur_s, backoff):
    interval = 1.0 / lane_rate
    rel = (ri * interval / 8.0) + random.random() * interval * 0.4
    while True:
        if ABORT["flag"] or DONE["flag"]:
            return
        if STAT["fired"] >= FIRED_CAP:
            STAT["cap_hit"] = True
            return
        now = time.monotonic()
        target = t_start + rel
        bk = backoff.get(ri, 0.0)
        if bk > target:
            target = bk
        if target > now:
            if target > t_start + dur_s:
                return
            time.sleep(min(target - now, 2.0))
            continue
        if now >= t_start + dur_s:
            return
        if not submit(ri):
            time.sleep(0.05)
            continue
        rel += interval


def run_burn():
    t_start = time.monotonic()
    t_start_epoch = time.time()
    BURN_START["epoch"] = t_start_epoch
    T_BURN0_MONO["v"] = t_start
    lane_rate = RATE_PER_REGION
    backoff = BACKOFF
    ths = []
    for ri in range(len(REG8)):
        t = threading.Thread(target=lane, args=(ri, lane_rate, t_start, DUR_S, backoff),
                             daemon=True)
        t.start()
        ths.append(t)
    while time.monotonic() < t_start + DUR_S:
        if ABORT["flag"]:
            break
        time.sleep(0.2)
    DONE["flag"] = True
    deadline = time.monotonic() + DRAIN_WAIT
    for t in ths:
        t.join(max(0.05, deadline - time.monotonic()))
    _Q.join()
    return t_start_epoch, time.time()


def _pct(vals, q):
    if not vals:
        return 0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round(q * (len(s) - 1)))))
    return round(s[idx], 1)


def burn_summary(burn_start_epoch, burn_end_epoch):
    nb = int(DUR_S // 10.0)
    per_region = {}
    agg = {}
    for (ri, b), e in BUCKETS.items():
        if b > nb:
            continue
        region = REG8[ri]
        pr = per_region.setdefault(region, {"n": 0, "n200": 0, "n429": 0, "chars": 0})
        pr["n"] += e[0]
        pr["n200"] += e[1]
        pr["n429"] += e[2]
        pr["chars"] += e[3]
        a = agg.setdefault(b, [0, 0, 0, 0])
        a[0] += e[0]
        a[1] += e[1]
        a[2] += e[2]
        a[3] += e[3]
    n = sum(v["n"] for v in per_region.values())
    n200 = sum(v["n200"] for v in per_region.values())
    n429 = sum(v["n429"] for v in per_region.values())
    chars = sum(v["chars"] for v in per_region.values())
    span = max(0.001, burn_end_epoch - burn_start_epoch)
    rates = [agg[b][3] / 10.0 for b in agg if agg[b][0] > 0]
    wins = []
    for wi in range(0, max(1, nb // 90 + 1)):
        ch = 0
        n2 = 0
        n4 = 0
        for b in range(wi * 90, (wi + 1) * 90):
            a = agg.get(b)
            if a:
                ch += a[3]
                n2 += a[1]
                n4 += a[2]
        wdur = min(900.0, max(0.0, float(DUR_S) - wi * 900.0))
        wins.append({"w": wi, "win_s": round(wdur, 1), "chars": ch, "n200": n2,
                     "n429": n4,
                     "chr_s": round(ch / wdur, 1) if wdur > 0 else 0})
    tail = {"n200": 0, "n429": 0, "chars": 0}
    for b in range(max(0, nb - 30), nb + 1):
        a = agg.get(b)
        if a:
            tail["n200"] += a[1]
            tail["n429"] += a[2]
            tail["chars"] += a[3]
    per_region_out = {}
    for region, v in per_region.items():
        per_region_out[region] = v
    for ri, f4 in REG_FIRST429.items():
        r = REG8[ri]
        per_region_out.setdefault(r, {"n": 0, "n200": 0, "n429": 0, "chars": 0})
        per_region_out[r]["first429"] = f4
    delivered = round(n200 / max(1.0, float(DUR_S)) / len(REG8), 4)
    return {
        "n": n, "n200": n200, "n429": n429,
        "nother": STAT["nother"],
        "chars": chars, "span_s": round(span, 2),
        "eff_dur_s": float(DUR_S), "dur_s": float(DUR_S),
        "rate_span_chars_s": round(chars / span, 1),
        "rate_fire_chars_s": round(chars / max(1.0, float(DUR_S)), 1),
        "chr_s_median_bucket": _pct(rates, 0.5),
        "chr_s_p90_bucket": _pct(rates, 0.9),
        "n_buckets": len(rates),
        "att_s_per_region_delivered": delivered,
        "att_s_per_region_nominal": round(TOTAL_RATE, 4),
        "delivery_ratio": round(delivered / TOTAL_RATE, 4) if TOTAL_RATE else 0,
        "submit_saturated": STAT["n_sat"],
        "windows15": wins,
        "tail300": tail,
        "per_region": per_region_out,
        "first429": ({"dt": FIRST429["dt"], "region": FIRST429["region"],
                      "t_epoch": FIRST429["t_epoch"]} if FIRST429["t_epoch"] else None),
        "recovery": dict(RECOVERY),
        "cap_hit": STAT["cap_hit"],
    }


def dump_buckets():
    with open(os.path.join(OUT, "buckets.jsonl"), "w") as f:
        for (ri, b), e in sorted(BUCKETS.items(), key=lambda kv: (kv[0][0], kv[0][1])):
            row = {"r": REG8[ri], "ri": ri, "b": b, "n": e[0], "n200": e[1],
                   "n429": e[2], "c": e[3]}
            if e[4] is not None:
                row["f"] = e[4]
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def dump_f429():
    with open(os.path.join(OUT, "fires_429.jsonl"), "w") as f:
        for r in F429:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")


def dump_summary(summary):
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)


def load_creds():
    raw = env("DAYBURN3_KEYS", "")
    data = json.loads(raw)
    for c in data.get("creds", []):
        if c.get("tag") == TAG:
            return c
    raise SystemExit("NO_CREDS for tag %s" % TAG)


def wait_silence():
    if not SILENCE_UNTIL:
        return True
    lim = time.time() + max(60, WALL_S)
    while time.time() < SILENCE_UNTIL:
        if time.time() > lim:
            return False
        remain = SILENCE_UNTIL - time.time()
        log("silence wait remain=%.1fs (until %s)" % (
            remain, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(SILENCE_UNTIL))))
        time.sleep(min(30.0, max(0.5, remain)))
    return True


def main():
    os.makedirs(OUT, exist_ok=True)
    summary = {
        "tag": TAG, "acct": ACCT, "role": "burn", "model": MODEL_OPUS,
        "body_sha256": BODY_SHA, "body_len": len(BODY),
        "geometry": {"regions": REG8, "rate_per_region": RATE_PER_REGION,
                     "rate_total": TOTAL_RATE, "dur_s": DUR_S, "mode": MODE,
                     "model": MODEL_OPUS, "backoff_s": BACKOFF_S,
                     "max_inflight": MAX_INFLIGHT, "drain_s": DRAIN_WAIT,
                     "fired_cap": FIRED_CAP, "wall_s": WALL_S},
        "t0": T0, "silence_until": SILENCE_UNTIL,
        "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "aborted": None, "sts": None, "gates": {},
    }

    def _wall():
        time.sleep(max(1, WALL_S))
        if not DONE["flag"]:
            ABORT.update({"flag": True, "stage": "wall", "http": 0,
                          "err": "WALL_S=%d exceeded" % WALL_S})
            try:
                summary["aborted"] = "WALL"
                dump_buckets()
                dump_f429()
                dump_summary(summary)
            finally:
                os._exit(7)

    threading.Thread(target=_wall, daemon=True).start()

    cred = load_creds()
    os.environ["AWS_ACCESS_KEY_ID"] = cred["ak"]
    os.environ["AWS_SECRET_ACCESS_KEY"] = cred["sk"]
    os.environ.pop("AWS_SESSION_TOKEN", None)
    log("runner start tag=%s acct=%s mode=%s dur=%ss rate=%.4f/region inflight=%d" % (
        TAG, ACCT, MODE, DUR_S, RATE_PER_REGION, MAX_INFLIGHT))

    # ---- STS identity ----
    sts_ok = False
    sts_info = None
    for i in range(6):
        try:
            c = mk_client("sts", "us-east-1", 30)
            ident = c.get_caller_identity()
            arn = ident.get("Arn", "")
            real = ident.get("Account", "")
            sts_info = {"arn": arn, "acct": real, "match": (real == ACCT)}
            sts_ok = bool(real == ACCT)
            break
        except Exception as e:
            sts_info = {"error": clip(repr(e), 300), "attempt": i}
            if i < 5:
                time.sleep(20)
    summary["sts"] = sts_info
    if not sts_ok:
        summary["aborted"] = "STS_MISMATCH"
        dump_summary(summary)
        log("ABORT STS_MISMATCH %s" % json.dumps(sts_info)[:400])
        return 3
    log("STS ok %s" % json.dumps(sts_info))

    # ---- silence gate ----
    if not wait_silence():
        summary["aborted"] = "WALL_BEFORE_SILENCE"
        summary["silence_until_eff"] = SILENCE_UNTIL
        dump_summary(summary)
        log("ABORT WALL_BEFORE_SILENCE until=%d" % SILENCE_UNTIL)
        return 4

    # ---- OP gate (16K canonical body, bounded 6x60s) ----
    gate = {"ok": False, "attempts": []}
    try:
        g = mk_client("bedrock-agent-runtime", "us-east-1", 90)
        for i in range(GATE_RETRY):
            t0 = time.time()
            try:
                r = g.optimize_prompt(input={"textPrompt": {"text": BODY}},
                                      targetModelId=MODEL_OPUS)
                best = ("",)
                for ev, exc in _iter_stream(r.get("optimizedPrompt")):
                    if exc is not None:
                        break
                    if isinstance(ev, dict):
                        best = _longest_str(ev, best)
                gate["attempts"].append({"attempt": i, "http": 200,
                                         "chars": len(best[0]),
                                         "dt_s": round(time.time() - t0, 2)})
                gate["ok"] = True
                break
            except Exception as e:
                info = err_info(e)
                gate["attempts"].append({"attempt": i, "http": info["http"],
                                         "code": info["code"],
                                         "err": clip(info["msg"], 200),
                                         "dt_s": round(time.time() - t0, 2)})
                if info["http"] == 429 and i < GATE_RETRY - 1:
                    time.sleep(GATE_RETRY_WAIT)
                    continue
                break
    except Exception as e:
        gate["error"] = clip(repr(e), 300)
    summary["gates"]["op_gate"] = gate
    if not gate["ok"]:
        summary["aborted"] = "GATE_FAILED"
        dump_summary(summary)
        log("ABORT GATE_FAILED %s" % json.dumps(gate)[:500])
        return 5
    log("gate ok chars=%d" % gate["attempts"][-1].get("chars", 0))

    # ---- worker pool ----
    for _ in range(MAX_INFLIGHT):
        threading.Thread(target=worker, daemon=True).start()

    # ---- burn ----
    log("BURN start dur=%ss" % DUR_S)
    b0, b1 = run_burn()
    summary["burn"] = burn_summary(b0, b1)
    summary["finished_utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    if ABORT["flag"]:
        summary["aborted"] = "AWS_403" if ABORT.get("http") == 403 else str(ABORT.get("stage"))
        summary["abort_detail"] = {k: ABORT[k] for k in
                                   ("stage", "http", "code", "err", "region", "t_epoch")}
    dump_buckets()
    dump_f429()
    dump_summary(summary)
    log("BURN done n=%d n200=%d n429=%d chars=%d delivered=%.4f att/s/region" % (
        summary["burn"]["n"], summary["burn"]["n200"], summary["burn"]["n429"],
        summary["burn"]["chars"], summary["burn"]["att_s_per_region_delivered"]))
    if ABORT["flag"] and ABORT.get("http") == 403:
        return 6
    return 0


if __name__ == "__main__":
    sys.exit(main())
