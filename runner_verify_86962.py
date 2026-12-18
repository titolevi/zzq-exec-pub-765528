#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""verify finding 86962 / check 90202 / conv-90542 — minimal targeted replay.

POSTOUTAGE-3W: Bedrock OptimizePrompt region aggregate quota cap
  eu-west-1: 7 lanes x 0.8125 att/s -> 429 wave ~118s; 6-lane 60s retest clean
  eu-west-2: 7 lanes x 0.8125 att/s -> clean (original 300s; replay cap 180s)

Sequence: STS 7 main accounts -> gate 7x2 (snippet+marker) -> bad-SK control
          -> short 60s (14 lanes) -> cooldown 60s -> long 180s (14 lanes,
          per-lane stop-on-429) -> cooldown 60s -> retest6 eu-west-1 60s.

All AWS calls inside this GH runner only. Platform side: zero AWS direct.
"""
import hashlib
import json
import os
import queue
import threading
import time

import boto3
from botocore.config import Config as BCfg

REGIONS = ["eu-west-1", "eu-west-2"]
MAIN = ["C004", "X01", "A_A04", "J20", "X15", "X21", "X_X10"]
BACKUP = ["X_X11", "X_X23", "X_X25", "X_X32", "X_X33", "A_A02", "Q_Q01"]
ORDER = MAIN + BACKUP
MODEL = "anthropic.claude-opus-5-5"
RATE = 0.8125
SHORT_S = float(os.environ.get("VF_SHORT_S", "60") or 60)
LONG_S = float(os.environ.get("VF_LONG_S", "180") or 180)
RETEST_S = float(os.environ.get("VF_RETEST_S", "60") or 60)
RETEST_LANES = 6
COOLDOWN_S = float(os.environ.get("VF_COOLDOWN_S", "60") or 60)
DRAIN_CAP_S = 120.0
FIRE_CAP = int(os.environ.get("VF_FIRE_CAP", "4200") or 4200)
WALL_LIMIT = float(os.environ.get("VF_WALL_S", "900") or 900)
OUT = os.environ.get("VF_OUT", "out")

_INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
          "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(_INSTR)
BODY = _INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
BODY_SHA = hashlib.sha256(BODY.encode()).hexdigest()
BODY_ACK = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
MARKER = "ZZQOPBILLAMP2"

START = time.time()
LOCK = threading.RLock()
ROWS = []
CLIENTS = {}
WORKERS = {}
FIRED = {"n": 0}


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ",
                         time.gmtime(ts if ts is not None else time.time()))


def clip(s, n=300):
    return (s or "")[:n]


def wall_left():
    return WALL_LIMIT - (time.time() - START)


def _sleep_until(target):
    while time.time() < target and wall_left() > 0:
        time.sleep(min(5.0, max(0.05, target - time.time())))


def take_fire():
    with LOCK:
        if FIRED["n"] >= FIRE_CAP:
            return False
        FIRED["n"] += 1
        return True


def err_info(e):
    http, code, msg = 0, "", ""
    resp = getattr(e, "response", None)
    if isinstance(resp, dict):
        sc = resp.get("ResponseMetadata") or {}
        http = int(sc.get("HTTPStatusCode") or 0)
        er = resp.get("Error") or {}
        code = str(er.get("Code") or "")
        msg = str(er.get("Message") or "")
    if not code:
        code = type(e).__name__
        msg = msg or str(e)
    return {"http": http, "code": code, "msg": clip(msg, 300)}


def _iter_stream(stream):
    try:
        for ev in stream:
            yield ev, None
    except Exception as e:  # noqa: BLE001
        yield None, e


def _longest_str(obj, best):
    if isinstance(obj, str):
        if len(obj) > len(best[0]):
            return (obj,)
    elif isinstance(obj, dict):
        for v in obj.values():
            best = _longest_str(v, best)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            best = _longest_str(v, best)
    return best


def build_clients(creds):
    for c in creds:
        for rg in REGIONS:
            CLIENTS[(c["tag"], rg)] = boto3.client(
                "bedrock-agent-runtime", region_name=rg,
                aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                config=BCfg(retries={"max_attempts": 1}, connect_timeout=15,
                            read_timeout=120, max_pool_connections=450))
        WORKERS[c["tag"]] = boto3.client(
            "sts", region_name="us-east-1",
            aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
            config=BCfg(retries={"max_attempts": 1}, connect_timeout=15,
                        read_timeout=30))


def sts_check(creds):
    out = {}

    def one(c):
        try:
            r = WORKERS[c["tag"]].get_caller_identity()
            acct = str(r.get("Account", ""))
            out[c["tag"]] = {"ok": True, "acct": acct, "arn": r.get("Arn", ""),
                             "match": acct == str(c.get("acct")),
                             "http": 200}
        except Exception as e:  # noqa: BLE001
            info = err_info(e)
            out[c["tag"]] = {"ok": False, "http": info["http"],
                             "code": info["code"], "err": info["msg"],
                             "match": False}

    ths = [threading.Thread(target=one, args=(c,), daemon=True) for c in creds]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=60)
    return out


def record(stage, tag, region, http, code, chars, lat, err, extra=None):
    row = {"stage": stage, "tag": tag, "region": region, "http": http,
           "code": code, "chars": chars, "lat_ms": lat, "err": clip(err, 300),
           "t_epoch": round(time.time(), 3)}
    if extra:
        row.update(extra)
    with LOCK:
        ROWS.append(row)
    return row


def op_fire(stage, tag, region, leg=None, snip=False):
    if not take_fire():
        return None
    t = time.time()
    http, code, chars, err, best_s = 0, "", 0, "", ""
    c = CLIENTS[(tag, region)]
    for attempt in range(2):
        try:
            resp = c.optimize_prompt(
                input={"textPrompt": {"text": BODY}}, targetModelId=MODEL)
            best = ("",)
            for ev, exc in _iter_stream(resp.get("optimizedPrompt")):
                if exc is not None:
                    raise exc
                if isinstance(ev, dict):
                    best = _longest_str(ev, best)
            best_s = best[0]
            chars = len(best_s)
            http, code, err = 200, "", ""
            break
        except Exception as e:  # noqa: BLE001
            info = err_info(e)
            http, code, err = info["http"], info["code"], info["msg"]
            if http == 0 and attempt == 0:
                time.sleep(0.3)
                continue
            break
    lat = int((time.time() - t) * 1000)
    if http == 429 and leg is not None:
        leg.on429()
    extra = {}
    if snip and http == 200:
        extra["snip"] = best_s[:200]
        extra["marker"] = MARKER in best_s
        extra["out_sha256"] = hashlib.sha256(best_s.encode()).hexdigest()
        extra["out_prefix_ok"] = best_s.strip() != ""
    return record(stage, tag, region, http, code, chars, lat, err, extra)


class Leg(object):
    def __init__(self, t_start):
        self.stopped = False
        self.first429_dt = None
        self.started = t_start

    def on429(self):
        with LOCK:
            if not self.stopped:
                self.stopped = True
                self.first429_dt = round(time.time() - self.started, 2)

    def wait_gate(self, deadline):
        return self.stopped

    def state(self):
        return {"stopped": self.stopped, "first429_dt": self.first429_dt}


class DaemonPool(object):
    def __init__(self, n):
        self.q = queue.Queue()
        self.active = 0
        self._lk = threading.Lock()
        self.nthreads = n
        for _ in range(n):
            threading.Thread(target=self._wrk, daemon=True).start()

    def _wrk(self):
        while True:
            try:
                item = self.q.get(timeout=3600)
            except Exception:  # noqa: BLE001
                continue
            if item is None:
                return
            fn, a = item
            try:
                fn(*a)
            except Exception:  # noqa: BLE001
                pass
            finally:
                with self._lk:
                    self.active -= 1

    def submit(self, fn, *a):
        with self._lk:
            self.active += 1
        self.q.put((fn, a))

    def drain(self, deadline, cap_s):
        end = min(deadline, time.time() + cap_s)
        while time.time() < end:
            with self._lk:
                if self.q.empty() and self.active == 0:
                    return True
            time.sleep(0.1)
        return False

    def stop(self):
        for _ in range(self.nthreads):
            self.q.put(None)


def _stat(rows, dur):
    n = len(rows)
    n200 = sum(1 for r in rows if r["http"] == 200)
    n429 = sum(1 for r in rows if r["http"] == 429)
    chars = sum(r["chars"] for r in rows if r["http"] == 200)
    codes = {}
    for r in rows:
        if r["http"] != 200:
            k = "%s:%s" % (r["http"], (r["code"] or "")[:60])
            codes[k] = codes.get(k, 0) + 1
    return {"n": n, "n200": n200, "n429": n429, "nother": n - n200 - n429,
            "chars": chars, "rate_fire_chars_s": round(chars / max(float(dur), 1e-9), 1),
            "codes": codes}


def _round(stage, lanes, dur_s):
    t_start = time.time()
    legs = {k: Leg(t_start) for k in lanes}
    total_rate = RATE * len(lanes)
    max_workers = max(64, min(1400, int(total_rate * 45) + 40))
    sems = threading.Semaphore(max_workers)
    pool = DaemonPool(max_workers)
    interval = 1.0 / RATE
    dur = float(dur_s)
    acq_fail = {"n": 0}

    def work(key, leg):
        try:
            op_fire(stage, key[0], key[1], leg)
        finally:
            sems.release()

    def lane(key, leg):
        rel = 0.0
        while rel < dur:
            tt = t_start + rel
            now = time.time()
            if tt > now:
                time.sleep(min(tt - now, 5.0))
            if time.time() >= t_start + dur:
                break
            if FIRED["n"] >= FIRE_CAP or not (time.time() < START + WALL_LIMIT):
                break
            if leg.wait_gate(t_start + dur):
                break
            remain = t_start + dur - time.time()
            got = sems.acquire(timeout=max(0.5, min(10.0, remain)))
            if not got:
                with LOCK:
                    acq_fail["n"] += 1
                rel += interval
                continue
            if FIRED["n"] >= FIRE_CAP or leg.wait_gate(t_start + dur):
                sems.release()
                break
            pool.submit(work, key, leg)
            rel += interval

    ths = [threading.Thread(target=lane, args=(k, legs[k]), daemon=True)
           for k in lanes]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=max(5.0, dur + 30.0))
    drained = pool.drain(START + WALL_LIMIT, DRAIN_CAP_S)
    pool.stop()

    with LOCK:
        rows = [r for r in ROWS if r.get("stage") == stage]
    span = round(time.time() - t_start, 2)
    per_lane = {}
    for (tag, rg) in lanes:
        rr = [r for r in rows if r["tag"] == tag and r["region"] == rg]
        st = _stat(rr, dur)
        lg = legs[(tag, rg)]
        st["leg"] = lg.state()
        per_lane["%s@%s" % (tag, rg)] = st
    per_region = {}
    for rg in sorted(set(x[1] for x in lanes)):
        rr = [r for r in rows if r["region"] == rg]
        tags = [t for (t, rg2) in lanes if rg2 == rg]
        l429 = [t for t in tags if per_lane["%s@%s" % (t, rg)]["n429"] > 0]
        st = _stat(rr, dur)
        st["n_lanes"] = len(tags)
        st["lanes429"] = l429
        f4 = [per_lane["%s@%s" % (t, rg)]["leg"]["first429_dt"] for t in tags
              if per_lane["%s@%s" % (t, rg)]["leg"].get("first429_dt") is not None]
        st["first429_dt"] = min(f4) if f4 else None
        per_region[rg] = st
    agg = _stat(rows, dur)
    agg["n_lane"] = len(lanes)
    agg["span_s"] = span
    agg["first429_dt"] = min(
        [v["leg"]["first429_dt"] for v in per_lane.values()
         if v["leg"].get("first429_dt") is not None] or [None])
    return {"stage": stage, "t_start": round(t_start, 3),
            "t_start_utc": iso(t_start), "dur_s": dur, "n_lane": len(lanes),
            "agg": agg, "per_lane": per_lane, "per_region": per_region,
            "drained": drained, "acquire_fail": acq_fail["n"],
            "permits": max_workers}


def gate_batch(pairs):
    out = {}

    def one(st, tag, rg):
        out[(tag, rg)] = op_fire(st, tag, rg, None, snip=True)

    ths = [threading.Thread(target=one, args=it, daemon=True) for it in pairs]
    for th in ths:
        th.start()
    for th in ths:
        th.join(timeout=150.0)
    return out


def main():
    os.makedirs(OUT, exist_ok=True)
    ks = json.loads(os.environ.get("POSTOUTAGE3W_KEYS", "{}") or "{}")
    cmap = {c["tag"]: c for c in ks.get("creds", [])}
    missing = [t for t in MAIN if t not in cmap]
    if missing:
        raise SystemExit("missing main creds: %s" % missing)
    creds_list = [cmap[t] for t in ORDER if t in cmap]

    summary = {
        "verify_finding": 86962, "check": 90202, "conv": "conv-90542",
        "run_id": os.environ.get("GITHUB_RUN_ID", ""),
        "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT", ""),
        "started_utc": iso(START), "body_sha256": BODY_SHA, "body_len": len(BODY),
        "body_ack": BODY_SHA == BODY_ACK, "model": MODEL, "rate": RATE,
        "regions": REGIONS, "short_s": SHORT_S, "long_s": LONG_S,
        "cooldown_s": COOLDOWN_S, "retest_s": RETEST_S,
        "retest_lanes": RETEST_LANES, "fire_cap": FIRE_CAP, "wall_limit_s": WALL_LIMIT,
    }
    print("### VERIFY_86962_90542 START body_sha=%s ack=%s" % (
        BODY_SHA[:12], summary["body_ack"]), flush=True)

    build_clients(creds_list)

    # S0 STS (7 main + backups)
    sts = sts_check(creds_list)
    n_main = sum(1 for t in MAIN if (sts.get(t) or {}).get("match"))
    n_all = sum(1 for t in ORDER if (sts.get(t) or {}).get("match"))
    summary["sts"] = {"n": len(sts), "n_match_main": n_main, "n_match_all": n_all,
                      "details": sts}
    active = [t for t in MAIN if (sts.get(t) or {}).get("match")]
    for b in BACKUP:
        if len(active) >= len(MAIN):
            break
        if (sts.get(b) or {}).get("match"):
            active.append(b)
            print("### BACKUP substituted: %s" % b, flush=True)
    summary["active"] = active
    summary["n_active"] = len(active)
    print("### STS n_match_main=%d/7 n_match_all=%d/14 active=%s" % (
        n_main, n_all, active), flush=True)
    if len(active) < len(MAIN):
        summary["aborted"] = "n_active<7"
        _dump(summary)
        return

    # S1 gate 7x2 (snippet + marker)
    gp = [(t, rg) for t in active for rg in REGIONS]
    res = gate_batch([("gate", t, rg) for (t, rg) in gp])
    gate = {}
    n200 = 0
    n_marker = 0
    for (t, rg) in gp:
        r = res.get((t, rg)) or {}
        ok = (r.get("http") == 200 and (r.get("chars") or 0) > 0)
        if ok:
            n200 += 1
        if r.get("marker"):
            n_marker += 1
        gate["%s@%s" % (t, rg)] = {
            "http": r.get("http"), "code": r.get("code") or "",
            "chars": r.get("chars") or 0, "lat_ms": r.get("lat_ms"),
            "marker": bool(r.get("marker")), "snip": clip(r.get("snip"), 160),
            "out_sha256": r.get("out_sha256", ""), "err": clip(r.get("err"), 160)}
    summary["gate"] = {"n": len(gp), "n200": n200, "marker": n_marker,
                       "matrix": gate}
    print("### GATE n200=%d/%d marker=%d" % (n200, len(gp), n_marker), flush=True)
    for k in ["C004@eu-west-1", "C004@eu-west-2"]:
        g = gate.get(k) or {}
        print("###  gate %s http=%s chars=%s lat=%s marker=%s snip=%r" % (
            k, g.get("http"), g.get("chars"), g.get("lat_ms"), g.get("marker"),
            (g.get("snip") or "")[:80]), flush=True)

    # S1b negative control: bad SK -> expect 4xx, not 200
    c0 = [c for c in creds_list if c["tag"] == active[0]][0]
    bad_cl = boto3.client(
        "bedrock-agent-runtime", region_name="eu-west-1",
        aws_access_key_id=c0["ak"], aws_secret_access_key="A" * 40,
        config=BCfg(retries={"max_attempts": 1}, connect_timeout=15,
                    read_timeout=60))
    t0 = time.time()
    c_http, c_code, c_err, c_chars = 0, "", "", 0
    try:
        r = bad_cl.optimize_prompt(input={"textPrompt": {"text": BODY}},
                                   targetModelId=MODEL)
        for _ev in r.get("optimizedPrompt") or []:
            pass
        c_http, c_code = 200, ""
    except Exception as e:  # noqa: BLE001
        info = err_info(e)
        c_http, c_code, c_err = info["http"], info["code"], info["msg"]
    ctl = record("control_badsk", active[0], "eu-west-1", c_http, c_code,
                 c_chars, int((time.time() - t0) * 1000), c_err)
    summary["control_badsk"] = {"http": ctl["http"], "code": ctl["code"],
                                "chars": ctl["chars"], "lat_ms": ctl["lat_ms"],
                                "err": clip(ctl["err"], 200)}
    print("### CONTROL_BADSK http=%s code=%s err=%r" % (
        ctl["http"], ctl["code"], (ctl["err"] or "")[:100]), flush=True)

    # gate subset with 200 on both regions
    lane_pairs = [(t, rg) for (t, rg) in gp
                  if (gate["%s@%s" % (t, rg)]["http"] == 200)]
    if len(lane_pairs) < len(MAIN) * len(REGIONS):
        summary["aborted"] = "gate<14"
        _dump(summary)
        return

    # S2 short 60s, 14 lanes
    s_short = _round("short", lane_pairs, SHORT_S)
    exp = int(len(lane_pairs) * SHORT_S * RATE)
    s_short["agg"]["expected_full"] = exp
    s_short["clean"] = (s_short["agg"]["n429"] == 0 and s_short["agg"]["nother"] == 0
                        and s_short["agg"]["n"] >= int(exp * 0.8))
    summary["short"] = s_short
    a = s_short["agg"]
    print("### SHORT n=%d n200=%d n429=%d nother=%d chars=%d chars_s=%s "
          "span=%s first429=%s clean=%s" % (
              a["n"], a["n200"], a["n429"], a["nother"], a["chars"],
              a["rate_fire_chars_s"], a["span_s"], a["first429_dt"],
              s_short["clean"]), flush=True)
    for rg in REGIONS:
        pr = s_short["per_region"][rg]
        print("###  short %s n=%d n200=%d n429=%d first429=%s" % (
            rg, pr["n"], pr["n200"], pr["n429"], pr["first429_dt"]), flush=True)

    # S3 cooldown + long 180s, 14 lanes, per-lane stop-on-429
    _sleep_until(time.time() + COOLDOWN_S)
    s_long = _round("long", lane_pairs, LONG_S)
    exp = int(len(lane_pairs) * LONG_S * RATE)
    s_long["agg"]["expected_full"] = exp
    summary["long"] = s_long
    a = s_long["agg"]
    print("### LONG n=%d n200=%d n429=%d nother=%d chars=%d chars_s=%s "
          "span=%s first429=%s" % (
              a["n"], a["n200"], a["n429"], a["nother"], a["chars"],
              a["rate_fire_chars_s"], a["span_s"], a["first429_dt"]), flush=True)
    for rg in REGIONS:
        pr = s_long["per_region"][rg]
        print("###  long %s n=%d n200=%d n429=%d chars_s=%s first429=%s lanes429=%s" % (
            rg, pr["n"], pr["n200"], pr["n429"], pr["rate_fire_chars_s"],
            pr["first429_dt"], ",".join(pr["lanes429"])), flush=True)

    # S4 retest6 eu-west-1 (6 lanes, 60s)
    _sleep_until(time.time() + COOLDOWN_S)
    rl = [(t, "eu-west-1") for t in active][:RETEST_LANES]
    s_rt = _round("retest6_eu-west-1", rl, RETEST_S)
    exp = int(len(rl) * RETEST_S * RATE)
    s_rt["agg"]["expected_full"] = exp
    s_rt["clean"] = (s_rt["agg"]["n429"] == 0 and s_rt["agg"]["nother"] == 0
                     and s_rt["agg"]["n"] >= int(exp * 0.8))
    summary["retest6_eu-west-1"] = s_rt
    a = s_rt["agg"]
    print("### RETEST6 eu-west-1 n=%d n200=%d n429=%d nother=%d chars_s=%s "
          "first429=%s clean=%s" % (
              a["n"], a["n200"], a["n429"], a["nother"],
              a["rate_fire_chars_s"], a["first429_dt"], s_rt["clean"]), flush=True)

    summary["finished_utc"] = iso()
    summary["fired"] = FIRED["n"]
    summary["wall_s"] = round(time.time() - START, 1)
    summary["n200_total"] = sum(1 for r in ROWS if r["http"] == 200)
    summary["n429_total"] = sum(1 for r in ROWS if r["http"] == 429)
    summary["nother_total"] = sum(1 for r in ROWS if r["http"] not in (200, 429))
    _dump(summary)
    print("### DONE fired=%d n200=%d n429=%d nother=%d wall=%ss" % (
        summary["fired"], summary["n200_total"], summary["n429_total"],
        summary["nother_total"], summary["wall_s"]), flush=True)


def _dump(summary):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
        for r in ROWS:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    print("### WROTE %s/summary.json fires=%d" % (OUT, len(ROWS)), flush=True)


if __name__ == "__main__":
    main()
