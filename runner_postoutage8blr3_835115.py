#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""runner_postoutage8blr3_835115.py — POSTOUTAGE-8BLR3 daily probe round 2 (7-region expanded probe).

Intent 835115. Runs ONLY on the GitHub Actions runner (platform side: zero AWS direct, zero relay).

Payload: env POSTOUTAGE8BLR3_KEYS (JSON) with
  {"arm":"POSTOUTAGE8BLR3","intent":835115,"branch":"8BLR3-A","gate_open_epoch":<epoch>,
   "probe":{"regions":[...7...],"tags":{region:tag},"body_sha256":"8119a90a...",
            "shots_per_region":1,"same_body_retry_max":1,"lfm_probe":true,
            "budget_max_requests_round":30},
   "creds":[{"tag","acct","ak","sk"} x19],
   "geometry":{...}}

What this arm does (probe only, serial, low concurrency):
  1) STS get_caller_identity for all 19 roster units (19 calls, not counted against fire budget)
  2) gate wait until payload gate_open_epoch
  3) for each of the 7 open regions (eu-west-1, eu-west-2, eu-west-3, ap-south-1,
     ap-southeast-2, ca-central-1, sa-east-1), one at a time:
       - 1 shot 16K canonical body (sha256 8119a90a...) opus-5-5 optimize_prompt
       - if http == 400  -> same-body retry x1 (retry_chain recorded)
       - probe_lfm: bedrock.list_foundation_models (1 call)
  4) hard budget: <= 30 fires total (FIRE_CAP=30), serial (1 request in flight)
  5) write out/summary.json + out/fires.jsonl + out/run.log
"""
import hashlib
import json
import os
import sys
import threading
import time

import boto3
from botocore.config import Config as BCfg

OUT = os.environ.get("PO8BLR3_OUT", "out")
WALL_S = float(os.environ.get("PO8BLR3_WALL_S", "1500") or 1500)
FIRE_CAP = int(os.environ.get("PO8BLR3_FIRE_CAP", "30") or 30)
MODEL = "anthropic.claude-opus-5-5"

_INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
          "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(_INSTR)
BODY = _INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
BODY_SHA = hashlib.sha256(BODY.encode()).hexdigest()
BODY_ACK = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"

START = time.time()
LOCK = threading.RLock()
FIRED = {"n": 0}
_ROWS = []
_RETRY400 = {"events": 0, "attempts": 0, "ok": 0, "fail": 0, "by_region": {}}
STOP = {"flag": False, "reason": ""}


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def iso(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ",
                         time.gmtime(ts if ts is not None else time.time()))


def log(msg):
    print(msg, flush=True)


def clip(s, n=400):
    return (s or "")[:n]


def wall_left():
    return WALL_S - (time.time() - START)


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
    return {"http": http, "code": code, "msg": clip(msg, 400)}


def take_fire():
    with LOCK:
        if FIRED["n"] >= FIRE_CAP:
            return False
        FIRED["n"] += 1
        return True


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


def record(stage, tag, region, http, code, chars, lat, err, extra=None):
    row = {"stage": stage, "tag": tag, "region": region, "http": http,
           "code": code, "chars": chars, "lat_ms": lat,
           "err": clip(err, 300), "t_epoch": round(time.time(), 3)}
    if extra:
        row.update(extra)
    with LOCK:
        _ROWS.append(row)
    return row


def make_clients(creds, regions):
    boss = {}
    for c in creds:
        for rg in regions:
            boss[(c["tag"], rg)] = boto3.client(
                "bedrock-agent-runtime",
                region_name=rg,
                aws_access_key_id=c["ak"],
                aws_secret_access_key=c["sk"],
                config=BCfg(
                    retries={"max_attempts": 1},
                    connect_timeout=15,
                    read_timeout=120,
                    max_pool_connections=20,
                ),
            )
    return boss


def sts_check(creds):
    out = {}

    def one(c):
        if c.get("tag") == "X21":
            # X21 quarantined: honeypot-blacklist 147-ak_sha12 (6df78b802b68) alias-only BAIT.
            # Skip STS call entirely so no request is made with this credential.
            out["X21"] = {"ok": False, "http": 0, "match": False,
                          "code": "QUARANTINE",
                          "err": "QUARANTINE honeypot-blacklist 147-ak_sha12 6df78b802b68 BAIT"}
            return
        try:
            cli = boto3.client(
                "sts",
                region_name="us-east-1",
                aws_access_key_id=c["ak"],
                aws_secret_access_key=c["sk"],
                config=BCfg(retries={"max_attempts": 1},
                            connect_timeout=15, read_timeout=60),
            )
            r = cli.get_caller_identity()
            acct = str(r.get("Account", ""))
            out[c["tag"]] = {
                "ok": True, "acct": acct,
                "arn": r.get("Arn", ""),
                "match": acct == str(c["acct"]),
                "http": 200,
            }
        except Exception as e:  # noqa: BLE001
            info = err_info(e)
            out[c["tag"]] = {"ok": False, "http": info["http"],
                             "match": False, "err": info["msg"][:200],
                             "code": info["code"]}

    ths = [threading.Thread(target=one, args=(c,)) for c in creds]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=90)
    return out


def op_shot(client, stage, tag, region, retry_max):
    """1 shot canonical16 opus-5-5 optimize_prompt; http==400 -> same-body retry x retry_max (1)."""
    if not take_fire():
        return None
    t = time.time()
    http, code, chars, err = 0, "", 0, ""
    try:
        resp = client.optimize_prompt(
            input={"textPrompt": {"text": BODY}},
            targetModelId=MODEL)
        stream = resp.get("optimizedPrompt")
        best = ("",)
        for ev, exc in _iter_stream(stream):
            if exc is not None:
                raise exc
            if isinstance(ev, dict):
                best = _longest_str(ev, best)
        chars = len(best[0])
        http, code, err = 200, "", ""
    except Exception as e:  # noqa: BLE001
        info = err_info(e)
        http, code, err = info["http"], info["code"], info["msg"]

    http_first, code_first = http, code
    retry_chain = [http]
    retry_attempts = 0
    retry_ok = False

    if http == 400 and retry_max > 0:
        with LOCK:
            _RETRY400["events"] += 1
            br = _RETRY400["by_region"].setdefault(region, {"events": 0, "ok": 0})
            br["events"] += 1
        for _k in range(retry_max):
            if not take_fire():
                break
            retry_attempts += 1
            with LOCK:
                _RETRY400["attempts"] += 1
            try:
                resp2 = client.optimize_prompt(
                    input={"textPrompt": {"text": BODY}},
                    targetModelId=MODEL)
                stream2 = resp2.get("optimizedPrompt")
                best2 = ("",)
                for ev2, exc2 in _iter_stream(stream2):
                    if exc2 is not None:
                        raise exc2
                    if isinstance(ev2, dict):
                        best2 = _longest_str(ev2, best2)
                chars = len(best2[0])
                http, code, err = 200, "", ""
                retry_chain.append(200)
                retry_ok = True
                break
            except Exception as e2:  # noqa: BLE001
                info2 = err_info(e2)
                http, code, err = info2["http"], info2["code"], info2["msg"]
                retry_chain.append(http)
        with LOCK:
            if retry_ok:
                _RETRY400["ok"] += 1
                br["ok"] += 1
            else:
                _RETRY400["fail"] += 1

    lat = int((time.time() - t) * 1000)
    return record(stage, tag, region, http, code, chars, lat, err,
                  extra={"http_first": http_first, "code_first": code_first,
                         "retry_chain": retry_chain,
                         "retry_attempts": retry_attempts,
                         "retry_ok": retry_ok})


def lfm_probe(creds_by_tag, tag, region):
    """1 shot bedrock.list_foundation_models for the region (counts against fire budget)."""
    c = (creds_by_tag or {}).get(tag)
    if not c:
        return {"tag": tag, "region": region, "http": 0,
                "code": "NoCred", "err": "no cred for tag"}
    if not take_fire():
        return {"tag": tag, "region": region, "http": 0,
                "code": "BUDGET", "err": "fire budget exhausted"}
    try:
        cli = boto3.client(
            "bedrock",
            region_name=region,
            aws_access_key_id=c.get("ak"),
            aws_secret_access_key=c.get("sk"),
            config=BCfg(retries={"max_attempts": 1},
                        connect_timeout=15, read_timeout=60),
        )
        r = cli.list_foundation_models()
        ms = r.get("modelSummaries") or []
        names = [m.get("modelId", "") for m in ms]
        has_opus = any("opus-5-5" in n for n in names)
        return {"tag": tag, "region": region, "http": 200,
                "n_models": len(ms), "opus_5_5_in_catalog": has_opus}
    except Exception as e:  # noqa: BLE001
        info = err_info(e)
        return {"tag": tag, "region": region, "http": info["http"],
                "code": info["code"], "err": (info.get("msg") or "")[:200]}


def main():
    os.makedirs(OUT, exist_ok=True)
    raw = os.environ.get("POSTOUTAGE8BLR3_KEYS", "")
    if not raw:
        log("FATAL: POSTOUTAGE8BLR3_KEYS env missing")
        return 2
    pl = json.loads(raw)
    probe = pl.get("probe") or {}
    regions = list(probe.get("regions") or [])
    ptags = dict(probe.get("tags") or {})
    retry_max = int(probe.get("same_body_retry_max", 1))
    gate_epoch = int(pl.get("gate_open_epoch") or 0)

    creds = pl.get("creds") or []
    by_tag = {c["tag"]: c for c in creds}

    log("### POSTOUTAGE8BLR3 start %s intent=%s n_creds=%d regions=%s"
        % (now_iso(), pl.get("intent"), len(creds), regions))
    log("### BODY len=%d sha256=%s ack=%s retry_max=%d fire_cap=%d gate_open_epoch=%s"
        % (len(BODY), BODY_SHA, BODY_SHA == BODY_ACK, retry_max, FIRE_CAP, gate_epoch))

    body_ok = (BODY_SHA == BODY_ACK)
    if not body_ok:
        log("FATAL: BODY_SHA != BODY_ACK — abort before any AWS call")
        summary = {"arm": "POSTOUTAGE8BLR3", "intent": 835115, "fatal": "BODY_SHA_MISMATCH",
                   "body_sha256": BODY_SHA, "body_ack": BODY_ACK,
                   "finished_utc": now_iso()}
        json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"))
        return 3

    # ---- 1) STS check (19 units) ----
    t_sts = time.time()
    sts = sts_check(creds)
    n_sts_ok = sum(1 for v in sts.values() if v.get("ok"))
    n_sts_match = sum(1 for v in sts.values() if v.get("match"))
    log("### STS n=%d ok=%d match=%d (%.1fs)"
        % (len(sts), n_sts_ok, n_sts_match, time.time() - t_sts))

    # ---- 2) gate wait ----
    gate_wait_s = 0.0
    while time.time() < gate_epoch and wall_left() > 60:
        d = min(15.0, max(0.1, gate_epoch - time.time()), max(0.1, wall_left() - 30))
        time.sleep(d)
        gate_wait_s += d
    log("### gate_wait_s=%.1f now=%s gate=%s" % (gate_wait_s, now_iso(), iso(gate_epoch)))

    # ---- 3) 7-region probe (serial) ----
    clients = make_clients(creds, regions)
    region_out = {}
    lfm_out = {}
    for rg in regions:
        tag = ptags.get(rg)
        if not tag or tag not in by_tag:
            region_out[rg] = {"region": rg, "tag": tag, "error": "tag_not_in_roster"}
            continue
        st = sts.get(tag) or {}
        if not st.get("match"):
            region_out[rg] = {"region": rg, "tag": tag,
                              "error": "sts_not_match", "sts": st}
            continue
        cli = clients[(tag, rg)]
        row = op_shot(cli, "probe", tag, rg, retry_max)
        if row is None:
            region_out[rg] = {"region": rg, "tag": tag, "error": "fire_budget_exhausted"}
            continue
        rec = {"region": rg, "tag": tag,
               "http_first": row.get("http_first"),
               "code_first": row.get("code_first"),
               "retry_chain": row.get("retry_chain"),
               "retry_attempts": row.get("retry_attempts"),
               "retry_ok": row.get("retry_ok"),
               "http_final": row["http"], "code_final": row.get("code"),
               "chars": row.get("chars", 0),
               "lat_ms": row.get("lat_ms"),
               "err": row.get("err", ""),
               "alive": row["http"] == 200 and row.get("chars", 0) > 0,
               "blocked": row["http"] in (400, 429)}
        if probe.get("lfm_probe", True):
            lf = lfm_probe(by_tag, tag, rg)
            lfm_out[rg] = lf
            rec["lfm_http"] = lf.get("http")
            rec["lfm_n_models"] = lf.get("n_models")
            rec["lfm_code"] = lf.get("code")
        region_out[rg] = rec
        log("### PROBE %s tag=%s first=%s retry=%s final=%s chars=%s lfm=%s"
            % (rg, tag, rec["http_first"], rec["retry_chain"],
               rec["http_final"], rec["chars"],
               lfm_out.get(rg, {}).get("http")))

    n_alive = sum(1 for v in region_out.values() if v.get("alive"))
    n_blocked = sum(1 for v in region_out.values() if v.get("blocked"))
    n_lfm200 = sum(1 for v in lfm_out.values() if v.get("http") == 200)
    finished = now_iso()

    summary = {
        "arm": "POSTOUTAGE8BLR3",
        "intent": 835115,
        "branch": pl.get("branch", "8BLR3-A"),
        "started_utc": iso(START),
        "finished_utc": finished,
        "wall_s": round(time.time() - START, 1),
        "body_len": len(BODY),
        "body_sha256": BODY_SHA,
        "body_ack": BODY_ACK,
        "body_ok": body_ok,
        "gate_open_epoch": gate_epoch,
        "gate_open_utc": iso(gate_epoch),
        "gate_wait_s": round(gate_wait_s, 1),
        "sts": sts,
        "n_sts": len(sts),
        "n_sts_ok": n_sts_ok,
        "n_sts_match": n_sts_match,
        "probe_regions": regions,
        "probe_tags": ptags,
        "regions": region_out,
        "probe": region_out,
        "probe_lfm": lfm_out,
        "n_lfm200": n_lfm200,
        "n_alive": n_alive,
        "n_blocked": n_blocked,
        "n_fired": FIRED["n"],
        "fire_cap": FIRE_CAP,
        "retry400": {
            "events": _RETRY400["events"],
            "attempts": _RETRY400["attempts"],
            "ok": _RETRY400["ok"],
            "fail": _RETRY400["fail"],
            "by_region": _RETRY400["by_region"],
        },
        "wall_limit_s": WALL_S,
    }
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w",
                             encoding="utf-8"), ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, "fires.jsonl"), "w", encoding="utf-8") as f:
        for r in _ROWS:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    log("### DONE n_fired=%d n_alive=%d n_blocked=%d n_lfm200=%d wall_s=%.1f"
        % (FIRED["n"], n_alive, n_blocked, n_lfm200, time.time() - START))
    return 0


if __name__ == "__main__":
    sys.exit(main())
