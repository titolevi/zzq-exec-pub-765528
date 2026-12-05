#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""PROFILEALIAS-1 (intent 768093) runner.

Question: within ONE account + ONE region, do OptimizePrompt quota buckets differ
per inference-profile alias of the same model (bare / us. / eu. / global.)?
- If per-alias independent buckets -> production multiplier gains an alias dimension.
- If shared / alias forms rejected   -> negative closure of that axis.

All AWS calls happen on this GitHub runner; the platform never calls AWS.
"""
import base64
import collections
import hashlib
import json
import math
import os
import random
import sys
import threading
import time
from datetime import datetime, timezone

INTENT = 768093
TAG = "PROFILEALIAS"
EXPECT_ACCT = "329332896618"
ACCT_SHA12 = "100988aa1082"
AK_SHA12 = "5e530a83f737"
SK_SHA12 = "5eb8cf965e26"
SECRET_ENV = "PROFILEALIAS_KEYS"
SYNC_T0 = int(os.environ.get("SYNC_T0") or 1796486400)  # 2026-12-05T16:00:00Z

REGION_MAIN = "us-east-1"
REGION_ALT = "us-west-2"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
# inference-profile alias forms: (name, prefix). prefix is concatenated verbatim.
FORMS = [("bare", ""), ("us", "us."), ("eu", "eu."), ("global", "global.")]
FORM_NAMES = [f[0] for f in FORMS]

BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"

HERE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.environ.get("PROFILEALIAS_OUT") or os.path.join(HERE, "out_profilealias")
WALL_S = int(os.environ.get("PROFILEALIAS_WALL_S", "120"))
HARD_S = int(os.environ.get("PROFILEALIAS_HARD_S", "150"))
COOLDOWN_S = int(os.environ.get("PROFILEALIAS_COOLDOWN_S", "15"))
CAP = int(os.environ.get("CAP", "30000"))
INCONCLUSIVE_RATE429 = 30.0
ALT_WALL_S = 90
TIME_BUDGET_S = 1650  # skip optional stages after this much fire elapsed


def now():
    return time.time()


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def ts_iso(t=None):
    t = time.time() if t is None else t
    return datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def ensure_out():
    os.makedirs(OUT_DIR, exist_ok=True)


_EMIT_LOCK = threading.Lock()


def emit(fname, rec):
    ensure_out()
    path = os.path.join(OUT_DIR, fname)
    line = json.dumps(rec, ensure_ascii=False, default=str)
    with _EMIT_LOCK:
        with open(path, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    print(line[:2000], flush=True)


def marker(name, **kw):
    rec = {"marker": name, "ts": ts_iso(), "ep": round(now(), 3)}
    rec.update(kw)
    emit("markers_fire.jsonl", rec)


def load_sealed():
    raw = os.environ.get(SECRET_ENV)
    if not raw:
        raise SystemExit("SECRET_ABSENT: env %s" % SECRET_ENV)
    d = json.loads(raw)
    if not isinstance(d, dict):
        raise SystemExit("SECRET_BAD_JSON")
    return d


def make_client(region, cred):
    import boto3 as _b3
    from botocore.config import Config as _Cfg
    return _b3.client(
        "bedrock-agent-runtime",
        region_name=region,
        aws_access_key_id=cred["ak"],
        aws_secret_access_key=cred["sk"],
        config=_Cfg(retries={"max_attempts": 0}, max_pool_connections=128,
                    connect_timeout=10, read_timeout=90),
    )


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


PROMPT = build_prompt(BODY_SIZE)
PROMPT_SHA = hashlib.sha256(PROMPT.encode()).hexdigest()
PROMPT_SHA12 = PROMPT_SHA[:12]
assert PROMPT_SHA == BODY_SHA256, "BODY_SHA_MISMATCH %s" % PROMPT_SHA


def _iter_stream(st):
    """Yield event dicts from an EventStream (handles both shapes seen in botocore)."""
    for attr in ("Events", "events"):
        try:
            seq = getattr(st, attr, None)
        except Exception:  # noqa: BLE001
            seq = None
        if seq is not None and not isinstance(seq, (str, bytes)):
            try:
                for ev in seq:
                    yield ev
            except Exception:  # noqa: BLE001
                pass
            return
    try:
        for ev in st:
            yield ev
    except Exception:  # noqa: BLE001
        return


def _longest_str(obj):
    stack = [obj]
    best = ""
    while stack:
        cur = stack.pop()
        if isinstance(cur, dict):
            stack.extend(cur.values())
        elif isinstance(cur, (list, tuple)):
            stack.extend(cur)
        elif isinstance(cur, str):
            if len(cur) > len(best):
                best = cur
    return best


def parse_op_stream(resp):
    """Extract optimized prompt text + events + error events from an OptimizePrompt response.

    Positive path (verified in prior arms): resp['optimizedPrompt'] is an EventStream whose
    events look like {'optimizedPromptEvent': {'optimizedPrompt': {'textPrompt': {'text': ...}}}};
    the underlying LLM can also answer over multiple OptimizePrompt events (events>=2).
    Negative regression: old parsers that only look for resp['optimizedPrompt']['Events']
    return chars=0 on the real EventStream shape -> selftest asserts they FAIL.
    """
    text = ""
    reqid = ((resp.get("ResponseMetadata") or {}).get("RequestId")
             or (resp.get("ResponseMetadata") or {}).get("RequestID") or "")
    st = resp.get("optimizedPrompt")
    events = 0
    errs = []
    raw_events = []
    if st is None:
        return {"text": "", "events": 0, "reqid": reqid, "errs": ["no_optimizedPrompt"],
                "raw": raw_events}
    for ev in _iter_stream(st):
        events += 1
        if len(raw_events) < 8:
            try:
                raw_events.append(json.loads(json.dumps(ev, default=str)))
            except Exception:  # noqa: BLE001
                raw_events.append(str(ev)[:500])
        if not isinstance(ev, dict):
            continue
        for bad in ("accessDeniedException", "throttlingException", "validationException",
                    "internalServerException", "modelStreamErrorException"):
            if bad in ev:
                errs.append("%s: %s" % (bad, str(ev.get(bad))[:300]))
        op = ev.get("optimizedPromptEvent")
        if isinstance(op, dict):
            op2 = op.get("optimizedPrompt")
            if isinstance(op2, dict):
                tp = op2.get("textPrompt")
                if isinstance(tp, dict) and isinstance(tp.get("text"), str):
                    text += tp["text"]
                elif isinstance(op2.get("text"), str):
                    text += op2["text"]
            elif isinstance(op2, str):
                text += op2
        elif isinstance(ev.get("optimizedPrompt"), dict):
            op3 = ev["optimizedPrompt"]
            tp = op3.get("textPrompt")
            if isinstance(tp, dict) and isinstance(tp.get("text"), str):
                text += tp["text"]
    if not text and not errs:
        # last-resort: longest string anywhere in the event payloads
        # (only when no error event is present; error messages must not be
        #  mistaken for model output)
        text = _longest_str(raw_events) if raw_events else ""
    return {"text": text, "events": events, "reqid": reqid, "errs": errs, "raw": raw_events}


def parse_exc(e):
    code = ""
    msg = ""
    try:
        resp = getattr(e, "response", None) or {}
        err = resp.get("Error") or {}
        code = err.get("Code") or ""
        msg = err.get("Message") or ""
        reqid = (resp.get("ResponseMetadata") or {}).get("RequestId") or ""
    except Exception:  # noqa: BLE001
        reqid = ""
    if not code:
        code = e.__class__.__name__
    return ("%s: %s" % (code, msg))[:600], reqid


def fire_one(client, model_id):
    """One OptimizePrompt call. Returns dict(status, chars, events, reqid, err, lat, text)."""
    t0 = now()
    try:
        resp = client.optimize_prompt(
            input={"textPrompt": {"text": PROMPT}},
            targetModelId=model_id,
        )
        p = parse_op_stream(resp)
        lat = round(now() - t0, 3)
        err = "" if p["text"] else ("EMPTY_TEXT" + ("; " + "; ".join(p["errs"]) if p["errs"] else ""))
        return {"status": 200, "chars": len(p["text"]), "events": p["events"],
                "reqid": p["reqid"], "err": err[:600], "lat": lat, "text": p["text"]}
    except Exception as e:  # noqa: BLE001
        msg, reqid = parse_exc(e)
        st = getattr(e, "response", {}) or {}
        code = (st.get("ResponseMetadata") or {}).get("HTTPStatusCode") or 0
        return {"status": code, "chars": 0, "events": 0, "reqid": reqid,
                "err": msg, "lat": round(now() - t0, 3), "text": ""}


_counter = {"n": 0, "lock": threading.Lock()}


def take(n_req=1, cap=CAP):
    with _counter["lock"]:
        if _counter["n"] + n_req > cap:
            return False
        _counter["n"] += n_req
        return True


def lane_worker(stage, lane, region, model, arm_t0, wall_s,
                cred, meta, counter, arm_counter, max_fires, rows, rows_lock):
    client = None
    while now() < arm_t0 + wall_s:
        if not take(1):
            break
        if max_fires:
            with arm_counter["lock"]:
                if arm_counter["n"] >= max_fires:
                    break
                arm_counter["n"] += 1
        if client is None:
            try:
                client = make_client(region, cred)
            except Exception as e:  # noqa: BLE001
                rec = dict(stage=stage, lane=lane, region=region, model=model,
                           status=0, chars=0, events=0, reqid="",
                           err=("client_init: %s" % e)[:300], lat=0.0,
                           ts=ts_iso(), ep=round(now(), 3), retry_n=0,
                           acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"],
                           prompt_sha=PROMPT_SHA)
                with rows_lock:
                    rows.append(rec)
                emit("fires_%s.jsonl" % stage, rec)
                time.sleep(0.5)
                continue
        r = fire_one(client, model)
        ep = now()
        rec = dict(stage=stage, lane=lane, region=region, model=model,
                   status=r["status"], chars=r["chars"], events=r["events"],
                   reqid=r["reqid"], err=r["err"], lat=r["lat"],
                   ts=ts_iso(), ep=round(ep, 3), retry_n=0,
                   acct_sha12=meta["acct_sha12"], ak_sha12=meta["ak_sha12"],
                   prompt_sha=PROMPT_SHA)
        if r["status"] == 200:
            rec["head"] = r["text"][:60]
            rec["tail"] = r["text"][-40:] if r["text"] else ""
            rec["body_len"] = len(PROMPT)
        with rows_lock:
            rows.append(rec)
        emit("fires_%s.jsonl" % stage, rec)
        if r["status"] == 429:
            time.sleep(random.uniform(0.5, 1.0))
        elif r["status"] != 200:
            time.sleep(random.uniform(0.3, 0.6))


def run_arm(stage, specs, cred, meta, counter, wall_s=None, hard_s=None,
            max_fires=None, extra=None):
    wall_s = WALL_S if wall_s is None else wall_s
    hard_s = HARD_S if hard_s is None else hard_s
    extra = dict(extra or {})
    rows, rows_lock = [], threading.Lock()
    lanes_total = sum(d for _, _, d in specs)
    max_fires = lanes_total * wall_s * 2 if max_fires is None else max_fires
    arm_counter = {"n": 0, "lock": threading.Lock()}
    arm_t0 = now()
    marker("ARM_START", stage=stage, lanes=lanes_total, wall_s=wall_s,
           max_fires=max_fires, **extra)
    threads = []
    lane = 0
    for region, model, depth in specs:
        for _ in range(depth):
            lane += 1
            th = threading.Thread(target=lane_worker,
                                  args=(stage, lane, region, model, arm_t0, wall_s,
                                        cred, meta, counter, arm_counter, max_fires,
                                        rows, rows_lock),
                                  daemon=True)
            th.start()
            threads.append(th)
    deadline = arm_t0 + hard_s
    for th in threads:
        left = deadline - now()
        if left > 0:
            th.join(timeout=left)
    with rows_lock:
        snapshot = list(rows)
    m = metrics(snapshot)
    mk = dict(marker="ARM_DONE", stage=stage, ep=round(now(), 3), ts=ts_iso(),
              n=m["n"], ok200=m["ok200"], rate429=m["rate429"],
              chars_s=m["chars_s"], ok_req_s=m["ok_req_s"])
    mk.update(extra)
    emit("markers_fire.jsonl", mk)
    return snapshot, m


def metrics(rows):
    prim = [r for r in rows if r.get("retry_n") == 0]
    n = len(prim)
    ok = [r for r in prim if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    r429 = [r for r in prim if r.get("status") == 429]
    net = [r for r in prim if r.get("status") == 0]
    lats = sorted(float(r.get("lat") or 0) for r in ok)
    eps = sorted(float(r["ep"]) for r in prim if r.get("ep"))
    span = (eps[-1] - eps[0]) if len(eps) >= 2 else 0.0
    chars = sum(int(r.get("chars") or 0) for r in ok)
    p50 = lats[len(lats) // 2] if lats else 0.0
    p95 = lats[min(len(lats) - 1, int(len(lats) * 0.95))] if lats else 0.0
    return {"n": n, "ok200": len(ok), "n429": len(r429),
            "rate429": round(100.0 * len(r429) / max(1, n), 2),
            "netfail": len(net), "chars": chars,
            "span_s": round(span, 2),
            "chars_s": round(chars / span, 1) if span > 1 else 0.0,
            "ok_req_s": round(len(ok) / span, 4) if span > 1 else 0.0,
            "chars_req": round(chars / max(1, len(ok)), 1),
            "p50_lat": round(p50, 2), "p95_lat": round(p95, 2)}


def split_metrics(rows, key):
    groups = collections.defaultdict(list)
    for r in rows:
        groups[str(r.get(key))].append(r)
    return {k: metrics(v) for k, v in sorted(groups.items())}


def sts_account(cred):
    import boto3 as _b3
    from botocore.config import Config as _Cfg
    try:
        c = _b3.client("sts", region_name=REGION_MAIN,
                       aws_access_key_id=cred["ak"],
                       aws_secret_access_key=cred["sk"],
                       config=_Cfg(retries={"max_attempts": 0}, connect_timeout=10,
                                   read_timeout=30))
        r = c.get_caller_identity()
        return {"ok": r.get("Account") == EXPECT_ACCT, "account": r.get("Account"),
                "arn": r.get("Arn"), "user_id": r.get("UserId"),
                "expect": EXPECT_ACCT, "ts": ts_iso()}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "err": ("STS_EXC: %s" % e)[:400], "ts": ts_iso()}


def op_smoke(cred, model):
    client = make_client(REGION_MAIN, cred)
    t1 = now()
    try:
        r = client.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                   targetModelId=model)
    except Exception as e:  # noqa: BLE001
        msg, reqid = parse_exc(e)
        st = (getattr(e, "response", {}) or {}).get("ResponseMetadata", {}) or {}
        code = st.get("HTTPStatusCode") or 0
        return {"model": model, "status": code, "chars": 0, "events": 0,
                "reqid": reqid, "err": msg, "lat": round(now() - t1, 3),
                "ts": ts_iso(), "ok": False, "raw": []}
    p = parse_op_stream(r)
    rec = {"model": model, "status": 200, "chars": len(p["text"]), "events": p["events"],
           "reqid": p["reqid"], "err": ("; ".join(p["errs"]))[:400],
           "lat": round(now() - t1, 3), "ts": ts_iso(),
           "ok": (len(p["text"]) > 0), "raw": p["raw"][:6]}
    return rec


def full_id(form, model):
    return form + model


def probe_alias(cred, clients, alias, model, region, stage):
    """Single alias probe; clients is a dict region->client (lazily filled)."""
    if region not in clients:
        clients[region] = make_client(region, cred)
    r = fire_one(clients[region], full_id(dict(FORMS)[alias], model))
    rec = {"stage": stage, "alias": alias, "model": model, "target": full_id(dict(FORMS)[alias], model),
           "region": region, "status": r["status"], "chars": r["chars"],
           "events": r["events"], "reqid": r["reqid"], "err": r["err"],
           "lat": r["lat"], "ts": ts_iso(), "ep": round(now(), 3),
           "ok": (r["status"] == 200 and r["chars"] > 0)}
    emit("fires_%s.jsonl" % stage, rec)
    return rec


def usable_aliases(probe_rows, model, region):
    out = []
    for name, _ in FORMS:
        hit = [r for r in probe_rows
               if r.get("stage") in ("S1", "S1W")
               and r.get("model") == model
               and r.get("alias") == name
               and r.get("region") == region]
        if any(r.get("status") == 200 and int(r.get("chars") or 0) > 0 for r in hit):
            out.append(name)
    return out


def judge_alias(s0, smoke, probes, s2, s3, west=None, cross=None):
    """Alias quota-bucket judgment.

    verdict taxonomy (collect arm maps to PROFILEALIAS_<verdict>):
      ALIAS_INDEPENDENT  sum rate ~= SUM(single) and no 429 jump -> per-profile buckets
      ALIAS_SHARED       sum rate ~= max(single) or 429% jumps  -> one bucket
      ALIAS_MIXED_<x>    partial additivity (ratio_sum recorded)
      ALIAS_UNSUPPORTED  only bare accepted / alias forms rejected -> negative closure
      INCONCLUSIVE       device OK but measurement not saturated / incomplete
      BLOCKED[_S0|_S0_5] device/identity failure
    """
    res = {"verdict": None, "reason": "", "usable": {}, "meas_model": None,
           "ratios": {}, "s2": s2, "s3": s3, "west": {}, "cross": {},
           "thresholds": {"indep_min_ratio_sum": 0.75, "shared_max_ratio_max": 1.35,
                          "rate429_jump_pp": 15.0, "inconclusive_rate429_min": INCONCLUSIVE_RATE429}}
    if not s0 or not s0.get("ok"):
        res["verdict"] = "BLOCKED_S0"
        res["reason"] = "STS account mismatch or failure: %s" % (s0 or {}).get("err", "")
        return res
    if not smoke or not (smoke.get("status") == 200 and int(smoke.get("chars") or 0) > 0
                         and int(smoke.get("events") or 0) >= 2):
        res["verdict"] = "BLOCKED_S0_5"
        res["reason"] = "device gate failed: %s" % json.dumps(
            {k: smoke.get(k) for k in ("status", "chars", "events", "err")}, ensure_ascii=False)[:400]
        return res
    uo = usable_aliases(probes, MODEL_OPUS, REGION_MAIN)
    uf = usable_aliases(probes, MODEL_FABLE, REGION_MAIN)
    res["usable"] = {"opus": uo, "fable": uf}
    if len(uo) >= 2:
        meas, usable = MODEL_OPUS, uo
    elif len(uf) >= 2:
        meas, usable = MODEL_FABLE, uf
    else:
        meas, usable = None, []
    res["meas_model"] = meas
    if meas is None:
        if len(uo) + len(uf) == 0:
            res["verdict"] = "INCONCLUSIVE"
            res["reason"] = "S0.5 smoke passed but all S1 forms failed (transient/probe anomaly)"
        elif len(uo) + len(uf) == 1 and (uo == ["bare"] or uf == ["bare"]):
            res["verdict"] = "ALIAS_UNSUPPORTED"
            res["reason"] = ("only bare targetModelId accepted on OptimizePrompt; "
                             "us./eu./global. profile forms rejected -> alias axis negative closure")
        else:
            res["verdict"] = "INCONCLUSIVE"
            res["reason"] = "usable aliases split across models (opus=%s fable=%s)" % (uo, uf)
        return res
    missing = [a for a in usable if a not in s2 or not s2[a].get("n")]
    if missing:
        res["verdict"] = "INCONCLUSIVE"
        res["reason"] = "S2 metrics missing for %s" % missing
        return res
    if min(s2[a].get("rate429", 0.0) for a in usable) < INCONCLUSIVE_RATE429:
        res["verdict"] = "INCONCLUSIVE"
        res["reason"] = ("not saturated: min S2 rate429=%.1f%% < %.0f%%"
                         % (min(s2[a].get("rate429", 0.0) for a in usable), INCONCLUSIVE_RATE429))
        return res
    if not s3 or not s3.get("n"):
        res["verdict"] = "INCONCLUSIVE"
        res["reason"] = "S3 combined metrics missing"
        return res
    sum_rates = sum(float(s2[a].get("ok_req_s") or 0.0) for a in usable)
    max_rate = max(float(s2[a].get("ok_req_s") or 0.0) for a in usable)
    s3_rate = float(s3.get("ok_req_s") or 0.0)
    ratio_sum = round(s3_rate / sum_rates, 3) if sum_rates > 0 else 0.0
    ratio_max = round(s3_rate / max_rate, 3) if max_rate > 0 else 0.0
    jump = round(float(s3.get("rate429") or 0.0) - max(float(s2[a].get("rate429") or 0.0) for a in usable), 2)
    res["ratios"] = {"sum_rates": sum_rates, "max_rate": max_rate, "s3_rate": s3_rate,
                     "ratio_sum": ratio_sum, "ratio_max": ratio_max,
                     "rate429_jump_pp": jump, "n_aliases": len(usable)}
    if ratio_sum >= 0.75 and jump < 15.0:
        res["verdict"] = "ALIAS_INDEPENDENT"
        res["reason"] = ("combined rate %.3f/s ~= sum of single-alias rates %.3f/s "
                         "(ratio_sum=%.3f, 429 jump %+.1fpp) -> per-alias independent buckets"
                         % (s3_rate, sum_rates, ratio_sum, jump))
    elif ratio_max <= 1.35 or jump >= 15.0:
        res["verdict"] = "ALIAS_SHARED"
        res["reason"] = ("combined rate %.3f/s ~= max single %.3f/s (ratio_max=%.3f) "
                         "or 429 jump %+.1fpp -> one shared bucket"
                         % (s3_rate, max_rate, ratio_max, jump))
    else:
        res["verdict"] = "ALIAS_MIXED_%s" % ("%.2f" % ratio_sum)
        res["reason"] = ("partial additivity ratio_sum=%.3f ratio_max=%.3f jump=%+.1fpp"
                         % (ratio_sum, ratio_max, jump))
    # ---- S4 region notes ----
    west = west or {}
    uw = west.get("usable") or []
    s2w = west.get("s2w") or {}
    s3w = west.get("s3w")
    wres = {"usable": uw, "ratio_sum_w": None, "region_parity": None,
            "alias_region": None, "s2w": {}, "s3w": s3w}
    for a in uw:
        if a in s2w:
            wres["s2w"][a] = {k: s2w[a].get(k) for k in ("ok_req_s", "rate429", "chars_s", "n")}
    if len(uw) >= 2 and all(a in s2w and s2w[a].get("n") for a in uw) and s3w and s3w.get("n"):
        sw = sum(float(s2w[a].get("ok_req_s") or 0.0) for a in uw)
        wres["ratio_sum_w"] = round(float(s3w.get("ok_req_s") or 0.0) / sw, 3) if sw else None
        common = [a for a in uw if a in s2 and s2[a].get("ok_req_s")]
        if common:
            wres["region_parity"] = round(max(
                abs(float(s2w[a]["ok_req_s"]) / float(s2[a]["ok_req_s"]) - 1.0)
                for a in common if float(s2[a]["ok_req_s"]) > 0), 3)
        if wres["ratio_sum_w"] is not None and wres["ratio_sum_w"] >= 0.75:
            wres["alias_region"] = "ALIAS_x_REGION_INDEPENDENT"
        elif wres["ratio_sum_w"] is not None:
            wres["alias_region"] = "ALIAS_x_REGION_SHARED"
    res["west"] = wres
    if cross and cross.get("combined") and cross.get("east") and cross.get("west"):
        ce = float(cross["east"].get("ok_req_s") or 0.0)
        cw = float(cross["west"].get("ok_req_s") or 0.0)
        cc = float(cross["combined"].get("ok_req_s") or 0.0)
        ratio = round(cc / (ce + cw), 3) if (ce + cw) > 0 else None
        agg = None
        if ratio is not None:
            if ratio >= 0.75:
                agg = "REGIONAL_BUCKETS"
            elif ratio <= 1.35:
                agg = "CROSS_REGION_AGGREGATED"
            else:
                agg = "MIXED"
        res["cross"] = {"east_ok_req_s": ce, "west_ok_req_s": cw,
                        "combined_ok_req_s": cc, "ratio_vs_sum": ratio,
                        "global_profile": agg,
                        "combined_rate429": cross["combined"].get("rate429")}
    return res


def selftest():
    ok = 0
    total = 0

    def chk(name, cond):
        nonlocal ok, total
        total += 1
        if cond:
            ok += 1
        else:
            print("SELFTEST_FAIL", name, flush=True)

    chk("body_sha", PROMPT_SHA == BODY_SHA256)
    chk("body_len", len(PROMPT) == BODY_SIZE)
    ev = {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "HELLO-768093"}}}}
    p = parse_op_stream({"optimizedPrompt": [ev], "ResponseMetadata": {"RequestId": "rid1"}})
    chk("parse_pos", p["text"] == "HELLO-768093" and p["events"] == 1 and p["reqid"] == "rid1")
    p2 = parse_op_stream({"optimizedPrompt": [ev, ev]})
    chk("parse_events2", p2["events"] == 2 and p2["text"] == "HELLO-768093HELLO-768093")
    p3 = parse_op_stream({"optimizedPrompt": [{"accessDeniedException": {"message": "nope"}}]})
    chk("parse_err_event", p3["text"] == "" and any("accessDenied" in e for e in p3["errs"]))

    def old_parser(resp):
        st = resp.get("optimizedPrompt")
        if isinstance(st, dict):
            return "".join(e.get("text", "") for e in st.get("Events", []) if isinstance(e, dict))
        return ""

    chk("old_parser_must_fail", old_parser({"optimizedPrompt": [ev]}) == "")
    s0 = {"ok": True, "account": EXPECT_ACCT, "ts": "2026-12-05T16:00:00Z"}
    r0 = build_s0_rec(s0)
    chk("s0_ts_collision", r0.get("ts") == "2026-12-05T16:00:00Z" and r0.get("ok") is True
        and r0.get("stage") == "S0")
    sm = {"status": 200, "chars": 100, "events": 2}
    r05 = build_s05_rec(sm)
    chk("s05_gate", r05.get("ok_gate") is True)
    chk("s05_gate_neg", build_s05_rec({"status": 200, "chars": 100, "events": 1}).get("ok_gate") is False)
    chk("full_id", full_id("us.", MODEL_OPUS) == "us.anthropic.claude-opus-5-5"
        and full_id("", MODEL_OPUS) == MODEL_OPUS)
    probes = [{"stage": "S1", "model": MODEL_OPUS, "alias": a, "region": REGION_MAIN,
               "status": 200, "chars": 100} for a in FORM_NAMES]
    s0ok = {"ok": True}
    smokeok = {"status": 200, "chars": 100, "events": 2}

    def mm(rate):
        return {"n": 100, "ok200": 50, "rate429": 70.0, "ok_req_s": rate, "chars_s": 1000.0}

    j = judge_alias(s0ok, smokeok, probes,
                    {a: mm(0.6) for a in FORM_NAMES}, mm(2.3), None, None)
    chk("judge_indep", j["verdict"] == "ALIAS_INDEPENDENT")
    j = judge_alias(s0ok, smokeok, probes,
                    {a: mm(0.6) for a in FORM_NAMES}, mm(0.65), None, None)
    chk("judge_shared", j["verdict"] == "ALIAS_SHARED")
    probes1 = [{"stage": "S1", "model": MODEL_OPUS, "alias": "bare", "region": REGION_MAIN,
                "status": 200, "chars": 100}]
    for a in FORM_NAMES[1:]:
        probes1.append({"stage": "S1", "model": MODEL_OPUS, "alias": a, "region": REGION_MAIN,
                        "status": 400, "chars": 0,
                        "err": "ValidationException: The provided model identifier is invalid."})
    j = judge_alias(s0ok, smokeok, probes1, {}, None, None, None)
    chk("judge_unsupported", j["verdict"] == "ALIAS_UNSUPPORTED")
    j = judge_alias(s0ok, {"status": 200, "chars": 100, "events": 1}, probes, {}, None, None, None)
    chk("judge_blocked_s05", j["verdict"] == "BLOCKED_S0_5")
    j = judge_alias({"ok": False, "err": "STS_EXC"}, smokeok, probes, {}, None, None, None)
    chk("judge_blocked_s0", j["verdict"] == "BLOCKED_S0")
    def mm_low(rate):
        return {"n": 100, "ok200": 90, "rate429": 10.0, "ok_req_s": rate, "chars_s": 1000.0}

    j = judge_alias(s0ok, smokeok, probes, {a: mm_low(0.2) for a in FORM_NAMES},
                    mm_low(0.8), None, None)
    chk("judge_inconclusive", j["verdict"] == "INCONCLUSIVE")
    print("SELFTEST_OK %d/%d" % (ok, total), flush=True)
    if ok != total:
        sys.exit(1)


def build_s0_rec(s0):
    rec = {"stage": "S0"}
    rec.update({k: v for k, v in (s0 or {}).items() if k != "ts"})
    rec["ts"] = (s0 or {}).get("ts") or ts_iso()
    return rec


def build_s05_rec(sm):
    rec = {"stage": "S0_5"}
    rec.update({k: v for k, v in (sm or {}).items() if k != "ts"})
    rec["ts"] = (sm or {}).get("ts") or ts_iso()
    rec["ok_gate"] = bool(sm and sm.get("status") == 200
                          and int(sm.get("chars") or 0) > 0
                          and int(sm.get("events") or 0) >= 2)
    return rec


def s0_record(cred):
    s0 = sts_account(cred)
    rec = build_s0_rec(s0)
    emit("fires_S0.jsonl", rec)
    return rec


def s05_record(cred):
    sm = op_smoke(cred, MODEL_OPUS)
    rec = build_s05_rec(sm)
    if not rec["ok_gate"]:
        rec["raw_head"] = json.dumps(sm.get("raw") or [], ensure_ascii=False)[:2048]
    emit("fires_S0_5.jsonl", rec)
    return rec


def preflight():
    d = load_sealed()
    creds = d.get("creds") or []
    if len(creds) != 1:
        print("PREFLIGHT_FAIL creds_n=%d" % len(creds), flush=True)
        sys.exit(2)
    c = creds[0]
    ak, sk = c.get("ak") or "", c.get("sk") or ""
    ok = True
    if sha12(ak) != AK_SHA12:
        print("PREFLIGHT_FAIL ak12=%s expect=%s" % (sha12(ak), AK_SHA12), flush=True)
        ok = False
    if sha12(sk) != SK_SHA12:
        print("PREFLIGHT_FAIL sk12=%s expect=%s" % (sha12(sk), SK_SHA12), flush=True)
        ok = False
    t0 = int(d.get("t0_epoch") or 0)
    if t0 != SYNC_T0:
        print("PREFLIGHT_FAIL t0=%d env_sync_t0=%d" % (t0, SYNC_T0), flush=True)
        ok = False
    if not ok:
        sys.exit(2)
    s = sts_account(c)
    emit("fires_S0.jsonl", build_s0_rec(s))
    if not s.get("ok"):
        print("PREFLIGHT_FAIL sts=%s" % json.dumps(s, ensure_ascii=False)[:400], flush=True)
        sys.exit(2)
    print("PREFLIGHT_OK acct=%s expect=%s ak12=%s sk12=%s body_sha=%s body_len=%d t0=%s t0_utc=%s"
          % (s.get("account"), EXPECT_ACCT, AK_SHA12, SK_SHA12, PROMPT_SHA, len(PROMPT),
             SYNC_T0, ts_iso(SYNC_T0)), flush=True)


def wait_phase():
    left = SYNC_T0 - now()
    marker("WAIT_TICK", left=round(left, 1))
    if left <= 0:
        print("FIRE_WINDOW_OPEN left=%.1f" % left, flush=True)
        return
    sl = min(535.0, left)
    time.sleep(sl)
    print("WAIT_DONE slept=%.1f left_after=%.1f" % (sl, SYNC_T0 - now()), flush=True)


def fire():
    d = load_sealed()
    cred = (d.get("creds") or [])[0]
    meta = {"acct_sha12": ACCT_SHA12, "ak_sha12": AK_SHA12}
    ensure_out()
    counter = {"n": 0, "lock": threading.Lock()}
    t_fire = now()
    marker("FIRE_ENTER", t=ts_iso(t_fire), left=round(SYNC_T0 - t_fire, 1),
           prompt_sha=PROMPT_SHA, body_len=len(PROMPT))
    # ---- S0 identity ----
    s0 = s0_record(cred)
    if not s0.get("ok"):
        marker("ABORT_S0", err=str(s0.get("err"))[:400])
        write_final({"s0": s0, "judgment": judge_alias(s0, None, [], {}, None)})
        return
    # ---- S0.5 device gate (bare opus) ----
    s05 = s05_record(cred)
    if not s05.get("ok_gate"):
        marker("ABORT_S0_5", status=s05.get("status"), chars=s05.get("chars"),
               events=s05.get("events"), err=str(s05.get("err"))[:400])
        write_final({"s0": s0, "s0_5": s05, "judgment": judge_alias(s0, s05, [], {}, None)})
        return
    marker("S0_5_PASS", chars=s05.get("chars"), events=s05.get("events"),
           reqid=s05.get("reqid"), lat=s05.get("lat"))
    # ---- S1 alias allowlist (opus 4 forms, then fable 4 forms if budget) ----
    clients = {}
    probes = []
    for model in (MODEL_OPUS, MODEL_FABLE):
        if model == MODEL_FABLE and (now() - t_fire) > 900:
            marker("SKIP_S1_FABLE_BUDGET", elapsed=round(now() - t_fire, 1))
            break
        for name, _ in FORMS:
            rec = probe_alias(cred, clients, name, model, REGION_MAIN, "S1")
            probes.append(rec)
            marker("S1_PROBE", alias=name, model=model, status=rec["status"],
                   chars=rec["chars"], err=rec["err"][:200])
            time.sleep(1.0)
    uo = usable_aliases(probes, MODEL_OPUS, REGION_MAIN)
    uf = usable_aliases(probes, MODEL_FABLE, REGION_MAIN)
    marker("S1_DONE", usable_opus=",".join(uo), usable_fable=",".join(uf))
    if len(uo) >= 2:
        meas, usable = MODEL_OPUS, uo
    elif len(uf) >= 2:
        meas, usable = MODEL_FABLE, uf
    else:
        meas, usable = None, []
    # ---- S2 per-alias saturated load ----
    s2, s3m = {}, None
    lanes = 6 if len(usable) <= 2 else 4
    if meas:
        for a in usable:
            if (now() - t_fire) > TIME_BUDGET_S:
                marker("SKIP_S2_BUDGET", alias=a)
                break
            _, m = run_arm("S2_%s" % a, [(REGION_MAIN, full_id(dict(FORMS)[a], meas), lanes)],
                           cred, meta, counter, extra={"alias": a, "model": meas})
            s2[a] = m
            marker("S2_DONE", alias=a, ok_req_s=m["ok_req_s"], rate429=m["rate429"],
                   chars_s=m["chars_s"])
            time.sleep(COOLDOWN_S)
        if len(usable) >= 2 and len(s2) == len(usable) and (now() - t_fire) < TIME_BUDGET_S:
            _, s3m = run_arm("S3", [(REGION_MAIN, full_id(dict(FORMS)[a], meas), lanes)
                                    for a in usable],
                             cred, meta, counter, extra={"model": meas, "n_aliases": len(usable)})
            marker("S3_DONE", ok_req_s=s3m["ok_req_s"], rate429=s3m["rate429"],
                   chars_s=s3m["chars_s"])
    # ---- S4 us-west-2 matrix + global cross-region ----
    west = {"usable": [], "s2w": {}, "s3w": None}
    cross = None
    if meas and (now() - t_fire) < (TIME_BUDGET_S - 500):
        wp = []
        for name, _ in FORMS:
            wp.append(probe_alias(cred, clients, name, meas, REGION_ALT, "S1W"))
            time.sleep(1.0)
        uw = usable_aliases(wp, meas, REGION_ALT)
        west["usable"] = uw
        marker("S1W_DONE", usable_west=",".join(uw), model=meas)
        for a in uw:
            if (now() - t_fire) > (TIME_BUDGET_S - 300):
                marker("SKIP_S2W_BUDGET", alias=a)
                break
            _, m = run_arm("S2W_%s" % a,
                           [(REGION_ALT, full_id(dict(FORMS)[a], meas), 3)],
                           cred, meta, counter, wall_s=ALT_WALL_S,
                           hard_s=ALT_WALL_S + 25, extra={"alias": a, "model": meas})
            west["s2w"][a] = m
            marker("S2W_DONE", alias=a, ok_req_s=m["ok_req_s"], rate429=m["rate429"])
            time.sleep(10)
        if (len(uw) >= 2 and len(west["s2w"]) == len(uw)
                and (now() - t_fire) < (TIME_BUDGET_S - 150)):
            _, m3w = run_arm("S3W", [(REGION_ALT, full_id(dict(FORMS)[a], meas), 3)
                                     for a in uw],
                             cred, meta, counter, wall_s=ALT_WALL_S,
                             hard_s=ALT_WALL_S + 25, extra={"model": meas})
            west["s3w"] = m3w
            marker("S3W_DONE", ok_req_s=m3w["ok_req_s"], rate429=m3w["rate429"])
    gmodel = MODEL_OPUS if "global" in uo else (MODEL_FABLE if "global" in uf else None)
    if (gmodel and "global" in west["usable"] and "global" in s2
            and "global" in west["s2w"] and (now() - t_fire) < (TIME_BUDGET_S - 130)):
        _, mc = run_arm("S4D", [(REGION_MAIN, full_id("global.", gmodel), 2),
                                (REGION_ALT, full_id("global.", gmodel), 2)],
                        cred, meta, counter, wall_s=ALT_WALL_S,
                        hard_s=ALT_WALL_S + 25, extra={"model": gmodel})
        cross = {"east": s2.get("global"), "west": west["s2w"].get("global"),
                 "combined": mc}
        marker("S4D_DONE", ok_req_s=mc["ok_req_s"], rate429=mc["rate429"])
    judged = judge_alias(s0, s05, probes, s2, s3m, west, cross)
    write_final({"s0": s0, "s0_5": s05, "s1_probes": probes, "s2": s2, "s3": s3m,
                 "west": west, "cross": cross, "judgment": judged,
                 "fire_elapsed_s": round(now() - t_fire, 1),
                 "n_aws_calls": counter["n"]})
    print("FIRE_DONE verdict=%s reason=%s" % (judged.get("verdict"), judged.get("reason")),
          flush=True)


def write_final(payload):
    try:
        d = load_sealed()
    except SystemExit:
        d = {}
    cred = (d.get("creds") or [{}])[0]
    final = {
        "intent": INTENT, "tag": TAG,
        "t0_epoch": SYNC_T0, "t0_utc": ts_iso(SYNC_T0),
        "account": EXPECT_ACCT, "acct_sha12": ACCT_SHA12,
        "ak_sha12": AK_SHA12, "sk_sha12": SK_SHA12,
        "account_from_sealed_sha12": sha12(cred.get("ak") or ""),
        "prompt_sha": PROMPT_SHA, "body_size": BODY_SIZE,
        "region_main": REGION_MAIN, "region_alt": REGION_ALT,
        "forms": [{"name": n, "prefix": p} for n, p in FORMS],
        "models": [MODEL_OPUS, MODEL_FABLE],
        "verdict": "PROFILEALIAS_" + str((payload.get("judgment") or {}).get("verdict")),
        "written_at": ts_iso(),
    }
    final.update(payload)
    ensure_out()
    path = os.path.join(OUT_DIR, "FINAL_PROFILEALIAS.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False, indent=1, default=str)
    print("COLLECT_LINE verdict=%s t0=%s n_aws_calls=%s"
          % (final["verdict"], final["t0_utc"], payload.get("n_aws_calls")), flush=True)


def sum_phase():
    ensure_out()
    path = os.path.join(OUT_DIR, "FINAL_PROFILEALIAS.json")
    if os.path.exists(path):
        d = json.load(open(path, encoding="utf-8"))
        print("COLLECT_LINE verdict=%s t0_utc=%s n_aws_calls=%s fire_elapsed_s=%s"
              % (d.get("verdict"), d.get("t0_utc"), d.get("n_aws_calls"),
                 d.get("fire_elapsed_s")), flush=True)
        return
    # fire crashed or skipped -> report what exists
    rows = 0
    for fn in ("fires_S1.jsonl", "fires_S2_bare.jsonl", "fires_S3.jsonl"):
        p = os.path.join(OUT_DIR, fn)
        if os.path.exists(p):
            rows += sum(1 for _ in open(p, encoding="utf-8", errors="ignore"))
    print("COLLECT_LINE verdict=PROFILEALIAS_PARTIAL_NO_FINAL rows=%d" % rows, flush=True)


def main():
    what = sys.argv[1] if len(sys.argv) > 1 else ""
    if what == "selftest":
        selftest()
    elif what == "preflight":
        preflight()
    elif what == "wait":
        wait_phase()
    elif what == "fire":
        fire()
    elif what == "sum":
        sum_phase()
    else:
        print("usage: runner_profilealias_768093.py selftest|preflight|wait|fire|sum")
        sys.exit(2)


if __name__ == "__main__":
    main()
