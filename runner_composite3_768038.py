#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""COMPOSITE3 one-shot runner (intent 768038) — GH Actions only, zero AWS calls locally.

Research line 2 final cell: single-account "region x model x depth" composite multiplier.
Stages on controlled account 087448814821:
  S0   STS identity (account must equal 087448814821)
  S0.5 device gate: opus-5-5 + fable-5-2, 1 x 16K EN body each -> 200 & chars>0 & events>=2
  S1   allowlist re-probe: 10 candidate regions (8 known + ap-northeast-1/eu-north-1 negatives),
       1 opus call each, 200/429 => alive, 403/400 => dead
  S2   dual-model x 8 regions x 3 lane/model (48 lanes) 240s
  S3   opus x 8 regions x 14 lanes (112 lanes) 240s  (production depth)
  S4   dual-model x 8 regions x 6 lane/model (96 lanes) 180s (high pressure)
Verdict: composite ratio = best-stage chars/s / 19064.8 (fact#767152 single-model single-region).
"""
import json
import os
import random
import re
import sys
import threading
import time
from datetime import datetime, timezone

TAG = "COMPOSITE3"
INTENT = 768038
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
OUT_DIR = os.environ.get("COMPOSITE3_OUT") or "out_composite3"
REPO = "titolevi/zzq-exec-pub-765528"
BRANCH = "composite3/768038"
WF = "composite3_768038.yml"
SECRET_ENV = "COMPOSITE3_KEYS"

EXPECT_ACCT = "087448814821"
EXPECT_PRINCIPAL = "arn:aws:iam::087448814821:root"
ACCT_SHA12 = "b01ae2e9c718"
AK_SHA12 = "eaf8b4e428ef"
SK_SHA12 = "427ac77e42ce"

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGION_MAIN = "us-east-1"
REGIONS_8 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
             "eu-west-3", "ap-south-1", "ap-southeast-2", "ca-central-1"]
REGIONS_NEG = ["ap-northeast-1", "eu-north-1"]
REGIONS_10 = REGIONS_8 + REGIONS_NEG

BASELINE_CHARS_S = 19064.8          # fact#767152 S2 single-model single-region saturated
S3_REPRO_EXPECT = 2.28              # fact#767152 S3 cross-region ratio
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
CAP = 60000

def build_prompt(size=BODY_SIZE):
    """Same 16K OPFUSION body as FANOUT-DEEP (fact#767152) / FANOUTMODEL2 (sha 8119a90a)."""
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt(BODY_SIZE)

STAGES = {}
LOCK = threading.Lock()
FIRED = {"n": 0}
CREDS = {"ak": None, "sk": None}
STOP = threading.Event()


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts or now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_hex(s):
    import hashlib
    return hashlib.sha256(s.encode() if isinstance(s, str) else s).hexdigest()


def emit(path, obj):
    p = os.path.join(OUT_DIR, path)
    os.makedirs(os.path.dirname(p) or ".", exist_ok=True)
    with LOCK:
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing env " + SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if not creds:
        raise SystemExit("empty creds")
    for c in creds:
        if c.get("acct") == EXPECT_ACCT:
            CREDS["ak"] = c["ak"]
            CREDS["sk"] = c["sk"]
            return c
    raise SystemExit("no cred for %s in sealed" % EXPECT_ACCT)


def mk_client(region):
    import boto3
    from botocore.config import Config
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=CREDS["ak"], aws_secret_access_key=CREDS["sk"],
                        config=Config(retries={"max_attempts": 0},
                                      max_pool_connections=128,
                                      connect_timeout=10, read_timeout=90))


def parse_op_stream(resp):
    """Parse OptimizePrompt EventStream -> (chars, events, text)."""
    chars = 0
    events = 0
    text_parts = []
    for ev in resp.get("optimizedPrompt", []):
        events += 1
        if "optimizedPromptEvent" in ev:
            tp = (ev["optimizedPromptEvent"] or {}).get("textPrompt") or {}
            t = tp.get("text") or ""
            chars += len(t)
            text_parts.append(t)
        elif "accessDeniedException" in ev or "throttlingException" in ev or "internalServerException" in ev:
            raise RuntimeError("err_event:" + json.dumps({k: str(v)[:160] for k, v in ev.items() if k != "ResponseMetadata"})[:400])
    return chars, events, "".join(text_parts)


def fire_one(region, model, nonce):
    """One OptimizePrompt call. Returns dict row."""
    t_call = now()
    row = {"ts": iso(), "t_epoch": round(t_call, 3), "region": region, "model": model,
           "nonce": nonce, "status": 0, "chars": 0, "events": 0, "lat": None,
           "err": "", "reqid": "", "head": "", "tail": "", "body_sha": BODY_SHA256[:12]}
    try:
        cl = mk_client(region)
        resp = cl.optimize_prompt(
            input={"textPrompt": {"text": BODY}},
            targetModelId=model,
        )
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
        row["lat"] = round(now() - t_call, 3)
        chars, events, text = parse_op_stream(resp)
        row["chars"] = chars
        row["events"] = events
        row["status"] = 200
        row["head"] = text[:80]
        row["tail"] = text[-80:]
    except Exception as e:  # noqa: BLE001
        row["lat"] = round(now() - t_call, 3)
        msg = str(e)
        m = re.search(r"StatusCode: (\d+)", msg)
        row["status"] = int(m.group(1)) if m else 0
        row["err"] = msg[:400]
        rq = re.search(r"RequestId: ([0-9a-fA-F-]{8,})", msg)
        if rq:
            row["reqid"] = rq.group(1)
    with LOCK:
        FIRED["n"] += 1
        if FIRED["n"] > CAP:
            STOP.set()
    return row


def s0(sts):
    row = {"ts": iso(), "stage": "S0", "status": 0, "err": ""}
    try:
        r = sts.get_caller_identity()
        row["status"] = 200
        row["account"] = r.get("Account")
        row["arn"] = r.get("Arn")
        row["userid"] = r.get("UserId")
        row["ok"] = (r.get("Account") == EXPECT_ACCT)
    except Exception as e:  # noqa: BLE001
        row["err"] = str(e)[:400]
        row["ok"] = False
    return row


def s05(region):
    out = {}
    for model, tagm in ((MODEL_OPUS, "opus"), (MODEL_FABLE, "fable")):
        r = fire_one(region, model, "S05-%s-%04x" % (tagm, random.randrange(65536)))
        r["stage"] = "S0_5"
        r["model_tag"] = tagm
        emit("fires_S0_5.jsonl", r)
        out[model] = {"status": r["status"], "chars": r["chars"], "events": r["events"],
                      "reqid": r["reqid"], "err": r["err"][:220]}
    return out


def s1_allowlist():
    res = {}
    for reg in REGIONS_10:
        r = fire_one(reg, MODEL_OPUS, "S1-%s-%04x" % (reg, random.randrange(65536)))
        r["stage"] = "S1"
        emit("fires_S1.jsonl", r)
        st = r["status"]
        if st == 200 and r["chars"] > 0:
            cls = "ALIVE"
        elif st == 429:
            cls = "ALIVE_429"
        elif st in (400, 403, 404):
            cls = "DEAD_%d" % st
        else:
            cls = "ERR_%d" % st
        res[reg] = {"status": st, "chars": r["chars"], "events": r["events"], "class": cls,
                    "err": r["err"][:200], "reqid": r["reqid"]}
        time.sleep(1.5)
    return res


def lane_worker(stage, region, model, wall_s, stagger_s):
    if stagger_s:
        time.sleep(random.uniform(0, stagger_s))
    while not STOP.is_set():
        if now() - stage["t_start"] >= wall_s:
            break
        nonce = "%s-%s-%s-%04x" % (stage["name"], region, model.split(".")[-1][:6], random.randrange(65536))
        row = fire_one(region, model, nonce)
        row["stage"] = stage["name"]
        row["lane"] = "%s|%s" % (region, model.split(".")[-1])
        emit("fires_%s.jsonl" % stage["name"], row)
        st = row["status"]
        if st == 200 and row["chars"] > 0:
            time.sleep(0.05)
        elif st == 429:
            time.sleep(random.uniform(0.5, 1.0))
        elif st == 0:
            time.sleep(random.uniform(0.8, 1.5))
        else:
            time.sleep(random.uniform(0.5, 0.9))


def run_stage(name, plan, wall_s):
    """plan: list of (region, model) lane specs."""
    stage = {"name": name, "t_start": now(), "lanes": len(plan), "wall_s": wall_s}
    threads = []
    for i, (reg, model) in enumerate(plan):
        t = threading.Thread(target=lane_worker, args=(stage, reg, model, wall_s, min(3.0, wall_s * 0.02)),
                             name="%s-%d" % (name, i), daemon=True)
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=wall_s + 60)
    stage["t_end"] = now()
    stage["span"] = round(stage["t_end"] - stage["t_start"], 1)
    emit("stage_meta.jsonl", {k: stage[k] for k in ("name", "lanes", "wall_s", "t_start", "t_end", "span")})
    return stage


def infer_metrics(rows):
    prim = [r for r in rows if not r.get("retry_n")]
    n = len(prim)
    ok = [r for r in prim if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    n429 = [r for r in prim if r.get("status") == 429]
    eps = sorted(float(r["t_epoch"]) for r in prim if r.get("t_epoch"))
    span = (eps[-1] - eps[0]) if len(eps) >= 2 else 0.0
    chars = sum(int(r.get("chars") or 0) for r in ok)
    lats = sorted(float(r.get("lat") or 0) for r in ok)
    return {"n": n, "ok200": len(ok), "n429": len(n429),
            "rate429": round(100.0 * len(n429) / max(1, n), 2),
            "chars": chars, "span_s": round(span, 2),
            "chars_s": round(chars / span, 1) if span > 1 else 0.0,
            "ok_req_s": round(len(ok) / span, 4) if span > 1 else 0.0,
            "chars_req": round(chars / max(1, len(ok)), 1),
            "p50_lat": round(lats[len(lats) // 2], 3) if lats else 0.0,
            "p95_lat": round(lats[min(len(lats) - 1, int(len(lats) * 0.95))], 3) if lats else 0.0}


def group_metrics(rows, keyfn):
    import collections
    g = collections.defaultdict(list)
    for r in rows:
        g[keyfn(r)].append(r)
    return {k: infer_metrics(v) for k, v in g.items()}


def read_jsonl(name):
    p = os.path.join(OUT_DIR, "fires_%s.jsonl" % name)
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p, encoding="utf-8", errors="replace"):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:  # noqa: BLE001
            pass
    return out


def judge_composite(s0_row, s05, s1, metrics):
    """metrics: stage -> {overall, per_region, per_model}. Returns (verdict_core, reason, detail)."""
    acct_ok = bool(s0_row.get("ok"))
    if not acct_ok:
        return "BLOCKED", "S0 STS not ok / account mismatch: %s" % s0_row.get("err"), {}
    op = s05.get(MODEL_OPUS) or {}
    fb = s05.get(MODEL_FABLE) or {}
    opus_ok = op.get("status") == 200 and int(op.get("chars") or 0) > 0 and int(op.get("events") or 0) >= 2
    fable_ok = fb.get("status") == 200 and int(fb.get("chars") or 0) > 0 and int(fb.get("events") or 0) >= 2
    if not opus_ok:
        return "OPUS_ABSENT", "S0.5 opus smoke not (200 & chars>0 & events>=2): %s" % json.dumps(op)[:300], {"s05": s05}
    if not fable_ok:
        return "FABLE_ABSENT", "S0.5 fable smoke not (200 & chars>0 & events>=2): %s" % json.dumps(fb)[:300], {"s05": s05}

    stages_present = [sn for sn in ("S2", "S3", "S4") if sn in metrics and metrics[sn]["overall"]["n"] > 0]
    if not stages_present:
        return "PARTIAL", "no stage with rows (S2/S3/S4 missing)", {"s1": s1}
    ratios = {}
    for sn in stages_present:
        ratios[sn] = round(metrics[sn]["overall"]["chars_s"] / BASELINE_CHARS_S, 3)
    best = max(stages_present, key=lambda sn: metrics[sn]["overall"]["chars_s"])
    comp_ratio = ratios[best]
    s3_ratio = ratios.get("S3")
    best_rows = {sn: metrics[sn]["overall"] for sn in stages_present}
    healthy = best_rows[best]["rate429"] <= 95.0 and best_rows[best]["ok200"] >= 20
    # regions contributing in best stage
    br = metrics[best].get("per_region") or {}
    nregion_ok = sum(1 for _r, m in br.items() if m.get("ok200", 0) > 0)
    collapse = bool(s3_ratio is not None and s3_ratio < 1.4)

    detail = {"comp_ratio_vs_19064_8": comp_ratio, "best_stage": best,
              "stage_ratios": ratios, "s3_repro_target": S3_REPRO_EXPECT,
              "s3_ratio_observed": s3_ratio, "s3_collapse": collapse,
              "best_rate429": best_rows[best]["rate429"], "best_ok200": best_rows[best]["ok200"],
              "regions_with_ok_in_best": nregion_ok, "healthy_429": healthy}
    if collapse and comp_ratio < 2.8:
        return "DEGRADED", "sub-region stacking collapse (S3 ratio %.2f < 1.4) and comp %.2f < 2.8" % (s3_ratio, comp_ratio), detail
    if comp_ratio >= 2.8 and healthy:
        return "OK", "composite ratio %.2f >= 2.8, best=%s rate429=%.1f%% regions_ok=%d" % (
            comp_ratio, best, best_rows[best]["rate429"], nregion_ok), detail
    if comp_ratio >= 1.9:
        return "MID", "composite ratio %.2f in [1.9,2.8) best=%s rate429=%.1f%%" % (
            comp_ratio, best, best_rows[best]["rate429"]), detail
    return "DEGRADED", "composite ratio %.2f < 1.9 (best=%s rate429=%.1f%% collapse=%s)" % (
        comp_ratio, best, best_rows[best]["rate429"], collapse), detail


def sum_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    s0_rows = [json.loads(x) for x in open(os.path.join(OUT_DIR, "fires_S0.jsonl"), encoding="utf-8") if x.strip()] \
        if os.path.exists(os.path.join(OUT_DIR, "fires_S0.jsonl")) else []
    s0_row = s0_rows[-1] if s0_rows else {}
    s05 = {}
    p05 = os.path.join(OUT_DIR, "fires_S0_5.jsonl")
    if os.path.exists(p05):
        for line in open(p05, encoding="utf-8"):
            line = line.strip()
            if not line:
                continue
            r = json.loads(line)
            s05[r.get("model", r.get("model_tag"))] = {"status": r["status"], "chars": r["chars"],
                                                       "events": r["events"], "reqid": r["reqid"],
                                                       "err": r["err"][:220]}
    s1 = {}
    p1 = os.path.join(OUT_DIR, "fires_S1.jsonl")
    if os.path.exists(p1):
        for line in open(p1, encoding="utf-8"):
            line = line.strip()
            if not line:
                continue
            r = json.loads(line)
            s1[r["region"]] = {"status": r["status"], "chars": r["chars"], "events": r["events"],
                               "err": r["err"][:200]}
    metrics = {}
    for sn in ("S2", "S3", "S4"):
        rows = read_jsonl(sn)
        if not rows:
            continue
        metrics[sn] = {
            "overall": infer_metrics(rows),
            "per_region": group_metrics(rows, lambda r: r["region"]),
            "per_model": group_metrics(rows, lambda r: r["model"]),
            "per_lane": group_metrics(rows, lambda r: r.get("lane", r["region"])),
        }
    verdict_core, reason, detail = judge_composite(s0_row, s05, s1, metrics)
    result = {"tag": TAG, "intent": INTENT, "ts": iso(),
              "verdict_core": verdict_core,
              "verdict_full": "%s_%s" % (TAG, verdict_core),
              "reason": reason, "detail": detail,
              "s0": s0_row, "s0_5": s05, "s1": s1,
              "stages": {sn: {"overall": metrics[sn]["overall"],
                              "per_region": {k: {kk: v[kk] for kk in ("n", "ok200", "rate429", "chars_s", "ok_req_s")}
                                             for k, v in (metrics[sn].get("per_region") or {}).items()},
                              "per_model": {k: {kk: v[kk] for kk in ("n", "ok200", "rate429", "chars_s")}
                                            for k, v in (metrics[sn].get("per_model") or {}).items()}}
                         for sn in metrics},
              "baseline_chars_s": BASELINE_CHARS_S,
              "body_sha256": BODY_SHA256, "body_len": len(BODY),
              "fired": FIRED["n"], "cap": CAP,
              "region8": REGIONS_8, "region_neg": REGIONS_NEG}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=1)
    print("FINAL", result["verdict_full"], "|", reason)
    return result


def selftest():
    assert len(BODY) == BODY_SIZE
    assert sha256_hex(BODY) == BODY_SHA256, "body sha mismatch %s" % sha256_hex(BODY)
    # metrics synthetic
    rows = [{"status": 200, "chars": 16000, "t_epoch": 100.0 + i * 1.0, "lat": 0.2} for i in range(10)]
    rows += [{"status": 429, "t_epoch": 100.0 + i * 0.5, "lat": 0.05} for i in range(10)]
    m = infer_metrics(rows)
    assert m["ok200"] == 10 and m["n429"] == 10 and m["rate429"] == 50.0, m
    assert m["chars"] == 160000 and m["chars_s"] > 0, m
    # judge synthetic: OK case
    s0ok = {"ok": True}
    s05ok = {MODEL_OPUS: {"status": 200, "chars": 16000, "events": 2},
             MODEL_FABLE: {"status": 200, "chars": 16000, "events": 2}}
    mk = lambda cs, r429=30.0: {"overall": {"n": 200, "ok200": 150, "rate429": r429, "chars_s": cs}, "per_region": {"us-east-1": {"ok200": 50}}}
    v, why, d = judge_composite(s0ok, s05ok, {}, {"S2": mk(30000), "S3": mk(59000), "S4": mk(61000)})
    assert v == "OK", (v, why)
    v2, _, _ = judge_composite(s0ok, s05ok, {}, {"S2": mk(20000), "S3": mk(40000), "S4": mk(45000)})
    assert v2 == "MID", v2
    v3, _, _ = judge_composite(s0ok, s05ok, {}, {"S2": mk(18000), "S3": mk(20000), "S4": mk(22000)})
    assert v3 == "DEGRADED", v3
    v4, _, _ = judge_composite({"ok": False, "err": "x"}, s05ok, {}, {"S2": mk(99999)})
    assert v4 == "BLOCKED", v4
    v5, _, _ = judge_composite(s0ok, {MODEL_OPUS: {"status": 403, "chars": 0, "events": 0},
                                      MODEL_FABLE: s05ok[MODEL_FABLE]}, {}, {"S2": mk(99999)})
    assert v5 == "OPUS_ABSENT", v5
    print("RUNNER_SELFTEST_OK 9/9")
    return True


def wait_phase():
    if not SYNC_T0:
        raise SystemExit("SYNC_T0 missing")
    while True:
        left = SYNC_T0 - now()
        if left <= 0:
            print("WAIT_DONE_T0 %s" % iso())
            return
        time.sleep(min(535.0, left))


def fire_phase():
    import boto3
    from botocore.config import Config
    os.makedirs(OUT_DIR, exist_ok=True)
    load_creds()
    sts = boto3.client("sts", region_name=REGION_MAIN, aws_access_key_id=CREDS["ak"],
                       aws_secret_access_key=CREDS["sk"],
                       config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=30))
    print("FIRE_ENTER", iso(), "t0=%s" % iso(SYNC_T0), flush=True)
    t0r = iso(now())
    r0 = s0(sts)
    r0["stage"] = "S0"
    emit("fires_S0.jsonl", r0)
    print("S0", json.dumps(r0)[:300], flush=True)
    if not r0.get("ok"):
        sum_phase()
        return
    # S0.5 device gate
    s05 = s05_phase()
    print("S0_5", json.dumps(s05)[:500], flush=True)
    op_ok = s05[MODEL_OPUS]["status"] == 200 and s05[MODEL_OPUS]["chars"] > 0 and s05[MODEL_OPUS]["events"] >= 2
    fb_ok = s05[MODEL_FABLE]["status"] == 200 and s05[MODEL_FABLE]["chars"] > 0 and s05[MODEL_FABLE]["events"] >= 2
    if not (op_ok and fb_ok):
        emit("gate_fail.jsonl", {"ts": iso(), "s05": s05})
        sum_phase()
        return
    # S1 allowlist re-probe
    s1 = s1_allowlist()
    emit("s1_map.json", s1)
    print("S1_MAP", json.dumps({k: v["class"] for k, v in s1.items()}), flush=True)
    live = [r for r in REGIONS_8 if s1.get(r, {}).get("class", "").startswith("ALIVE")]
    if len(live) < 8:
        live += [r for r in REGIONS_10 if r not in live and s1.get(r, {}).get("class", "").startswith("ALIVE")]
    live = live[:8]
    if len(live) < 4:
        emit("gate_fail.jsonl", {"ts": iso(), "reason": "too_few_live_regions", "live": live})
        sum_phase()
        return
    time.sleep(10)
    # S2 dual-model x live x 3 lane/model 240s
    plan2 = [(reg, mdl) for reg in live for mdl in (MODEL_OPUS, MODEL_FABLE) for _ in range(3)]
    st2 = run_stage("S2", plan2, 240)
    print("S2_DONE", json.dumps({k: st2[k] for k in ("lanes", "span")}), flush=True)
    time.sleep(15)
    # S3 opus x live x 14 lane 240s
    plan3 = [(reg, MODEL_OPUS) for reg in live for _ in range(14)]
    st3 = run_stage("S3", plan3, 240)
    print("S3_DONE", json.dumps({k: st3[k] for k in ("lanes", "span")}), flush=True)
    time.sleep(15)
    # S4 dual-model x live x 6 lane/model 180s
    plan4 = [(reg, mdl) for reg in live for mdl in (MODEL_OPUS, MODEL_FABLE) for _ in range(6)]
    st4 = run_stage("S4", plan4, 180)
    print("S4_DONE", json.dumps({k: st4[k] for k in ("lanes", "span")}), flush=True)
    print("FIRE_EXIT", iso(), flush=True)
    sum_phase()


def s05_phase():
    out = {}
    for model in (MODEL_OPUS, MODEL_FABLE):
        r = fire_one(REGION_MAIN, model, "S05-%04x" % random.randrange(65536))
        r["stage"] = "S0_5"
        emit("fires_S0_5.jsonl", r)
        out[model] = {"status": r["status"], "chars": r["chars"], "events": r["events"],
                      "reqid": r["reqid"], "err": r["err"][:220],
                      "head": r.get("head", ""), "tail": r.get("tail", "")}
        time.sleep(2)
    return out


def sha12(x):
    import hashlib
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def preflight():
    c = load_creds()
    assert c["ak"].startswith("AKIA") and len(c["ak"]) == 20, "ak shape"
    assert len(c["sk"]) == 40 and not c["sk"].startswith("AKIA"), "sk shape"
    assert sha12(c["ak"]) == AK_SHA12, "ak sha12"
    assert sha12(c["sk"]) == SK_SHA12, "sk sha12"
    assert sha12(c["acct"]) == ACCT_SHA12, "acct sha12"
    assert sha256_hex(BODY) == BODY_SHA256, "body sha"
    print("PREFLIGHT_OK acct=%s ak12=%s sk12=%s body_sha=%s" % (
        c["acct"], sha12(c["ak"]), sha12(c["sk"]), BODY_SHA256[:12]))


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if cmd == "selftest":
        selftest()
        print("STATIC_OK")
    elif cmd == "preflight":
        preflight()
    elif cmd == "wait":
        wait_phase()
    elif cmd == "fire":
        fire_phase()
    elif cmd == "sum":
        sum_phase()
    elif cmd == "info":
        print(json.dumps({"tag": TAG, "intent": INTENT, "branch": BRANCH, "wf": WF,
                          "secret_env": SECRET_ENV, "expect_acct": EXPECT_ACCT,
                          "body_sha256": BODY_SHA256, "regions": REGIONS_10}, indent=1))
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
