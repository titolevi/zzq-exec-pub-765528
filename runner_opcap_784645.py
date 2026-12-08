#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# B2-OPCAP-1 runner (intent 784645)
# Measures OptimizePrompt (bedrock-agent-runtime) concurrency ladder / IM-bucket separation / CE billing.
# Runs ONLY inside GitHub Actions runner. Single mode: fire
import json, os, sys, time, threading, statistics
from datetime import datetime, timezone

TAG = "OPCAP"
INTENT = 784645
MODEL = "anthropic.claude-opus-5-5"
REGION_MAIN = "us-west-2"
REGION_FALLBACK = "us-east-1"
LEVELS = [2, 5, 10, 20]
CAP = 60                      # hard fire cap per account (inference calls)
ACCT = os.environ.get("OPCAP_ACCT", "").strip()
JOB = os.environ.get("OPCAP_JOB", "J00")
OUT = os.environ.get("OPCAP_OUT", "out_opcap_784645")
RUN_ID = os.environ.get("OPCAP_RUN_ID", "")
KEYS = os.environ.get("OPCAP_KEYS", "")

_lock = threading.Lock()
_fires = [0]


def iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def log(*a):
    print(*a, flush=True)


def budget_take():
    with _lock:
        if _fires[0] >= CAP:
            return False
        _fires[0] += 1
        return True


def load_entries():
    if not KEYS:
        raise SystemExit("OPCAP_KEYS missing")
    d = json.loads(KEYS)
    ents = d.get("entries") or []
    if not ents:
        raise SystemExit("OPCAP_KEYS no entries")
    return ents


_cli = {}
_cli_lock = threading.Lock()


def boto_client(svc, ent, region):
    key = (svc, region, ent.get("ak"))
    with _cli_lock:
        c = _cli.get(key)
        if c is not None:
            return c
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"total_max_attempts": 1, "mode": "standard"},
                 connect_timeout=10, read_timeout=30)
    c = boto3.client(svc, region_name=region,
                     aws_access_key_id=ent["ak"], aws_secret_access_key=ent["sk"],
                     config=cfg)
    with _cli_lock:
        _cli[key] = c
    return c


def err_info(e):
    try:
        r = e.response
        code = r["Error"]["Code"]
        msg = r["Error"].get("Message", "")
        http = r.get("ResponseMetadata", {}).get("HTTPStatusCode")
        return code, http, msg
    except Exception:
        return type(e).__name__, None, str(e)


def op_fire(ent, region, text, level, lane):
    if not budget_take():
        return {"ts": iso(), "kind": "op", "level": level, "lane": lane, "skip": "budget"}
    ag = boto_client("bedrock-agent-runtime", ent, region)
    t0 = time.time()
    rec = {"ts": iso(), "kind": "op", "region": region, "level": level, "lane": lane}
    try:
        r = ag.optimize_prompt(input={"textPrompt": {"text": text}}, targetModelId=MODEL)
        chars = 0
        # optimizedPrompt is an iterable EventStream: {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": ...}}}}
        for ev in ((r or {}).get("optimizedPrompt") or []):
            chars += len(((((ev or {}).get("optimizedPromptEvent") or {})
                           .get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text") or "")
        rec.update(http=200, code="OK", chars=chars, lat=round(time.time() - t0, 3))
    except Exception as e:
        code, http, msg = err_info(e)
        rec.update(http=http, code=code, err=(msg or "")[:300], chars=0,
                   lat=round(time.time() - t0, 3))
    return rec


def im_fire(ent, region, nonce, level, lane):
    if not budget_take():
        return {"ts": iso(), "kind": "im", "level": level, "lane": lane, "skip": "budget"}
    rt = boto_client("bedrock-runtime", ent, region)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 8,
                       "messages": [{"role": "user",
                                     "content": "Reply with exactly: " + nonce}]})
    t0 = time.time()
    rec = {"ts": iso(), "kind": "im", "region": region, "level": level, "lane": lane}
    try:
        r = rt.invoke_model(modelId=MODEL, body=body,
                            contentType="application/json", accept="application/json")
        j = json.loads(r["body"].read())
        txt = ""
        for blk in (j.get("content") or []):
            txt += (blk or {}).get("text", "") or ""
        rec.update(http=200, code="OK", chars=len(txt), ok_nonce=(nonce in txt),
                   head=txt[:80], lat=round(time.time() - t0, 3))
    except Exception as e:
        code, http, msg = err_info(e)
        rec.update(http=http, code=code, err=(msg or "")[:300], chars=0,
                   lat=round(time.time() - t0, 3))
    return rec


def is_429(rec):
    return rec.get("http") == 429 or rec.get("code") in (
        "ThrottlingException", "TooManyRequestsException", "ServiceQuotaExceededException")


def agg(recs, wall):
    n = len(recs)
    n200 = sum(1 for r in recs if r.get("http") == 200)
    n429 = sum(1 for r in recs if is_429(r))
    lats = [r["lat"] for r in recs if isinstance(r.get("lat"), (int, float))]
    chars = sum(int(r.get("chars") or 0) for r in recs)
    codes = {}
    for r in recs:
        c = r.get("code") or r.get("skip") or "?"
        codes[c] = codes.get(c, 0) + 1
    out = {"n": n, "n200": n200, "n429": n429,
           "p429": round(n429 * 100.0 / n, 2) if n else None,
           "chars_sum": chars,
           "chars_s": round(chars / wall, 1) if wall and wall > 0 else None,
           "codes": codes}
    if lats:
        out.update(lat_med=round(statistics.median(lats), 3),
                   lat_p90=round(sorted(lats)[max(0, int(len(lats) * 0.9) - 1)], 3),
                   lat_max=round(max(lats), 3))
    return out


def run_parallel(level, fn):
    recs = []
    bar = threading.Barrier(level)

    def lane(i):
        bar.wait()
        rec = fn(i)
        with _lock:
            recs.append(rec)

    ths = [threading.Thread(target=lane, args=(i,)) for i in range(level)]
    w0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    return recs, time.time() - w0


def prompt_for(level, lane, nonce, phase="opcap"):
    return ("Rewrite this text to be clearer, keep it one short paragraph: "
            "The quarterly research memo says that the launch window moved from spring to early summer, "
            "and the team should update the shared calendar before the planning review on Friday. "
            "Context token: %s-%s-L%d-N%d." % (phase, nonce, level, lane))


def main_fire():
    os.makedirs(OUT, exist_ok=True)
    entries = load_entries()
    ent = None
    for e in entries:
        if str(e.get("acct")) == ACCT:
            ent = e
            break
    if ent is None:
        log("ACCT_NOT_IN_SEALED", ACCT)
        sys.exit(2)
    summary = {"tag": TAG, "intent": INTENT, "job": JOB, "acct": ACCT,
               "run_id": RUN_ID, "utc": iso(), "region_main": REGION_MAIN}
    fires_path = os.path.join(OUT, "fires_%s.jsonl" % JOB)
    fh = open(fires_path, "a", encoding="utf-8")

    def save():
        json.dump(summary, open(os.path.join(OUT, "summary_%s.json" % JOB), "w"),
                  ensure_ascii=False, indent=1)
        fh.flush()

    nonce = "%08x" % (int(time.time() * 1000) & 0xffffffff)

    # ---- 1) STS identity ----
    try:
        sts = boto_client("sts", ent, "us-east-1")
        ident = sts.get_caller_identity()
        summary["sts"] = {"account": ident.get("Account"), "arn": ident.get("Arn"),
                          "match": str(ident.get("Account")) == ACCT}
    except Exception as e:
        code, http, msg = err_info(e)
        summary["sts"] = {"error": code, "http": http, "msg": (msg or "")[:200]}
    save()
    if not summary.get("sts", {}).get("match"):
        log("STS_MISMATCH_OR_ERR", json.dumps(summary.get("sts"), ensure_ascii=False))
        sys.exit(2)

    # ---- 2) OP baseline (16K gate recheck: chars>0) ----
    region = REGION_MAIN
    base = op_fire(ent, region, prompt_for(0, 0, nonce, "base"), 0, 0)
    fh.write(json.dumps(base, ensure_ascii=False) + "\n")
    if base.get("http") != 200 or not base.get("chars"):
        # region fallback once
        base_e1 = op_fire(ent, REGION_FALLBACK, prompt_for(0, 0, nonce, "baseE1"), 0, 0)
        fh.write(json.dumps(base_e1, ensure_ascii=False) + "\n")
        if base_e1.get("http") == 200 and base_e1.get("chars"):
            region = REGION_FALLBACK
            base = base_e1
            summary["region_fallback"] = REGION_FALLBACK
    summary["baseline"] = base
    summary["region_used"] = region
    save()
    # ---- 6) CE billing (read-only, one attempt) ----
    try:
        ce = boto_client("ce", ent, "us-east-1")
        r = ce.get_cost_and_usage(
            TimePeriod={"Start": "2026-12-06", "End": "2026-12-09"},
            Granularity="DAILY", Metrics=["UsageQuantity", "UnblendedCost"],
            Filter={"Dimensions": {"Key": "SERVICE", "Values": ["Amazon Bedrock"]}},
            GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}])
        days = []
        for t in r.get("ResultsByTime", []):
            row = {"day": t.get("TimePeriod", {}).get("Start"), "groups": []}
            for g in t.get("Groups", [])[:40]:
                q = (g.get("Metrics", {}).get("UsageQuantity") or {}).get("Amount")
                c = (g.get("Metrics", {}).get("UnblendedCost") or {}).get("Amount")
                try:
                    qf = float(q or 0); cf = float(c or 0)
                except Exception:
                    qf, cf = 0, 0
                if qf or cf:
                    row["groups"].append({"usage_type": (g.get("Keys") or [""])[0],
                                          "qty": round(qf, 4), "cost": round(cf, 6)})
            row["groups"].sort(key=lambda x: -x["qty"])
            row["groups"] = row["groups"][:20]
            days.append(row)
        summary["ce"] = {"ok": True, "days": days}
    except Exception as e:
        code, http, msg = err_info(e)
        summary["ce"] = {"ok": False, "code": code, "http": http, "msg": (msg or "")[:240]}
    save()

    if not (base.get("http") == 200 and base.get("chars")):
        summary["verdict_hint"] = "OP_BASELINE_FAIL"
        save()
        log("OP_BASELINE_FAIL", json.dumps(base, ensure_ascii=False)[:300])
        sys.exit(0)

    # ---- 3) OP concurrency ladder ----
    boto_client("bedrock-agent-runtime", ent, region)  # pre-create client (connection warm)
    ladder = []
    max_clean = 0
    p429_first = None
    for lv in LEVELS:
        recs, wall = run_parallel(lv, lambda i, lv=lv: op_fire(
            ent, region, prompt_for(lv, i, nonce), lv, i))
        for r in recs:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
        a = agg(recs, wall)
        a["level"] = lv
        a["wall_s"] = round(wall, 3)
        ladder.append(a)
        save()
        log("LADDER", json.dumps(a, ensure_ascii=False))
        if a["n429"] > 0 or a["n200"] < lv:
            if p429_first is None:
                p429_first = lv
            break
        max_clean = lv
        time.sleep(2)
    summary["ladder"] = ladder
    summary["op_conc_max_clean"] = max_clean
    summary["p429_first"] = p429_first
    save()

    # ---- 4) IM probe (same account) ----
    boto_client("bedrock-runtime", ent, region)
    im = im_fire(ent, region, "IMCAP-" + nonce[:6], 0, 0)
    fh.write(json.dumps(im, ensure_ascii=False) + "\n")
    summary["im_probe"] = im
    save()
    im_ok = im.get("http") == 200
    summary["im_available"] = im_ok

    # ---- 5) cross test: IM 10 lanes || OP 10 lanes (only if IM available) ----
    if im_ok:
        cross = {"im": [], "op": []}
        lanes_im, lanes_op = 10, min(10, max(max_clean, 1))
        bar = threading.Barrier(lanes_im + lanes_op)

        def cim(i):
            bar.wait()
            r = im_fire(ent, region, "XCIM-" + nonce[:6], 1, i)
            with _lock:
                cross["im"].append(r)

        def cop(i):
            bar.wait()
            r = op_fire(ent, region, prompt_for(1, i, nonce, "cross"), 1, 100 + i)
            with _lock:
                cross["op"].append(r)

        ths = [threading.Thread(target=cim, args=(i,)) for i in range(lanes_im)]
        ths += [threading.Thread(target=cop, args=(i,)) for i in range(lanes_op)]
        w0 = time.time()
        for t in ths:
            t.start()
        for t in ths:
            t.join()
        wall = time.time() - w0
        for r in cross["im"] + cross["op"]:
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
        summary["cross"] = {"wall_s": round(wall, 3),
                            "im": agg(cross["im"], wall),
                            "op": agg(cross["op"], wall),
                            "op_lanes": lanes_op}
        save()
        log("CROSS", json.dumps(summary["cross"], ensure_ascii=False))

    summary["fires_total"] = _fires[0]
    summary["done_utc"] = iso()
    save()
    fh.close()
    log("DONE", JOB, ACCT, "fires=%d" % _fires[0])


if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] != "fire":
        print("usage: runner_opcap_784645.py fire")
        sys.exit(1)
    main_fire()
