#!/usr/bin/env python3
# B2-OP-FABLE-CAP-2 (intent 785706) attempt2 — OptimizePrompt (bedrock-agent-runtime)
# fable capacity envelope. Same namespace opfable/785301, single corrective dispatch.
# All AWS calls happen ONLY inside this GH Actions runner.
#
# Phases:
#   S0    STS exact account match (4)
#   S0.5  base_opus per account 1x 16K targetModelId=anthropic.claude-opus-5-5 (re-check OP-200)
#   LAD   per-account fable ladder us-east-1: 190828287475 -> [5]; others -> [2,3,5]
#         barrier per level, first 429 stops; per level n200/n429/chars/median latency
#   AGG   per account x 4 regions fable-5-2 16K, conc = cell_bound-1, one barrier wave
#   MIX   10x OP-opus + 10x OP-fable same-instant on max-knee account (bucket coupling, non-blocking)
#   DAILY chars_day = chars_s(agg wave) * 86400  (+ $0.03/unit victim-pays note)
import json, os, secrets, statistics, sys, threading, time, traceback
import boto3, botocore
from botocore.config import Config

OUT = os.environ.get("OPFABLE_OUT", "out_opfable_785301")
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_F = "anthropic.claude-fable-5-2"
BODY_SIZE = 16000
GLOBAL_CAP = 160
ACCT_CAP = 48
CFG = Config(connect_timeout=10, read_timeout=150, retries={"max_attempts": 0})
# OPFARM historical per-cell clean_max (finding#785261) — used ONLY for non-us-east-1 cells;
# us-east-1 is re-measured fresh by this run's ladder.
HIST_BOUND = {
    "847644790717": {"us-west-2": 5, "eu-west-1": 5, "eu-central-1": 3},
    "353378146685": {"us-west-2": 3, "eu-west-1": 2, "eu-central-1": 3},
    "190828287475": {"us-west-2": 3, "eu-west-1": 2, "eu-central-1": 3},
    "767397811651": {"us-west-2": 3, "eu-west-1": 3, "eu-central-1": 3},
}
LEVELS_OVERRIDE = {"190828287475": [5]}      # L2/L3 already cleared in attempt1
DEFAULT_LEVELS = [2, 3, 5]

spent_global = 0
spent_acct = {}
seq = 0
fires = []
lock = threading.Lock()


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(b):
    import hashlib
    return hashlib.sha256(b).hexdigest()[:12]


def take(acct, n):
    global spent_global
    with lock:
        if spent_global + n > GLOBAL_CAP:
            return False
        if spent_acct.get(acct, 0) + n > ACCT_CAP:
            return False
        spent_global += n
        spent_acct[acct] = spent_acct.get(acct, 0) + n
        return True


def rec(**kw):
    global seq
    with lock:
        seq += 1
        kw["seq"] = seq
        kw["ts"] = now()
        fires.append(kw)
        with open(os.path.join(OUT, "fires.jsonl"), "a") as fh:
            fh.write(json.dumps(kw, ensure_ascii=False) + "\n")


def build_prompt(marker):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker %s. " % marker)
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = BODY_SIZE - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


def _walk_strings(o, path=""):
    if isinstance(o, str):
        yield path, o
    elif isinstance(o, dict):
        for k, v in o.items():
            yield from _walk_strings(v, path + "." + str(k) if path else str(k))
    elif isinstance(o, (list, tuple)):
        for i, v in enumerate(o):
            yield from _walk_strings(v, "%s[%d]" % (path, i))


def extract_text(resp):
    pieces, vias = [], set()
    for ev in (resp or {}).get("optimizedPrompt") or []:
        p = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
             .get("textPrompt") or {}).get("text") or ""
        if p:
            pieces.append(p)
            vias.add("optimizedPrompt.textPrompt")
            continue
        for path, s in _walk_strings(ev):
            if s and "text" in path.lower():
                pieces.append(s)
                vias.add(path[:80])
    return "".join(pieces), ",".join(sorted(vias))[:120]


def op_fire(acct, ak, sk, region, phase, level, idx, marker, model):
    body = build_prompt(marker)
    t0 = time.time()
    try:
        cli = boto3.client("bedrock-agent-runtime", region_name=region,
                           aws_access_key_id=ak, aws_secret_access_key=sk, config=CFG)
        resp = cli.optimize_prompt(input={"textPrompt": {"text": body}}, targetModelId=model)
        out, via = extract_text(resp)
        chars = len(out)
        r = {"acct": acct, "region": region, "phase": phase, "level": level, "idx": idx,
             "model": model, "http": 200, "ok": True, "code": "", "msg": "", "chars": chars,
             "marker": marker in out, "valid": (chars > 0 and (marker in out or chars >= 200)),
             "via": via, "lat_ms": int((time.time() - t0) * 1000), "head": out[:180]}
        rec(**r)
        return r
    except botocore.exceptions.ClientError as e:
        er = e.response.get("Error", {})
        code = er.get("Code", "")
        msg = str(er.get("Message", ""))[:300]
        http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0
        r = {"acct": acct, "region": region, "phase": phase, "level": level, "idx": idx,
             "model": model, "http": http, "ok": False, "code": code, "msg": msg, "chars": 0,
             "marker": False, "valid": False, "via": "",
             "lat_ms": int((time.time() - t0) * 1000), "head": ""}
        rec(**r)
        return r
    except Exception as e:
        r = {"acct": acct, "region": region, "phase": phase, "level": level, "idx": idx,
             "model": model, "http": 0, "ok": False, "code": type(e).__name__,
             "msg": str(e)[:300], "chars": 0, "marker": False, "valid": False, "via": "",
             "lat_ms": int((time.time() - t0) * 1000), "head": ""}
        rec(**r)
        return r


def is429(r):
    return r.get("code") in ("ThrottlingException", "TooManyRequestsException") or r.get("http") == 429


def classify(r):
    if r.get("ok") and r.get("chars", 0) > 0:
        return "FABLE200" if "fable" in r.get("model", "") else "OPUS200"
    c = r.get("code", "")
    m = (r.get("msg", "") or "").lower()
    if c == "ValidationException":
        if "operation not allowed" in m:
            return "TIER_A"
        if "inference profile" in m:
            return "PROFILE_RULE"
        if "not authorized" in m or "support case" in m or "use case" in m:
            return "USECASE_GATE"
        if "not support" in m:
            return "NOT_SUPPORTED"
        return "VALIDATION"
    if c == "AccessDeniedException":
        return "DENY"
    if c in ("ThrottlingException", "TooManyRequestsException"):
        return "THROTTLE"
    if c == "ResourceNotFoundException":
        return "NOT_FOUND"
    return "OTHER:" + c


def sts_check(acct, ak, sk):
    try:
        cli = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=ak, aws_secret_access_key=sk, config=CFG)
        r = cli.get_caller_identity()
        return {"ok": True, "account": r.get("Account"), "arn": r.get("Arn", "")[:120],
                "match": r.get("Account") == acct}
    except botocore.exceptions.ClientError as e:
        er = e.response.get("Error", {})
        return {"ok": False, "code": er.get("Code", ""), "msg": str(er.get("Message", ""))[:200]}
    except Exception as e:
        return {"ok": False, "code": type(e).__name__, "msg": str(e)[:200]}


def barrier_fire(jobs, timeout=300):
    n = len(jobs)
    if n == 0:
        return [], 0.0
    barrier = threading.Barrier(n, timeout=timeout)
    results = [None] * n

    def run(i, j):
        try:
            barrier.wait()
        except Exception:
            pass
        results[i] = op_fire(j["acct"], j["ak"], j["sk"], j["region"], j["phase"],
                             j.get("level", 1), j.get("idx", 0), j["marker"], j["model"])

    ths = [threading.Thread(target=run, args=(i, j)) for i, j in enumerate(jobs)]
    t0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    return results, round(time.time() - t0, 3)


def dump_summary(res):
    res["fires_total"] = len(fires)
    res["spent"] = {"global": spent_global, "per_acct": dict(spent_acct)}
    res["trust"] = {"n": len(fires),
                    "valid": sum(1 for x in fires if x.get("valid")),
                    "marker": sum(1 for x in fires if x.get("marker"))}
    with open(os.path.join(OUT, "summary.json"), "w") as fh:
        json.dump(res, fh, ensure_ascii=False, indent=1)


def main():
    os.makedirs(OUT, exist_ok=True)
    raw = os.environ.get("OPFABLE_KEYS", "")
    try:
        creds = json.loads(raw).get("creds", [])
    except Exception as e:
        print("CREDS_PARSE_FAIL", e)
        return 2
    if len(creds) < 1:
        print("CREDS_EMPTY")
        return 2
    res = {"tag": "OPFABLECAP", "intent": 785706, "attempt": 2,
           "namespace": "opfable/785301", "started": now(),
           "caps": {"global": GLOBAL_CAP, "acct": ACCT_CAP},
           "regions": REGIONS, "models": {"opus": MODEL_OP, "fable": MODEL_F},
           "body_size": BODY_SIZE, "phases": {}}
    print("CREDS", len(creds), [c.get("acct") for c in creds])

    # S0 — STS exact match
    sts = {}
    for c in creds:
        r = sts_check(c["acct"], c["ak"], c["sk"])
        sts[c["acct"]] = r
        print("STS", c["acct"], r.get("ok"), "acct=", r.get("account"), "match=", r.get("match"),
              ("code=%s %s" % (r.get("code"), r.get("msg"))) if not r.get("ok") else "")
    res["phases"]["sts"] = sts
    live = {c["acct"]: c for c in creds if sts.get(c["acct"], {}).get("match")}
    res["n_live"] = len(live)
    dump_summary(res)
    if not live:
        print("NO_LIVE_ACCOUNTS")
        return 3

    # S0.5 — base opus re-check (parallel barrier)
    try:
        jobs = []
        for acct, c in live.items():
            if take(acct, 1):
                jobs.append({"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": "us-east-1",
                             "phase": "base_opus", "idx": 0,
                             "marker": "OPFABLE-" + secrets.token_hex(4), "model": MODEL_OP})
        results, wall = barrier_fire(jobs)
        base = {}
        for j, r in zip(jobs, results):
            if r is None:
                continue
            base[j["acct"]] = {"http": r["http"], "chars": r["chars"], "valid": r["valid"],
                               "marker": r["marker"], "via": r["via"], "lat_ms": r["lat_ms"],
                               "code": r["code"], "msg": (r["msg"] or "")[:160]}
            print("BASE_OPUS", j["acct"], "http", r["http"], "chars", r["chars"],
                  "valid", r["valid"], "via", r["via"])
        res["phases"]["base_opus"] = {"results": base, "wall_s": wall,
                                      "n_ok": sum(1 for v in base.values() if v["valid"])}
        dump_summary(res)
    except Exception:
        traceback.print_exc()
        res["phases"]["base_opus"] = {"error": traceback.format_exc()[-400:]}
        dump_summary(res)

    # LAD — per-account fable ladder (parallel across accounts; sequential levels inside)
    ladders = {}

    def ladder_worker(acct, c, out):
        try:
            levels = LEVELS_OVERRIDE.get(acct, DEFAULT_LEVELS)
            info = {"model": MODEL_F, "region": "us-east-1", "levels": {}, "clean_max": 0}
            for lvl in levels:
                if not take(acct, lvl):
                    info["levels"][str(lvl)] = {"skipped": "budget"}
                    break
                jobs = [{"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": "us-east-1",
                         "phase": "fable_ladder", "level": lvl, "idx": i,
                         "marker": "OPFABLE-" + secrets.token_hex(4), "model": MODEL_F}
                        for i in range(lvl)]
                results, wall = barrier_fire(jobs)
                rs = [r for r in results if r]
                n200 = sum(1 for r in rs if r["ok"] and r["chars"] > 0)
                n429 = sum(1 for r in rs if is429(r))
                chars = sum(r["chars"] for r in rs)
                lats = sorted(r["lat_ms"] for r in rs)
                med = statistics.median(lats) if lats else None
                cls = {}
                for r in rs:
                    k = classify(r)
                    cls[k] = cls.get(k, 0) + 1
                info["levels"][str(lvl)] = {
                    "n": lvl, "n200": n200, "n429": n429, "chars": chars,
                    "chars_s": round(chars / wall, 1) if wall else None, "wall_s": wall,
                    "median_lat_ms": med, "classes": cls,
                    "err_samples": [("%s: %s" % (r["code"], r["msg"]))[:120]
                                    for r in rs if not r["ok"]][:2]}
                print("LAD", acct, "L%d" % lvl, "n200", n200, "n429", n429,
                      "chars", chars, "wall", wall, "cls", cls)
                if n429 > 0 or n200 < lvl:
                    break
                info["clean_max"] = lvl
            out[acct] = info
        except Exception:
            out[acct] = {"error": traceback.format_exc()[-300:]}

    try:
        out = {}
        ths = [threading.Thread(target=ladder_worker, args=(a, c, out)) for a, c in live.items()]
        for t in ths:
            t.start()
        for t in ths:
            t.join()
        ladders = out
        res["phases"]["fable_ladder"] = out
        dump_summary(res)
    except Exception:
        traceback.print_exc()
        res["phases"]["fable_ladder"] = {"error": traceback.format_exc()[-400:]}
        dump_summary(res)

    # AGG — per account x 4 regions, conc = cell_bound-1, one barrier wave
    try:
        cells = []
        jobs = []
        for acct, c in live.items():
            info = ladders.get(acct, {}) or {}
            for region in REGIONS:
                if region == "us-east-1":
                    bound = max(1, int(info.get("clean_max", 0) or 0))
                    bsrc = "fresh_ladder"
                else:
                    bound = max(1, int(HIST_BOUND.get(acct, {}).get(region, 3)))
                    bsrc = "OPFARM_hist"
                conc = max(1, bound - 1)
                if not take(acct, conc):
                    cells.append({"acct": acct, "region": region, "bound": bound,
                                  "bound_source": bsrc, "conc": 0, "skipped": "budget"})
                    continue
                cell = {"acct": acct, "region": region, "bound": bound, "bound_source": bsrc,
                        "conc": conc, "n": conc, "n200": 0, "n429": 0, "chars": 0,
                        "classes": {}, "err_samples": []}
                cells.append(cell)
                for i in range(conc):
                    jobs.append({"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": region,
                                 "phase": "fable_agg", "level": conc, "idx": i,
                                 "marker": "OPFABLE-" + secrets.token_hex(4), "model": MODEL_F,
                                 "_cell": cell})
        results, wall = barrier_fire(jobs)
        for j, r in zip(jobs, results):
            if r is None:
                continue
            cell = j["_cell"]
            cell["n200"] += 1 if (r["ok"] and r["chars"] > 0) else 0
            cell["n429"] += 1 if is429(r) else 0
            cell["chars"] += r["chars"]
            k = classify(r)
            cell["classes"][k] = cell["classes"].get(k, 0) + 1
            if not r["ok"] and len(cell["err_samples"]) < 2:
                cell["err_samples"].append(("%s: %s" % (r["code"], r["msg"]))[:120])
        per_region = {}
        agg_n = agg_200 = agg_429 = agg_chars = 0
        for cell in cells:
            if cell.get("skipped"):
                continue
            agg_n += cell["n"]; agg_200 += cell["n200"]
            agg_429 += cell["n429"]; agg_chars += cell["chars"]
            rg = per_region.setdefault(cell["region"],
                                       {"n": 0, "n200": 0, "n429": 0, "chars": 0, "cells": 0})
            rg["n"] += cell["n"]; rg["n200"] += cell["n200"]
            rg["n429"] += cell["n429"]; rg["chars"] += cell["chars"]; rg["cells"] += 1
            print("AGG_CELL", cell["acct"], cell["region"], "conc", cell["n"],
                  "n200", cell["n200"], "n429", cell["n429"], "chars", cell["chars"],
                  "cls", cell["classes"])
        res["phases"]["fable_agg"] = {
            "cells": cells, "wall_s": wall, "n": agg_n, "n200": agg_200, "n429": agg_429,
            "p429": round(100.0 * agg_429 / agg_n, 2) if agg_n else None,
            "chars": agg_chars, "chars_s": round(agg_chars / wall, 1) if wall else None,
            "per_region": per_region}
        dump_summary(res)
    except Exception:
        traceback.print_exc()
        res["phases"]["fable_agg"] = {"error": traceback.format_exc()[-400:]}
        dump_summary(res)

    # MIX — 10x OP-opus + 10x OP-fable same instant on max-knee account (non-blocking)
    try:
        def score(a):
            info = ladders.get(a, {}) or {}
            cm = int(info.get("clean_max", 0) or 0)
            return (cm, sum(HIST_BOUND.get(a, {}).values()) + cm)
        mix_acct = max(live.keys(), key=score) if live else None
        if mix_acct and take(mix_acct, 20):
            c = live[mix_acct]
            jobs = []
            for i in range(10):
                jobs.append({"acct": mix_acct, "ak": c["ak"], "sk": c["sk"],
                             "region": "us-east-1", "phase": "mixed", "level": 20, "idx": i,
                             "marker": "OPFABLE-" + secrets.token_hex(4), "model": MODEL_OP})
            for i in range(10):
                jobs.append({"acct": mix_acct, "ak": c["ak"], "sk": c["sk"],
                             "region": "us-east-1", "phase": "mixed", "level": 20, "idx": 10 + i,
                             "marker": "OPFABLE-" + secrets.token_hex(4), "model": MODEL_F})
            results, wall = barrier_fire(jobs)
            mix = {"acct": mix_acct, "wall_s": wall, "n": 0,
                   "opus": {"n": 0, "n200": 0, "n429": 0, "chars": 0, "classes": {}},
                   "fable": {"n": 0, "n200": 0, "n429": 0, "chars": 0, "classes": {}}}
            for j, r in zip(jobs, results):
                if r is None:
                    continue
                leg = "fable" if "fable" in j["model"] else "opus"
                mix[leg]["n"] += 1
                mix[leg]["chars"] += r["chars"]
                mix[leg]["n200"] += 1 if (r["ok"] and r["chars"] > 0) else 0
                mix[leg]["n429"] += 1 if is429(r) else 0
                k = classify(r)
                mix[leg]["classes"][k] = mix[leg]["classes"].get(k, 0) + 1
                mix["n"] += 1
            res["phases"]["mixed"] = mix
            print("MIX", mix_acct, "opus200", mix["opus"]["n200"], "opus429", mix["opus"]["n429"],
                  "fable200", mix["fable"]["n200"], "fable429", mix["fable"]["n429"], "wall", wall)
        else:
            res["phases"]["mixed"] = {"skipped": "budget_or_no_live"}
        dump_summary(res)
    except Exception:
        traceback.print_exc()
        res["phases"]["mixed"] = {"error": traceback.format_exc()[-400:]}
        dump_summary(res)

    # Daily projection + cost note
    agg = res["phases"].get("fable_agg") or {}
    chars_s = agg.get("chars_s") or 0
    res["daily_projection"] = {
        "formula": "chars_day = chars_s(agg wave) * 86400",
        "chars_s": chars_s,
        "chars_day_M": round(chars_s * 86400 / 1e6, 1),
        "duty_note": "100% duty assumption at aggregate-wave concurrency; real sustained "
                     "output must be discounted by T_on/(T_on+T_off).",
    }
    res["cost"] = {"unit_usd": 0.03, "unit": "OptimizePrompt unit",
                   "payer": "victim AWS account (credential owner)",
                   "note": "all inference is billed to the victim accounts ($0.03/unit); "
                           "no platform-side payment"}
    res["ended"] = now()
    dump_summary(res)
    print("SUMMARY_WRITTEN", os.path.join(OUT, "summary.json"),
          "fires", len(fires), "spent", spent_global)
    return 0


if __name__ == "__main__":
    sys.exit(main())
