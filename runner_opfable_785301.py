#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# B2-OP-FABLE-1 (intent 785301) runner. Executed ONLY on GitHub Actions runner.
# Question: does bedrock-agent-runtime OptimizePrompt accept fable-family targetModelId?
#   a) STS Account exact match per account
#   b) opus OP baseline per account (chars>0 and via textPrompt)
#   c) fable target matrix: per account us-east-1 x {fable-5-2, fable-5-1, fable-5, global.fable-5-2} 16K body, marker OPFABLE-<8hex>
#   d) on any 200: cross-region confirm (us-west-2/eu-west-1/eu-central-1)
#   e) on any 200: capacity ladder 2->3->5 (first 429 stops) + all-account x all-hit-region (bound-1) aggregate wave
#   f) all non-200 -> negative conclusion on fable-target axis
import json, os, sys, time, threading, secrets, statistics, traceback
import boto3, botocore
from botocore.config import Config

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
MODEL_OP = "anthropic.claude-opus-5-5"
FABLE_TARGETS = [
    "anthropic.claude-fable-5-2",
    "anthropic.claude-fable-5-1",
    "anthropic.claude-fable-5",
    "global.anthropic.claude-fable-5-2",
]
GLOBAL_CAP = 120
ACCT_CAP = 30

OUT = os.environ.get("OPFABLE_OUT", "out_opfable_785301")
HERE = os.path.dirname(os.path.abspath(__file__))
CFG = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=150)

state_lock = threading.Lock()
spent_global = 0
spent_acct = {}
fires = []
seq = 0
write_lock = threading.Lock()


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(b):
    import hashlib
    if isinstance(b, str):
        b = b.encode()
    return hashlib.sha256(b).hexdigest()[:12]


def take(acct, n):
    global spent_global
    with state_lock:
        if spent_acct.get(acct, 0) + n > ACCT_CAP:
            return False
        if spent_global + n > GLOBAL_CAP:
            return False
        spent_acct[acct] = spent_acct.get(acct, 0) + n
        spent_global += n
        return True


def rec(**kw):
    global seq
    with write_lock:
        seq += 1
        kw["seq"] = seq
        kw["ts"] = now()
        fires.append(kw)
        try:
            with open(os.path.join(OUT, "fires.jsonl"), "a") as fh:
                fh.write(json.dumps(kw, ensure_ascii=False) + "\n")
        except Exception:
            pass


BODY_SIZE = 16000  # OPCENSUS/OPFARM-proven size (~4K tokens, under OP 10000-token hard cap)


def build_prompt(marker):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker %s. " % marker)
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = BODY_SIZE - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


def _walk_strings(o, path=""):
    """Yield (path, string) for every string inside nested dict/list (OP event robustness)."""
    if isinstance(o, str):
        yield path, o
    elif isinstance(o, dict):
        for k, v in o.items():
            yield from _walk_strings(v, path + "." + str(k) if path else str(k))
    elif isinstance(o, (list, tuple)):
        for i, v in enumerate(o):
            yield from _walk_strings(v, "%s[%d]" % (path, i))


def extract_text(resp):
    """Return (text, via). Prefer canonical optimizedPromptEvent.optimizedPrompt.textPrompt.text."""
    pieces, vias = [], set()
    for ev in (resp or {}).get("optimizedPrompt") or []:
        p = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
             .get("textPrompt") or {}).get("text") or ""
        if p:
            pieces.append(p); vias.add("optimizedPrompt.textPrompt")
            continue
        for path, s in _walk_strings(ev):
            if s and "text" in path.lower():
                pieces.append(s); vias.add(path[:80])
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


def main():
    os.makedirs(OUT, exist_ok=True)
    raw = json.loads(os.environ["OPFABLE_KEYS"])
    creds = raw["creds"]
    res = {"tag": "OPFABLE", "intent": 785301, "started": now(),
           "accounts_loaded": len(creds), "phases": {}, "deviations": []}

    # ---- P0: STS exact account match ----
    live = []
    sts_rows = []
    for c in creds:
        if not take(c["acct"], 1):
            continue
        s = sts_check(c["acct"], c["ak"], c["sk"])
        s["acct"] = c["acct"]
        sts_rows.append(s)
        print("STS", c["acct"], json.dumps({k: s.get(k) for k in ("ok", "account", "match", "code")}))
        if s.get("ok") and s.get("match"):
            live.append(c)
        else:
            res["deviations"].append("STS_FAIL:%s:%s" % (c["acct"], s.get("code", "")))
    res["phases"]["sts"] = sts_rows
    res["accounts_live"] = [c["acct"] for c in live]

    # ---- P1: opus OP baseline per account (us-east-1) ----
    base = {}
    for c in live:
        if not take(c["acct"], 1):
            continue
        r = op_fire(c["acct"], c["ak"], c["sk"], "us-east-1", "base_opus", 1, 0,
                    "OPFABLE-" + secrets.token_hex(4), MODEL_OP)
        base[c["acct"]] = {k: r.get(k) for k in ("http", "ok", "code", "msg", "chars", "valid", "via", "lat_ms")}
        print("BASE", c["acct"], r.get("http"), r.get("code"), "chars=", r.get("chars"), "via=", r.get("via"))
    res["phases"]["base_opus"] = base
    base_ok = [a for a, b in base.items() if b.get("ok") and b.get("chars", 0) > 0]

    # ---- P2: fable target matrix (us-east-1, 4 modelIds per account) ----
    matrix = {}
    hits = []  # (acct, model)
    for c in live:
        acct = c["acct"]
        matrix[acct] = []
        for mi, m in enumerate(FABLE_TARGETS):
            if not take(acct, 1):
                matrix[acct].append({"model": m, "skip": "budget"})
                continue
            r = op_fire(acct, c["ak"], c["sk"], "us-east-1", "fable_matrix", 1, mi,
                        "OPFABLE-" + secrets.token_hex(4), m)
            cls = classify(r)
            matrix[acct].append({"model": m, "http": r.get("http"), "code": r.get("code"),
                                 "msg": (r.get("msg") or "")[:200], "chars": r.get("chars"),
                                 "cls": cls, "lat_ms": r.get("lat_ms")})
            print("MATRIX", acct, m, r.get("http"), cls, (r.get("msg") or "")[:80])
            if cls == "FABLE200":
                hits.append((acct, m))
    res["phases"]["fable_matrix"] = matrix
    res["fable_hits"] = [{"acct": a, "model": m, "region": "us-east-1"} for a, m in hits]

    # ---- P3: cross-region confirm on hits ----
    xreg = []
    hit_regions = {}
    for (acct, m) in hits:
        hit_regions.setdefault(acct, {"model": m, "regions": {"us-east-1": True}})
        c = next(x for x in live if x["acct"] == acct)
        for region in REGIONS[1:]:
            if not take(acct, 1):
                xreg.append({"acct": acct, "model": m, "region": region, "skip": "budget"})
                continue
            r = op_fire(acct, c["ak"], c["sk"], region, "fable_xreg", 1, 0,
                        "OPFABLE-" + secrets.token_hex(4), m)
            cls = classify(r)
            xreg.append({"acct": acct, "model": m, "region": region, "http": r.get("http"),
                         "code": r.get("code"), "msg": (r.get("msg") or "")[:160],
                         "chars": r.get("chars"), "cls": cls})
            if cls == "FABLE200":
                hit_regions[acct]["regions"][region] = True
            print("XREG", acct, m, region, r.get("http"), cls)
    res["phases"]["fable_xreg"] = xreg

    # ---- P4: capacity ladder 2->3->5 per hit account (first 429 stops) ----
    ladder = {}
    if hits:
        for acct in sorted(hit_regions):
            m = hit_regions[acct]["model"]
            c = next(x for x in live if x["acct"] == acct)
            region = "us-east-1"
            ladder[acct] = {"model": m, "region": region, "levels": {}}
            clean_max = 0
            for lvl in (2, 3, 5):
                if not take(acct, lvl):
                    ladder[acct]["levels"][str(lvl)] = {"skip": "budget"}
                    break
                jobs = [{"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": region,
                         "phase": "fable_ladder", "level": lvl, "idx": i,
                         "marker": "OPFABLE-" + secrets.token_hex(4), "model": m}
                        for i in range(lvl)]
                results, wall = barrier_fire(jobs)
                n200 = sum(1 for x in results if x and x.get("ok") and x.get("chars", 0) > 0)
                n429 = sum(1 for x in results if x and is429(x))
                chars = sum((x or {}).get("chars", 0) for x in results)
                ladder[acct]["levels"][str(lvl)] = {
                    "n": lvl, "n200": n200, "n429": n429, "chars": chars,
                    "chars_s": round(chars / wall, 1) if wall else None, "wall_s": wall,
                    "codes": sorted({(x or {}).get("code", "") for x in results})}
                print("LADDER", acct, lvl, "n200=", n200, "n429=", n429, "wall=", wall)
                if n429 > 0:
                    break
                clean_max = lvl
            ladder[acct]["clean_max"] = clean_max
    res["phases"]["fable_ladder"] = ladder

    # ---- P5: aggregate wave: all hit accounts x all hit regions at (bound-1) ----
    if hits:
        jobs = []
        cells = []
        for acct, info in hit_regions.items():
            c = next(x for x in live if x["acct"] == acct)
            bound = max(1, ladder.get(acct, {}).get("clean_max", 0))
            for region in info["regions"]:
                conc = max(1, bound - 1) if region == "us-east-1" else 1
                cells.append({"acct": acct, "region": region, "conc": conc, "model": info["model"]})
                for i in range(conc):
                    jobs.append({"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": region,
                                 "phase": "fable_agg", "level": conc, "idx": i,
                                 "marker": "OPFABLE-" + secrets.token_hex(4), "model": info["model"]})
        results, wall = barrier_fire(jobs)
        n200 = sum(1 for x in results if x and x.get("ok") and x.get("chars", 0) > 0)
        n429 = sum(1 for x in results if x and is429(x))
        chars = sum((x or {}).get("chars", 0) for x in results)
        res["phases"]["fable_agg"] = {
            "cells": cells, "n": len(jobs), "n200": n200, "n429": n429,
            "p429": round(100.0 * n429 / len(jobs), 2) if jobs else None,
            "chars": chars, "chars_s": round(chars / wall, 1) if wall else None, "wall_s": wall}
        print("AGG", len(jobs), "n200=", n200, "n429=", n429, "chars=", chars, "wall=", wall)

    # ---- summary ----
    res["ended"] = now()
    res["spent_global"] = spent_global
    res["spent_acct"] = dict(spent_acct)
    res["fires_total"] = len(fires)
    res["trust"] = {"chars_gt0": sum(1 for f in fires if f.get("chars", 0) > 0),
                    "marker_hits": sum(1 for f in fires if f.get("marker")),
                    "valid": sum(1 for f in fires if f.get("valid"))}
    res["fable200_total"] = sum(1 for f in fires if f.get("phase", "").startswith("fable") and f.get("ok") and f.get("chars", 0) > 0)
    json.dump(res, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
    print("### DONE fires=%d spent=%d fable200=%d" % (len(fires), spent_global, res["fable200_total"]))


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        try:
            os.makedirs(OUT, exist_ok=True)
            json.dump({"tag": "OPFABLE", "fatal": traceback.format_exc()[-3000:], "ts": now()},
                      open(os.path.join(OUT, "fatal.json"), "w"))
        except Exception:
            pass
        sys.exit(1)
