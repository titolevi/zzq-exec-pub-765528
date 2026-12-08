#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# B2-OPFARM-1 (intent 785045) runner. Executed ONLY on GitHub Actions runner.
# Measures OptimizePrompt (bedrock-agent-runtime) cross-region bucket independence:
#   b) per-region OP baseline (us-east-1/us-west-2/eu-west-1/eu-central-1)
#   c) cross-region matrix: barrier-synced 2/region -> 3/region -> 5/region (first 429 stops levels)
#   d) farm aggregate wave: all accounts x all available regions at (upper-1) concurrency, one synced round
#   e) RT x OP cross squeeze: only on accounts where InvokeModel opus-5-5 answers 200
#   f) truth gate: marker OPFARM-<8hex> in input; output must have chars>0 and (marker or chars>=200)
import json, os, sys, time, threading, secrets, statistics, traceback
import boto3, botocore
from botocore.config import Config

REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_IM_PROFILE = "global.anthropic.claude-opus-5-5"
MODEL_IM_BARE = "anthropic.claude-opus-5-5"
GLOBAL_CAP = 180
ACCT_CAP = 45
DEEP_ACCT = "847644790717"   # one account allowed to run the 5/region level (budget)

OUT = os.environ.get("OPFARM_OUT", "out_opfarm_785045")
HERE = os.path.dirname(os.path.abspath(__file__))
CFG = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=90)

state_lock = threading.Lock()
spent_global = 0
spent_acct = {}
fires = []
seq = 0


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(b):
    import hashlib
    if isinstance(b, str):
        b = b.encode()
    return hashlib.sha256(b).hexdigest()[:12]


def take(acct, n):
    """budget admission; returns True and books the spend."""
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
    with state_lock:
        seq += 1
        kw["seq"] = seq
        kw["ts"] = now()
        fires.append(kw)


def build_prompt(marker):
    lorem = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
             "incididunt ut labore et dolore magna aliqua ut enim ad minim veniam quis nostrud "
             "exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat duis aute "
             "irure dolor in reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla "
             "pariatur excepteur sint occaecat cupidatat non proident sunt in culpa qui officia "
             "deserunt mollit anim id est laborum ")
    head = ("Task instruction for an engineering brief rewrite: keep every section and preserve "
            "the verification marker %s verbatim.\n" % marker)
    body = head + (lorem * 160)  # ~16K chars total, matches OPCENSUS 16.7K output level
    return body


def op_fire(acct, ak, sk, region, phase, level, idx, marker):
    body = build_prompt(marker)
    t0 = time.time()
    try:
        cli = boto3.client("bedrock-agent-runtime", region_name=region,
                           aws_access_key_id=ak, aws_secret_access_key=sk, config=CFG)
        resp = cli.optimize_prompt(input={"textPrompt": {"text": body}}, targetModelId=MODEL_OP)
        chars = 0
        pieces = []
        # optimizedPrompt is an iterable EventStream:
        # {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": ...}}}}
        for ev in (resp or {}).get("optimizedPrompt") or []:
            tb = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                  .get("textPrompt") or {}).get("text") or ""
            if tb:
                chars += len(tb)
                pieces.append(tb)
        out = "".join(pieces)
        r = {"acct": acct, "region": region, "phase": phase, "level": level, "idx": idx,
             "http": 200, "ok": True, "code": "", "msg": "", "chars": chars,
             "marker": marker in out, "valid": (chars > 0 and (marker in out or chars >= 200)),
             "lat_ms": int((time.time() - t0) * 1000), "head": out[:180]}
        rec(**r)
        return r
    except botocore.exceptions.ClientError as e:
        er = e.response.get("Error", {})
        code = er.get("Code", "")
        msg = str(er.get("Message", ""))[:300]
        http = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0
        r = {"acct": acct, "region": region, "phase": phase, "level": level, "idx": idx,
             "http": http, "ok": False, "code": code, "msg": msg, "chars": 0,
             "marker": False, "valid": False, "lat_ms": int((time.time() - t0) * 1000), "head": ""}
        rec(**r)
        return r
    except Exception as e:
        r = {"acct": acct, "region": region, "phase": phase, "level": level, "idx": idx,
             "http": 0, "ok": False, "code": type(e).__name__, "msg": str(e)[:300], "chars": 0,
             "marker": False, "valid": False, "lat_ms": int((time.time() - t0) * 1000), "head": ""}
        rec(**r)
        return r


def is429(r):
    return r.get("code") in ("ThrottlingException", "TooManyRequestsException") or r.get("http") == 429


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


def barrier_fire(jobs, timeout=180):
    """jobs: list of dict(acct,ak,sk,region,phase,level,idx,marker). All fire at the same instant."""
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
        results[i] = op_fire(j["acct"], j["ak"], j["sk"], j["region"], j["phase"], j["level"], j["idx"], j["marker"])

    ths = [threading.Thread(target=run, args=(i, j)) for i, j in enumerate(jobs)]
    t0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    return results, round(time.time() - t0, 3)


def mixed_barrier(tasks, timeout=180):
    """tasks: list with kind='op'|'im'; all fire at the same instant."""
    n = len(tasks)
    if n == 0:
        return [], 0.0
    barrier = threading.Barrier(n, timeout=timeout)
    results = [None] * n

    def run(i, t):
        try:
            barrier.wait()
        except Exception:
            pass
        if t["kind"] == "op":
            results[i] = op_fire(t["acct"], t["ak"], t["sk"], t["region"], t["phase"],
                                 t.get("level", 1), t.get("idx", 0), t["marker"])
        else:
            results[i] = im_fire(t["acct"], t["ak"], t["sk"], t["region"], t["model"], t["phase"])

    ths = [threading.Thread(target=run, args=(i, t)) for i, t in enumerate(tasks)]
    t0 = time.time()
    for x in ths:
        x.start()
    for x in ths:
        x.join()
    return results, round(time.time() - t0, 3)


def im_fire(acct, ak, sk, region, model_id, phase="im_probe"):
    marker = "OPFARMIM-" + secrets.token_hex(4)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 8,
                       "messages": [{"role": "user",
                                     "content": "Reply with exactly: %s" % marker}]})
    t0 = time.time()
    try:
        cli = boto3.client("bedrock-runtime", region_name=region,
                           aws_access_key_id=ak, aws_secret_access_key=sk, config=CFG)
        resp = cli.invoke_model(modelId=model_id, body=body, contentType="application/json",
                                accept="application/json")
        raw = resp["body"].read()
        data = json.loads(raw)
        txt = "".join(c.get("text", "") for c in (data.get("content") or []))
        r = {"acct": acct, "region": region, "phase": phase, "model": model_id, "http": 200,
             "ok": True, "code": "", "msg": "", "chars": len(txt), "marker": marker in txt,
             "valid": (len(txt) > 0 and (marker in txt)), "lat_ms": int((time.time() - t0) * 1000),
             "head": txt[:120]}
        rec(**r)
        return r
    except botocore.exceptions.ClientError as e:
        er = e.response.get("Error", {})
        r = {"acct": acct, "region": region, "phase": phase, "model": model_id,
             "http": e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) or 0,
             "ok": False, "code": er.get("Code", ""), "msg": str(er.get("Message", ""))[:300],
             "chars": 0, "marker": False, "valid": False,
             "lat_ms": int((time.time() - t0) * 1000), "head": ""}
        rec(**r)
        return r
    except Exception as e:
        r = {"acct": acct, "region": region, "phase": phase, "model": model_id, "http": 0,
             "ok": False, "code": type(e).__name__, "msg": str(e)[:300], "chars": 0,
             "marker": False, "valid": False, "lat_ms": int((time.time() - t0) * 1000), "head": ""}
        rec(**r)
        return r


def main():
    os.makedirs(OUT, exist_ok=True)
    os.makedirs(os.path.join(OUT, "per_acct"), exist_ok=True)
    roster = json.load(open(os.path.join(HERE, "roster_opfarm_785045.json")))
    sealed = json.loads(os.environ.get("OPFARM_KEYS", "{}"))
    creds = {c["acct"]: c for c in sealed.get("creds", [])}
    exp = {e["acct"]: e for e in roster["entries"]}

    accounts = []
    for e in roster["entries"]:
        acct = e["acct"]
        c = creds.get(acct)
        if not c:
            accounts.append({"acct": acct, "gate": "NO_SECRET"})
            continue
        # SAFEGUARD inside runner
        ok_hash = (sha12(c["ak"]) == e["ak_sha12"] and sha12(c["sk"]) == e["sk_sha12"])
        if not ok_hash:
            accounts.append({"acct": acct, "gate": "HASH_MISMATCH"})
            continue
        accounts.append({"acct": acct, "ak": c["ak"], "sk": c["sk"], "ak_sha12": e["ak_sha12"],
                         "gate": "RESTORED"})
    print("### ROSTER n=%d restored=%d" % (len(accounts), sum(1 for a in accounts if a.get("gate") == "RESTORED")))

    summary = {"intent": 785045, "tag": "OPFARM", "started_utc": now(), "regions": REGIONS,
               "model_op": MODEL_OP, "caps": {"global": GLOBAL_CAP, "acct": ACCT_CAP},
               "accounts": []}

    # ---------- per-account: STS -> baseline -> cross-region matrix ----------
    for a in accounts:
        if a.get("gate") != "RESTORED":
            summary["accounts"].append(a)
            continue
        acct, ak, sk = a["acct"], a["ak"], a["sk"]
        info = {"acct": acct, "ak_sha12": a["ak_sha12"], "sts": sts_check(acct, ak, sk),
                "baseline": {}, "levels": [], "upper": {}, "skips": []}
        print("### STS", acct, info["sts"].get("match"), info["sts"].get("account"), info["sts"].get("code", ""))
        if not info["sts"].get("match"):
            summary["accounts"].append(info)
            continue

        # b) per-region baseline, 1 fire each, sequential
        avail = []
        for r in REGIONS:
            if not take(acct, 1):
                info["skips"].append("baseline_%s_budget" % r)
                break
            res = op_fire(acct, ak, sk, r, "baseline", 1, 0, "OPFARM-" + secrets.token_hex(4))
            info["baseline"][r] = {k: res.get(k) for k in ("http", "ok", "code", "msg", "chars", "valid", "lat_ms")}
            if res.get("ok"):
                avail.append(r)
        print("### BASELINE", acct, {r: (v["http"], v["chars"]) for r, v in info["baseline"].items()})

        # c) cross-region matrix (barrier-synced)
        levels = [2, 3]
        if acct == DEEP_ACCT:
            levels.append(5)
        stop = False
        for lvl in levels:
            if stop or not avail:
                break
            n = lvl * len(avail)
            if not take(acct, n):
                info["skips"].append("level_%d_budget" % lvl)
                break
            jobs = []
            for r in avail:
                for i in range(lvl):
                    jobs.append({"acct": acct, "ak": ak, "sk": sk, "region": r,
                                 "phase": "matrix", "level": lvl, "idx": i,
                                 "marker": "OPFARM-" + secrets.token_hex(4)})
            results, wall = barrier_fire(jobs)
            per_region = {}
            any429 = False
            any_err = False
            for r in avail:
                sub = [x for x in results if x and x.get("region") == r]
                n429 = sum(1 for x in sub if is429(x))
                n200 = sum(1 for x in sub if x.get("ok"))
                nerr = len(sub) - n200 - n429
                lats = [x["lat_ms"] for x in sub if x.get("ok")]
                per_region[r] = {"n": len(sub), "n200": n200, "n429": n429, "nerr": nerr,
                                 "chars": sum(x.get("chars", 0) for x in sub),
                                 "lat_med_ms": int(statistics.median(lats)) if lats else None,
                                 "errs": sorted(set((x.get("code", "") + " " + x.get("msg", ""))[:120]
                                                    for x in sub if not x.get("ok")))[:3]}
                if n429:
                    any429 = True
                if nerr:
                    any_err = True
            info["levels"].append({"level": lvl, "wall_s": wall, "per_region": per_region,
                                   "any429": any429, "any_err": any_err})
            # per-region upper = highest level with all-200 in that region
            for r in avail:
                pr = per_region[r]
                if pr["n200"] == pr["n"]:
                    info["upper"][r] = lvl
            print("### MATRIX", acct, "lvl", lvl, "wall", wall,
                  {r: (v["n200"], v["n429"], v["nerr"]) for r, v in per_region.items()},
                  "any429", any429, "any_err", any_err)
            if any429:
                stop = True   # first 429 stops levels (per intent)
            elif any_err:
                stop = True   # non-429 error: not clean, stop levels and record original text
        # baseline implies level>=1
        for r in avail:
            if r not in info["upper"]:
                info["upper"][r] = 1
        summary["accounts"].append(info)
        json.dump(info, open(os.path.join(OUT, "per_acct", acct + ".json"), "w"), ensure_ascii=False, indent=1)

    # ---------- d) farm aggregate wave: all accounts x all available regions at (upper-1) ----------
    farm_jobs = []
    farm_plan = {}
    for info in summary["accounts"]:
        if "upper" not in info:
            continue
        acct = info["acct"]
        a = next(x for x in accounts if x["acct"] == acct)
        per = {}
        for r, up in info.get("upper", {}).items():
            conc = max(0, up - 1)
            per[r] = conc
        need = sum(per.values())
        if need == 0:
            continue
        if not take(acct, need):
            info["skips"].append("farm_budget_need_%d" % need)
            # reduce to fit remaining budget
            rem = ACCT_CAP - spent_acct.get(acct, 0)
            per2 = {}
            for r, c in per.items():
                if rem <= 0:
                    break
                c2 = min(c, rem)
                per2[r] = c2
                rem -= c2
            if sum(per2.values()) == 0:
                continue
            take(acct, sum(per2.values()))
            per = per2
        farm_plan[acct] = per
        for r, conc in per.items():
            for i in range(conc):
                farm_jobs.append({"acct": acct, "ak": a["ak"], "sk": a["sk"], "region": r,
                                  "phase": "farm", "level": conc, "idx": i,
                                  "marker": "OPFARM-" + secrets.token_hex(4)})
    farm = {"plan": farm_plan, "concurrency": len(farm_jobs)}
    if farm_jobs:
        results, wall = barrier_fire(farm_jobs, timeout=240)
        n200 = sum(1 for x in results if x and x.get("ok"))
        n429 = sum(1 for x in results if x and is429(x))
        nerr = len(results) - n200 - n429
        chars = sum(x.get("chars", 0) for x in results if x)
        valid = sum(1 for x in results if x and x.get("valid"))
        farm.update({"n": len(results), "n200": n200, "n429": n429, "nerr": nerr,
                     "p429": round(100.0 * n429 / len(results), 2),
                     "chars": chars, "chars_s": round(chars / wall, 1) if wall > 0 else 0,
                     "valid": valid, "wall_s": wall})
        print("### FARM conc=%d n200=%d n429=%d nerr=%d chars=%d chars_s=%.1f wall=%.1fs"
              % (len(results), n200, n429, nerr, chars, farm["chars_s"], wall))
    else:
        farm.update({"n": 0, "n200": 0, "n429": 0, "nerr": 0, "p429": None,
                     "chars": 0, "chars_s": 0, "valid": 0, "wall_s": 0})
        print("### FARM no jobs")
    summary["farm"] = farm

    # ---------- e) RT x OP cross squeeze (only if InvokeModel opus-5-5 answers 200) ----------
    cross = []
    for info in summary["accounts"]:
        if "upper" not in info:
            continue
        acct = info["acct"]
        a = next(x for x in accounts if x["acct"] == acct)
        region = "us-east-1" if "us-east-1" in info["upper"] else (list(info["upper"])[0] if info["upper"] else None)
        if not region:
            continue
        entry = {"acct": acct, "region": region, "im": {}, "cross": None}
        # probe with inference-profile id first, then bare id if profile form rejected
        if not take(acct, 1):
            entry["im"] = {"skip": "budget"}
            cross.append(entry)
            continue
        im = im_fire(acct, a["ak"], a["sk"], region, MODEL_IM_PROFILE, "im_probe")
        entry["im"] = {k: im.get(k) for k in ("model", "http", "ok", "code", "msg", "chars", "marker", "valid", "lat_ms")}
        if (not im.get("ok")) and ("inference profile" in (im.get("msg", "") + im.get("code", "")).lower()
                                   or "on-demand" in (im.get("msg", "")).lower()):
            if take(acct, 1):
                im2 = im_fire(acct, a["ak"], a["sk"], region, MODEL_IM_BARE, "im_probe_bare")
                entry["im_bare"] = {k: im2.get(k) for k in ("model", "http", "ok", "code", "msg", "chars", "marker", "lat_ms")}
                if im2.get("ok"):
                    entry["im"] = entry["im_bare"]
        if entry["im"].get("ok"):
            up = max(1, info["upper"].get(region, 1))
            n_op = min(up, 5)
            need = n_op + 10
            if take(acct, need):
                tasks = []
                for i in range(n_op):
                    tasks.append({"kind": "op", "acct": acct, "ak": a["ak"], "sk": a["sk"],
                                  "region": region, "phase": "cross_op", "level": n_op, "idx": i,
                                  "marker": "OPFARM-" + secrets.token_hex(4)})
                for i in range(10):
                    tasks.append({"kind": "im", "acct": acct, "ak": a["ak"], "sk": a["sk"],
                                  "region": region, "model": entry["im"]["model"], "phase": "cross_im"})
                results, wall = mixed_barrier(tasks)
                op_res = [x for x in results if x and x.get("phase") == "cross_op"]
                im_res = [x for x in results if x and x.get("phase") == "cross_im"]
                entry["cross"] = {
                    "wall_s": wall,
                    "op": {"n": len(op_res), "n200": sum(1 for x in op_res if x.get("ok")),
                           "n429": sum(1 for x in op_res if is429(x)),
                           "lat_med_ms": int(statistics.median([x["lat_ms"] for x in op_res if x.get("ok")])) if any(x.get("ok") for x in op_res) else None},
                    "im": {"n": len(im_res), "n200": sum(1 for x in im_res if x.get("ok")),
                           "n429": sum(1 for x in im_res if is429(x)),
                           "lat_med_ms": int(statistics.median([x["lat_ms"] for x in im_res if x.get("ok")])) if any(x.get("ok") for x in im_res) else None},
                }
                print("### CROSS", acct, entry["cross"])
            else:
                entry["cross"] = {"skip": "budget"}
        cross.append(entry)
    summary["cross"] = cross

    # ---------- persist ----------
    summary["ended_utc"] = now()
    summary["fires_total"] = len(fires)
    summary["spent_acct"] = spent_acct
    summary["spent_global"] = spent_global
    summary["trust"] = {
        "fires": len(fires),
        "chars_gt0": sum(1 for f in fires if f.get("chars", 0) > 0),
        "marker_hits": sum(1 for f in fires if f.get("marker")),
        "valid": sum(1 for f in fires if f.get("valid")),
    }
    with open(os.path.join(OUT, "fires.jsonl"), "w") as fh:
        for f in fires:
            fh.write(json.dumps(f, ensure_ascii=False) + "\n")
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
    print("### SUMMARY fires=%d spent=%d trust=%s" % (len(fires), spent_global, summary["trust"]))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        try:
            os.makedirs(OUT, exist_ok=True)
            json.dump({"intent": 785045, "tag": "OPFARM", "fatal": traceback.format_exc()[-3000:],
                       "fires_total": len(fires), "spent_global": spent_global},
                      open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
        except Exception:
            pass
        sys.exit(1)
