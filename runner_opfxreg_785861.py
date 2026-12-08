#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# B2-OP-FABLE-XREG-1 (intent 785861): fable OptimizePrompt channel 4 -> 9 regions.
# All AWS calls happen inside this GitHub Actions runner only.
import concurrent.futures, json, os, secrets, statistics, sys, threading, time, traceback
import boto3, botocore
from botocore.config import Config

OUT = os.environ.get("OPFXREG_OUT", "out_opfxreg_785861")
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_F = "anthropic.claude-fable-5-2"
REGIONS_OLD = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
REGIONS_NEW = ["us-east-2", "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
REGIONS = REGIONS_OLD + REGIONS_NEW
BODY_SIZE = 16000
GLOBAL_CAP = 260
ACCT_CAP = 88
T0 = time.time()
DEADLINE = T0 + 68 * 60
CFG = Config(connect_timeout=12, read_timeout=180, retries={"max_attempts": 0})
fires = []
spent_global = 0
spent_acct = {}
_fh = None


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def rec(d):
    global _fh
    if _fh is None:
        os.makedirs(OUT, exist_ok=True)
        _fh = open(os.path.join(OUT, "fires.jsonl"), "a")
    _fh.write(json.dumps(d, ensure_ascii=False) + "\n")
    _fh.flush()
    fires.append(d)


def take(acct, n=1):
    global spent_global
    if spent_global + n > GLOBAL_CAP:
        return False
    if spent_acct.get(acct, 0) + n > ACCT_CAP:
        return False
    spent_global += n
    spent_acct[acct] = spent_acct.get(acct, 0) + n
    return True


def build_prompt(size=BODY_SIZE):
    unit = ("Amazon Bedrock OptimizePrompt capacity probe dataset line: the quick brown fox "
            "jumps over the lazy dog while the platform measures sustained prompt optimization "
            "throughput under multi-region concurrency. ")
    out = []
    n = 0
    i = 0
    while n < size:
        ln = "%05d %s" % (i, unit)
        out.append(ln)
        n += len(ln) + 1
        i += 1
    return "\n".join(out)[:size]


BODY = build_prompt()
MARK = "OPFXREG-" + secrets.token_hex(4)


STREAM_EXC = ("accessDeniedException", "validationException", "throttlingException",
              "internalServerException", "badGatewayException", "dependencyFailedException")


def extract_text(resp):
    """Consume the OptimizePrompt EventStream (shape OptimizedPromptStream).

    Attempt2 fix: the API returns an event stream; text lives in
    optimizedPromptEvent.optimizedPrompt.textPrompt.text, and errors are modeled as
    in-stream events. Never reads fields off the stream object itself.
    """
    out = {"text": "", "analysis": "", "events": 0, "via": "", "err": ""}
    try:
        stream = (resp or {}).get("optimizedPrompt")
    except Exception:
        stream = None
    if stream is None:
        out["err"] = "NO_STREAM"
        return out
    pieces, vias, an = [], set(), []
    try:
        for ev in stream:
            out["events"] += 1
            if not isinstance(ev, dict):
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
                t = tp.get("text")
                if isinstance(t, str) and t:
                    pieces.append(t)
                    vias.add("optimizedPrompt.textPrompt")
                continue
            anev = ev.get("analyzePromptEvent")
            if isinstance(anev, dict):
                m = anev.get("message")
                if isinstance(m, str) and m:
                    an.append(m)
                    vias.add("analyzePrompt")
                continue
            for k in STREAM_EXC:
                if k in ev:
                    out["err"] = "%s:%s" % (k, str(ev[k])[:200])
                    break
            if out["err"]:
                break
    except botocore.exceptions.ClientError as e:
        em = e.response.get("Error", {}) or {}
        out["err"] = "%s:%s" % (em.get("Code") or "ClientError",
                                str(em.get("Message") or "")[:200])
    except Exception as e:
        out["err"] = "%s:%s" % (type(e).__name__, str(e)[:200])
    out["text"] = "".join(pieces)
    out["analysis"] = "".join(an)[:2000]
    out["via"] = ",".join(sorted(vias))[:120]
    return out


def op_fire(acct, ak, sk, region, phase, level, idx, marker, model):
    body = BODY + "\nMARKER " + marker + "\n"
    t0 = time.time()
    d = {"ts": now(), "acct": acct, "region": region, "phase": phase, "level": level,
         "idx": idx, "marker": marker, "model": model, "via": None, "chars": 0,
         "http": None, "ok": False, "valid": False, "code": "", "msg": "", "lat_ms": 0}
    try:
        s = boto3.Session(aws_access_key_id=ak, aws_secret_access_key=sk,
                          region_name=region)
        cli = s.client("bedrock-agent-runtime", config=CFG)
        resp = cli.optimize_prompt(
            input={"textPrompt": {"text": body}},
            targetModelId=model,
        )
    except botocore.exceptions.ClientError as e:
        em = e.response.get("Error", {})
        d["code"] = em.get("Code", "")
        d["msg"] = (em.get("Message", "") or "")[:180]
        d["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        d["lat_ms"] = int((time.time() - t0) * 1000)
        rec(d)
        return d
    except Exception as e:
        d["code"] = type(e).__name__
        d["msg"] = str(e)[:180]
        d["lat_ms"] = int((time.time() - t0) * 1000)
        rec(d)
        return d
    ex = extract_text(resp)
    d["http"] = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
    d["chars"] = len(ex["text"])
    d["via"] = ex["via"]
    d["events"] = ex["events"]
    d["analysis_len"] = len(ex["analysis"])
    if ex["err"]:
        d["code"] = "STREAM_" + ex["err"].split(":", 1)[0]
        d["msg"] = ex["err"][:180]
        d["ok"] = False
        d["valid"] = False
    else:
        d["ok"] = d["http"] == 200
        d["valid"] = bool(d["ok"] and d["chars"] > 0)
    d["marker"] = bool(ex["text"].find(marker) >= 0)
    d["lat_ms"] = int((time.time() - t0) * 1000)
    rec(d)
    return d


def rt_fire(acct, ak, sk, region, phase, idx, nonce, model):
    t0 = time.time()
    d = {"ts": now(), "acct": acct, "region": region, "phase": phase, "idx": idx,
         "marker": nonce, "model": model, "chars": 0, "http": None, "ok": False,
         "valid": False, "code": "", "msg": "", "lat_ms": 0, "plane": "rt"}
    try:
        s = boto3.Session(aws_access_key_id=ak, aws_secret_access_key=sk,
                          region_name=region)
        cli = s.client("bedrock-runtime", config=CFG)
        resp = cli.invoke_model(modelId=model, body=json.dumps({
            "anthropic_version": "bedrock-2023-05-31",
            "max_tokens": 16,
            "messages": [{"role": "user", "content": "Reply with exactly: " + nonce}],
        }))
        raw = resp["body"].read()
        d["http"] = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
        try:
            j = json.loads(raw.decode("utf-8", "replace"))
            text = "".join(b.get("text", "") for b in j.get("content", []) if isinstance(b, dict))
            d["chars"] = len(text)
            d["marker"] = bool(nonce in text)
            d["usage"] = j.get("usage", {})
        except Exception:
            d["chars"] = len(raw)
        d["ok"] = d["http"] == 200
        d["valid"] = bool(d["ok"] and d["chars"] > 0)
    except botocore.exceptions.ClientError as e:
        em = e.response.get("Error", {})
        d["code"] = em.get("Code", "")
        d["msg"] = (em.get("Message", "") or "")[:180]
        d["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    except Exception as e:
        d["code"] = type(e).__name__
        d["msg"] = str(e)[:180]
    d["lat_ms"] = int((time.time() - t0) * 1000)
    rec(d)
    return d


def sts_check(acct, ak, sk):
    try:
        s = boto3.Session(aws_access_key_id=ak, aws_secret_access_key=sk, region_name="us-east-1")
        ident = s.client("sts", config=CFG).get_caller_identity()
        return {"ok": True, "account": ident.get("Account"), "arn": ident.get("Arn"),
                "match": str(ident.get("Account")) == str(acct)}
    except Exception as e:
        return {"ok": False, "match": False, "code": type(e).__name__, "msg": str(e)[:180]}


def barrier_fire(jobs, fn=None):
    n = len(jobs)
    if n == 0:
        return [], 0.0
    fn = fn or op_fire
    barrier = threading.Barrier(n, timeout=480)
    results = [None] * n

    def run(i, j):
        try:
            barrier.wait()
        except Exception:
            pass
        try:
            if fn is op_fire:
                results[i] = fn(j["acct"], j["ak"], j["sk"], j["region"], j["phase"],
                                j.get("level", 1), j.get("idx", 0), j["marker"], j["model"])
            else:
                results[i] = fn(j["acct"], j["ak"], j["sk"], j["region"], j["phase"],
                                j.get("idx", 0), j["marker"], j["model"])
        except Exception as e:
            results[i] = {"ok": False, "valid": False, "http": None, "chars": 0,
                          "code": type(e).__name__, "msg": str(e)[:180], "lat_ms": 0,
                          "marker": False}

    ths = [threading.Thread(target=run, args=(i, j)) for i, j in enumerate(jobs)]
    t0 = time.time()
    for t in ths:
        t.start()
    for t in ths:
        t.join()
    return results, round(time.time() - t0, 3)


def stats(rs):
    rs = [r for r in rs if r]
    n = len(rs)
    n200 = sum(1 for r in rs if r.get("valid"))
    n429 = sum(1 for r in rs if r.get("code") == "ThrottlingException" or r.get("http") == 429)
    chars = sum(r.get("chars", 0) for r in rs)
    lat = [r["lat_ms"] for r in rs if r.get("lat_ms")]
    return {"n": n, "n200": n200, "n429": n429, "chars": chars,
            "median_lat_ms": int(statistics.median(lat)) if lat else 0}


def dump_summary(res):
    res["fires_total"] = len(fires)
    res["spent"] = {"global": spent_global, "per_acct": dict(spent_acct)}
    res["trust"] = {"n": len(fires), "valid": sum(1 for x in fires if x.get("valid") is True),
                    "marker": sum(1 for x in fires if x.get("marker") is True)}
    with open(os.path.join(OUT, "summary.json"), "w") as fh:
        json.dump(res, fh, ensure_ascii=False, indent=1)


def main():
    os.makedirs(OUT, exist_ok=True)
    raw = os.environ.get("OPFXREG_KEYS", "")
    try:
        creds = json.loads(raw).get("creds", [])
    except Exception as e:
        print("CREDS_PARSE_FAIL", e)
        return 2
    if len(creds) < 1:
        print("CREDS_EMPTY")
        return 2
    res = {"tag": "OPFXREG", "intent": 785861, "namespace": "opfxreg/785861",
           "runner_rev": "attempt2-streamext",
           "started": now(), "caps": {"global": GLOBAL_CAP, "acct": ACCT_CAP},
           "regions_old": REGIONS_OLD, "regions_new": REGIONS_NEW,
           "models": {"opus": MODEL_OP, "fable": MODEL_F}, "body_size": BODY_SIZE,
           "marker_base": MARK, "phases": {}}
    print("CREDS", len(creds), [c.get("acct") for c in creds])

    # ---------- S0 STS exact match ----------
    sts = {}
    for c in creds:
        r = sts_check(c["acct"], c["ak"], c["sk"])
        sts[c["acct"]] = r
        print("STS", c["acct"], "ok=", r.get("ok"), "acct=", r.get("account"),
              "match=", r.get("match"),
              ("%s %s" % (r.get("code"), r.get("msg"))) if not r.get("ok") else "")
    res["phases"]["sts"] = sts
    live = {c["acct"]: c for c in creds if sts.get(c["acct"], {}).get("match")}
    res["n_live"] = len(live)
    dump_summary(res)
    if not live:
        print("NO_LIVE_ACCOUNTS")
        return 3

    # ---------- S0.5 base opus (16K, targetModelId=opus-5-5) ----------
    jobs = []
    for acct, c in live.items():
        if take(acct, 1):
            jobs.append({"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": "us-east-1",
                         "phase": "base_opus", "idx": 0,
                         "marker": "OPFXREG-B-" + secrets.token_hex(4), "model": MODEL_OP})
    results, wall = barrier_fire(jobs)
    base = {}
    for j, r in zip(jobs, results):
        if r is None:
            continue
        base[j["acct"]] = {"http": r.get("http"), "chars": r.get("chars"),
                           "valid": r.get("valid"), "marker": r.get("marker"),
                           "via": r.get("via"), "lat_ms": r.get("lat_ms"),
                           "code": r.get("code"), "msg": (r.get("msg") or "")[:160]}
        print("BASE_OPUS", j["acct"], "http", r.get("http"), "chars", r.get("chars"),
              "valid", r.get("valid"), "via", r.get("via"))
    res["phases"]["base_opus"] = {"results": base, "wall_s": wall,
                                  "n_ok": sum(1 for v in base.values() if v["valid"])}
    dump_summary(res)

    # ---------- tail arm (early, non-blocking): RT gate classification ----------
    rt = {}
    rjobs = []
    for acct, c in live.items():
        for mdl, tag in ((MODEL_OP, "opus"), (MODEL_F, "fable")):
            if take(acct, 1):
                rjobs.append({"acct": acct, "ak": c["ak"], "sk": c["sk"],
                              "region": "us-east-1", "phase": "rt_gate",
                              "idx": 0, "marker": "OPFXREG-RT-%s-%s" % (tag, secrets.token_hex(3)),
                              "model": "global." + mdl})
    if rjobs:
        rres, rwall = barrier_fire(rjobs, fn=rt_fire)
        for j, r in zip(rjobs, rres):
            if r is None:
                continue
            tag = "opus" if "opus" in j["model"] else "fable"
            cls = "OTHER"
            if r.get("valid"):
                cls = "RT200"
            else:
                m = (r.get("msg") or "")
                c = (r.get("code") or "")
                if "Operation not allowed" in m:
                    cls = "TIER_A_OPERATION_NOT_ALLOWED"
                elif "retention" in m.lower():
                    cls = "RETENTION_GATE"
                elif "explicit deny" in m.lower() or "SCP" in m:
                    cls = "SCP_DENY"
                elif c == "AccessDeniedException":
                    cls = "ACCESS_DENIED"
                elif c == "ThrottlingException" or r.get("http") == 429:
                    cls = "THROTTLED"
            rt.setdefault(j["acct"], {})[tag] = {
                "http": r.get("http"), "code": r.get("code"), "msg": (r.get("msg") or "")[:160],
                "chars": r.get("chars"), "class": cls, "lat_ms": r.get("lat_ms")}
            print("RT_GATE", j["acct"], tag, cls, r.get("http"), r.get("code"),
                  (r.get("msg") or "")[:110])
        res["phases"]["rt_gate"] = {"results": rt, "wall_s": rwall}
        dump_summary(res)
    else:
        res["phases"]["rt_gate"] = {"skipped": "budget"}

    # ---------- gate matrix: acct x new region, 1 fire fable 16K ----------
    gjobs = []
    for acct, c in live.items():
        for rg in REGIONS_NEW:
            if not take(acct, 1):
                continue
            gjobs.append({"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": rg,
                          "phase": "gate", "idx": 0,
                          "marker": "OPFXREG-G-" + secrets.token_hex(4), "model": MODEL_F})
    cres = []
    for i in range(0, len(gjobs), 10):
        chunk = gjobs[i:i + 10]
        rs, _w = barrier_fire(chunk)
        cres.extend(zip(chunk, rs))
    gate_cells = []
    for j, r in cres:
        if r is None:
            continue
        gate_cells.append({"acct": j["acct"], "region": j["region"],
                           "http": r.get("http"), "valid": r.get("valid"),
                           "chars": r.get("chars"), "code": r.get("code"),
                           "msg": (r.get("msg") or "")[:160], "lat_ms": r.get("lat_ms")})
        print("GATE", j["acct"], j["region"], "http", r.get("http"), "chars", r.get("chars"),
              "valid", r.get("valid"), (r.get("code") or ""),
              (r.get("msg") or "")[:100])
    n_gate = sum(1 for c in gate_cells if c["valid"])
    res["phases"]["gate"] = {"cells": gate_cells, "n_gate200": n_gate,
                             "n_cells": len(gate_cells)}
    dump_summary(res)

    # ---------- clean2: 2-concurrent barrier per passing cell ----------
    cells = {}
    for c in gate_cells:
        if c["valid"]:
            cells[(c["acct"], c["region"])] = {"gate": c, "bound": 0}
    clean2 = []
    for acct in live:
        cjobs = []
        for rg in REGIONS_NEW:
            if (acct, rg) not in cells:
                continue
            if not take(acct, 2):
                continue
            for i in range(2):
                cjobs.append({"acct": acct, "ak": live[acct]["ak"], "sk": live[acct]["sk"],
                              "region": rg, "phase": "clean2", "idx": i,
                              "marker": "OPFXREG-C2-" + secrets.token_hex(4), "model": MODEL_F})
        if not cjobs:
            continue
        rs, w = barrier_fire(cjobs)
        by = {}
        for j, r in zip(cjobs, rs):
            if r is None:
                continue
            by.setdefault(j["region"], []).append(r)
        for rg, arr in by.items():
            st = stats(arr)
            b = 0
            if st["n200"] == st["n"] and st["n429"] == 0:
                b = st["n"]
            elif st["n200"] >= 1 and st["n429"] == 0:
                b = st["n200"]
            cells[(acct, rg)]["bound"] = max(cells[(acct, rg)]["bound"], b)
            clean2.append({"acct": acct, "region": rg, **st, "bound": b})
            print("CLEAN2", acct, rg, "n200", st["n200"], "n429", st["n429"],
                  "chars", st["chars"], "med_ms", st["median_lat_ms"], "bound", b)
        dump_summary(res)
    n_cell_clean = sum(1 for v in cells.values() if v["bound"] >= 2)
    res["phases"]["clean2"] = {"cells": clean2, "n_cell_clean": n_cell_clean}

    # ---------- ext ladder: L3 (then L5) on 2-clean cells within budget ----------
    ext = {"l3": [], "l5": []}
    l3_candidates = [(k, cells[k]) for k in cells if cells[k]["bound"] == 2]
    l3_candidates.sort(key=lambda kv: (kv[0][0] != "767397811651", kv[0][0], kv[0][1]))
    l3_candidates = l3_candidates[:8]
    idx = 0
    for (acct, rg), info in l3_candidates:
        if time.time() > DEADLINE - 20 * 60:
            ext["l3"].append({"acct": acct, "region": rg, "skipped": "deadline"}); continue
        if not take(acct, 3):
            ext["l3"].append({"acct": acct, "region": rg, "skipped": "budget"}); continue
        jobs3 = [{"acct": acct, "ak": live[acct]["ak"], "sk": live[acct]["sk"], "region": rg,
                  "phase": "ext_l3", "idx": i, "marker": "OPFXREG-L3-" + secrets.token_hex(4),
                  "model": MODEL_F} for i in range(3)]
        rs, w = barrier_fire(jobs3)
        st = stats(rs)
        ok3 = st["n200"] == 3 and st["n429"] == 0
        if ok3:
            info["bound"] = 3
        ext["l3"].append({"acct": acct, "region": rg, **st, "clean": ok3})
        idx += 1
        print("EXT_L3", acct, rg, "n200", st["n200"], "n429", st["n429"], "clean", ok3)
        dump_summary(res)
    l5_candidates = [(k, cells[k]) for k in cells if cells[k]["bound"] >= 3]
    l5_candidates.sort(key=lambda kv: (kv[0][0] != "767397811651", kv[0][0], kv[0][1]))
    for (acct, rg), info in l5_candidates[:3]:
        if time.time() > DEADLINE - 18 * 60:
            ext["l5"].append({"acct": acct, "region": rg, "skipped": "deadline"}); continue
        if not take(acct, 5):
            ext["l5"].append({"acct": acct, "region": rg, "skipped": "budget"}); continue
        jobs5 = [{"acct": acct, "ak": live[acct]["ak"], "sk": live[acct]["sk"], "region": rg,
                  "phase": "ext_l5", "idx": i, "marker": "OPFXREG-L5-" + secrets.token_hex(4),
                  "model": MODEL_F} for i in range(5)]
        rs, w = barrier_fire(jobs5)
        st = stats(rs)
        ok5 = st["n200"] == 5 and st["n429"] == 0
        if ok5:
            info["bound"] = 5
        ext["l5"].append({"acct": acct, "region": rg, **st, "clean": ok5})
        print("EXT_L5", acct, rg, "n200", st["n200"], "n429", st["n429"], "clean", ok5)
        dump_summary(res)
    res["phases"]["ext"] = ext
    n_cell_clean = sum(1 for v in cells.values() if v["bound"] >= 2)
    res["phases"]["clean2"]["n_cell_clean"] = n_cell_clean
    res["phases"]["bounds"] = [{"acct": k[0], "region": k[1], "bound": v["bound"]}
                               for k, v in sorted(cells.items())]

    # ---------- e) 767 x us-east-1 L5 drift ----------
    if "767397811651" in live and take("767397811651", 5):
        djobs = [{"acct": "767397811651", "ak": live["767397811651"]["ak"],
                  "sk": live["767397811651"]["sk"], "region": "us-east-1",
                  "phase": "drift_l5", "idx": i, "marker": "OPFXREG-D5-" + secrets.token_hex(4),
                  "model": MODEL_F} for i in range(5)]
        rs, w = barrier_fire(djobs)
        st = stats(rs)
        res["phases"]["drift"] = {"acct": "767397811651", "region": "us-east-1",
                                  "level": 5, **st, "wall_s": w,
                                  "clean": st["n200"] == 5 and st["n429"] == 0}
        print("DRIFT_L5", st)
        dump_summary(res)

    # ---------- f) per-region aggregate wave (bound-1 per cell) ----------
    waves = []
    for rg in REGIONS_NEW:
        rjobs = []
        for acct, c in live.items():
            k = (acct, rg)
            if k in cells and cells[k]["bound"] >= 2:
                conc = max(1, cells[k]["bound"] - 1)
                if not take(acct, conc):
                    continue
                for i in range(conc):
                    rjobs.append({"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": rg,
                                  "phase": "agg", "idx": i,
                                  "marker": "OPFXREG-A-" + secrets.token_hex(4),
                                  "model": MODEL_F})
        if not rjobs:
            continue
        rs, w = barrier_fire(rjobs)
        st = stats(rs)
        chs = round(st["chars"] / w, 2) if w > 0 else 0
        waves.append({"region": rg, **st, "wall_s": w, "chars_s": chs})
        print("AGG", rg, "n", st["n"], "n200", st["n200"], "n429", st["n429"],
              "chars", st["chars"], "wall", w, "chars_s", chs)
        dump_summary(res)
    tot = {"n": sum(x["n"] for x in waves), "n200": sum(x["n200"] for x in waves),
           "n429": sum(x["n429"] for x in waves), "chars": sum(x["chars"] for x in waves),
           "wall_s": round(sum(x["wall_s"] for x in waves), 3)}
    tot["p429"] = round(100.0 * tot["n429"] / tot["n"], 1) if tot["n"] else None
    tot["chars_s"] = round(tot["chars"] / tot["wall_s"], 1) if tot["wall_s"] else None
    tot["chars_day_M"] = round(tot["chars_s"] * 86400 / 1e6, 1) if tot["chars_s"] else None
    res["phases"]["agg"] = {"waves": waves, "totals": tot}
    dump_summary(res)

    # ---------- g) duty soak on 767 x us-east-1 ----------
    duty = None
    if "767397811651" in live and time.time() < DEADLINE - 5 * 60:
        interval = 15.0
        t_on = 300.0
        t_off = 600.0
        acct = "767397811651"
        c = live[acct]
        avail = min(ACCT_CAP - spent_acct.get(acct, 0), GLOBAL_CAP - spent_global)
        got = max(0, min(20, avail))
        if got > 0:
            globals()["spent_global"] = spent_global + got
            spent_acct[acct] = spent_acct.get(acct, 0) + got
        duty = {"acct": acct, "region": "us-east-1", "interval_s": interval,
                "t_on_s": t_on, "t_off_s": t_off, "planned": got, "results": []}
        if got > 0:
            ths = []
            duty_t0 = time.time()
            for i in range(got):
                target = duty_t0 + i * interval
                dl = target - time.time()
                if dl > 0:
                    time.sleep(dl)
                j = {"acct": acct, "ak": c["ak"], "sk": c["sk"], "region": "us-east-1",
                     "phase": "duty", "idx": i,
                     "marker": "OPFXREG-DT-" + secrets.token_hex(4), "model": MODEL_F}

                def run(j=j):
                    r = op_fire(j["acct"], j["ak"], j["sk"], j["region"], j["phase"], 1,
                                j["idx"], j["marker"], j["model"])
                    duty["results"].append({"idx": j["idx"], "valid": r.get("valid"),
                                            "chars": r.get("chars"), "code": r.get("code"),
                                            "http": r.get("http"), "lat_ms": r.get("lat_ms")})
                t = threading.Thread(target=run)
                t.start()
                ths.append(t)
            for t in ths:
                t.join()
            on_wall = min(t_on, time.time() - duty_t0)
            n = len(duty["results"])
            n200 = sum(1 for x in duty["results"] if x["valid"])
            n429 = sum(1 for x in duty["results"] if x.get("code") == "ThrottlingException")
            chars = sum((x["chars"] or 0) for x in duty["results"])
            duty.update({"n": n, "n200": n200, "n429": n429, "chars": chars,
                         "chars_s_on": round(chars / on_wall, 1) if on_wall else 0,
                         "chars_s_duty": round(chars / (t_on + t_off), 1)})
            print("DUTY", "n", n, "n200", n200, "n429", n429, "chars", chars,
                  "chars_s_on", duty["chars_s_on"], "chars_s_duty", duty["chars_s_duty"])
            dump_summary(res)
            if time.time() < DEADLINE - 30:
                time.sleep(min(t_off, DEADLINE - 30 - time.time()))
    res["phases"]["duty"] = duty or {"skipped": "budget_or_deadline"}

    # ---------- verdict ----------
    n_acct = len(live)
    p429 = tot["p429"]
    chars_s = tot["chars_s"]
    chars_day = tot["chars_day_M"]
    if n_cell_clean > 0:
        cls = "OPFXREG_NEWREG_OK"
    elif n_gate > 0:
        cls = "OPFXREG_GATE_ONLY"
    else:
        cls = "OPFXREG_STRUCT_BLOCKED"
    region_summary = {}
    for rg in REGIONS_NEW:
        got = [c for c in gate_cells if c["region"] == rg]
        region_summary[rg] = {
            "n": len(got), "n200": sum(1 for c in got if c["valid"]),
            "errors": sorted({(c["code"] or "") + "|" + (c["msg"] or "")[:90]
                              for c in got if not c["valid"]})[:4],
        }
    res["phases"]["region_summary"] = region_summary
    verdict = "OPFXREG_%d_%d_%d_%s_%s_%sM" % (
        n_acct, n_gate, n_cell_clean,
        ("NA" if p429 is None else p429),
        ("NA" if chars_s is None else chars_s),
        ("NA" if chars_day is None else chars_day))
    res["verdict"] = verdict
    res["classification"] = cls
    res["finished"] = now()
    res["elapsed_s"] = round(time.time() - T0, 1)
    res["zero_config_writes"] = True
    dump_summary(res)
    print("VERDICT", verdict)
    print("CLASS", cls)
    print("DONE elapsed_s", res["elapsed_s"], "fires", len(fires))
    return 0


if __name__ == "__main__":
    rc = 1
    try:
        rc = main()
    except Exception:
        traceback.print_exc()
        try:
            dump_summary({"tag": "OPFXREG", "intent": 785861, "fatal": traceback.format_exc()[-800:]})
        except Exception:
            pass
        rc = 4
    sys.exit(rc)
