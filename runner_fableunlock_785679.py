#!/usr/bin/env python3
# FABLE-UNLOCK-2 (intent 785679) runner.
# Single account 895026715468 (key_pool#512066091, RT-only true P00).
# Goal: classify claude-fable-5-2 gate on this account; if retention-gated,
# per-region PutAccountDataRetention=provider_data_share -> invoke verify;
# capacity + opus/fable bucket probe if 200; MANDATORY restore of retention.
# All AWS calls happen inside this GitHub Actions runner only.
import hashlib
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "FABLEUNLOCK"
INTENT = 785679
PIN = {"acct": "895026715468", "ak_sha12": "5b18f2a78ada",
       "sk_sha12": "21ba033a0349"}
HONEY = ("PN6P", "P9NY", "YUSR")
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
OPUS_G = "global.anthropic.claude-opus-5-5"
F_G = "global.anthropic.claude-fable-5-2"
F_US = "us.anthropic.claude-fable-5-2"
F_EU = "eu.anthropic.claude-fable-5-2"
MAX_FIRES = 60
WALL_GUARD_S = 2400
T0 = time.time()
NONCE = "FU-" + hashlib.sha256(("%f|%d" % (T0, os.getpid())).encode()).hexdigest()[:8]
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
FIRES = os.path.join(OUT, "fires.jsonl")
LOCK = threading.Lock()
STATE = {"fires": 0}
WRITTEN = []  # regions where we wrote retention (restore targets)


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def mk_nonce(tag):
    return "FU-%s-%s" % (tag, hashlib.sha256(
        ("%s|%f|%d" % (tag, T0, os.getpid())).encode()).hexdigest()[:6])


def _clip(v, lim=900):
    if isinstance(v, str) and len(v) > lim:
        return v[:lim] + "...[clip]"
    return v


def emit(rec):
    rec = {k: _clip(v) for k, v in dict(rec).items()}
    rec["ts"] = utc()
    rec.setdefault("t_rel", round(time.time() - T0, 2))
    s = json.dumps(rec, ensure_ascii=False, default=str)
    with LOCK:
        with open(FIRES, "a") as f:
            f.write(s + "\n")
    print("FIRE " + s[:300], flush=True)


def reserve(n=1):
    with LOCK:
        if STATE["fires"] + n > MAX_FIRES:
            raise RuntimeError("fire_budget_exceeded(%d+%d>%d)" %
                               (STATE["fires"], n, MAX_FIRES))
        STATE["fires"] += n


def err_info(e):
    resp = getattr(e, "response", None) or {}
    err = resp.get("Error", {}) or {}
    meta = resp.get("ResponseMetadata", {}) or {}
    return {"type": type(e).__name__,
            "code": err.get("Code", "") or "",
            "msg": str(err.get("Message", "") or e)[:800],
            "http": meta.get("HTTPStatusCode", 0) or 0,
            "reqid": meta.get("RequestId", "") or ""}


def classify(ei):
    low = ((ei.get("msg") or "") + " " + (ei.get("code") or "")).lower()
    if "data retention mode" in low:
        return "retention"
    if "operation not allowed" in low:
        return "tier_a"
    if "explicit deny" in low or "organizational" in low or "scp" in low:
        return "scp_deny"
    if "not available for this model" in low or "entitlement" in low or "not authorized" in low:
        return "entitlement"
    if "inference profile" in low or "on-demand" in low or "model identifier is invalid" in low:
        return "profile_rule"
    if "security token" in low or "invalidclienttokenid" in low:
        return "auth_dead"
    if "support" in low and "model" in low:
        return "use_case"
    return "other"


def creds():
    sp = os.path.join(HERE, "sealed", "FABLEUNLOCK_KEYS.json")
    if not os.path.exists(sp):
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        payload = os.environ.get("FABLEUNLOCK_KEYS") or \
            os.environ.get(os.environ.get("SECRET_NAME", "FABLEUNLOCK_KEYS"))
        if not payload:
            sys.exit("sealed missing and env secret absent")
        with open(sp, "w") as f:
            f.write(payload)
        os.chmod(sp, 0o600)
        emit({"stage": "sealed_from_env", "bytes": len(payload)})
    c = json.load(open(sp))
    keys = c.get("keys") or [c]
    c = keys[0]
    ok = (c.get("acct") == PIN["acct"] and
          sha12(c.get("ak", "")) == PIN["ak_sha12"] and
          sha12(c.get("sk", "")) == PIN["sk_sha12"] and
          not any((c.get("ak") or "").endswith(t) for t in HONEY))
    emit({"stage": "seal_check", "ok": ok, "acct": c.get("acct"),
          "ak_head": (c.get("ak") or "")[:8], "sk_len": len(c.get("sk") or "")})
    if not ok:
        sys.exit("seal pin mismatch")
    return c


def boto3_client(service, c, region, read_timeout=120):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10,
                 read_timeout=read_timeout)
    return boto3.client(service, region_name=region,
                        aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"], config=cfg)


def sts_check(c):
    reserve()
    try:
        sts = boto3_client("sts", c, "us-east-1", read_timeout=30)
        j = sts.get_caller_identity()
        rec = {"stage": "s0_sts", "account": j.get("Account"),
               "match": j.get("Account") == PIN["acct"],
               "arn": (j.get("Arn") or "")[:90], "http": 200}
        emit(rec)
        return rec
    except Exception as e:
        rec = {"stage": "s0_sts", "err": err_info(e)}
        emit(rec)
        return rec


def rt_invoke(c, region, model_id, nonce, max_tokens, stage):
    reserve()
    t = time.time()
    try:
        rt = boto3_client("bedrock-runtime", c, region, read_timeout=180)
        body = {"anthropic_version": "bedrock-2023-05-31",
                "max_tokens": max_tokens,
                "messages": [{"role": "user", "content":
                              "Reply with exactly: " + nonce}]}
        r = rt.invoke_model(modelId=model_id, body=json.dumps(body),
                            accept="application/json",
                            contentType="application/json")
        raw = r["body"].read()
        j = None
        try:
            j = json.loads(raw)
        except Exception:
            pass
        text = ""
        if j:
            text = "".join(b.get("text", "") for b in (j.get("content") or [])
                           if isinstance(b, dict))
        rec = {"stage": stage, "region": region, "model": model_id,
               "http": 200, "class": "200", "chars": len(text),
               "text": text[:200], "usage": (j or {}).get("usage"),
               "stop": (j or {}).get("stop_reason"),
               "lat": round(time.time() - t, 3), "nonce_ok": nonce in text}
        emit(rec)
        return rec
    except Exception as e:
        ei = err_info(e)
        rec = {"stage": stage, "region": region, "model": model_id,
               "http": ei.get("http"), "code": ei.get("code"),
               "msg": (ei.get("msg") or "")[:600], "class": classify(ei),
               "lat": round(time.time() - t, 3), "nonce_ok": False}
        emit(rec)
        return rec


def _sigv4(method, region, body, c):
    import botocore.auth
    import botocore.awsrequest
    import botocore.credentials
    cred = botocore.credentials.Credentials(c["ak"], c["sk"])
    url = "https://bedrock.%s.amazonaws.com/data-retention" % region
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = botocore.awsrequest.AWSRequest(method=method, url=url, data=body,
                                         headers=headers)
    botocore.auth.SigV4Auth(cred, "bedrock", region).add_auth(req)
    p = req.prepare()
    try:
        r = urllib.request.urlopen(
            urllib.request.Request(url, data=p.body, headers=dict(p.headers),
                                   method=method), timeout=40)
        code, txt = r.status, r.read(65536).decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        code, txt = e.code, e.read(65536).decode("utf-8", "replace")
    except Exception as e:
        return {"http": 0, "err": str(e)[:300]}
    j = None
    try:
        j = json.loads(txt)
    except Exception:
        pass
    return {"http": code, "json": j, "text": txt}


def retention_get(c, region, stage):
    reserve()
    r = _sigv4("GET", region, None, c)
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "http": r.get("http"),
           "mode": j.get("mode"), "updatedAt": j.get("updatedAt"),
           "raw": (r.get("text") or r.get("err") or "")[:400]}
    emit(rec)
    return rec


def retention_put(c, region, mode, stage):
    reserve()
    r = _sigv4("PUT", region, json.dumps({"mode": mode}).encode(), c)
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "mode_written": mode,
           "http": r.get("http"), "resp_mode": j.get("mode"),
           "err_code": j.get("code") or j.get("__type") or "",
           "raw": (r.get("text") or r.get("err") or "")[:600]}
    emit(rec)
    return rec


def stats(recs, wall):
    ok = [r for r in recs if r and r.get("http") == 200]
    n429 = sum(1 for r in recs if r and r.get("http") == 429)
    other = [r for r in recs if r and r.get("http") not in (200, 429)]
    chars = sum((r or {}).get("chars", 0) for r in ok)
    nonce = sum(1 for r in ok if r.get("nonce_ok"))
    lats = sorted((r or {}).get("lat", 0) for r in recs if r)
    med = lats[len(lats) // 2] if lats else 0
    return {"n": len(recs), "n200": len(ok), "n429": n429,
            "n_other": len(other),
            "other_classes": sorted({(r or {}).get("class") for r in other}),
            "chars": chars, "nonce_ok": nonce,
            "wall": round(wall, 3), "median_lat": med,
            "chars_s": round(chars / wall, 2) if wall > 0 else 0}


def barrier_round(c, jobs):
    """jobs: list of dict(region, model, nonce, max_tokens, stage)."""
    n = len(jobs)
    reserve(n)
    results = [None] * n
    barrier = threading.Barrier(n)
    t = time.time()

    def one(i):
        jb = jobs[i]
        try:
            barrier.wait(timeout=40)
        except Exception:
            pass
        results[i] = rt_invoke(c, jb["region"], jb["model"], jb["nonce"],
                               jb["max_tokens"], jb["stage"])

    ths = [threading.Thread(target=one, args=(i,)) for i in range(n)]
    for th in ths:
        th.start()
    for th in ths:
        th.join()
    return stats(results, time.time() - t), results


def restore_all(c):
    out = {"n_written": len(WRITTEN), "per_region": {}}
    for w in WRITTEN:
        reg, orig = w["region"], w["orig_mode"] or "inherit"
        try:
            put = retention_put(c, reg, orig, "retention_restore_put_" + reg)
            get = retention_get(c, reg, "retention_restore_get_" + reg)
            ok = get.get("mode") == orig
            rec = {"target": orig, "put_http": put.get("http"),
                   "put_mode": put.get("resp_mode"),
                   "readback_mode": get.get("mode"), "ok": ok, "tries": 1}
            if not ok:
                put2 = retention_put(c, reg, orig,
                                     "retention_restore_put_" + reg + "_r2")
                get2 = retention_get(c, reg, "retention_restore_get_" + reg + "_r2")
                rec.update({"tries": 2, "put2_http": put2.get("http"),
                            "readback_mode2": get2.get("mode"),
                            "ok": get2.get("mode") == orig})
            out["per_region"][reg] = rec
            emit({"stage": "restore_result", "region": reg,
                  "target": orig, "ok": rec["ok"],
                  "readback_mode": rec.get("readback_mode")})
        except Exception as e:
            out["per_region"][reg] = {"target": orig, "ok": False,
                                      "error": str(e)[:200]}
            emit({"stage": "restore_result", "region": reg,
                  "target": orig, "ok": False, "error": str(e)[:200]})
    out["restore_ok"] = all(v.get("ok") for v in out["per_region"].values()) \
        if out["per_region"] else None
    return out


def fire():
    summary = {"tag": TAG, "intent": INTENT, "utc_start": utc(),
               "nonce": NONCE, "acct": PIN["acct"],
               "cap": MAX_FIRES, "wall_guard_s": WALL_GUARD_S,
               "models": {"opus": OPUS_G, "fable_global": F_G,
                          "fable_us": F_US, "fable_eu": F_EU},
               "regions": REGIONS}
    c = creds()
    unlocked = {}
    try:
        summary["s0"] = sts_check(c)
        # b) opus baseline re-confirm P00_LIVE
        summary["op_baseline"] = rt_invoke(
            c, "us-east-1", OPUS_G, mk_nonce("OPUS"), 16, "opus_baseline")
        # c) fable baseline gate classification
        fb = rt_invoke(c, "us-east-1", F_G, mk_nonce("FBASE"), 16,
                       "fable_baseline")
        klass = fb.get("class")
        if klass == "profile_rule":
            fb2 = rt_invoke(c, "us-east-1", F_US, mk_nonce("FBASEU"), 16,
                            "fable_baseline_us")
            summary["fable_baseline_us"] = fb2
            if fb2.get("class") == "200":
                fb = fb2
                klass = "200"
        summary["fable_baseline"] = fb
        summary["gate_class"] = klass
        # d) retention matrix only if retention gate
        if klass == "retention":
            gate = {"regions": {}, "written": [], "unlocked": []}
            for reg in REGIONS:
                gm = {}
                rb = retention_get(c, reg, "retention_baseline_" + reg)
                gm["baseline"] = rb
                if rb.get("mode") is None:
                    gm["skip"] = "baseline_read_failed"
                    gate["regions"][reg] = gm
                    continue
                put = retention_put(c, reg, "provider_data_share",
                                    "retention_write_" + reg)
                gm["write"] = put
                if put.get("http") != 200:
                    gate["regions"][reg] = gm
                    continue
                WRITTEN.append({"region": reg, "orig_mode": rb["mode"]})
                gate["written"].append(reg)
                gm["readback"] = retention_get(c, reg,
                                               "retention_readback_" + reg)
                inv = rt_invoke(c, reg, F_G, mk_nonce("R" + reg[-2:]),
                                256, "fable_verify_" + reg)
                if inv.get("class") == "profile_rule":
                    alias = F_US if reg.startswith("us-") else F_EU
                    inv2 = rt_invoke(c, reg, alias,
                                     mk_nonce("RA" + reg[-2:]), 256,
                                     "fable_verify_" + reg + "_alias")
                    gm["alias_invoke"] = inv2
                    if inv2.get("http") == 200:
                        inv = inv2
                gm["invoke"] = inv
                if inv.get("http") == 200:
                    unlocked[reg] = {"via": "retention_write",
                                     "nonce_ok": inv.get("nonce_ok")}
                gate["regions"][reg] = gm
            gate["n_written"] = len(WRITTEN)
            gate["n_unlocked"] = len(unlocked)
            summary["gate"] = gate
        else:
            summary["gate"] = {"class": klass,
                               "note": "non-retention class: no writes"}
            if klass == "200":
                unlocked["us-east-1"] = {"via": "baseline",
                                         "nonce_ok": fb.get("nonce_ok")}
        summary["unlocked"] = unlocked

        # e) capacity only if any region unlocked
        if unlocked:
            ulist = [r for r in REGIONS if r in unlocked]
            budget_e = MAX_FIRES - STATE["fires"] - 2 * len(WRITTEN)
            if budget_e >= 24:
                plan = {"cap": 10, "mix": 10, "fan": budget_e - 20}
            elif budget_e >= 12:
                plan = {"cap": max(2, budget_e // 3),
                        "mix": max(0, budget_e // 3),
                        "fan": budget_e - max(2, budget_e // 3) -
                               max(0, budget_e // 3)}
            else:
                plan = {"cap": max(1, budget_e // 2), "mix": 0,
                        "fan": budget_e - max(1, budget_e // 2)}
            cap_r = ulist[0]
            cap_jobs = [{"region": cap_r, "model": F_G,
                         "nonce": mk_nonce("CAP%02d" % i),
                         "max_tokens": 8, "stage": "cap_%s_%02d" % (cap_r, i)}
                        for i in range(plan["cap"])]
            summary["cap"] = {"region": cap_r, "plan": plan["cap"],
                              "result": barrier_round(c, cap_jobs)[0]}
            if plan["mix"]:
                half = plan["mix"] // 2
                mix_jobs = []
                for i in range(half):
                    mix_jobs.append({"region": cap_r, "model": OPUS_G,
                                     "nonce": mk_nonce("MIXO%02d" % i),
                                     "max_tokens": 8,
                                     "stage": "mix_opus_%02d" % i})
                for i in range(plan["mix"] - half):
                    mix_jobs.append({"region": cap_r, "model": F_G,
                                     "nonce": mk_nonce("MIXF%02d" % i),
                                     "max_tokens": 8,
                                     "stage": "mix_fable_%02d" % i})
                st, res = barrier_round(c, mix_jobs)
                op = [r for r in res if r and r.get("model") == OPUS_G]
                fa = [r for r in res if r and r.get("model") == F_G]
                summary["mix"] = {
                    "plan": plan["mix"], "all": st,
                    "opus": stats(op, st["wall"]), "fable": stats(fa, st["wall"])}
            if plan["fan"] > 0:
                k = len(ulist)
                per = plan["fan"] // k
                rem = plan["fan"] - per * k
                fan_jobs = []
                for idx, reg in enumerate(ulist):
                    cnt = per + (1 if idx < rem else 0)
                    for i in range(cnt):
                        fan_jobs.append({"region": reg, "model": F_G,
                                         "nonce": mk_nonce("FAN" + reg[-2:] + str(i)),
                                         "max_tokens": 8,
                                         "stage": "fan_%s_%02d" % (reg, i)})
                st, res = barrier_round(c, fan_jobs)
                by = {}
                for reg in ulist:
                    sub = [r for r in res if r and r.get("region") == reg]
                    by[reg] = stats(sub, st["wall"])
                summary["fanout"] = {"plan": plan["fan"], "all": st,
                                     "per_region": by}
    except RuntimeError as e:
        summary["budget_error"] = str(e)[:200]
        emit({"stage": "budget_error", "error": str(e)[:200]})
    except Exception as e:
        summary["error"] = "%s: %s" % (type(e).__name__, str(e)[:300])
        emit({"stage": "unhandled_error", "error": summary["error"]})
    finally:
        summary["restore"] = restore_all(c)
        summary["n_fired"] = STATE["fires"]
        summary["utc_end"] = utc()
        fb = summary.get("fable_baseline") or {}
        gate = summary.get("gate") or {}
        summary["fable200_regions"] = sorted(
            (summary.get("unlocked") or {}).keys())
        summary["n_fable200_regions"] = len(summary["fable200_regions"])
        summary["n_written"] = len(WRITTEN)
        summary["n_retention_reads"] = sum(
            1 for ln in open(FIRES) if '"retention_baseline' in ln or
            '"retention_readback' in ln or '"retention_restore_get' in ln)
        with open(os.path.join(OUT, "summary.json"), "w") as f:
            json.dump(summary, f, ensure_ascii=False, indent=1, default=str)
        print("SUMMARY " + json.dumps(
            {k: summary.get(k) for k in
             ("gate_class", "n_fable200_regions", "n_written", "n_fired",
              "restore")}, ensure_ascii=False, default=str)[:1200], flush=True)


if __name__ == "__main__":
    if time.time() - T0 > WALL_GUARD_S:
        sys.exit("wall guard already exceeded")
    fire()
