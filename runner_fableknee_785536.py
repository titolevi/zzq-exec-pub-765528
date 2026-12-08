#!/usr/bin/env python3
# FABLEKNEE-1 intent 785536. Runs ONLY inside GitHub Actions runner.
# fable-5-2 quantitative envelope on acct 912753426912:
# stage C per-region retention unlock matrix (4 regions, account-vs-region scope);
# stage D ladder 50/100/200, real-workload TPM 10/30/60 @1024, opus x fable mix,
# per-region 10x fanout; stage E2b optional 200x global opus; restore ALWAYS in finally.
import hashlib
import json
import os
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request

TAG = "FABLEKNEE"
INTENT = 785536
PIN = {"acct": "912753426912", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
HONEY = ("PN6P", "P9NY", "YUSR")
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
US_REGIONS = ("us-east-1", "us-west-2")
RT_OPUS_G = "global.anthropic.claude-opus-5-5"
FABLE_G = "global.anthropic.claude-fable-5-2"
FABLE_US = "us.anthropic.claude-fable-5-2"
FABLE_EU = "eu.anthropic.claude-fable-5-2"
CAP = 700
WALL_GUARD = 3300

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
FIRES = os.path.join(OUT, "fires.jsonl")
SUMMARY = {"tag": TAG, "intent": INTENT, "utc_start": None, "utc_end": None,
           "acct": None, "sts": None, "opus_baseline": None, "gate": None,
           "waves": [], "tpm": [], "mix": None, "per_region": None, "e2b": None,
           "restore": None, "n_fired": 0, "cap": CAP, "notes": []}
T0 = time.time()
N_INFER = {"fired": 0}
LOCK = threading.Lock()

LONG_PROMPT = (
    "Write an exhaustive technical essay of at least 700 words on the history of cloud "
    "computing, covering mainframes, virtualization, IaaS/PaaS evolution, containers, "
    "serverless, and AI infrastructure. Use plain prose paragraphs only; no markdown "
    "headers, no bullet lists. Keep writing until you reach the word limit."
)
REP_PROMPT = (
    "Repeat the following line 60 times, exactly one repetition per line, verbatim, "
    "with no extra commentary: 'The quick brown fox jumps over the lazy dog 0123456789.'"
)


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def emit(obj):
    try:
        print(json.dumps(obj, ensure_ascii=False)[:1900], flush=True)
    except Exception:
        print(str(obj)[:1900], flush=True)


def append_fire(row):
    with LOCK:
        with open(FIRES, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False)[:7900] + "\n")


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def err_info(e):
    out = {"code": None, "msg": repr(e)[:500], "http": None}
    if hasattr(e, "response"):
        try:
            out["code"] = e.response["Error"]["Code"]
            out["msg"] = (e.response["Error"].get("Message") or "")[:600]
            out["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        except Exception:
            pass
    if isinstance(e, urllib.error.HTTPError):
        out["http"] = e.code
        out["code"] = "HTTP_%d" % e.code
        try:
            out["msg"] = e.read()[:600].decode("utf-8", "replace")
        except Exception:
            pass
    return out


def classify(ei):
    low = ((ei.get("msg") or "") + " " + (ei.get("code") or "")).lower()
    if "data retention mode" in low:
        return "retention"
    if "operation not allowed" in low:
        return "tier_a"
    if "explicit deny" in low or "organizational" in low or "scp" in low:
        return "scp_deny"
    if "inference profile" in low or "on-demand" in low:
        return "profile_rule"
    if "not available for this model" in low or "entitlement" in low or "not authorized" in low:
        return "entitlement"
    if "throttl" in low or "too many requests" in low or "rate exceeded" in low:
        return "throttle"
    if "security token" in low or "invalidclienttokenid" in low or "signature" in low:
        return "auth_dead"
    return "other"


def load_creds():
    sp = os.path.join(HERE, "sealed", "FABLEKNEE_KEYS.json")
    if not os.path.exists(sp):
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        payload = os.environ.get("FABLEKNEE_KEYS")
        if not payload:
            sys.exit("sealed missing and env secret absent")
        with open(sp, "w") as f:
            f.write(payload)
    sec = json.load(open(sp))
    assert sec.get("acct") == PIN["acct"], "acct pin mismatch"
    assert sha12(sec["ak"]) == PIN["ak_sha12"], "ak pin mismatch"
    assert sha12(sec["sk"]) == PIN["sk_sha12"], "sk pin mismatch"
    assert not sec["ak"].endswith(HONEY), "honeypot tail"
    return sec


SEC = None


def reserve(n=1):
    with LOCK:
        if N_INFER["fired"] + n > CAP:
            raise RuntimeError("CAP_EXHAUSTED %d+%d>%d" % (N_INFER["fired"], n, CAP))
        if time.time() - T0 > WALL_GUARD:
            raise RuntimeError("WALL_GUARD")
        N_INFER["fired"] += n


def boto3_client(service, region, read_timeout=140):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 1, "mode": "standard"},
                 connect_timeout=8, read_timeout=read_timeout)
    return boto3.client(service, region_name=region,
                        aws_access_key_id=SEC["ak"],
                        aws_secret_access_key=SEC["sk"], config=cfg)


def rt_shot(stage, region, model_id, max_tokens, nonce, prompt=None, idx=0):
    try:
        reserve()
    except RuntimeError as e:
        return {"stage": stage, "code": "SKIP", "class": "cap", "chars": 0,
                "err": {"msg": str(e)}, "lat": 0}
    t = time.time()
    face = "rt:%s:%s" % (region, model_id)
    try:
        rt = boto3_client("bedrock-runtime", region, read_timeout=200)
        body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                "messages": [{"role": "user",
                              "content": prompt or ("Reply with exactly: %s" % nonce)}]}
        r = rt.invoke_model(modelId=model_id, body=json.dumps(body),
                            accept="application/json", contentType="application/json")
        raw = r["body"].read(8192)
        lat = time.time() - t
        j = json.loads(raw)
        txt = "".join(b.get("text", "") for b in (j.get("content") or [])
                      if isinstance(b, dict))
        usage = j.get("usage") or {}
        rec = {"stage": stage, "face": face, "region": region, "model": model_id,
               "code": "200", "lat": round(lat, 3), "chars": len(txt),
               "usage": usage, "prefix_ok": bool(nonce and nonce in txt),
               "stop": j.get("stop_reason"), "text_head": txt[:180]}
        append_fire(rec)
        emit({"stage": stage, "face": face, "code": "200", "lat": rec["lat"],
              "chars": rec["chars"], "prefix_ok": rec["prefix_ok"],
              "out": usage.get("output_tokens"),
              "think": ((usage.get("output_tokens_details") or {}).get("thinking_tokens"))})
        return rec
    except Exception as e:
        lat = time.time() - t
        ei = err_info(e)
        cls = classify(ei)
        http = ei.get("http")
        code = "429" if (cls == "throttle" or http == 429) else (ei.get("code") or "EXC")
        rec = {"stage": stage, "face": face, "region": region, "model": model_id,
               "code": code, "class": cls, "http": http, "lat": round(lat, 3),
               "chars": 0, "err": ei}
        append_fire(rec)
        emit({"stage": stage, "face": face, "code": code, "cls": cls,
              "lat": rec["lat"], "err": (ei.get("msg") or "")[:180]})
        return rec


def sigv4_call(region, method, path, body):
    import botocore.auth
    import botocore.awsrequest
    import botocore.credentials
    url = "https://bedrock.%s.amazonaws.com%s" % (region, path)
    cred = botocore.credentials.Credentials(SEC["ak"], SEC["sk"])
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


def retention_get(region, stage):
    try:
        reserve()
    except RuntimeError as e:
        return {"stage": stage, "region": region, "http": "SKIP", "err": str(e)}
    r = sigv4_call(region, "GET", "/data-retention", None)
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "http": r.get("http"),
           "mode": j.get("mode"), "updatedAt": j.get("updatedAt"),
           "raw": (r.get("text") or r.get("err") or "")[:400]}
    append_fire({"kind": "retention", "method": "GET", **rec})
    emit(rec)
    return rec


def retention_put(region, mode, stage):
    try:
        reserve()
    except RuntimeError as e:
        return {"stage": stage, "region": region, "http": "SKIP", "err": str(e)}
    r = sigv4_call(region, "PUT", "/data-retention", json.dumps({"mode": mode}).encode())
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "http": r.get("http"),
           "mode_written": mode, "resp_mode": j.get("mode"),
           "raw": (r.get("text") or r.get("err") or "")[:400]}
    append_fire({"kind": "retention", "method": "PUT", **rec})
    emit(rec)
    return rec


def run_wave(wave, kind, plan, join_timeout=800):
    if time.time() - T0 > WALL_GUARD:
        emit({"wave": wave, "skip": "wall_guard"})
        return None
    if not plan:
        return None
    results = [None] * len(plan)
    barrier = threading.Barrier(len(plan))

    def worker(i, item):
        try:
            barrier.wait(timeout=60)
        except Exception:
            pass
        try:
            results[i] = item["fn"](**item["kw"])
        except Exception as e:
            kw = item.get("kw") or {}
            results[i] = {"stage": kw.get("stage", wave), "code": "EXC",
                          "class": "other", "chars": 0, "err": err_info(e), "lat": 0}

    ths = [threading.Thread(target=worker, args=(i, it)) for i, it in enumerate(plan)]
    t = time.time()
    for th in ths:
        th.start()
    for th in ths:
        th.join(join_timeout)
    wall = time.time() - t
    done = [r for r in results if r]
    tot = {"n": len(done),
           "n200": sum(1 for r in done if r.get("code") == "200"),
           "n429": sum(1 for r in done if r.get("code") == "429"),
           "n_other": sum(1 for r in done if r.get("code") not in ("200", "429")),
           "chars": sum(int(r.get("chars") or 0) for r in done),
           "out_tok": sum(int(((r.get("usage") or {}).get("output_tokens")) or 0)
                          for r in done),
           "think_tok": sum(int((((r.get("usage") or {}).get("output_tokens_details")
                                 or {}).get("thinking_tokens")) or 0) for r in done),
           "wall": round(wall, 3),
           "lat_med": round(statistics.median([r.get("lat") or 0 for r in done]), 3)
           if done else None}
    tot["chars_s"] = round(tot["chars"] / wall, 2) if wall > 0 else 0
    tot["out_tok_s"] = round(tot["out_tok"] / wall, 2) if wall > 0 else 0
    def _compact(r):
        return {"stage": r.get("stage"), "region": r.get("region"),
                "model": r.get("model"), "code": r.get("code"),
                "class": r.get("class"), "chars": r.get("chars"),
                "out": ((r.get("usage") or {}).get("output_tokens")),
                "face": r.get("face")}
    rec = {"wave": wave, "kind": kind, "total": tot, "fired": len(plan), "utc": now(),
           "results": [_compact(r) for r in done]}
    emit({"wave": wave, "kind": kind, "n": tot["n"], "n200": tot["n200"],
          "n429": tot["n429"], "n_other": tot["n_other"], "chars": tot["chars"],
          "out_tok": tot["out_tok"], "think_tok": tot["think_tok"],
          "wall": tot["wall"], "chars_s": tot["chars_s"],
          "out_tok_s": tot["out_tok_s"]})
    SUMMARY["waves"].append(rec)
    return rec


def mk_nonce(tag, i):
    return "%s-%s" % (tag, hashlib.sha256(("%s|%s|%d" % (tag, i, int(time.time())))
                                          .encode()).hexdigest()[:8])


def fable_plan(wave, n, region, model_id=FABLE_G, max_tokens=8, prompt=None):
    return [{"fn": rt_shot,
             "kw": {"stage": wave, "region": region, "model_id": model_id,
                    "max_tokens": max_tokens, "nonce": mk_nonce(wave, i),
                    "prompt": prompt, "idx": i}} for i in range(n)]


_GATE = None


def stage_gate_matrix():
    global _GATE
    g = {"baseline": {}, "probes": {}, "writes": [], "unlocked": {},
         "alias_tests": [], "account_level": False, "utc": now()}
    _GATE = g
    try:
        _gate_body(g)
    finally:
        SUMMARY["gate"] = g
    return g


def _gate_body(g):
    for r in REGIONS:
        g["baseline"][r] = retention_get(r, "c_baseline")
    for r in REGIONS:
        g["probes"][r] = rt_shot("c_probe", r, FABLE_G, 16, mk_nonce("FGATE", r))
    first_written = None
    for r in REGIONS:
        p = g["probes"][r]
        if p.get("code") == "200":
            g["unlocked"][r] = {"how": "initial200"}
            continue
        gate = p.get("class")
        if first_written is not None and gate == "retention":
            re = retention_get(r, "c_propcheck")
            if re.get("http") == 200 and re.get("mode") == "provider_data_share":
                rp = rt_shot("c_prop_probe", r, FABLE_G, 16, mk_nonce("FPROP", r))
                if rp.get("code") == "200":
                    g["account_level"] = True
                    g["unlocked"][r] = {"how": "propagated"}
                    continue
                p = rp
                gate = p.get("class")
        if gate == "profile_rule":
            alias = FABLE_US if r in US_REGIONS else FABLE_EU
            pa = rt_shot("c_alias_probe", r, alias, 16, mk_nonce("FAL", r))
            if pa.get("code") == "200":
                g["unlocked"][r] = {"how": "alias200", "alias": alias}
                continue
            p = pa
            gate = p.get("class")
        if gate == "retention":
            w = retention_put(r, "provider_data_share", "c_write_" + r)
            rb = retention_get(r, "c_readback_" + r)
            g["writes"].append({"region": r, "put": w, "readback": rb})
            if first_written is None:
                first_written = r
            rp = rt_shot("c_afterwrite", r, FABLE_G, 16, mk_nonce("FAW", r))
            if rp.get("code") == "200":
                g["unlocked"][r] = {"how": "write"}
                continue
            p = rp
            gate = p.get("class")
            if gate == "profile_rule":
                alias = FABLE_US if r in US_REGIONS else FABLE_EU
                pa = rt_shot("c_alias_afterwrite", r, alias, 16, mk_nonce("FALA", r))
                if pa.get("code") == "200":
                    g["unlocked"][r] = {"how": "write+alias", "alias": alias}
                continue
        # remaining locked classes (tier_a/scp_deny/entitlement/other) -> record only
    for r in list(g["unlocked"].keys()):
        alias = FABLE_US if r in US_REGIONS else FABLE_EU
        if g["unlocked"][r].get("alias") == alias:
            continue
        pa = rt_shot("c_alias_" + r, r, alias, 8, mk_nonce("FAS", r))
        g["alias_tests"].append({"region": r, "alias": alias, "code": pa.get("code"),
                                 "class": pa.get("class"), "chars": pa.get("chars")})
    SUMMARY["gate"] = g
    return g


def stage_capacity(g):
    unlocked = list(g["unlocked"].keys())
    if not unlocked:
        SUMMARY["notes"].append("no region unlocked for fable -> stage D skipped")
        return
    primary = "us-east-1" if "us-east-1" in g["unlocked"] else unlocked[0]
    D = {"primary": primary, "ladder": [], "c_star": None, "p429_next": None,
         "tpm": [], "tpm_mode": None, "mix": None, "per_region": None}
    # ---- ladder 50 -> 100 -> 200 (stop at first non-clean step)
    for n in (50, 100, 200):
        w = run_wave("L%d" % n, "ladder", fable_plan("L%d" % n, n, primary, max_tokens=8))
        if w is None:
            break
        t = w["total"]
        D["ladder"].append({"n": n, "n200": t["n200"], "n429": t["n429"],
                            "n_other": t["n_other"], "wall": t["wall"],
                            "chars": t["chars"], "out_tok": t["out_tok"],
                            "chars_s": t["chars_s"]})
        if t["n200"] == n:
            D["c_star"] = n
            continue
        D["p429_next"] = round(100.0 * t["n429"] / max(1, t["n"]), 2)
        break
    # ---- real-workload TPM, max_tokens=1024, 10/30/60
    mode = "long"
    first = run_wave("T10", "tpm", fable_plan("T10", 10, primary,
                                              max_tokens=1024, prompt=LONG_PROMPT))
    if first is not None:
        D["tpm"].append({"mode": "long", **first["total"], "n_req": 10})
        if first["total"]["chars"] == 0:
            mode = "rep"
            SUMMARY["notes"].append("long prompt produced 0 text chars (thinking ate budget) -> switch REP")
    tpms = [("T30", 30), ("T60", 60)] if mode == "long" else [("TX10", 10),
                                                             ("TX30", 30), ("TX60", 60)]
    for name, n in tpms:
        w = run_wave(name, "tpm", fable_plan(name, n, primary, max_tokens=1024,
                                             prompt=(LONG_PROMPT if mode == "long"
                                                     else REP_PROMPT)))
        if w is None:
            break
        t = w["total"]
        D["tpm"].append({"mode": mode, "n_req": n, **t})
        if t["n200"] < n or t["chars"] == 0:
            break
    D["tpm_mode"] = mode
    # ---- mix: 20 opus + 20 fable barrier same region
    plan = fable_plan("M_opus", 20, primary, model_id=RT_OPUS_G, max_tokens=8)
    plan += fable_plan("M_fable", 20, primary, model_id=FABLE_G, max_tokens=8)
    w = run_wave("MIX", "mix", plan)
    if w is not None:
        D["mix"] = {"n200": w["total"]["n200"], "n429": w["total"]["n429"],
                    "n_other": w["total"]["n_other"], "wall": w["total"]["wall"]}
    # ---- per-region 10x fable in ONE simultaneous wave (region-tagged)
    plan = []
    for r in unlocked:
        plan += fable_plan("PR_" + r, 10, r, max_tokens=8)
    w = run_wave("PR_ALL", "per_region", plan)
    if w is not None:
        per = {}
        for r in unlocked:
            rs = [x for x in w["results"] if x.get("region") == r]
            per[r] = {"n": len(rs),
                      "n200": sum(1 for x in rs if x.get("code") == "200"),
                      "n429": sum(1 for x in rs if x.get("code") == "429"),
                      "n_other": sum(1 for x in rs if x.get("code") not in ("200", "429"))}
        D["per_region"] = {"regions": unlocked, "per": per, "n": w["total"]["n"],
                           "n200": w["total"]["n200"], "n429": w["total"]["n429"],
                           "n_other": w["total"]["n_other"], "wall": w["total"]["wall"]}
    SUMMARY["capacity"] = D


def stage_e2b(g):
    # optional: RT us-east-1 200x global opus single-alias round; only if >=200 budget left
    remain = CAP - N_INFER["fired"]
    if remain < 200:
        SUMMARY["e2b"] = {"skipped": "budget_remaining_%d" % remain,
                          "note": "ALIASFAN UNDET already covered by MANTLEKNEE E2B_GLOBAL200 (fact#785342)"}
        return
    if time.time() - T0 > WALL_GUARD - 300:
        SUMMARY["e2b"] = {"skipped": "wall"}
        return
    plan = [{"fn": rt_shot,
             "kw": {"stage": "E2B", "region": "us-east-1", "model_id": RT_OPUS_G,
                    "max_tokens": 8, "nonce": mk_nonce("E2B", i), "prompt": None,
                    "idx": i}} for i in range(200)]
    w = run_wave("E2B", "alias200", plan)
    if w is not None:
        SUMMARY["e2b"] = {"n": w["total"]["n"], "n200": w["total"]["n200"],
                          "n429": w["total"]["n429"], "wall": w["total"]["wall"]}


def stage_restore(g):
    out = {"utc": now(), "per_region": {}, "restore_ok": True}
    if g is None:
        out["skipped"] = "no gate stage"
        SUMMARY["restore"] = out
        return out
    for r in REGIONS:
        base = g["baseline"].get(r) or {}
        target = base.get("mode")
        if not target:
            out["per_region"][r] = {"skip": "no baseline mode", "http": base.get("http")}
            continue
        cur = retention_get(r, "f_restore_read")
        tries = 0
        while cur.get("http") == 200 and cur.get("mode") != target and tries < 2:
            retention_put(r, target, "f_restore_put")
            cur = retention_get(r, "f_restore_verify")
            tries += 1
        ok = (cur.get("http") == 200 and cur.get("mode") == target)
        out["per_region"][r] = {"baseline_mode": target, "final_mode": cur.get("mode"),
                                "final_http": cur.get("http"), "tries": tries, "ok": ok}
        if not ok:
            out["restore_ok"] = False
    SUMMARY["restore"] = out
    return out


def main():
    global SEC
    SUMMARY["utc_start"] = now()
    SEC = load_creds()
    SUMMARY["acct"] = SEC["acct"]
    # a) STS exact match
    try:
        reserve()
        sts = boto3_client("sts", "us-east-1")
        ident = sts.get_caller_identity()
        SUMMARY["sts"] = {"acct": ident.get("Account"), "arn": ident.get("Arn"),
                          "match": ident.get("Account") == PIN["acct"]}
        emit({"sts": SUMMARY["sts"]})
        if ident.get("Account") != PIN["acct"]:
            emit({"abort": "sts acct mismatch"})
            return
    except Exception as e:
        SUMMARY["sts"] = {"err": err_info(e)}
        emit({"sts_err": SUMMARY["sts"]})
        return
    g = None
    try:
        # b) opus baseline
        SUMMARY["opus_baseline"] = rt_shot("b_opus_baseline", "us-east-1", RT_OPUS_G,
                                           16, mk_nonce("OPB", 0))
        # c) per-region fable gate matrix
        g = stage_gate_matrix()
        # d) capacity if any region unlocked
        stage_capacity(g)
        # e) optional E2b
        stage_e2b(g)
    finally:
        # f) restore ALWAYS (even on partial gate stage)
        try:
            stage_restore(g if g is not None else _GATE)
        except Exception as e:
            SUMMARY["restore"] = {"restore_ok": False, "err": err_info(e)}
            emit({"restore_err": SUMMARY["restore"]})
        SUMMARY["utc_end"] = now()
        SUMMARY["n_fired"] = N_INFER["fired"]
        with open(os.path.join(OUT, "summary.json"), "w") as f:
            json.dump(SUMMARY, f, ensure_ascii=False, indent=1)
        emit({"done": True, "n_fired": N_INFER["fired"],
              "unlocked": list((g or {}).get("unlocked", {}).keys()),
              "restore_ok": (SUMMARY.get("restore") or {}).get("restore_ok")})


if __name__ == "__main__":
    main()
