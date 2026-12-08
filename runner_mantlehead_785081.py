#!/usr/bin/env python3
# MANTLEHEAD-1 (intent 785081): mantle us-east-1 429 knee ladder + 5-face fanout
# (RT global. x 4 regions + mantle) + sustained soak, single P00 key 912753426912.
# ALL AWS calls happen ONLY inside GH Actions runner. cap<=600 inference shots.
import hashlib
import json
import os
import sys
import threading
import time
import urllib.request
import urllib.error

TAG = "MANTLEHEAD"
INTENT = 785081
MANTLE_BASE = "https://bedrock-mantle.{r}.api.aws"
MANTLE_REGION = "us-east-1"
OPUS = "anthropic.claude-opus-5-5"
RT_MODEL = "global.anthropic.claude-opus-5-5"
RT_REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
PIN = {"acct": "912753426912", "acct_sha12": "8693f855a8cf",
       "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
HONEY = ("PN6P", "P9NY", "YUSR")
CAP = 600
WALL_GUARD = 3180          # seconds of firing before hard stop
OUT = os.environ.get("OUT_DIR", "out")
_n = {"infer": 0, "t0": None}
C = None
TOKEN = {"us-east-1": None}


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def load_secret():
    name = os.environ.get("SECRET_NAME", "MANTLEHEAD_KEYS")
    raw = os.environ.get(name) or os.environ.get("MANTLEHEAD_KEYS")
    if raw:
        return json.loads(raw)
    return json.load(open("sealed/MANTLEHEAD_KEYS.json"))


def emit(row):
    os.makedirs(OUT, exist_ok=True)
    row.setdefault("utc", utc())
    with open(os.path.join(OUT, "fires.jsonl"), "a") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")
        f.flush()
    return row


def err_info(e):
    d = {"code": type(e).__name__, "err": str(e)[:220]}
    resp = getattr(e, "response", None)
    if resp is not None:
        d["http"] = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
        try:
            body = json.loads(resp["body"].read(8192))
            d["err"] = str(body.get("message") or body)[:220]
            d["code"] = body.get("__type") or d["code"]
        except Exception:
            pass
    if isinstance(e, urllib.error.HTTPError):
        d["http"] = e.code
        try:
            d["err"] = e.read(2048).decode("utf-8", "ignore")[:220]
        except Exception:
            pass
    return d


# ---------------- shooters ----------------
def mantle_shot(nonce, wave, i, max_tokens=8):
    t0 = time.time()
    url = MANTLE_BASE.format(r=MANTLE_REGION) + "/anthropic/v1/messages"
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                       "model": OPUS, "max_tokens": max_tokens,
                       "messages": [{"role": "user",
                                     "content": "Reply with exactly: " + nonce}]}).encode()
    req = urllib.request.Request(url, data=body, headers={
        "Authorization": "Bearer " + TOKEN[MANTLE_REGION],
        "Content-Type": "application/json"})
    row = {"stage": "shot", "face": "mantle:" + MANTLE_REGION, "wave": wave,
           "i": i, "nonce": nonce}
    try:
        with urllib.request.urlopen(req, timeout=60) as r:
            raw = r.read(8192)
            j = json.loads(raw or b"{}")
            txt = "".join(b.get("text", "") for b in j.get("content", []))
            row.update({"http": r.status, "chars": len(txt),
                        "nonce_ok": nonce in txt,
                        "prefix_ok": bool(txt) and nonce.startswith(txt),
                        "text_head": txt[:80],
                        "usage": j.get("usage"), "lat": round(time.time() - t0, 3)})
    except Exception as e:
        row.update(err_info(e))
        row["lat"] = round(time.time() - t0, 3)
    return emit(row)


def rt_shot(region, nonce, wave, i, max_tokens=8):
    import boto3
    t0 = time.time()
    row = {"stage": "shot", "face": "rt:" + region, "wave": wave, "i": i,
           "nonce": nonce}
    try:
        from botocore.config import Config
        c = boto3.client("bedrock-runtime", region_name=region,
                         aws_access_key_id=C["ak"],
                         aws_secret_access_key=C["sk"],
                         config=Config(retries={"max_attempts": 0},
                                       connect_timeout=8, read_timeout=30))
        body = json.dumps({"anthropic_version": "bedrock-2023-05-31",
                           "max_tokens": max_tokens,
                           "messages": [{"role": "user",
                                         "content": "Reply with exactly: " + nonce}]})
        r = c.invoke_model(modelId=RT_MODEL, body=body,
                           contentType="application/json",
                           accept="application/json")
        j = json.loads(r["body"].read(8192))
        txt = "".join(b.get("text", "") for b in j.get("content", []))
        row.update({"http": 200, "chars": len(txt), "nonce_ok": nonce in txt,
                    "prefix_ok": bool(txt) and nonce.startswith(txt),
                    "text_head": txt[:80], "usage": j.get("usage"),
                    "lat": round(time.time() - t0, 3)})
    except Exception as e:
        row.update(err_info(e))
        row["lat"] = round(time.time() - t0, 3)
    return emit(row)


def summarize(rows, intended):
    lats = sorted(x.get("lat") or 0 for x in rows)
    n429 = sum(1 for x in rows if x.get("http") == 429 or
               str(x.get("code") or "").lower() in
               ("throttlingexception", "toomanyrequestsexception"))
    return {"n": len(rows), "intended": intended,
            "n200": sum(1 for x in rows if x.get("http") == 200),
            "n429": n429,
            "n_other": sum(1 for x in rows
                           if x.get("http") not in (200, 429)),
            "median_lat": lats[len(lats) // 2] if lats else None,
            "max_lat": lats[-1] if lats else None,
            "chars": sum(x.get("chars") or 0 for x in rows),
            "nonce_ok": sum(1 for x in rows if x.get("nonce_ok")),
            "prefix_ok": sum(1 for x in rows if x.get("prefix_ok")),
            "err_codes": sorted(set(str(x.get("code") or x.get("http"))
                                    for x in rows
                                    if x.get("http") != 200))[:8]}


def run_wave(name, kind, plan, join_timeout=240):
    """plan: list of dicts {face, i, fn_kwargs}"""
    if _n["infer"] + len(plan) > CAP:
        emit({"stage": "cap_guard", "wave": name, "used": _n["infer"],
              "want": len(plan)})
        return None
    if _n["t0"] and time.time() - _n["t0"] > WALL_GUARD:
        emit({"stage": "wall_guard", "wave": name, "elapsed":
              round(time.time() - _n["t0"], 1)})
        return None
    _n["infer"] += len(plan)
    res = [None] * len(plan)
    bar = threading.Barrier(len(plan) + 1)

    def w(i, item):
        try:
            bar.wait(timeout=60)
        except Exception:
            pass
        try:
            res[i] = item["fn"](**item["kw"])
        except Exception as e:
            res[i] = emit({"stage": "shot", "face": item["face"],
                           "wave": name, "i": item["i"],
                           "http": None, "code": "thread:" + type(e).__name__,
                           "err": str(e)[:150]})

    ts = [threading.Thread(target=w, args=(i, it)) for i, it in enumerate(plan)]
    t0 = time.time()
    for t in ts:
        t.start()
    try:
        bar.wait(timeout=60)
    except Exception:
        pass
    for t in ts:
        t.join(timeout=join_timeout)
    wall = round(time.time() - t0, 3)
    rows = [r for r in res if r]
    per = {}
    for face in sorted(set(it["face"] for it in plan)):
        rs = [r for r in rows if r.get("face") == face]
        s = summarize(rs, sum(1 for it in plan if it["face"] == face))
        s["chars_per_s"] = round(s["chars"] / wall, 2) if wall > 0 else None
        per[face] = s
    tot = summarize(rows, len(plan))
    tot["chars_per_s"] = round(tot["chars"] / wall, 2) if wall > 0 else None
    tot["p429"] = round(100.0 * tot["n429"] / len(plan), 2) if plan else None
    summ = emit({"stage": "wave_sum", "wave": name, "kind": kind,
                 "conc": len(plan), "wall": wall, "per_face": per,
                 "total": tot, "chars_per_s": tot["chars_per_s"],
                 "p429": tot["p429"]})
    print("### WAVE %s kind=%s conc=%d wall=%.3f n200=%d n429=%d n_other=%d "
          "chars=%d cps=%.2f" % (name, kind, len(plan), wall, tot["n200"],
                                 tot["n429"], tot["n_other"], tot["chars"],
                                 tot["chars_per_s"] or 0))
    return summ


def mantle_plan(wave, conc):
    return [{"face": "mantle:" + MANTLE_REGION, "i": i,
             "fn": mantle_shot,
             "kw": {"nonce": "MH-%s-%03d-%s" % (wave, i, os.urandom(2).hex()),
                    "wave": wave, "i": i}} for i in range(conc)]


def mix_plan(wave, per_face=10):
    plan = []
    for reg in RT_REGIONS:
        for i in range(per_face):
            plan.append({"face": "rt:" + reg, "i": i, "fn": rt_shot,
                         "kw": {"region": reg, "wave": wave, "i": i,
                                "nonce": "MH-%s-%s-%02d-%s"
                                         % (wave, reg[:2], i,
                                            os.urandom(2).hex())}})
    for i in range(per_face):
        plan.append({"face": "mantle:" + MANTLE_REGION, "i": i,
                     "fn": mantle_shot,
                     "kw": {"nonce": "MH-%s-mt-%02d-%s"
                                      % (wave, i, os.urandom(2).hex()),
                            "wave": wave, "i": i}})
    return plan


# ---------------- stages ----------------
def stage_sts():
    import boto3
    try:
        from botocore.config import Config
        c = boto3.client("sts", region_name="us-east-1",
                         aws_access_key_id=C["ak"],
                         aws_secret_access_key=C["sk"],
                         config=Config(retries={"max_attempts": 0},
                                       connect_timeout=8, read_timeout=30))
        j = c.get_caller_identity()
        row = {"stage": "s0_sts", "http": 200, "account": j.get("Account"),
               "arn": j.get("Arn", "")[:120],
               "acct_match": j.get("Account") == PIN["acct"]}
    except Exception as e:
        row = {"stage": "s0_sts"}
        row.update(err_info(e))
        row["acct_match"] = False
    return emit(row)


def mint_token():
    from aws_bedrock_token_generator import BedrockTokenGenerator
    from botocore.credentials import Credentials
    tok = BedrockTokenGenerator().get_token(Credentials(C["ak"], C["sk"]),
                                            MANTLE_REGION)
    TOKEN[MANTLE_REGION] = tok
    return emit({"stage": "s1_token", "region": MANTLE_REGION,
                 "http": 200, "len": len(tok), "head": tok[:26]})


def fire():
    os.makedirs(OUT, exist_ok=True)
    _n["t0"] = time.time()
    s0 = stage_sts()
    if not s0.get("acct_match"):
        emit({"stage": "abort", "why": "sts mismatch"})
        return
    try:
        mint_token()
    except Exception as e:
        emit({"stage": "abort", "why": "token mint failed", "err": str(e)[:200]})
        return
    # baseline 1 shot
    run_wave("BASE", "baseline", mantle_plan("BASE", 1), join_timeout=90)
    # ---- ladder ----
    ladder = []
    fired = 0
    stop_at = None
    for conc in (50, 100, 200):
        if fired + conc > 350:
            break
        w = run_wave("L%d" % conc, "ladder", mantle_plan("L%d" % conc, conc),
                     join_timeout=300)
        fired += conc
        if w is None:
            break
        ladder.append(w)
        if w["total"]["n429"] > 0:
            stop_at = conc
            break
    if stop_at == 100 and fired + 150 <= 350:
        w = run_wave("L150", "ladder", mantle_plan("L150", 150), join_timeout=300)
        if w is not None:
            fired += 150
            ladder.append(w)
    emit({"stage": "ladder_done", "fired": fired, "stop_at": stop_at,
          "steps": [x["wave"] for x in ladder]})
    # ---- 5-face fanout A (then B if A clean) ----
    fa = run_wave("FAN_A", "fanout", mix_plan("FAN_A", 10), join_timeout=300)
    fanout = [fa] if fa else []
    if fa and fa["total"]["n429"] == 0 and fa["total"]["n200"] == fa["total"]["intended"]:
        fb = run_wave("FAN_B", "fanout", mix_plan("FAN_B", 10), join_timeout=300)
        if fb:
            fanout.append(fb)
    # ---- sustained soak: 3 rounds, 10s apart, degrade to 2/3 on p429>5% ----
    soak = []
    per_face = 10
    for r in range(1, 4):
        if r > 1:
            time.sleep(10)
        w = run_wave("SOAK_R%d" % r, "soak", mix_plan("SOAK_R%d" % r, per_face),
                     join_timeout=300)
        if w is None:
            break
        w["per_face_conc"] = per_face
        soak.append(w)
        if w["p429"] is not None and w["p429"] > 5.0:
            per_face = 6
            emit({"stage": "soak_degrade", "round": r,
                  "p429": w["p429"], "next_per_face": per_face})
    emit({"stage": "fire_done", "n_infer": _n["infer"],
          "elapsed": round(time.time() - _n["t0"], 1)})


def sum_stage():
    os.makedirs(OUT, exist_ok=True)
    rows = []
    p = os.path.join(OUT, "fires.jsonl")
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line:
                try:
                    rows.append(json.loads(line))
                except Exception:
                    pass
    def pick(stage, **kw):
        return [r for r in rows if r.get("stage") == stage and
                all(r.get(k) == v for k, v in kw.items())]
    summary = {
        "tag": TAG, "intent": INTENT, "utc": utc(),
        "s0": next(({k: r.get(k) for k in ("http", "account", "acct_match",
                                           "code", "err")}
                    for r in rows if r.get("stage") == "s0_sts"), None),
        "token": next(({k: r.get(k) for k in ("http", "len", "head")}
                       for r in rows if r.get("stage") == "s1_token"), None),
        "base": next((r for r in rows if r.get("stage") == "wave_sum"
                      and r.get("wave") == "BASE"), None),
        "ladder": [r for r in rows if r.get("stage") == "wave_sum"
                   and r.get("kind") == "ladder"],
        "fanout": [r for r in rows if r.get("stage") == "wave_sum"
                   and r.get("kind") == "fanout"],
        "soak": [r for r in rows if r.get("stage") == "wave_sum"
                 and r.get("kind") == "soak"],
        "guards": [r for r in rows if r.get("stage") in
                   ("cap_guard", "wall_guard", "abort", "soak_degrade")],
        "n_infer_used": len([r for r in rows if r.get("stage") == "shot"]),
        "cap": CAP,
    }
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
              ensure_ascii=False, indent=1)
    print("### SUM_OK shots=%d ladder=%s fanout=%s soak=%s"
          % (summary["n_infer_used"],
             [x["wave"] for x in summary["ladder"]],
             [x["wave"] for x in summary["fanout"]],
             [x["wave"] for x in summary["soak"]]))


def fire_soak3():
    os.makedirs(OUT, exist_ok=True)
    _n["t0"] = time.time()
    s0 = stage_sts()
    if not s0.get("acct_match"):
        emit({"stage": "abort", "why": "sts mismatch"})
        return
    try:
        mint_token()
    except Exception as e:
        emit({"stage": "abort", "why": "token mint failed", "err": str(e)[:200]})
        return
    for r in range(1, 4):
        if r > 1:
            time.sleep(10)
        w = run_wave("S3_R%d" % r, "soak", mix_plan("S3_R%d" % r, 10),
                     join_timeout=300)
        if w is None:
            break
        if w["p429"] is not None and w["p429"] > 5.0:
            emit({"stage": "soak_degrade_note", "round": r, "p429": w["p429"], "skipped_degrade": True})
    emit({"stage": "fire_done", "n_infer": _n["infer"],
          "elapsed": round(time.time() - _n["t0"], 1)})


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "FIRE"
    os.makedirs(OUT, exist_ok=True)
    global C
    C = load_secret()
    if mode == "PREFLIGHT":
        checks = {
            "tag": TAG,
            "acct_pin": sha12(PIN["acct"]) == PIN["acct_sha12"],
            "ak_pin": sha12(C["ak"]) == PIN["ak_sha12"],
            "sk_pin": sha12(C["sk"]) == PIN["sk_sha12"],
            "honey": not any(C["ak"].endswith(t) for t in HONEY),
        }
        print("### PREFLIGHT " + json.dumps(checks))
        if not all(v for k, v in checks.items() if k != "tag"):
            sys.exit(3)
        return
    if mode == "FIRE":
        fire()
    elif mode == "SOAK3":
        fire_soak3()
    elif mode == "SUM":
        sum_stage()
    else:
        sys.exit("unknown mode")


if __name__ == "__main__":
    main()
