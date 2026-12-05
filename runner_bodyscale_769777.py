#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""BODYSCALE intent 769777: body-size x fleet-scale interaction.

T16 (16K EN) vs T32 (32K EN) vs optional T32D (32K x2 lanes).
Stages run sequentially inside one runner process; no wait chain (deploy = fire).
Body globals of the base module are switched per stage (all lanes in a stage share
one body, so setting the module globals at stage start is race-free).
"""
import hashlib
import json
import os
import random
import sys
import threading
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_fleetcompfix_768478 as R  # noqa: E402  (mature parse chain / fire_one / stage runner)

TAG = "BODYSCALE"
INTENT = 769777
OUT_DIR = os.environ.get("BODYSCALE_OUT") or os.path.join(HERE, "out_bodyscale")
SECRET_ENV = "BODYSCALE_KEYS"
R.SECRET_ENV = SECRET_ENV
R.OUT_DIR = OUT_DIR  # FIX1: base emit/run_stage must write into the uploaded dir

REGIONS10 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "eu-west-2",
             "eu-west-3", "sa-east-1", "ap-south-1", "ap-southeast-2", "ca-central-1"]
MODEL = "anthropic.claude-opus-5-5"
MAX_ACCTS = 12
WALL_S = 120
GAP_S = 90
T32D_MIN_RATIO = 1.5
T32D_MAX_THROTTLE_DELTA_PP = 15.0
OK_RATIO = 1.8
FLAT_RATIO = 1.3

ROSTER = (('742926228303', 512060625, 'f0eebcb13dec', '5bf6151a9467'), ('468502420757', 512056452, '1d6d9362bbe5', '5f0c63b7e5b2'), ('874632206287', 512056451, 'c5c9bd1859ce', '69558b3cb11b'), ('672473097099', 256189, '0f4d26423140', '02efd3f59f05'), ('980413424150', 95417, '03c6b85893f0', 'ccc545a67c41'), ('311141562791', 512063062, '3f7612ced0aa', '3268d8f428aa'), ('036331247725', 256178, '3fe76576e566', '0e25b2226855'), ('343390803432', 256160, '58695dbb6dd2', '2022c66f6706'), ('943818144219', 44449, '4847e83295e0', '9decbee958c1'), ('207004411027', 256126, 'f6c538bf90a4', '5b9ce9e56474'), ('267382857713', 256125, 'd9ed0109b44a', '847ed2edcd89'), ('339712832095', 256127, '37ecbb71dacc', 'eb28f7fd6065'), ('353378146685', 256129, '6b03d81bcf93', '97d4f33710be'), ('443837267534', 95403, '96939f2e4286', 'c3cc629e74ed'), ('463399799432', 256144, '18113d9ccbaf', '1e8035a51966'))

SHA16_EXPECTED = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
SHA32_EXPECTED = "bdc2dfc8a79cfcf1b932ed20661e85b61b3c494facdd61b223b4782ec628f48b"


def jdump(path, obj):
    p = os.path.join(OUT_DIR, path)
    os.makedirs(os.path.dirname(p) or OUT_DIR, exist_ok=True)
    tmp = p + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    os.replace(tmp, p)


def s12(x):
    return hashlib.sha256((x or "").encode()).hexdigest()[:12]


def set_body(size):
    b = R.build_prompt(size)
    sha = hashlib.sha256(b.encode()).hexdigest()
    R.BODY = b
    R.BODY_SHA256 = sha
    print("BODY_SET size=%d sha=%s" % (size, sha))
    return b, sha


def precreate10():
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=90)
    n = 0
    for acct in list(R.CREDS.keys()):
        for reg in REGIONS10:
            k = (acct, reg)
            if k in R.CLIENTS:
                continue
            R.CLIENTS[k] = boto3.client(
                "bedrock-agent-runtime", region_name=reg,
                aws_access_key_id=R.CREDS[acct]["ak"],
                aws_secret_access_key=R.CREDS[acct]["sk"], config=cfg)
            n += 1
    print("PRECREATE10 clients=%d" % n)


def pass05(row):
    return (row.get("status") == 200 and int(row.get("chars") or 0) > 0
            and int(row.get("events") or 0) >= 2)


# ---------------- phases ----------------

def preflight():
    os.makedirs(OUT_DIR, exist_ok=True)
    creds = R.load_creds()
    exp = {a: (ak12, sk12) for a, _pid, ak12, sk12 in ROSTER}
    bad = []
    if len(creds) != len(ROSTER):
        raise SystemExit("creds count %d != roster %d" % (len(creds), len(ROSTER)))
    for c in creds:
        a = c["acct"]
        if a not in exp:
            raise SystemExit("unexpected acct " + a)
        if s12(c["ak"]) != exp[a][0] or s12(c["sk"]) != exp[a][1]:
            raise SystemExit("sha12 mismatch " + a)
        if not (c["ak"].startswith("AKIA") and len(c["ak"]) == 20 and len(c["sk"]) == 40):
            raise SystemExit("shape mismatch " + a)
        ak4 = c["ak"][-4:].upper()
        if ak4 in ("PN6P", "P9NY", "YUSR") or a == "344832826821":
            bad.append(a)
    if bad:
        raise SystemExit("decoy tail hit " + ",".join(bad))
    line = "BODYSCALE_PREFLIGHT_OK accts=%d roster_candidates=%d body16=%s body32=%s" % (
        len(creds), len(ROSTER), SHA16_EXPECTED[:12], SHA32_EXPECTED[:12])
    print(line)
    with open(os.path.join(OUT_DIR, "preflight.log"), "a", encoding="utf-8") as f:
        f.write(line + "\n")


def selftest():
    R.selftest()  # base: parser D1 regression + body sha + metrics checks
    checks = []

    def ck(n, v):
        checks.append((n, bool(v)))

    b16 = R.build_prompt(16000)
    sha16 = hashlib.sha256(b16.encode()).hexdigest()
    b32 = R.build_prompt(32000)
    sha32 = hashlib.sha256(b32.encode()).hexdigest()
    ck("BODY16", len(b16) == 16000 and sha16 == SHA16_EXPECTED)
    ck("BODY32", len(b32) == 32000 and sha32 == SHA32_EXPECTED)
    ck("REGIONS10", len(REGIONS10) == 10 and len(set(REGIONS10)) == 10)
    ck("LANES_T16", MAX_ACCTS * len(REGIONS10) == 120)
    ck("SECRET_ENV", R.SECRET_ENV == SECRET_ENV == "BODYSCALE_KEYS")
    ck("ROSTER", len(ROSTER) == 15 and len(set(a for a, _, _, _ in ROSTER)) == 15)
    ck("PASS05", pass05({"status": 200, "chars": 10, "events": 2})
       and not pass05({"status": 200, "chars": 0, "events": 2})
       and not pass05({"status": 200, "chars": 10, "events": 1})
       and not pass05({"status": 429, "chars": 10, "events": 2}))
    passed = sum(1 for _, v in checks if v)
    for n, v in checks:
        if not v:
            print("BODYSCALE_SELFTEST_FAIL " + n)
    print("BODYSCALE_SELFTEST_OK %d/%d body32_sha12=%s" % (passed, len(checks), sha32[:12]))
    if passed != len(checks):
        raise SystemExit(1)


def gate_phase():
    """S0 STS + S0.5 OP device gate, both parallel. Returns ordered ok-list and rows."""
    accts = [a for a, _, _, _ in ROSTER if a in R.CREDS]
    s0rows = {}
    s05rows = {}

    def w0(a):
        try:
            r = R.s0(a)
        except Exception as e:  # noqa: BLE001
            r = {"acct": a, "ok": False, "err": "s0-exc:%s" % str(e)[:120]}
        R.emit("fires_S0.jsonl", r)
        s0rows[a] = r

    ths = [threading.Thread(target=w0, args=(a,), daemon=True) for a in accts]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=120)

    s0ok = [a for a in accts if (s0rows.get(a) or {}).get("ok")]
    set_body(16000)

    def w5(a):
        nonce = "S05-%s-%04x" % (a, random.randrange(65536))
        try:
            r = R.fire_one(a, "us-east-1", MODEL, nonce)
        except Exception as e:  # noqa: BLE001
            r = {"acct": a, "status": 0, "chars": 0, "events": 0, "err": "s05-exc:%s" % str(e)[:120]}
        r["stage"] = "S0_5"
        R.emit("fires_S0_5.jsonl", r)
        s05rows[a] = r

    ths = [threading.Thread(target=w5, args=(a,), daemon=True) for a in s0ok]
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=240)

    ok = [a for a in s0ok if pass05(s05rows.get(a) or {})][:MAX_ACCTS]
    head = []
    for a in s0ok:
        r = s05rows.get(a) or {}
        if not pass05(r):
            head.append({"acct": a, "status": r.get("status"), "chars": r.get("chars"),
                         "events": r.get("events"), "err": (r.get("err") or "")[:200],
                         "raw_head": (r.get("raw_head") or "")[:2048]})
    gate = {"n_roster": len(accts), "s0_ok": s0ok, "s05_ok": ok,
            "s05_fail": head}
    jdump("gate.json", gate)
    print("GATE s0_ok=%d s05_ok=%d" % (len(s0ok), len(ok)))
    return gate


def stage_metrics(name, wall_span=None):
    path = os.path.join(OUT_DIR, "fires_%s.jsonl" % name)
    rows = []
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rows.append(json.loads(line))
                except Exception:  # noqa: BLE001
                    pass
    if not rows:
        return None
    prim = [r for r in rows if not r.get("retry_n")]
    m = R.infer_metrics(prim)
    n = max(1, len(prim))
    ok = [r for r in prim if r.get("status") == 200]
    okc = [r for r in ok if int(r.get("chars") or 0) > 0]
    zero200 = 100.0 * sum(1 for r in ok if int(r.get("chars") or 0) == 0) / n
    tails = 100.0 * sum(1 for r in okc if (r.get("tail") or "").strip()) / max(1, len(okc))
    codes = {}
    for r in prim:
        if r.get("status") == 200 and int(r.get("chars") or 0) > 0:
            continue
        c = ((r.get("err") or "").split(":")[0].strip() or "HTTP%s" % r.get("status"))[:48]
        codes[c] = codes.get(c, 0) + 1
    m2 = dict(m)
    m2.update({"stage": name, "zero200_pct": round(zero200, 2), "tail_pct": round(tails, 2),
               "errcodes": codes,
               "chars_s_wall": round(m["chars"] / wall_span, 1) if wall_span and wall_span > 1 else None})
    m2["per_region"] = R.group_metrics(prim, lambda r: r.get("region") or "?")
    m2["per_acct"] = R.group_metrics(prim, lambda r: r.get("acct") or "?")
    return m2


def stage_wall(name):
    path = os.path.join(OUT_DIR, "stage_meta.jsonl")
    span = None
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    o = json.loads(line)
                except Exception:  # noqa: BLE001
                    continue
                if o.get("name") == name:
                    span = o.get("span")
    return span


def classify(m16, m32, m32d, n_ok):
    if not m16 or not m32 or m16.get("chars", 0) <= 0 or m32.get("chars", 0) <= 0:
        return "BODYSCALE_PARTIAL", {"reason": "stage empty or zero chars (device/negative check pending)"}
    if n_ok < 6:
        return "BODYSCALE_PARTIAL", {"reason": "n_ok<6 (%d)" % n_ok}
    ratio = m32["chars_s"] / m16["chars_s"] if m16["chars_s"] > 0 else 0.0
    d_thr = m32["rate429"] - m16["rate429"]
    thr_rise = (d_thr >= T32D_MAX_THROTTLE_DELTA_PP
                or (m16["rate429"] > 0 and m32["rate429"] >= 1.5 * m16["rate429"] and d_thr > 5))
    zero_ok = m32["zero200_pct"] <= m16["zero200_pct"] + 1e-9
    note = {"ratio": round(ratio, 3), "throttle_delta_pp": round(d_thr, 2),
            "thr_rise": bool(thr_rise), "zero_ok": bool(zero_ok)}
    if ratio >= OK_RATIO and not thr_rise and zero_ok:
        return "BODYSCALE_OK_%.2f" % ratio, note
    if ratio < FLAT_RATIO and not thr_rise:
        return "BODYSCALE_FLAT", note
    return "BODYSCALE_PARTIAL", note


def finalize(payload):
    jdump("FINAL.json", payload)
    print("FINAL " + json.dumps({k: payload.get(k) for k in
                                 ("verdict", "ratio", "n_ok", "t0") if k in payload}, ensure_ascii=False))


def fire_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    t0 = R.now()
    base = {"tag": TAG, "intent": INTENT, "t0": R.iso(), "t0_epoch": round(t0, 3),
            "regions": REGIONS10, "model": MODEL, "max_accts": MAX_ACCTS,
            "wall_s": WALL_S, "gap_s": GAP_S,
            "body16_sha12": SHA16_EXPECTED[:12], "body32_sha12": SHA32_EXPECTED[:12],
            "order_bias_note": ("T16 runs first; a residual per-account quota from T16 can only "
                                "depress T32 (conservative). If final ratio lands in 1.8-2.0 the "
                                "conservative lower bound applies.")}
    try:
        R.load_creds()
        precreate10()
        gate = gate_phase()
        ok = gate["s05_ok"]
        base["gate"] = {k: gate[k] for k in ("n_roster", "s0_ok", "s05_ok")}
        base["s05_fail_head"] = gate["s05_fail"][:6]
        if not ok:
            base["verdict"] = "BODYSCALE_BLOCKED"
            base["reason"] = "no account passed S0/S0.5"
            finalize(base)
            return

        set_body(16000)
        plan = [(a, r, MODEL) for a in ok for r in REGIONS10]
        print("T16_START lanes=%d" % len(plan))
        R.run_stage("T16", plan, WALL_S)

        time.sleep(GAP_S)

        set_body(32000)
        print("T32_START lanes=%d" % len(plan))
        R.run_stage("T32", plan, WALL_S)

        m16 = stage_metrics("T16", stage_wall("T16"))
        m32 = stage_metrics("T32", stage_wall("T32"))
        base["stages"] = {"T16": m16, "T32": m32}
        ratio = (m32["chars_s"] / m16["chars_s"]) if (m16 and m32 and m16["chars_s"] > 0) else 0.0
        base["ratio_t32_t16"] = round(ratio, 3)

        do32d = bool(m16 and m32 and ratio >= T32D_MIN_RATIO
                     and m32["rate429"] <= m16["rate429"] + T32D_MAX_THROTTLE_DELTA_PP)
        base["t32d_gate"] = {"ratio_ge_1.5": bool(ratio >= T32D_MIN_RATIO),
                             "throttle_not_up_15pp": bool(m16 and m32 and m32["rate429"] <= m16["rate429"] + 15.0),
                             "run": do32d}
        if do32d:
            time.sleep(GAP_S)
            plan2 = [(a, r, MODEL) for a in ok for r in REGIONS10 for _ in range(2)]
            print("T32D_START lanes=%d" % len(plan2))
            R.run_stage("T32D", plan2, WALL_S)
            m32d = stage_metrics("T32D", stage_wall("T32D"))
            base["stages"]["T32D"] = m32d
            if m32d and m32d["chars_s"] > 0 and m32 and m32["chars_s"] > 0:
                base["ratio_t32d_t32"] = round(m32d["chars_s"] / m32["chars_s"], 3)
                base["t32d_lane_expansion_note"] = ("T32D=2x lanes vs T32; ratio ~2 => lanes still "
                                                   "add capacity at 32K; ratio ~1 => 32K lane depth cap hit")
        verdict, note = classify(m16, m32, base["stages"].get("T32D"), len(ok))
        base["verdict"] = verdict
        base["verdict_note"] = note
        base["n_ok"] = len(ok)
        base["n_fires_total"] = R.FIRED["n"]
        finalize(base)
    except Exception as e:  # noqa: BLE001
        base["verdict"] = "BODYSCALE_BLOCKED"
        base["reason"] = "runner exception: %s" % str(e)[:300]
        base["traceback_tail"] = traceback.format_exc()[-2048:]
        try:
            for st in ("T16", "T32", "T32D"):
                m = stage_metrics(st, stage_wall(st))
                if m:
                    base.setdefault("stages", {})[st] = m
        except Exception:  # noqa: BLE001
            pass
        finalize(base)
        raise


def sum_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    final_path = os.path.join(OUT_DIR, "FINAL.json")
    base = {}
    if os.path.exists(final_path):
        try:
            base = json.load(open(final_path, encoding="utf-8"))
        except Exception:  # noqa: BLE001
            base = {}
    base.setdefault("tag", TAG)
    base.setdefault("intent", INTENT)
    stages = {}
    for st in ("T16", "T32", "T32D"):
        m = stage_metrics(st, stage_wall(st))
        if m:
            stages[st] = m
    if stages:
        base["stages"] = stages
    if "T16" in stages and "T32" in stages and stages["T16"]["chars_s"] > 0:
        base["ratio_t32_t16"] = round(stages["T32"]["chars_s"] / stages["T16"]["chars_s"], 3)
    if "T32D" in stages and "T32" in stages and stages["T32"]["chars_s"] > 0:
        base["ratio_t32d_t32"] = round(stages["T32D"]["chars_s"] / stages["T32"]["chars_s"], 3)
    if base.get("verdict") in (None, ""):
        base["verdict"] = "BODYSCALE_PARTIAL"
        base["verdict_note"] = {"reason": "sum-only (fire did not finalize)"}
    finalize(base)


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    os.makedirs(OUT_DIR, exist_ok=True)
    print("%s runner cmd=%s out=%s now=%s" % (TAG, cmd, OUT_DIR, R.iso()))
    if cmd == "preflight":
        preflight()
    elif cmd == "selftest":
        selftest()
    elif cmd == "fire":
        fire_phase()
    elif cmd == "sum":
        sum_phase()
    elif cmd == "status":
        print("roster=%d regions=%d max_accts=%d wall=%d gap=%d"
              % (len(ROSTER), len(REGIONS10), MAX_ACCTS, WALL_S, GAP_S))
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
