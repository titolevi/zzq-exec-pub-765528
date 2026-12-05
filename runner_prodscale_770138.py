#!/usr/bin/env python3
"""PRODSCALE 770138 - production-recipe fleet scale validation.

S1 control : 12 accts x 8 regions x 4 lanes  x 180s (16K EN, opus-5-5 bare id)
S2 high    : 12 accts x 8 regions x 14 lanes x 180s
S3 sustain : 12 accts x 10 regions x 14 lanes x 300s (budget permitting)

Runs only inside a GitHub Actions runner. Zero direct AWS from platform.
"""
import os
import sys
import json
import time
import random
import hashlib
import threading

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_fleetcompfix_768478 as R  # noqa: E402  mature parse chain / fire_one / run_stage

TAG = "PRODSCALE"
INTENT = 770138
OUT_DIR = os.environ.get("PRODSCALE_OUT") or os.path.join(HERE, "out_prodscale")
SECRET_ENV = "PRODSCALE_KEYS"
R.SECRET_ENV = SECRET_ENV
R.OUT_DIR = OUT_DIR

# COMPOSITE3FIX2 region set (4 hot ~17.3K + 4 cold ~7.4K chars/s at 14 lanes)
REGIONS8 = ["us-east-1", "us-west-2", "eu-west-3", "ap-south-1",
            "ca-central-1", "ap-southeast-2", "eu-west-1", "eu-central-1"]
REGIONS10 = REGIONS8 + ["eu-west-2", "sa-east-1"]
MODEL = "anthropic.claude-opus-5-5"
MAX_ACCTS = 12
LANES1 = 4
LANES2 = 14
LANES3 = 14
WALL1 = 180
WALL2 = 180
WALL3 = 300
GAP_S = 75
S3_ELAPSED_GATE = 1500
OK_FRAC_OF_LINEAR = 0.70      # S2/S1 >= 0.70 * (14/4=3.5) => 2.45
KNEE_MIN_RATIO = 1.30
THROTTLE_RISE_PP = 20.0

ROSTER = (('742926228303', 512060625, 'f0eebcb13dec', '5bf6151a9467'), ('468502420757', 512056452, '1d6d9362bbe5', '5f0c63b7e5b2'), ('672473097099', 256189, '0f4d26423140', '02efd3f59f05'), ('980413424150', 95417, '03c6b85893f0', 'ccc545a67c41'), ('311141562791', 512063062, '3f7612ced0aa', '3268d8f428aa'), ('036331247725', 256178, '3fe76576e566', '0e25b2226855'), ('343390803432', 256160, '58695dbb6dd2', '2022c66f6706'), ('943818144219', 44449, '4847e83295e0', '9decbee958c1'), ('207004411027', 256126, 'f6c538bf90a4', '5b9ce9e56474'), ('267382857713', 256125, 'd9ed0109b44a', '847ed2edcd89'), ('339712832095', 256127, '37ecbb71dacc', 'eb28f7fd6065'), ('353378146685', 256129, '6b03d81bcf93', '97d4f33710be'), ('443837267534', 95403, '96939f2e4286', 'c3cc629e74ed'), ('463399799432', 256144, '18113d9ccbaf', '1e8035a51966'), ('465430903369', 95409, '070cedd83cc1', 'abe64255b92d'), ('729771590957', 95394, 'abb8f3063062', 'b9cbb86c5268'))

SHA16_EXPECTED = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"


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


def precreate():
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, max_pool_connections=128,
                 connect_timeout=10, read_timeout=90)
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
    print("PRECREATE clients=%d" % n)


def pass05(row):
    return (row.get("status") == 200 and int(row.get("chars") or 0) > 0
            and int(row.get("events") or 0) >= 2)


# ---------------- phases ----------------

def preflight():
    os.makedirs(OUT_DIR, exist_ok=True)
    creds = R.load_creds()
    exp = {a: (ak12, sk12) for a, _pid, ak12, sk12 in ROSTER}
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
        if c["ak"][-4:].upper() in ("PN6P", "P9NY", "YUSR") or a == "344832826821":
            raise SystemExit("decoy tail hit " + a)
    line = "PRODSCALE_PREFLIGHT_OK accts=%d roster=%d body16=%s" % (
        len(creds), len(ROSTER), SHA16_EXPECTED[:12])
    print(line)
    with open(os.path.join(OUT_DIR, "preflight.log"), "a", encoding="utf-8") as f:
        f.write(line + "\n")


def selftest():
    R.selftest()
    checks = []

    def ck(n, v):
        checks.append((n, bool(v)))

    b16 = R.build_prompt(16000)
    ck("BODY16", len(b16) == 16000 and hashlib.sha256(b16.encode()).hexdigest() == SHA16_EXPECTED)
    ck("REGIONS8", len(REGIONS8) == 8 and len(set(REGIONS8)) == 8)
    ck("REGIONS10", len(REGIONS10) == 10 and len(set(REGIONS10)) == 10)
    ck("PLAN_S1", MAX_ACCTS * len(REGIONS8) * LANES1 == 384)
    ck("PLAN_S2", MAX_ACCTS * len(REGIONS8) * LANES2 == 1344)
    ck("PLAN_S3", MAX_ACCTS * len(REGIONS10) * LANES3 == 1680)
    ck("SECRET_ENV", R.SECRET_ENV == SECRET_ENV == "PRODSCALE_KEYS")
    ck("ROSTER", len(ROSTER) == 16 and len(set(a for a, _, _, _ in ROSTER)) == 16)
    ck("PASS05", pass05({"status": 200, "chars": 10, "events": 2})
       and not pass05({"status": 200, "chars": 0, "events": 2})
       and not pass05({"status": 200, "chars": 10, "events": 1})
       and not pass05({"status": 429, "chars": 10, "events": 2}))
    passed = sum(1 for _, v in checks if v)
    for n, v in checks:
        if not v:
            print("PRODSCALE_SELFTEST_FAIL " + n)
    print("PRODSCALE_SELFTEST_OK %d/%d" % (passed, len(checks)))
    if passed != len(checks):
        raise SystemExit(1)


def gate_phase():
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
        t.join(timeout=300)

    ok = [a for a in s0ok if pass05(s05rows.get(a) or {})][:MAX_ACCTS]
    head = []
    for a in s0ok:
        r = s05rows.get(a) or {}
        if not pass05(r):
            head.append({"acct": a, "status": r.get("status"), "chars": r.get("chars"),
                         "events": r.get("events"), "err": (r.get("err") or "")[:200],
                         "raw_head": (r.get("raw_head") or "")[:2048]})
    gate = {"n_roster": len(accts), "s0_ok": s0ok, "s05_ok": ok, "s05_fail": head}
    jdump("gate.json", gate)
    print("GATE s0_ok=%d s05_ok=%d" % (len(s0ok), len(ok)))
    return gate


def _read_rows(name):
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
    return rows


def stage_metrics(name, wall_span, n_accts, n_regions, lanes_cfg):
    rows = _read_rows(name)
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
    thr = 0
    for r in prim:
        e = r.get("err") or ""
        if e.split(":")[0].strip() in ("ThrottlingException", "TooManyRequestsException"):
            thr += 1
        if r.get("status") == 200 and int(r.get("chars") or 0) > 0:
            continue
        c = (e.split(":")[0].strip() or "HTTP%s" % r.get("status"))[:48]
        codes[c] = codes.get(c, 0) + 1
    design_lanes = n_accts * n_regions * lanes_cfg
    m2 = dict(m)
    m2.update({"stage": name, "zero200_pct": round(zero200, 2), "tail_pct": round(tails, 2),
               "errcodes": codes,
               "throttle_pct": round(100.0 * thr / n, 2),
               "design_lanes": design_lanes,
               "chars_s_wall": round(m["chars"] / wall_span, 1) if wall_span and wall_span > 1 else None,
               "per_lane_chars_s": round(m["chars_s"] / max(1, design_lanes), 1),
               "per_acct_chars_s": round(m["chars_s"] / max(1, n_accts), 1)})
    m2["per_region"] = R.group_metrics(prim, lambda r: r.get("region") or "?")
    m2["per_acct"] = R.group_metrics(prim, lambda r: r.get("acct") or "?")
    m2["per_cell"] = R.group_metrics(prim, lambda r: (r.get("acct") or "?") + "|" + (r.get("region") or "?"))
    # time bins (30s) for throttle curve
    eps = sorted(float(r["t_epoch"]) for r in prim if r.get("t_epoch") is not None)
    bins = {}
    if eps:
        t0 = eps[0]
        for r in prim:
            te = r.get("t_epoch")
            if te is None:
                continue
            b = int((float(te) - t0) // 30)
            d = bins.setdefault(b, [0, 0])
            d[0] += 1
            if r.get("status") == 429:
                d[1] += 1
    m2["time_bins_30s"] = {str(k): {"n": v[0], "n429": v[1],
                                    "pct429": round(100.0 * v[1] / max(1, v[0]), 1)}
                           for k, v in sorted(bins.items())}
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


def cap_analysis(m2, n_ok):
    """Account-level vs service-level cap from S2 same-moment per-account 429."""
    if not m2:
        return None
    pa = m2.get("per_acct") or {}
    r429 = sorted(v.get("rate429", 0.0) for v in pa.values())
    cs = sorted(v.get("chars_s", 0.0) for v in pa.values())
    if not r429:
        return None
    disp = round(r429[-1] - r429[0], 2)
    fair = round(cs[0] / cs[-1], 3) if cs and cs[-1] > 0 else None
    med = r429[len(r429) // 2]
    kind = "ACCOUNT_LOCALIZED" if disp >= 30.0 else "UNIFORM_SERVICE_OR_RUNNER"
    return {"n_accts": n_ok, "rate429_min": r429[0], "rate429_med": med, "rate429_max": r429[-1],
            "rate429_dispersion_pp": disp, "chars_s_min": cs[0] if cs else None,
            "chars_s_max": cs[-1] if cs else None, "fairness_min_max": fair,
            "shape": kind,
            "note": ("dispersion>=30pp means some accounts throttle while peers do not "
                     "(account-level cap); low dispersion means a shared service/runner ceiling")}


def classify(m1, m2, m3, n_ok):
    if not m1 or not m2 or m1.get("chars", 0) <= 0 or m2.get("chars", 0) <= 0:
        return "PRODSCALE_PARTIAL", {"reason": "stage empty or zero chars (device check pending)"}
    if n_ok < 6:
        return "PRODSCALE_PARTIAL", {"reason": "n_ok<6 (%d)" % n_ok}
    ratio = m2["chars_s"] / m1["chars_s"] if m1["chars_s"] > 0 else 0.0
    linear = float(LANES2) / float(LANES1)
    thr_rise = m2["throttle_pct"] - m1["throttle_pct"]
    note = {"ratio_s2_s1": round(ratio, 3), "lane_ratio": linear,
            "achieved_frac_of_linear": round(ratio / linear, 3),
            "throttle_delta_pp": round(thr_rise, 2),
            "s1_throttle_pct": m1["throttle_pct"], "s2_throttle_pct": m2["throttle_pct"],
            "s1_per_lane": m1["per_lane_chars_s"], "s2_per_lane": m2["per_lane_chars_s"]}
    if m3 and m3.get("chars", 0) > 0:
        r32 = m3["chars_s"] / m2["chars_s"] if m2["chars_s"] > 0 else 0.0
        note["ratio_s3_s2"] = round(r32, 3)
        note["lane_ratio_s3_s2"] = round(float(LANES3) / float(LANES2), 3)
        note["s3_throttle_pct"] = m3["throttle_pct"]
        note["s3_per_lane"] = m3["per_lane_chars_s"]
    if ratio >= OK_FRAC_OF_LINEAR * linear and thr_rise < THROTTLE_RISE_PP:
        return "PRODSCALE_OK_%.2f" % ratio, note
    if ratio >= KNEE_MIN_RATIO:
        return "PRODSCALE_KNEE_%.2f" % ratio, note
    return "PRODSCALE_FLAT_%.2f" % ratio, note


def finalize_from_disk(note_extra=None):
    gate = {}
    gp = os.path.join(OUT_DIR, "gate.json")
    if os.path.exists(gp):
        check_gate = json.load(open(gp, encoding="utf-8"))
        gate = check_gate
    m1 = stage_metrics("S1", stage_wall("S1"), len(gate.get("s05_ok") or []) or MAX_ACCTS, len(REGIONS8), LANES1)
    m2 = stage_metrics("S2", stage_wall("S2"), len(gate.get("s05_ok") or []) or MAX_ACCTS, len(REGIONS8), LANES2)
    m3 = stage_metrics("S3", stage_wall("S3"), len(gate.get("s05_ok") or []) or MAX_ACCTS, len(REGIONS10), LANES3)
    payload = {"tag": TAG, "intent": INTENT, "t0": R.iso(), "regions8": REGIONS8,
               "regions10": REGIONS10, "model": MODEL, "max_accts": MAX_ACCTS,
               "lanes": {"S1": LANES1, "S2": LANES2, "S3": LANES3},
               "walls": {"S1": WALL1, "S2": WALL2, "S3": WALL3},
               "gate": {k: gate.get(k) for k in ("n_roster", "s0_ok", "s05_ok")},
               "stages": {"S1": m1, "S2": m2, "S3": m3}}
    n_ok = len(gate.get("s05_ok") or [])
    verdict, note = classify(m1, m2, m3, n_ok)
    payload["verdict"] = verdict
    payload["judge_note"] = note
    payload["cap_analysis_s2"] = cap_analysis(m2, n_ok)
    if m2 and m2.get("chars_s"):
        payload["daily_capacity"] = {
            "sustained_chars_s": m2["chars_s"],
            "chars_per_day": int(m2["chars_s"] * 86400),
            "req_per_day_at_16k": int((m2["chars_s"] / max(1.0, m2.get("chars_req") or 16400)) * 86400),
            "per_lane_chars_s": m2["per_lane_chars_s"],
            "per_acct_chars_s": m2["per_acct_chars_s"],
        }
    if note_extra:
        payload["note_extra"] = note_extra
    jdump("FINAL.json", payload)
    print("FINAL " + json.dumps({"verdict": verdict, "n_ok": n_ok,
                                 "ratio": note.get("ratio_s2_s1")}, ensure_ascii=False))
    return payload


def fire_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    t0 = R.now()
    try:
        R.load_creds()
        precreate()
        gate = gate_phase()
        ok = gate["s05_ok"]
        if not ok:
            jdump("FINAL.json", {"tag": TAG, "intent": INTENT, "verdict": "PRODSCALE_BLOCKED",
                                 "reason": "no account passed S0/S0.5", "gate": gate})
            return

        set_body(16000)
        plan1 = [(a, r, MODEL) for a in ok for r in REGIONS8 for _ in range(LANES1)]
        print("S1_START lanes=%d" % len(plan1))
        R.run_stage("S1", plan1, WALL1)

        time.sleep(GAP_S)

        plan2 = [(a, r, MODEL) for a in ok for r in REGIONS8 for _ in range(LANES2)]
        print("S2_START lanes=%d" % len(plan2))
        R.run_stage("S2", plan2, WALL2)

        m1 = stage_metrics("S1", stage_wall("S1"), len(ok), len(REGIONS8), LANES1)
        m2 = stage_metrics("S2", stage_wall("S2"), len(ok), len(REGIONS8), LANES2)
        ratio = (m2["chars_s"] / m1["chars_s"]) if (m1 and m2 and m1.get("chars_s")) else 0.0
        print("S2_DONE ratio=%.3f elapsed=%.0f" % (ratio, R.now() - t0))
        jdump("progress_s1s2.json", {"s1": m1, "s2": m2, "ratio": ratio})

        elapsed = R.now() - t0
        do_s3 = elapsed < S3_ELAPSED_GATE
        jdump("s3_gate.json", {"elapsed_s": round(elapsed, 1), "gate": S3_ELAPSED_GATE, "run": do_s3})
        if do_s3:
            time.sleep(GAP_S)
            plan3 = [(a, r, MODEL) for a in ok for r in REGIONS10 for _ in range(LANES3)]
            print("S3_START lanes=%d" % len(plan3))
            R.run_stage("S3", plan3, WALL3)
        finalize_from_disk()
    except Exception as e:  # noqa: BLE001
        jdump("FIRE_EXC.json", {"err": "%s: %s" % (type(e).__name__, str(e)[:400])})
        try:
            finalize_from_disk(note_extra="fire exception: %s" % str(e)[:200])
        except Exception:  # noqa: BLE001
            pass
        raise


def sum_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    finalize_from_disk()


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "preflight":
        preflight()
    elif cmd == "selftest":
        selftest()
    elif cmd == "fire":
        fire_phase()
    elif cmd == "sum":
        sum_phase()
    else:
        raise SystemExit("usage: runner_prodscale_770138.py preflight|selftest|fire|sum")


if __name__ == "__main__":
    main()
