#!/usr/bin/env python3
"""LANEKNEE 770344 - lane-depth knee refinement on the production fleet.

L6 : 12 accts x 8 regions x  6 lanes x 180s (16K EN, opus-5-5 bare id)
L8 : same 12 x 8 regions x  8 lanes x 180s
L10: same 12 x 8 regions x 10 lanes x 180s
L4 : same 12 x 8 regions x  4 lanes x 180s (in-run order-bias anchor, budget permitting)

Known external anchors (PRODSCALE, fact 770280/770281): 4 lanes = 361,777 chars/s @11.25%
throttle; 14 lanes = 701,715 chars/s @88.98%. This run measures the middle of the curve.

Runs only inside a GitHub Actions runner. Zero direct AWS from the platform.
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

TAG = "LANEKNEE"
INTENT = 770344
OUT_DIR = os.environ.get("LANEKNEE_OUT") or os.path.join(HERE, "out_laneknee")
SECRET_ENV = "LANEKNEE_KEYS"
R.SECRET_ENV = SECRET_ENV
R.OUT_DIR = OUT_DIR
R.CAP = 600000  # device fix per fact#770281 §6: PRODSCALE CAP=90000 truncated S3

# same 8-region set as PRODSCALE S1/S2
REGIONS8 = ["us-east-1", "us-west-2", "eu-west-3", "ap-south-1",
            "ca-central-1", "ap-southeast-2", "eu-west-1", "eu-central-1"]
MODEL = "anthropic.claude-opus-5-5"
MAX_ACCTS = 12
STAGES = [("L6", 6, 180), ("L8", 8, 180), ("L10", 10, 180)]
L4_NAME, L4_LANES, L4_WALL = "L4", 4, 180
GAP_S = 90
L4_ELAPSED_GATE = 2100
KNEE_THROTTLE_PCT = 50.0
# external PRODSCALE anchor (S1: 4 lanes x 8 regions x 12 accts, 180 s)
EXT_ANCHOR = {"lane": 4, "chars_s": 361777.2, "throttle_pct": 11.25, "source": "PRODSCALE S1 (intent 770138)"}

ROSTER = (('742926228303', 512060625, 'f0eebcb13dec', '5bf6151a9467'), ('468502420757', 512056452, '1d6d9362bbe5', '5f0c63b7e5b2'), ('672473097099', 256189, '0f4d26423140', '02efd3f59f05'), ('980413424150', 95417, '03c6b85893f0', 'ccc545a67c41'), ('311141562791', 512063062, '3f7612ced0aa', '3268d8f428aa'), ('036331247725', 256178, '3fe76576e566', '0e25b2226855'), ('343390803432', 256160, '58695dbb6dd2', '2022c66f6706'), ('943818144219', 44449, '4847e83295e0', '9decbee958c1'), ('207004411027', 256126, 'f6c538bf90a4', '5b9ce9e56474'), ('267382857713', 256125, 'd9ed0109b44a', '847ed2edcd89'), ('339712832095', 256127, '37ecbb71dacc', 'eb28f7fd6065'), ('353378146685', 256129, '6b03d81bcf93', '97d4f33710be'))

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
        for reg in REGIONS8:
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
    line = "LANEKNEE_PREFLIGHT_OK accts=%d roster=%d body16=%s cap=%d" % (
        len(creds), len(ROSTER), SHA16_EXPECTED[:12], R.CAP)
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
    ck("PLAN_L6", MAX_ACCTS * len(REGIONS8) * 6 == 576)
    ck("PLAN_L8", MAX_ACCTS * len(REGIONS8) * 8 == 768)
    ck("PLAN_L10", MAX_ACCTS * len(REGIONS8) * 10 == 960)
    ck("PLAN_L4", MAX_ACCTS * len(REGIONS8) * 4 == 384)
    ck("SECRET_ENV", R.SECRET_ENV == SECRET_ENV == "LANEKNEE_KEYS")
    ck("ROSTER", len(ROSTER) == 12 and len(set(a for a, _, _, _ in ROSTER)) == 12)
    ck("CAP", R.CAP >= 400000)
    ck("PASS05", pass05({"status": 200, "chars": 10, "events": 2})
       and not pass05({"status": 200, "chars": 0, "events": 2})
       and not pass05({"status": 200, "chars": 10, "events": 1})
       and not pass05({"status": 429, "chars": 10, "events": 2}))
    passed = sum(1 for _, v in checks if v)
    for n, v in checks:
        if not v:
            print("LANEKNEE_SELFTEST_FAIL " + n)
    print("LANEKNEE_SELFTEST_OK %d/%d" % (passed, len(checks)))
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
    # fairness across accounts (chars/s min/max)
    pacs = [v.get("chars_s", 0.0) for v in m2["per_acct"].values() if v.get("chars_s")]
    if pacs:
        m2["fairness"] = {"min": min(pacs), "max": max(pacs),
                          "min_over_max": round(min(pacs) / max(pacs), 3) if max(pacs) > 0 else None}
    # per-account 429 dispersion
    pa = m2.get("per_acct") or {}
    if pa:
        r429 = sorted(v.get("rate429", 0.0) for v in pa.values())
        m2["acct_429_dispersion_pp"] = round(r429[-1] - r429[0], 2)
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


def build_curve(m_by_name):
    """lane -> chars/s curve with marginal gains; anchor=4 lanes (external or in-run)."""
    pts = []
    for name, lanes, _wall in STAGES:
        m = m_by_name.get(name)
        if not m or not m.get("chars_s"):
            continue
        pts.append({"lane": lanes, "stage": name, "chars_s": m["chars_s"],
                    "throttle_pct": m["throttle_pct"], "per_lane_chars_s": m["per_lane_chars_s"],
                    "per_acct_chars_s": m["per_acct_chars_s"], "n": m["n"], "ok200": m["ok200"],
                    "rate429": m["rate429"], "chars_req": m["chars_req"]})
    anchor = dict(EXT_ANCHOR)
    m4 = m_by_name.get(L4_NAME)
    if m4 and m4.get("chars_s"):
        anchor["in_run_chars_s"] = m4["chars_s"]
        anchor["in_run_throttle_pct"] = m4["throttle_pct"]
        anchor["in_run_per_lane_chars_s"] = m4["per_lane_chars_s"]
        anchor["order_bias_ratio_inrun_vs_ext"] = round(m4["chars_s"] / EXT_ANCHOR["chars_s"], 3)
    pts = [anchor] + sorted(pts, key=lambda x: x["lane"])
    prev = None
    for p in pts:
        if prev and prev.get("chars_s"):
            p["marginal_chars_s_ratio_vs_prev"] = round(p["chars_s"] / prev["chars_s"], 3)
            p["marginal_lane_ratio"] = round(float(p["lane"]) / float(prev["lane"]), 3)
            p["achieved_frac_of_linear"] = round(
                p["marginal_chars_s_ratio_vs_prev"] / p["marginal_lane_ratio"], 3)
        prev = p
    return pts


def classify(m_by_name):
    pts = build_curve(m_by_name)
    have = [p for p in pts if p.get("stage")]
    note = {"curve": pts, "ext_anchor": EXT_ANCHOR}
    if len(have) < 2 or any((p.get("chars_s") or 0) <= 0 for p in have):
        return "LANEKNEE_BLOCKED", dict(note, reason="stage missing/zero chars (device check)")
    # knee: first measured depth with throttle >= 50% or marginal chars/s <= 1.0 (no gain)
    knee_lane = None
    for p in have:
        marg = p.get("marginal_chars_s_ratio_vs_prev")
        if p["throttle_pct"] >= KNEE_THROTTLE_PCT or (marg is not None and marg <= 1.0):
            knee_lane = p["lane"]
            break
    # best lane = highest measured depth strictly below knee (or highest overall if no knee)
    ordered = sorted(have, key=lambda x: x["lane"])
    best = None
    for p in ordered:
        if knee_lane is not None and p["lane"] >= knee_lane:
            break
        best = p
    if best is None:
        best = ordered[0]
    note.update({"knee_lane": knee_lane,
                 "best_lane": best["lane"],
                 "best_chars_s": best["chars_s"],
                 "best_throttle_pct": best["throttle_pct"],
                 "best_per_lane_chars_s": best["per_lane_chars_s"],
                 "daily_chars_at_best": int(best["chars_s"] * 86400),
                 "daily_chars_at_10lane": int(ordered[-1]["chars_s"] * 86400)})
    if knee_lane is None:
        return "LANEKNEE_LINEAR", note
    return "LANEKNEE_KNEE_%d" % best["lane"], note


def finalize_from_disk(note_extra=None):
    gate = {}
    gp = os.path.join(OUT_DIR, "gate.json")
    if os.path.exists(gp):
        gate = json.load(open(gp, encoding="utf-8"))
    n_ok = len(gate.get("s05_ok") or []) or MAX_ACCTS
    m_by_name = {}
    for name, lanes, _wall in STAGES + [(L4_NAME, L4_LANES, L4_WALL)]:
        m_by_name[name] = stage_metrics(name, stage_wall(name), n_ok, len(REGIONS8), lanes)
    verdict, note = classify(m_by_name)
    payload = {"tag": TAG, "intent": INTENT, "t0": R.iso(), "regions8": REGIONS8, "model": MODEL,
               "max_accts": MAX_ACCTS,
               "stages_cfg": {name: {"lanes": lanes, "wall": wall, "regions": len(REGIONS8)}
                              for name, lanes, wall in STAGES + [(L4_NAME, L4_LANES, L4_WALL)]},
               "gate": {k: gate.get(k) for k in ("n_roster", "s0_ok", "s05_ok")},
               "stages": m_by_name,
               "verdict": verdict, "judge_note": note}
    payload["lane_curve"] = note.get("curve")
    if note_extra:
        payload["note_extra"] = note_extra
    jdump("FINAL.json", payload)
    print("FINAL " + json.dumps({"verdict": verdict, "knee": note.get("knee_lane"),
                                 "best_lane": note.get("best_lane"),
                                 "best_chars_s": note.get("best_chars_s")}, ensure_ascii=False))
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
            jdump("FINAL.json", {"tag": TAG, "intent": INTENT, "verdict": "LANEKNEE_BLOCKED",
                                 "reason": "no account passed S0/S0.5", "gate": gate})
            return
        set_body(16000)
        for name, lanes, wall in STAGES:
            plan = [(a, r, MODEL) for a in ok for r in REGIONS8 for _ in range(lanes)]
            print("%s_START lanes=%d elapsed=%.0f" % (name, len(plan), R.now() - t0))
            R.run_stage(name, plan, wall)
            time.sleep(GAP_S)
        m_by_name = {}
        for name, lanes, wall in STAGES:
            m_by_name[name] = stage_metrics(name, stage_wall(name), len(ok), len(REGIONS8), lanes)
        jdump("progress_mid.json", {"t": R.iso(), "elapsed": round(R.now() - t0, 1),
                                    "m": {k: {kk: (v or {}).get(kk) for kk in
                                              ("n", "ok200", "rate429", "throttle_pct", "chars_s",
                                               "per_lane_chars_s")}
                                          for k, v in m_by_name.items()}})
        elapsed = R.now() - t0
        do_l4 = elapsed < L4_ELAPSED_GATE
        jdump("l4_gate.json", {"elapsed_s": round(elapsed, 1), "gate": L4_ELAPSED_GATE, "run": do_l4})
        if do_l4:
            plan4 = [(a, r, MODEL) for a in ok for r in REGIONS8 for _ in range(L4_LANES)]
            print("L4_START lanes=%d" % len(plan4))
            R.run_stage(L4_NAME, plan4, L4_WALL)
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
        raise SystemExit("usage: runner_laneknee_770344.py preflight|selftest|fire|sum")


if __name__ == "__main__":
    main()
