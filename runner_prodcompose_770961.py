#!/usr/bin/env python3
"""PRODCOMPOSE 770961 - account-dimension capacity linearity at the LANEKNEE knee.

Two independent GitHub-hosted runners, fire-on-deploy (no wait chain):
  J1 = roster idx 1-12  (SHARD 9 + PRODSCALE[7..9])
  J2 = roster idx 13-24 (PRODSCALE[10..12] + MERGEFLEET-picked 9)
Each job: S0 12x STS Account exact match -> S0.5 12x 16K-EN opus gate ->
          S1 8 regions x 6 lanes x 180 s, aligned to the same absolute T0+MAIN_LEAD.

Baseline = LANEKNEE L6 (fact#770580): 526,729.1 chars/s @ 25.31% throttle.
Runs only inside GitHub Actions runners. Zero direct AWS from the platform.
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

TAG = "PRODCOMPOSE"
INTENT = 770961
JOB = os.environ.get("PRODCOMPOSE_JOB", "J1")
if JOB not in ("J1", "J2"):
    raise SystemExit("bad PRODCOMPOSE_JOB " + JOB)
OUT_DIR = os.environ.get("PRODCOMPOSE_OUT") or os.path.join(HERE, "out_prodcompose_" + JOB)
SECRET_ENV = "PRODCOMPOSE_KEYS"
R.SECRET_ENV = SECRET_ENV
R.OUT_DIR = OUT_DIR
R.CAP = 600000

REGIONS8 = ["us-east-1", "us-west-2", "eu-west-3", "ap-south-1",
            "ca-central-1", "ap-southeast-2", "eu-west-1", "eu-central-1"]
MODEL = "anthropic.claude-opus-5-5"
MAX_ACCTS = 12
STAGE = "S1"
LANES = 6
WALL = 180
BASE_CHARS_S = 526729.1  # LANEKNEE L6, fact#770580

SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
MAIN_LEAD = int(os.environ.get("PRODCOMPOSE_MAIN_LEAD", "360") or 360)

# (acct, pool_id, ak_sha12, sk_sha12) - order fixed by intent 770961
ROSTER24 = [
    ("345594602684", 255981, "8fabca8f7890", "1de6426dd705"),
    ("082800947193", 255979, "ea1bb1e45ba5", "3cd2ff43f937"),
    ("984050800834", 256054, "73a856ec16c5", "5baed4799bff"),
    ("078383102047", 208009, "ec5d997729a9", "607f67e1973a"),
    ("862351449519", 256185, "645f3357bf9d", "3c2aad54707b"),
    ("714834357022", 512043142, "ee261395fb4d", "c12ebd8de432"),
    ("654654426398", 95411, "2c8e701cbf45", "8989a5bdd347"),
    ("269142115505", 255998, "bf9612aa11ce", "bcac24ded98a"),
    ("067152886075", 255994, "61f75c2ab269", "00b18bae7d1c"),
    ("943818144219", 44449, "4847e83295e0", "9decbee958c1"),
    ("311141562791", 512063062, "3f7612ced0aa", "3268d8f428aa"),
    ("980413424150", 95417, "03c6b85893f0", "ccc545a67c41"),
    ("207004411027", 256126, "f6c538bf90a4", "5b9ce9e56474"),
    ("343390803432", 256160, "58695dbb6dd2", "2022c66f6706"),
    ("339712832095", 256127, "37ecbb71dacc", "eb28f7fd6065"),
    ("692479992215", 95467, "6df78b802b68", "93e234a372f6"),
    ("331194981120", 95466, "2d7691382260", "def7a0133cd8"),
    ("210535333683", 32863, "c9d2d89bbc21", "8a872afa5e6f"),
    ("711726831111", 18626, "09df23d70e9a", "25d84dd748ad"),
    ("992382715398", 95405, "13c4c7bfafa9", "7a88eaddecee"),
    ("079049956654", 33002, "292739ad69d1", "a728190e3199"),
    ("180294197802", 95399, "be2fa3cb8aea", "72ed37180f8c"),
    ("528040164726", 512019178, "e21767f76e2c", "530885110d06"),
    ("779846825266", 95402, "7d9745bd5a12", "9eaac007aa5f"),
]
ROSTER = [r for i, r in enumerate(ROSTER24) if (i < 12) == (JOB == "J1")]
OTHER = [r for i, r in enumerate(ROSTER24) if (i < 12) != (JOB == "J1")]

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
    for acct in R.CREDS:
        for reg in REGIONS8:
            R.CLIENTS[(acct, reg)] = boto3.client(
                "bedrock-agent-runtime", region_name=reg,
                aws_access_key_id=R.CREDS[acct]["ak"],
                aws_secret_access_key=R.CREDS[acct]["sk"],
                config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                              read_timeout=240, max_pool_connections=64))
    print("PRECREATE_OK clients=%d" % len(R.CLIENTS))


def pass05(r):
    return (int(r.get("status") or 0) == 200 and int(r.get("chars") or 0) > 0
            and int(r.get("events") or 0) >= 2)


def load_job_creds():
    """Secret carries all 24; each job keeps only its own 12."""
    allc = R.load_creds()
    want = {a for a, _, _, _ in ROSTER}
    for a in list(R.CREDS.keys()):
        if a not in want:
            del R.CREDS[a]
    return [c for c in allc if c.get("acct") in want]


def preflight():
    os.makedirs(OUT_DIR, exist_ok=True)
    creds = load_job_creds()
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
    line = "PRODCOMPOSE_PREFLIGHT_OK job=%s accts=%d roster=%d body16=%s cap=%d sync_t0=%d lead=%d" % (
        JOB, len(creds), len(ROSTER), SHA16_EXPECTED[:12], R.CAP, SYNC_T0, MAIN_LEAD)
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
    ck("PLAN_S1", MAX_ACCTS * len(REGIONS8) * LANES == 576)
    ck("SECRET_ENV", R.SECRET_ENV == SECRET_ENV == "PRODCOMPOSE_KEYS")
    allw = [r[0] for r in ROSTER24]
    ck("ROSTER24", len(allw) == 24 and len(set(allw)) == 24)
    ck("ROSTER_JOB", len(ROSTER) == 12 and len(set(a for a, _, _, _ in ROSTER)) == 12)
    ck("SPLIT_DISJOINT", len(set(a for a, _, _, _ in ROSTER) & set(a for a, _, _, _ in OTHER)) == 0)
    ck("CAP", R.CAP >= 400000)
    ck("PASS05", pass05({"status": 200, "chars": 10, "events": 2})
       and not pass05({"status": 200, "chars": 0, "events": 2})
       and not pass05({"status": 200, "chars": 10, "events": 1})
       and not pass05({"status": 429, "chars": 10, "events": 2}))
    passed = sum(1 for _, v in checks if v)
    for n, v in checks:
        if not v:
            print("PRODCOMPOSE_SELFTEST_FAIL " + n)
    print("PRODCOMPOSE_SELFTEST_OK job=%s %d/%d" % (JOB, passed, len(checks)))
    if passed != len(checks):
        raise SystemExit(1)


def sleep_until(epoch, label):
    """Bounded in-job sleep (no daemon, no wait-chain step)."""
    if not epoch:
        return
    while True:
        left = epoch - R.now()
        if left <= 0:
            print("SYNC_%s reached (late_by=%.1f)" % (label, -left))
            return
        if left > 1200:
            print("SYNC_%s waiting %.0fs" % (label, left))
        time.sleep(min(left, 30))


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
    s0fail = [{"acct": a, "status": (s0rows.get(a) or {}).get("status"),
               "err": ((s0rows.get(a) or {}).get("err") or "")[:200]}
              for a in accts if a not in s0ok]
    gate = {"job": JOB, "n_roster": len(accts), "s0_ok": s0ok, "s05_ok": ok,
            "s05_fail": head, "s0_fail": s0fail,
            "gate_t": R.iso(), "gate_epoch": round(R.now(), 3)}
    jdump("gate.json", gate)
    print("GATE job=%s s0_ok=%d s05_ok=%d" % (JOB, len(s0ok), len(ok)))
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
    m2.update({"stage": name, "job": JOB, "zero200_pct": round(zero200, 2), "tail_pct": round(tails, 2),
               "errcodes": codes,
               "throttle_pct": round(100.0 * thr / n, 2),
               "design_lanes": design_lanes,
               "chars_s_wall": round(m["chars"] / wall_span, 1) if wall_span and wall_span > 1 else None,
               "per_lane_chars_s": round(m["chars_s"] / max(1, design_lanes), 1),
               "per_acct_chars_s": round(m["chars_s"] / max(1, n_accts), 1)})
    m2["per_region"] = R.group_metrics(prim, lambda r: r.get("region") or "?")
    m2["per_acct"] = R.group_metrics(prim, lambda r: r.get("acct") or "?")
    m2["per_cell"] = R.group_metrics(prim, lambda r: (r.get("acct") or "?") + "|" + (r.get("region") or "?"))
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
    pacs = [v.get("chars_s", 0.0) for v in m2["per_acct"].values() if v.get("chars_s")]
    if pacs:
        m2["fairness"] = {"min": min(pacs), "max": max(pacs),
                          "min_over_max": round(min(pacs) / max(pacs), 3) if max(pacs) > 0 else None}
    pa = m2.get("per_acct") or {}
    if pa:
        r429 = sorted(v.get("rate429", 0.0) for v in pa.values())
        m2["acct_429_dispersion_pp"] = round(r429[-1] - r429[0], 2)
    m2["window"] = {"first_epoch": eps[0] if eps else None,
                    "last_epoch": eps[-1] if eps else None,
                    "span_s": round(eps[-1] - eps[0], 1) if eps else None}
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


def finalize_from_disk(note_extra=None):
    gate = {}
    gp = os.path.join(OUT_DIR, "gate.json")
    if os.path.exists(gp):
        gate = json.load(open(gp, encoding="utf-8"))
    n_ok = len(gate.get("s05_ok") or [])
    m = stage_metrics(STAGE, stage_wall(STAGE), n_ok or MAX_ACCTS, len(REGIONS8), LANES)
    verdict = "PRODCOMPOSE_JOB_OK"
    if not m or not m.get("chars"):
        verdict = "PRODCOMPOSE_JOB_BLOCKED"
    payload = {"tag": TAG, "intent": INTENT, "job": JOB, "t_end": R.iso(),
               "sync_t0": SYNC_T0, "main_lead": MAIN_LEAD,
               "main_epoch": (SYNC_T0 + MAIN_LEAD) if SYNC_T0 else None,
               "regions8": REGIONS8, "model": MODEL, "max_accts": MAX_ACCTS,
               "stage_cfg": {"name": STAGE, "lanes": LANES, "wall": WALL, "regions": len(REGIONS8)},
               "baseline_chars_s": BASE_CHARS_S,
               "roster": [{"acct": a, "pool_id": p, "ak_sha12": ak, "sk_sha12": sk}
                          for a, p, ak, sk in ROSTER],
               "gate": {k: gate.get(k) for k in ("n_roster", "s0_ok", "s05_ok", "s05_fail", "s0_fail")},
               "stage": m, "verdict": verdict}
    if note_extra:
        payload["note_extra"] = note_extra
    jdump("FINAL.json", payload)
    print("FINAL_JOB " + json.dumps({"job": JOB, "verdict": verdict,
                                     "chars_s": (m or {}).get("chars_s"),
                                     "throttle_pct": (m or {}).get("throttle_pct"),
                                     "n_ok": n_ok}, ensure_ascii=False))
    return payload


def fire_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    t0 = R.now()
    try:
        load_job_creds()
        precreate()
        sleep_until(SYNC_T0, "T0")
        gate = gate_phase()
        ok = gate["s05_ok"]
        if not ok:
            jdump("FINAL.json", {"tag": TAG, "intent": INTENT, "job": JOB,
                                 "verdict": "PRODCOMPOSE_JOB_BLOCKED",
                                 "reason": "no account passed S0/S0.5", "gate": gate})
            return
        set_body(16000)
        sleep_until(SYNC_T0 + MAIN_LEAD if SYNC_T0 else 0, "MAIN")
        plan = [(a, r, MODEL) for a in ok for r in REGIONS8 for _ in range(LANES)]
        print("S1_START job=%s lanes=%d elapsed=%.0f" % (JOB, len(plan), R.now() - t0))
        jdump("s1_start.json", {"t": R.iso(), "t_epoch": round(R.now(), 3), "lanes": len(plan),
                                "accts": ok, "sync_t0": SYNC_T0,
                                "main_epoch": (SYNC_T0 + MAIN_LEAD) if SYNC_T0 else None})
        R.run_stage(STAGE, plan, WALL)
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
        raise SystemExit("usage: runner_prodcompose_770961.py preflight|selftest|fire|sum")


if __name__ == "__main__":
    main()
