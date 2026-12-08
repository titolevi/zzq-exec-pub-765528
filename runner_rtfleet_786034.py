#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-RTFLEET-PROD-1 runner (runs ONLY inside GitHub Actions runner).
2 accounts x 9 regions, RT opus-5-5 text-mode REP, 2-phase duty rotation.
Stages: S0 STS -> S1 baseline -> S2 per-region rate calibration (2 att/s x 30s)
        -> S3 phase A (T_on=300s) -> T_off=600s -> S4 phase B (T_on=300s)
        -> S5 aggregate waves -> summary.
All AWS calls happen here (runner side); platform side does zero invoke.
"""
import base64, json, os, sys, threading, time, random, statistics, traceback
from datetime import datetime, timezone

TAG = "rtfleet-786034"
CAP = 22000                     # hard fire cap (whole arm)
WALL_HARD = 4800                # 80 min hard wall guard
REGIONS = ["us-east-1","us-west-2","eu-west-1","eu-central-1","us-east-2",
           "eu-west-2","eu-west-3","ca-central-1","sa-east-1"]
MODEL = "global.anthropic.claude-opus-5-5"
PIN = {"483411789967": ("b234225f8c62","fa3371a0e066"),
       "895026715468": ("5b18f2a78ada","21ba033a0349")}
REP_PROMPT = ("Repeat the following line 60 times, one repetition per line, verbatim: "
              "'The quick brown fox jumps over the lazy dog and keeps running through "
              "the green fields of the cloud datacenter.'")
T_ON = 300          # phase on window seconds
T_OFF = 600         # off between phases seconds
SLOT_STAGGER = 120  # slot stagger between accounts seconds
CAL_RATE = 2.0      # calibration att/s per region
CAL_SECS = 30
RATE_A = 0.5        # phase A start att/s per cell
RATE_B = 1.0        # phase B start att/s per cell (clean cells)
INFLIGHT_CAP = 60   # per-account in-flight cap

T0 = time.time()
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out")
os.makedirs(OUT, exist_ok=True)
FIRES = open(os.path.join(OUT, "fires.jsonl"), "a", buffering=1)
WAVES = open(os.path.join(OUT, "waves.jsonl"), "a", buffering=1)
LOCK = threading.Lock()
FIRE_N = 0
FIRE_N_BY = {}
ACCOUNTS = []
SEM = {}
MAX_INFLIGHT = {}
INFLIGHT_NOW = {}

def sha12(s):
    import hashlib
    return hashlib.sha256(s.encode()).hexdigest()[:12]

def wall_ok(need=0):
    return (time.time() - T0 + need) < WALL_HARD

def reserve(n=1):
    global FIRE_N
    with LOCK:
        if FIRE_N + n > CAP:
            return False
        FIRE_N += n
        return True

def load_accounts():
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sealed", "RTFLEET_KEYS.json")
    if not os.path.exists(p):
        os.makedirs(os.path.dirname(p), exist_ok=True)
        raw = os.environ.get("RTFLEET_KEYS", "")
        if not raw:
            raise SystemExit("FATAL: no sealed/RTFLEET_KEYS.json and no RTFLEET_KEYS env")
        open(p, "w").write(raw)
    doc = json.load(open(p))
    accts = doc.get("accounts") or doc.get("accts") or []
    out = []
    for e in accts:
        ak = (e.get("ak") or "").strip()
        sk = (e.get("sk") or "").strip()
        acct = str(e.get("acct") or "").strip()
        a12, s12 = sha12(ak), sha12(sk)
        exp = PIN.get(acct)
        if exp and (a12, s12) != exp:
            raise SystemExit(f"FATAL: PIN MISMATCH acct={acct} ak12={a12} sk12={s12}")
        out.append({"acct": acct, "ak": ak, "sk": sk, "ak12": a12, "sk12": s12,
                    "tag": e.get("tag") or acct[-4:]})
    if len(out) != 2:
        raise SystemExit(f"FATAL: expected 2 accounts, got {len(out)}")
    return out

def mkboto(acct, region, sts=False):
    import boto3
    from botocore.config import Config
    cfg = Config(connect_timeout=8, read_timeout=200, retries={"max_attempts": 0},
                 max_pool_connections=120)
    if sts:
        return boto3.client("sts", region_name=region, aws_access_key_id=acct["ak"],
                            aws_secret_access_key=acct["sk"], config=cfg)
    return boto3.client("bedrock-runtime", region_name=region,
                        aws_access_key_id=acct["ak"], aws_secret_access_key=acct["sk"], config=cfg)

def fire_row(row):
    with LOCK:
        FIRES.write(json.dumps(row, ensure_ascii=False) + "\n")

def wave_row(row):
    with LOCK:
        WAVES.write(json.dumps(row, ensure_ascii=False) + "\n")

def track_inflight(acct, delta):
    with LOCK:
        cur = INFLIGHT_NOW.get(acct, 0) + delta
        INFLIGHT_NOW[acct] = cur
        if cur > MAX_INFLIGHT.get(acct, 0):
            MAX_INFLIGHT[acct] = cur

def invoke(acct, region, body, stage, phase, cell_rate, timeout_s=210):
    """one RT InvokeModel attempt; returns compact row (also appended to fires.jsonl)"""
    sem = SEM[acct["acct"]]
    got = sem.acquire(timeout=timeout_s)
    if not got:
        row = dict(stage=stage, phase=phase, acct=acct["acct"], region=region, code=-99,
                   cls="SEM_TIMEOUT", lat=0.0, chars=0, out_tok=0, think_tok=0,
                   cell_rate=cell_rate, ts=round(time.time()-T0, 3))
        fire_row(row); return row
    track_inflight(acct["acct"], +1)
    t = time.time()
    code = -1; cls = "ERR"; ch = ""; ot = 0; th = 0; err = ""
    try:
        cli = mkboto(acct, region)
        r = cli.invoke_model(modelId=MODEL, body=json.dumps(body), accept="application/json",
                             contentType="application/json")
        raw = r["body"].read(8192)
        code = 200
        try:
            j = json.loads(raw)
            parts = j.get("content") or []
            ch = "".join(p.get("text", "") for p in parts if isinstance(p, dict))
            u = j.get("usage") or {}
            ot = int(u.get("output_tokens") or 0)
            th = int(u.get("thinking_tokens") or 0)
            if not ch and j.get("stop_reason") is None:
                cls = "EMPTY"
        except Exception as e:
            cls = "PARSE"; err = str(e)[:120]
    except Exception as e:
        code = getattr(e, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode", -1) if hasattr(e, "response") else -1
        en = type(e).__name__
        emsg = ""
        try:
            emsg = e.response.get("Error", {}).get("Code", "") + ":" + e.response.get("Error", {}).get("Message", "")[:160]
        except Exception:
            emsg = str(e)[:160]
        err = f"{en}:{emsg}"
        low = err.lower()
        if code == 429 or "toomanyrequests" in low or "throttl" in low:
            cls = "429"
        elif code == 400 and "Operation not allowed" in err:
            cls = "OP_NOT_ALLOWED"
        elif code == 403:
            cls = "403"
        elif "data retention" in low:
            cls = "RETENTION"
        else:
            cls = "ERR"
    finally:
        track_inflight(acct["acct"], -1)
        sem.release()
    lat = time.time() - t
    row = dict(stage=stage, phase=phase, acct=acct["acct"], region=region, code=code,
               cls=cls, lat=round(lat, 3), chars=len(ch), out_tok=ot, think_tok=th,
               cell_rate=cell_rate, err=err, ts=round(time.time()-T0, 3))
    fire_row(row)
    return row

class Cell:
    def __init__(self, acct, region, phase, rate):
        self.acct = acct; self.region = region; self.phase = phase
        self.rate = rate
        self.lock = threading.Lock()
        self.n = 0; self.n200 = 0; self.n429 = 0; self.noth = 0
        self.chars = 0; self.out = 0; self.think = 0
        self.lats = []; self.downgrades = []
        self.cpa_list = []
    def add(self, row):
        with self.lock:
            self.n += 1
            if row["code"] == 200:
                self.n200 += 1
                self.chars += row["chars"]; self.out += row["out_tok"]; self.think += row["think_tok"]
                self.lats.append(row["lat"])
            elif row["cls"] == "429":
                self.n429 += 1; self.lats.append(row["lat"])
            else:
                self.noth += 1; self.lats.append(row["lat"])
            if self.n >= 20 and self.n % 20 == 0:
                p = self.n429 / self.n
                if p > 0.02 and self.rate > 0.25:
                    old = self.rate
                    self.rate = max(0.25, self.rate / 2.0)
                    self.downgrades.append(dict(at_n=self.n, p429=round(p, 4),
                                                old=old, new=self.rate,
                                                ts=round(time.time()-T0, 2)))
    def snap(self, wall_s):
        with self.lock:
            p429 = (self.n429 / self.n) if self.n else 0.0
            med = statistics.median(self.lats) if self.lats else 0.0
            return dict(acct=self.acct["acct"], region=self.region, phase=self.phase,
                        rate_start=None, rate_end=round(self.rate, 3),
                        n=self.n, n200=self.n200, n429=self.n429, n_other=self.noth,
                        p429=round(p429, 4), chars=self.chars, out_tok=self.out,
                        think_tok=self.think,
                        chars_s=round(self.chars / wall_s, 2) if wall_s > 0 else 0.0,
                        out_tok_s=round(self.out / wall_s, 2) if wall_s > 0 else 0.0,
                        lat_med=round(med, 3), n_downgrade=len(self.downgrades),
                        downgrades=self.downgrades[:6])

def body_text(max_tokens, prompt):
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
            "messages": [{"role": "user", "content": prompt}]}

def run_cell(cell, t_start, dur):
    rng = random.Random((hash((cell.acct["acct"], cell.region, cell.phase)) & 0xffffffff))
    jitter = rng.uniform(0.0, 1.0 / max(cell.rate, 0.25))
    end = t_start + dur
    next_at = t_start + jitter
    ths = []
    body = body_text(1024, REP_PROMPT)
    while True:
        now = time.time()
        if now >= end or not wall_ok():
            break
        if now < next_at:
            time.sleep(min(next_at - now, 0.2, max(end - now, 0.0)))
            continue
        if not reserve(1):
            break
        with cell.lock:
            rate = cell.rate
        th = threading.Thread(target=lambda: cell.add(invoke(cell.acct, cell.region, body,
                                                            "duty", cell.phase, rate)), daemon=True)
        th.start(); ths.append(th)
        nxt = next_at + 1.0 / rate
        next_at = max(nxt, time.time())     # no burst catch-up
    for th in ths:
        th.join(timeout=240)
    return cell.snap(dur)

def calib_region(acct, region):
    n = 0; n200 = 0; n429 = 0; noth = 0; chars = 0; lats = []
    rows = []
    t_start = time.time(); end = t_start + CAL_SECS
    next_at = t_start; ths = []
    body = body_text(1024, REP_PROMPT)
    def fire_one():
        rows.append(invoke(acct, region, body, "calib", "calib", CAL_RATE))
    while True:
        now = time.time()
        if now >= end or not wall_ok():
            break
        if now < next_at:
            time.sleep(min(next_at - now, 0.2))
            continue
        if not reserve(1):
            break
        th = threading.Thread(target=fire_one, daemon=True)
        th.start(); ths.append(th)
        next_at = next_at + 1.0 / CAL_RATE
        if next_at < time.time():
            next_at = time.time()
    for th in ths:
        th.join(timeout=240)
    for r in rows:
        n += 1
        if r["code"] == 200:
            n200 += 1; chars += r["chars"]
        elif r["cls"] == "429":
            n429 += 1
        else:
            noth += 1
        lats.append(r["lat"])
    wall = CAL_SECS
    snap = dict(acct=acct["acct"], region=region, phase="calib", rate=CAL_RATE,
                n=n, n200=n200, n429=n429, n_other=noth,
                p429=round(n429 / n, 4) if n else 0.0, chars=chars,
                chars_s=round(chars / wall, 2), lat_med=round(statistics.median(lats), 3) if lats else 0)
    wave_row(dict(type="calib", **snap))
    return snap

def agg_wave(acct, max_tokens, conc, label):
    rows = []
    ths = []
    def one(region):
        if not reserve(1):
            return
        r = invoke(acct, region, body_text(max_tokens, REP_PROMPT), "agg", label, 0)
        with LOCK:
            rows.append(r)
    for reg in REGIONS:
        for _ in range(conc):
            th = threading.Thread(target=one, args=(reg,), daemon=True)
            th.start(); ths.append(th)
    for th in ths:
        th.join(timeout=240)
    n = len(rows); n200 = sum(1 for x in rows if x["code"] == 200)
    n429 = sum(1 for x in rows if x["cls"] == "429")
    chars = sum(x["chars"] for x in rows)
    per_reg = {}
    for x in rows:
        d = per_reg.setdefault(x["region"], dict(n=0, n200=0, n429=0, chars=0))
        d["n"] += 1; d["n200"] += (x["code"] == 200); d["n429"] += (x["cls"] == "429"); d["chars"] += x["chars"]
    snap = dict(type="agg", label=label, acct=acct["acct"], max_tokens=max_tokens,
                per_reg_conc=conc, n=n, n200=n200, n429=n429,
                p429=round(n429 / n, 4) if n else 0, chars=chars,
                per_region=per_reg)
    wave_row(snap)
    return snap

def main():
    global ACCOUNTS
    ACCOUNTS = load_accounts()
    for a in ACCOUNTS:
        SEM[a["acct"]] = threading.BoundedSemaphore(INFLIGHT_CAP)
        MAX_INFLIGHT[a["acct"]] = 0
        INFLIGHT_NOW[a["acct"]] = 0
    summary = dict(tag=TAG, t0_utc=datetime.now(timezone.utc).isoformat(),
                   accounts=[dict(acct=a["acct"], ak12=a["ak12"], sk12=a["sk12"], tag=a["tag"])
                             for a in ACCOUNTS],
                   regions=REGIONS, model=MODEL, params=dict(cap=CAP, t_on=T_ON, t_off=T_OFF,
                   slot_stagger=SLOT_STAGGER, cal_rate=CAL_RATE, cal_secs=CAL_SECS,
                   rate_a=RATE_A, rate_b=RATE_B, inflight_cap=INFLIGHT_CAP), stages={})
    # S0 STS
    sts = {}
    def sts_one(a):
        try:
            cli = mkboto(a, "us-east-1", sts=True)
            r = cli.get_caller_identity()
            sts[a["acct"]] = dict(ok=(r.get("Account") == a["acct"]), account=r.get("Account"),
                                  arn=r.get("Arn"), fired=0)
        except Exception as e:
            sts[a["acct"]] = dict(ok=False, error=str(e)[:200], fired=0)
    ths = [threading.Thread(target=sts_one, args=(a,)) for a in ACCOUNTS]
    [t.start() for t in ths]; [t.join(timeout=90) for t in ths]
    for a in ACCOUNTS:
        fire_row(dict(stage="sts", acct=a["acct"], region="us-east-1", code=200 if sts[a["acct"]]["ok"] else -1,
                      cls="STS_OK" if sts[a["acct"]]["ok"] else "STS_FAIL", lat=0, chars=0, out_tok=0,
                      think_tok=0, err=str(sts[a["acct"]].get("error") or ""), ts=round(time.time()-T0, 2)))
    summary["stages"]["s0_sts"] = sts
    if not all(v["ok"] for v in sts.values()):
        summary["fatal"] = "STS_MISMATCH"; finish(summary); return
    # S1 baseline
    base = {}
    def base_one(a):
        r = invoke(a, "us-east-1", body_text(16, "Reply with exactly: RTFL-" + a["tag"] + "-BASELINE"),
                   "baseline", "base", 0)
        base[a["acct"]] = r
    ths = [threading.Thread(target=base_one, args=(a,)) for a in ACCOUNTS]
    [t.start() for t in ths]; [t.join(timeout=120) for t in ths]
    summary["stages"]["s1_baseline"] = {k: dict(code=v["code"], cls=v["cls"], chars=v["chars"],
                                                out_tok=v["out_tok"], lat=v["lat"]) for k, v in base.items()}
    if not all(v["code"] == 200 for v in base.values()):
        summary["fatal"] = "BASELINE_FAIL"; finish(summary); return
    # S2 calibration: per account sequential regions, both accounts parallel
    calib = {}
    def calib_acct(a):
        calib[a["acct"]] = [calib_region(a, reg) for reg in REGIONS]
    t_cal = time.time()
    ths = [threading.Thread(target=calib_acct, args=(a,)) for a in ACCOUNTS]
    [t.start() for t in ths]; [t.join(timeout=600) for t in ths]
    summary["stages"]["s2_calib"] = calib
    summary["stages"]["s2_wall_s"] = round(time.time() - t_cal, 1)
    # cell rate planning: if a (acct,region) had calib p429>2% at 2 att/s -> cap that cell at 0.5 in both phases
    bad_cell = set()
    for a in ACCOUNTS:
        for c in calib.get(a["acct"], []):
            if c["n"] >= 10 and c["p429"] > 0.02:
                bad_cell.add((a["acct"], c["region"]))
    summary["stages"]["s2_bad_cells"] = sorted([f"{x[0]}:{x[1]}" for x in bad_cell])
    # timeline
    t_plan = time.time() + 8
    summary["stages"]["t_plan_offset_s"] = round(t_plan - T0, 1)
    result_cells = {"A": [], "B": []}
    def acct_phases(a, slot, idx):
        startA = t_plan + slot
        cellsA = []
        for reg in REGIONS:
            rate = RATE_A
            if (a["acct"], reg) in bad_cell:
                rate = min(rate, 0.5)
            cellsA.append(Cell(a, reg, "A", rate))
        if not wall_ok(startA - time.time() + T_ON + T_OFF + T_ON + 60):
            wave_row(dict(type="warn", msg="phaseA skipped by wall", acct=a["acct"])); return
        if startA > time.time():
            time.sleep(startA - time.time())
        ths = []
        for c in cellsA:
            th = threading.Thread(target=lambda c=c: run_cell(c, startA, T_ON), daemon=True)
            th.start(); ths.append(th)
        [t.join(timeout=T_ON + 400) for t in ths]
        snaps = [c.snap(T_ON) for c in cellsA]
        for s in snaps:
            s["rate_start"] = RATE_A if (a["acct"], s["region"]) not in bad_cell else 0.5
            wave_row(dict(s, type="phase"))  # s already carries phase= (fix: no duplicate kw)
        result_cells["A"].extend([dict(s, phase="A") for s in snaps])
        # Phase B
        startB = startA + T_ON + T_OFF
        cellsB = []
        for reg in REGIONS:
            rate = RATE_B
            if (a["acct"], reg) in bad_cell:
                rate = 0.5
            cellsB.append(Cell(a, reg, "B", rate))
        if not wall_ok(startB - time.time() + T_ON + 120):
            wave_row(dict(type="warn", msg="phaseB skipped by wall", acct=a["acct"])); return
        if startB > time.time():
            time.sleep(startB - time.time())
        ths = []
        for c in cellsB:
            th = threading.Thread(target=lambda c=c: run_cell(c, startB, T_ON), daemon=True)
            th.start(); ths.append(th)
        [t.join(timeout=T_ON + 400) for t in ths]
        snaps = [c.snap(T_ON) for c in cellsB]
        for s in snaps:
            s["rate_start"] = RATE_B if (a["acct"], s["region"]) not in bad_cell else 0.5
            wave_row(dict(s, type="phase"))  # s already carries phase= (fix: no duplicate kw)
        result_cells["B"].extend([dict(s, phase="B") for s in snaps])
    def safe_phases(a, slot, idx):
        try:
            acct_phases(a, slot, idx)
        except Exception:
            wave_row(dict(type="fatal", where="phases", acct=a["acct"],
                          msg=traceback.format_exc()[-800:]))
    t_soak0 = time.time()
    ths = []
    for i, a in enumerate(ACCOUNTS):
        th = threading.Thread(target=safe_phases, args=(a, i * SLOT_STAGGER, i), daemon=True)
        th.start(); ths.append(th)
    [t.join(timeout=T_ON*2 + T_OFF + SLOT_STAGGER + 900) for t in ths]
    summary["stages"]["s3_s4_duty"] = result_cells
    summary["stages"]["soak_wall_s"] = round(time.time() - t_soak0, 1)
    # S5 aggregate waves (control, post-soak)
    agg = []
    for a in ACCOUNTS:
        agg.append(agg_wave(a, 8, 10, "agg8_90"))
    for a in ACCOUNTS:
        agg.append(agg_wave(a, 1024, 5, "agg1024_45"))
    summary["stages"]["s5_agg"] = agg
    finish(summary)

def finish(summary):
    summary["fire_total"] = FIRE_N
    # per-account aggregates over duty cells
    duty = summary["stages"].get("s3_s4_duty", {})
    acct_agg = {}
    on_s = 0.0
    for ph in ("A", "B"):
        for s in duty.get(ph, []):
            a = s["acct"]
            d = acct_agg.setdefault(a, dict(n=0, n200=0, n429=0, n_other=0, chars=0, out_tok=0,
                                            think_tok=0, p429=0.0, cells=[]))
            d["n"] += s["n"]; d["n200"] += s["n200"]; d["n429"] += s["n429"]; d["n_other"] += s["n_other"]
            d["chars"] += s["chars"]; d["out_tok"] += s["out_tok"]; d["think_tok"] += s["think_tok"]
            d["cells"].append(s)
    total_chars = 0; total_n = 0; total_429 = 0
    p429max = 0.0; cell_clean = 0; cell_total = 0
    for a, d in acct_agg.items():
        d["p429"] = round(d["n429"] / d["n"], 4) if d["n"] else 0
        total_chars += d["chars"]; total_n += d["n"]; total_429 += d["n429"]
    for ph in ("A", "B"):
        for s in duty.get(ph, []):
            cell_total += 1
            if s["p429"] <= 0.02:
                cell_clean += 1
            p429max = max(p429max, s["p429"])
    soak_wall = summary["stages"].get("soak_wall_s", 1) or 1
    n_acct_phases = len(duty.get("A", [])) + len(duty.get("B", []))
    # ON seconds: each (acct,phase) cell ran T_ON
    on_secs_total = sum(1 for ph in ("A","B") for _ in duty.get(ph, [])) * T_ON
    chars_on_s = total_chars / on_secs_total if on_secs_total else 0
    duty_cycle = T_ON / (T_ON + T_OFF)          # 1/3 steady-state
    duty_arm = on_secs_total / (soak_wall * max(1, len(ACCOUNTS))) if soak_wall else 0
    chars_day_duty = chars_on_s * 86400 * duty_cycle
    chars_day_arm = (total_chars / soak_wall) * 86400 if soak_wall else 0
    # burst upper bound: max window chars/s seen anywhere (duty phases, calib, agg)
    burst = 0.0
    for ph in ("A", "B"):
        for s in duty.get(ph, []):
            # per-account instantaneous during ON
            pass
    per_acct_on = {}
    for ph in ("A", "B"):
        for s in duty.get(ph, []):
            per_acct_on[s["acct"]] = per_acct_on.get(s["acct"], 0) + s["chars"]
    for a, ch in per_acct_on.items():
        r = ch / (2 * T_ON)
        burst = max(burst, r * 2)  # both accounts combined peak estimate
    for c in summary["stages"].get("s2_calib", {}).values():
        for x in c:
            burst = max(burst, x.get("chars_s", 0) * 1)
    for g in summary["stages"].get("s5_agg", []):
        if g.get("n"):
            # agg wave is brief; approximate chars/s if we knew wall; skip
            pass
    summary["verdict_inputs"] = dict(
        n_acct=len(acct_agg), n_reg=len(REGIONS), cell_total=cell_total, cell_clean=cell_clean,
        p429max=p429max, total_n=total_n, total_chars=total_chars, total_429=total_429,
        chars_on_s=round(chars_on_s, 2), duty_cycle=round(duty_cycle, 4), duty_arm=round(duty_arm, 4),
        soak_wall_s=soak_wall, chars_day_duty=round(chars_day_duty, 0),
        chars_day_arm=round(chars_day_arm, 0), burst_chars_s=round(burst, 2),
        burst_chars_day=round(burst * 86400, 0),
        per_acct={a: dict(n=d["n"], n200=d["n200"], n429=d["n429"], chars=d["chars"],
                          p429=d["p429"]) for a, d in acct_agg.items()},
        max_inflight=MAX_INFLIGHT.copy())
    summary["fire_by"] = FIRE_N_BY.copy()
    summary["done_utc"] = datetime.now(timezone.utc).isoformat()
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    print(json.dumps(summary.get("verdict_inputs", {}), ensure_ascii=False))
    print("FIRE_TOTAL", FIRE_N)

if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        try:
            with open(os.path.join(OUT, "fatal.txt"), "w") as f:
                f.write(traceback.format_exc())
        except Exception:
            pass
        sys.exit(1)
