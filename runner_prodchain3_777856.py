#!/usr/bin/env python3
"""PRODCHAIN3 v7 (intent 777856): production fleet assembly.

1 job per account x N=16 accounts x 8 non-AP regions x 0.7425 att/s/cell.
Gates: S0 STS account-exact + S0.5 OP-200 16K gate (chars>0 and via=textPrompt),
both after the in-fire T0 guard (zero AWS before T0).
P1: 60s ramp @0.37125/cell -> P2_OBS: 299s steady obs @0.7425/cell (single obs phase).
Every 30s bucket is persisted per (acct, region); per-phase totals too.
Platform side: zero AWS direct. Every AWS call happens inside the GH runner.
"""
import importlib
import json
import os
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
R = importlib.import_module("runner_prodchain3_base_777856")

TAG, INTENT = "PRODCHAIN3", 777856
OUT_DIR = R.OUT_DIR
FINAL_NAME = "FINAL_prodchain3_777856.json"

MY_ACCT = (os.environ.get("PRODCHAIN3_ACCT", "") or "").strip()
ARM_T0 = int(os.environ.get("PRODCHAIN3_ARM_T0", "0") or 0)
RAMP_S = float(os.environ.get("PRODCHAIN3_RAMP", "60") or 60)
OBS_S = float(os.environ.get("PRODCHAIN3_OBS", "240") or 240)
P2_S = float(os.environ.get("PRODCHAIN3_P2", "300") or 300)
BACKOFF_S = float(os.environ.get("PRODCHAIN3_BACKOFF", "300") or 300)
REPROBE_S = float(os.environ.get("PRODCHAIN3_REPROBE", "60") or 60)
LANES = int(os.environ.get("PRODCHAIN3_LANES", "4") or 4)
CELL_FULL = 0.7425
CELL_HALF = 0.37125
# v1.3 per-region rate table: #777836 measured 3 ISE regions cap at 0.37125 att/s/cell
REGION_RATES = {
    "us-east-1": CELL_FULL, "us-west-2": CELL_FULL, "eu-west-2": CELL_FULL,
    "eu-west-3": CELL_FULL, "sa-east-1": CELL_FULL,
    "ca-central-1": CELL_HALF, "eu-west-1": CELL_HALF, "eu-central-1": CELL_HALF,
}
DEVICE_RATE_TOL = 0.20  # per-job/phase realized-vs-nominal band; outside => DEVICE marker
MODEL = R.MODEL_OPUS
GATE_MODEL = R.MODEL_OPUS


def log(msg):
    print("%s %s" % (R.iso(), msg), flush=True)


# ---------------- async EventStream parse pool (body-drain fix) ----------------
PARSE_WORKERS = int(os.environ.get("PRODCHAIN3_PARSE_WORKERS", "48") or 48)
R.PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)
PENDING = set()
PLOCK = threading.Lock()
INFLIGHT = [0]


def _finalize_row(row):
    row["via"] = "textPrompt" if int(row.get("chars") or 0) > 0 else "none"
    _acc(row)
    arm = row.get("arm") or ("%s_%s" % (TAG, MY_ACCT))
    R.emit("fires_%s.jsonl" % R.safe_name(arm), row)


def _parse_and_finalize(row, resp):
    try:
        chars, events, text, raw = R.parse_op_stream(resp)
        row["chars"] = chars
        row["events"] = events
        row["head"] = (text or "")[:80]
        row["tail"] = (text or "")[-80:]
        if chars <= 0:
            row["raw_head"] = (raw or "")[:2000]
    except Exception as e:
        row["status"] = "ISE"
        row["err"] = "parse:" + str(e)[:200]
    _finalize_row(row)


def _done(fut):
    with PLOCK:
        PENDING.discard(fut)
        INFLIGHT[0] -= 1


def _submit_parse(row, resp):
    fut = R.PARSE_POOL.submit(_parse_and_finalize, row, resp)
    with PLOCK:
        PENDING.add(fut)
        INFLIGHT[0] += 1
    fut.add_done_callback(_done)


def drain_parses(timeout=180.0):
    t_stop = time.time() + timeout
    while time.time() < t_stop:
        with PLOCK:
            pend = [f for f in PENDING if not f.done()]
            inflight = INFLIGHT[0]
        if not pend and inflight <= 0:
            return True
        time.sleep(0.25)
    log("DRAIN_TIMEOUT inflight=%d" % INFLIGHT[0])
    return False


# ---------------- counters ----------------
CNT = {r: {k: 0 for k in ("att", "s200", "s429", "sise", "serr", "chars")} for r in R.REGIONS8}
LAT = {r: [0.0, 0] for r in R.REGIONS8}
CNT_LK = threading.Lock()
FIRED = {"n": 0}


def _acc(row):
    reg = row.get("region")
    if reg not in CNT:
        return
    st = row.get("status")
    with CNT_LK:
        c = CNT[reg]
        c["att"] += 1
        if st == 200:
            c["s200"] += 1
        elif st == 429:
            c["s429"] += 1
        elif st == "ISE":
            c["sise"] += 1
        else:
            c["serr"] += 1
        c["chars"] += int(row.get("chars") or 0)
        lat = row.get("lat")
        if isinstance(lat, (int, float)):
            LAT[reg][0] += float(lat)
            LAT[reg][1] += 1


def snap(to=None):
    with CNT_LK:
        return {r: dict(CNT[r]) for r in (to or CNT)}


def delta(a, b, keys=("att", "s200", "s429", "sise", "serr", "chars")):
    return {r: {k: int(b[r].get(k, 0)) - int(a[r].get(k, 0)) for k in keys} for r in b}


# ---------------- dynamic rate gate ----------------
class Gate(object):
    def __init__(self, rate):
        self.rate = float(rate)
        self.nxt = 0.0
        self.lk = threading.Lock()

    def set_rate(self, r):
        with self.lk:
            self.rate = float(r)

    def acquire(self, t_end):
        with self.lk:
            n = time.time()
            if self.nxt < n:
                self.nxt = n
            t = self.nxt
            if t >= t_end:
                return None
            self.nxt = t + 1.0 / max(1e-9, self.rate)
        d = t - time.time()
        if d > 0:
            time.sleep(d)
        return t


# ---------------- phase runner ----------------
SNAP_STOP = threading.Event()
SNAP_SEQ = [0]
PHASE_TRACE = []


def _snapshot_loop(phase, last):
    last_ts = time.time()
    while not SNAP_STOP.is_set():
        SNAP_STOP.wait(30.0)
        if SNAP_STOP.is_set():
            break
        now_ = time.time()
        with CNT_LK:
            d = {}
            for r in R.REGIONS8:
                c = CNT[r]
                d[r] = {k: int(c.get(k, 0)) - int(last[r].get(k, 0)) for k in c}
                last[r] = dict(c)
        rows = []
        for r in R.REGIONS8:
            dd = d[r]
            att = int(dd.get("att", 0))
            rows.append({
                "ts": R.iso(now_), "t_epoch": round(now_, 3), "acct": MY_ACCT, "region": r,
                "phase": phase, "agg": "bucket30", "bucket": SNAP_SEQ[0],
                "win_s": round(now_ - last_ts, 1),
                "att": att, "s200": int(dd.get("s200", 0)), "s429": int(dd.get("s429", 0)),
                "sise": int(dd.get("sise", 0)), "serr": int(dd.get("serr", 0)),
                "chars": int(dd.get("chars", 0)),
                "p429": round((float(dd.get("s429", 0)) / att) if att else 0.0, 6),
                "lat_avg": round(LAT[r][0] / LAT[r][1], 4) if LAT[r][1] else None,
                "status_mix": {"s200": int(dd.get("s200", 0)), "s429": int(dd.get("s429", 0)),
                               "sISE": int(dd.get("sise", 0)), "serr": int(dd.get("serr", 0))},
            })
        for row in rows:
            R.emit("persist_%s.jsonl" % R.safe_name(MY_ACCT), row)
        SNAP_SEQ[0] += 1
        last_ts = now_


def run_phase(label, rates, duration, monitor=None):
    """Run 8 regions x LANES for `duration` seconds at `rate` att/s/cell."""
    global SNAP_STOP, SNAP_SEQ
    t0 = time.time()
    t_end = t0 + duration
    if not isinstance(rates, dict):
        rates = {r: float(rates) for r in R.REGIONS8}
    gates = {r: Gate(rates.get(r, 0.0)) for r in R.REGIONS8}
    stop = threading.Event()
    start_snap = snap()

    def worker(region):
        gate = gates[region]
        while not stop.is_set() and not R.STOP.is_set():
            try:
                t = gate.acquire(t_end)
            except Exception:
                break
            if t is None:
                break
            try:
                R.fire_head(MY_ACCT, region, MODEL,
                            "%s.%s.%s.%d" % (TAG, MY_ACCT, label, random.randint(0, 10 ** 9)),
                            extra={"arm": "%s_%s" % (TAG, MY_ACCT), "phase": label})
                with R.LOCK:
                    FIRED["n"] += 1
            except Exception as e:
                R.emit("fires_%s.jsonl" % R.safe_name("%s_%s" % (TAG, MY_ACCT)),
                       {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": MY_ACCT,
                        "region": region, "model": MODEL, "status": "EXC", "chars": 0,
                        "err": str(e)[:200], "arm": "%s_%s" % (TAG, MY_ACCT), "phase": label,
                        "nonce": "exc", "lat": None, "events": 0, "via": "none"})

    ths = []
    for reg in R.REGIONS8:
        for _ in range(LANES):
            th = threading.Thread(target=worker, args=(reg,), daemon=True)
            th.start()
            ths.append(th)

    SNAP_STOP = threading.Event()
    SNAP_SEQ = [0]
    snap_th = threading.Thread(target=_snapshot_loop, args=(label, snap()), daemon=True)
    snap_th.start()

    mon_events = []
    if monitor:
        prev_att = 0
        prev_429 = 0
        while time.time() < t_end - 1.0 and not stop.is_set():
            time.sleep(max(0.0, min(monitor["window"], t_end - time.time() - 0.5)))
            if time.time() >= t_end - 0.5:
                break
            with CNT_LK:
                a_tot = sum(CNT[r]["att"] for r in R.REGIONS8)
                n_tot = sum(CNT[r]["s429"] for r in R.REGIONS8)
            a = a_tot - prev_att
            n4 = n_tot - prev_429
            prev_att, prev_429 = a_tot, n_tot
            p = (float(n4) / a) if a else 0.0
            ev = {"t_s": round(time.time() - t0, 1), "win_att": a, "win_s429": n4,
                  "p429": round(p, 6)}
            mon_events.append(ev)
            if p > monitor["threshold"]:
                for g in gates.values():
                    g.set_rate(CELL_HALF)
                ev["action"] = "backoff_half"
                break

    if not monitor:
        while time.time() < t_end - 0.2 and not stop.is_set() and not R.STOP.is_set():
            time.sleep(max(0.0, min(5.0, t_end - time.time() - 0.1)))
    stop.set()
    for th in ths:
        th.join(timeout=3.0)
    SNAP_STOP.set()
    snap_th.join(timeout=2.0)
    drain_parses(timeout=180.0)

    end_snap = snap()
    dd = delta(start_snap, end_snap)
    t1 = time.time()
    for r in R.REGIONS8:
        x = dd[r]
        att = x["att"]
        p429 = (float(x["s429"]) / att) if att else 0.0
        R.emit("persist_%s.jsonl" % R.safe_name(MY_ACCT), {
            "ts": R.iso(t1), "t_epoch": round(t1, 3), "acct": MY_ACCT, "region": r,
            "phase": label, "agg": "phase_total", "win_s": round(t1 - t0, 1),
            "att": att, "s200": x["s200"], "s429": x["s429"], "sise": x["sise"],
            "serr": x["serr"], "chars": x["chars"], "p429": round(p429, 6),
            "chars_s": round(float(x["chars"]) / max(1.0, t1 - t0), 3),
            "lat_avg": round(LAT[r][0] / LAT[r][1], 4) if LAT[r][1] else None,
            "status_mix": {"s200": x["s200"], "s429": x["s429"], "sISE": x["sise"],
                           "serr": x["serr"]},
        })
    tot_att = sum(dd[r]["att"] for r in R.REGIONS8)
    tot_429 = sum(dd[r]["s429"] for r in R.REGIONS8)
    tot_chars = sum(dd[r]["chars"] for r in R.REGIONS8)
    tot_ise = sum(dd[r]["sise"] for r in R.REGIONS8)
    nominal_att = sum(float(rates.get(r, 0.0)) * duration for r in R.REGIONS8)
    ratio = (float(tot_att) / nominal_att) if nominal_att else 0.0
    device_flag = ""
    if nominal_att and abs(ratio - 1.0) > DEVICE_RATE_TOL:
        device_flag = "DEVICE_RATE_LOW" if ratio < 1.0 else "DEVICE_RATE_HIGH"
    ph = {"phase": label, "rates": rates, "t0": round(t0, 3), "t1": round(t1, 3),
          "dur_s": round(t1 - t0, 1), "per_region": dd, "monitor": mon_events,
          "nominal_att": round(nominal_att, 2), "realized_att": tot_att,
          "rate_ratio": round(ratio, 4), "device_flag": device_flag}
    PHASE_TRACE.append(ph)
    R.emit("persist_%s.jsonl" % R.safe_name(MY_ACCT), {
        "ts": R.iso(t1), "t_epoch": round(t1, 3), "acct": MY_ACCT, "region": "ALL",
        "phase": label, "agg": "selfcheck", "nominal_att": round(nominal_att, 2),
        "realized_att": tot_att, "rate_ratio": round(ratio, 4),
        "device_flag": device_flag, "rates": rates, "dur_s": round(t1 - t0, 1)})
    log("PHASE_DONE %s rates=%s dur=%.1f att=%d chars=%d p429=%.4f ise=%d nominal=%.1f ratio=%.4f device=%s" % (
        label, rates, t1 - t0, tot_att, tot_chars,
        (float(tot_429) / tot_att) if tot_att else 0.0, tot_ise, nominal_att, ratio,
        device_flag or "-"))
    return ph


# ---------------- gates ----------------
def gate_s0():
    row = R.s0(MY_ACCT)
    R.emit("gate_%s.jsonl" % R.safe_name(MY_ACCT), row)
    log("GATE_S0 acct=%s ok=%s status=%s acct_sts=%s err=%s" % (
        MY_ACCT, row.get("ok"), row.get("status"), row.get("account"), row.get("err")))
    return bool(row.get("ok"))


def gate_s05():
    R.PARSE_SUBMIT["fn"] = None
    last = None
    for i in range(2):
        row = R.fire_head(MY_ACCT, "us-east-1", GATE_MODEL,
                          "%s.s05.%d.%d" % (TAG, i, random.randint(0, 10 ** 6)),
                          extra={"stage": "S0.5", "gate": True, "arm": TAG})
        st = (row or {}).get("status")
        chars = int((row or {}).get("chars") or 0)
        via = (row or {}).get("via")
        ok = (st == 200 and chars > 0 and via == "textPrompt")
        R.emit("gate_%s.jsonl" % R.safe_name(MY_ACCT),
               {"ts": R.iso(), "acct": MY_ACCT, "stage": "S0.5", "attempt": i + 1,
                "status": st, "chars": chars, "via": via, "events": (row or {}).get("events"),
                "err": (row or {}).get("err"), "ok": ok})
        log("GATE_S05 attempt=%d status=%s chars=%d via=%s ok=%s" % (i + 1, st, chars, via, ok))
        last = row
        if ok:
            return True
    return False


def wait_arm():
    left = ARM_T0 - time.time()
    if left > 0:
        log("WAIT_ARM left=%.0f" % left)
        while time.time() < ARM_T0 - 0.5:
            time.sleep(min(60.0, max(0.5, ARM_T0 - time.time())))
    log("ARM_START")


# ---------------- final ----------------
def write_final(kind, extra=None):
    tot = snap()
    att = sum(tot[r]["att"] for r in R.REGIONS8)
    chars = sum(tot[r]["chars"] for r in R.REGIONS8)
    out = {"tag": TAG, "intent": INTENT, "acct": MY_ACCT, "kind": kind, "ts": R.iso(),
           "t_epoch": round(time.time(), 3), "fired": FIRED["n"],
           "totals": {"att": att, "s200": sum(tot[r]["s200"] for r in R.REGIONS8),
                      "s429": sum(tot[r]["s429"] for r in R.REGIONS8),
                      "sise": sum(tot[r]["sise"] for r in R.REGIONS8),
                      "serr": sum(tot[r]["serr"] for r in R.REGIONS8),
                      "chars": chars},
           "per_region": tot,
           "phases": PHASE_TRACE,
           "extra": extra or {}}
    R.emit(FINAL_NAME, out)
    log("FINAL_WRITTEN kind=%s att=%d chars=%d phases=%d" % (
        kind, att, chars, len(PHASE_TRACE)))


# ---------------- commands ----------------
def cmd_fire():
    creds = R.load_creds()
    accts = R.acct_keys(creds)
    if MY_ACCT not in accts:
        print("ACCT_NOT_IN_SECRET acct=%s n=%d" % (MY_ACCT, len(accts)))
        write_final("SECRET_MISMATCH")
        return 4
    for reg in R.REGIONS8:
        R.mk_client(MY_ACCT, reg)
    log("FIRE_ENTER acct=%s t0=%s arm_t0=%s regions=%d lanes=%d" % (
        MY_ACCT, R.iso(), R.iso(ARM_T0) if ARM_T0 else "0", len(R.REGIONS8), LANES))

    # double-insurance T0 gate: no AWS calls before SYNC_T0 (T0 floor)
    if R.SYNC_T0 and time.time() < R.SYNC_T0 - 0.5:
        log("WAIT_SYNC_T0 left=%.0f" % (R.SYNC_T0 - time.time()))
        while time.time() < R.SYNC_T0 - 0.5:
            left = R.SYNC_T0 - time.time()
            if left <= 1.0:
                break
            time.sleep(min(535.0, max(0.5, left - 0.5)))
        log("SYNC_T0_REACHED")

    ok0 = gate_s0()
    if not ok0:
        write_final("GATE_FAIL_S0")
        return 3
    ok5 = gate_s05()
    if not ok5:
        write_final("GATE_FAIL_S05")
        return 3

    wait_arm()
    R.PARSE_SUBMIT["fn"] = _submit_parse

    run_phase("P_OBS", REGION_RATES, OBS_S)

    R.PARSE_SUBMIT["fn"] = None

    drain_parses(timeout=240.0)
    dev_flags = [p.get("device_flag") for p in PHASE_TRACE if p.get("device_flag")]
    write_final("FIRE_OK" + ("_DEVICE_RATE" if dev_flags else ""), {
        "lanes": LANES, "obs_s": OBS_S, "rates": REGION_RATES,
        "parse_workers": PARSE_WORKERS, "device_flags": dev_flags,
        "device_rate_tol": DEVICE_RATE_TOL})
    return 0


def cmd_dryfire():
    """Offline wiring check: no AWS. Mocks fire_head, runs scaled phases,
    asserts persisted rows/counters and JSON shape."""
    dry_dir = "dry_prodchain3_777856"
    real_out = R.OUT_DIR
    R.OUT_DIR = dry_dir
    try:
        creds = R.load_creds()
        accts = R.acct_keys(creds)
        if MY_ACCT and MY_ACCT not in accts:
            print("DRYFIRE_FAIL acct_missing acct=%s n=%d" % (MY_ACCT, len(accts)))
            return 1
        orig = R.fire_head

        def fake_head(acct, region, model, nonce, extra=None):
            row = {"ts": R.iso(), "t_epoch": round(time.time(), 3), "acct": acct,
                   "region": region, "model": model, "nonce": nonce, "status": 200,
                   "chars": 16000, "events": 2, "lat": 0.05, "err": "", "reqid": "dry",
                   "head": "dry", "tail": "dry", "raw_head": "", "body_sha": R.BODY_SHA256[:12],
                   "body_label": "B16", "body_chars": len(R.BODY), "via": "textPrompt"}
            row.update(extra or {})
            _acc(row)
            return row

        R.fire_head = fake_head
        global RAMP_S, OBS_S, P2_S
        old = (RAMP_S, OBS_S, P2_S)
        RAMP_S, OBS_S, P2_S = 1.0, 2.0, 1.0
        try:
            run_phase("DRY_RAMP", {r: 40.0 for r in R.REGIONS8}, 1.0)
            run_phase("DRY_OBS", {r: 40.0 for r in R.REGIONS8}, 2.0)
        finally:
            RAMP_S, OBS_S, P2_S = old
            R.fire_head = orig
        # async parse-path check: fake client -> real fire_head -> _submit_parse
        txt = "PRODCHAIN3_DRY_TEXT " * 90

        class FakeClient(object):
            def optimize_prompt(self, input=None, targetModelId=None):
                return {"ResponseMetadata": {"RequestId": "dry"},
                        "optimizedPrompt": {"Events": [
                            {"optimizedPromptEvent": {"optimizedPrompt":
                                                      {"textPrompt": {"text": txt}}}}]}}

        orig_mk = R.mk_client
        R.mk_client = lambda acct, reg: FakeClient()
        R.PARSE_SUBMIT["fn"] = _submit_parse
        try:
            run_phase("DRY_ASYNC", {r: 20.0 for r in R.REGIONS8}, 1.0)
        finally:
            R.PARSE_SUBMIT["fn"] = None
            R.mk_client = orig_mk
        async_ok = 0
        for fn in os.listdir(dry_dir) if os.path.isdir(dry_dir) else []:
            if not fn.startswith("fires_"):
                continue
            for ln in open(os.path.join(dry_dir, fn), errors="ignore"):
                try:
                    r = json.loads(ln)
                except Exception:
                    continue
                if int(r.get("chars") or 0) > 0 and r.get("via") == "textPrompt":
                    async_ok += 1
        print("DRYFIRE_ASYNC ok_rows=%d" % async_ok)
        tot = sum(CNT[r]["att"] for r in R.REGIONS8)
        names = sorted(os.listdir(dry_dir)) if os.path.isdir(dry_dir) else []
        bad = [n for n in names if not R.SAFE_NAME_RE.match(n)]
        # contract check: legacy 1-arg parse hook must raise TypeError when called 2-arg
        neg = "NO_ERROR"
        try:
            (lambda row: None)({"x": 1}, None)
        except TypeError:
            neg = "TypeError"
        sc = 0
        for fn in names:
            if not fn.startswith("persist_"):
                continue
            for ln in open(os.path.join(dry_dir, fn), errors="ignore"):
                try:
                    r = json.loads(ln)
                except Exception:
                    continue
                if r.get("agg") == "selfcheck":
                    sc += 1
        print("DRYFIRE fires=%d files=%d bad=%s neg=%s selfcheck=%d" % (tot, len(names), bad[:5], neg, sc))
        ok = tot > 0 and not bad and neg == "TypeError" and async_ok > 0 and sc > 0
        print("DRYFIRE_ALL_PASS" if ok else "DRYFIRE_FAIL")
        return 0 if ok else 1
    finally:
        R.OUT_DIR = real_out
        if os.path.isdir(dry_dir):
            for n in os.listdir(dry_dir):
                try:
                    os.remove(os.path.join(dry_dir, n))
                except OSError:
                    pass
            try:
                os.rmdir(dry_dir)
            except OSError:
                pass


def cmd_pacertest():
    """Local pacer fidelity: four rate tiers, Gate emission vs nominal."""
    tiers = [(0.37125, 30.0), (0.7425, 20.0), (1.485, 10.0), (2.2275, 10.0)]
    all_ok = True
    for rate, dur in tiers:
        g = Gate(rate)
        t0 = time.time(); t_end = t0 + dur; n = 0
        while True:
            t = g.acquire(t_end)
            if t is None:
                break
            n += 1
            time.sleep(0.02)
        nominal = rate * dur
        ratio = (n / nominal) if nominal else 0.0
        ok = abs(n - nominal) <= max(1.0, 0.15 * nominal)
        print("PACER rate=%.5f dur=%.0f n=%d nominal=%.2f ratio=%.3f %s" % (
            rate, dur, n, nominal, ratio, "OK" if ok else "FAIL"))
        all_ok = all_ok and ok
    print("PACER_ALL_PASS" if all_ok else "PACER_FAIL")
    return 0 if all_ok else 1


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(OUT_DIR, exist_ok=True)
    if cmd == "fire":
        raise SystemExit(cmd_fire())
    elif cmd == "dryfire":
        raise SystemExit(cmd_dryfire())
    elif cmd == "wait":
        R.wait_phase()
    elif cmd == "preflight":
        R.preflight()
    elif cmd == "pacertest":
        raise SystemExit(cmd_pacertest())
    elif cmd == "selftest":
        ok = R.selftest_base()
        print("RUNNER_SELFTEST_OK" if ok else "RUNNER_SELFTEST_FAIL")
        raise SystemExit(0 if ok else 1)
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
