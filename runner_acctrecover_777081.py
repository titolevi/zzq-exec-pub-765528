#!/usr/bin/env python3
"""ACCTRECOVER (intent 777081) -- account fatigue recovery curve, 3-phase ladder.

Design: ONE job, ONE runner. 10 accounts (8 ladder=OPCAP2 heavy group, 2 fresh refs)
x 5 healthy regions (us-east-1/us-west-2/eu-west-2/eu-west-3/sa-east-1)
x 0.37125 att/s/cell, ramp 20s @half rate + obs 120s @full + cool 10s.

Phases: P0 at T0 (approx 1h silence for ladder group), P1 at T0+3600s (approx 2h),
P2 at T0+7200s (approx 3h).  Each phase measures ALL 10 accounts x 5 regions in
parallel (same wall-clock), so per-account p429 is directly comparable across
phases and against the fresh-reference envelope anchor.

Commands: preflight | selftest | dryfire | gates | wait <t0|p1|p2> | phase <P0|P1|P2> | finalize
All AWS calls happen only inside the GitHub Actions runner. No daemons, no setsid.
"""
import hashlib
import importlib
import json
import os
import queue
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
R = importlib.import_module("runner_acctrecover_base_777081")

TAG = "ACCTRECOVER"
INTENT = 777081
OUT_DIR = R.OUT_DIR

REGIONS5 = ["us-east-1", "us-west-2", "eu-west-2", "eu-west-3", "sa-east-1"]
R.REGIONS8 = REGIONS5
MODEL = R.MODEL_OPUS

T0 = int(os.environ.get("ACCTRECOVER_SYNC_T0", "0") or 0)
P1 = T0 + 3600
P2 = T0 + 7200
RAMP_S = float(os.environ.get("ACCTRECOVER_RAMP", "20") or 20)
OBS_S = float(os.environ.get("ACCTRECOVER_OBS", "120") or 120)
COOL_S = float(os.environ.get("ACCTRECOVER_COOL", "10") or 10)
RATE = float(os.environ.get("ACCTRECOVER_RATE", "0.37125") or 0.37125)
LANES = int(os.environ.get("ACCTRECOVER_LANES", "6") or 6)
PARSE_WORKERS = int(os.environ.get("ACCTRECOVER_PARSE_WORKERS", "384") or 384)

R.PARSE_POOL = ThreadPoolExecutor(max_workers=PARSE_WORKERS)
PENDING = set()
PLOCK = threading.Lock()
INFLIGHT = [0]

PHASE_TARGET = {"P0": "t0", "P1": "p1", "P2": "p2"}
WAIT_TARGETS = {"t0": T0, "p1": P1, "p2": P2}

CNT = {}
BUCK = {}
CNT_LK = threading.Lock()
PHASE_ACCTS_LK = threading.Lock()


def log(msg):
    print("[%s] %s" % (R.iso(), msg), flush=True)


def nonce():
    return "arc-%s-%04x" % (os.urandom(6).hex(), random.getrandbits(16))


def roster_groups():
    lad = [t[0] for t in R.ROSTER if R.GRP.get(t[0]) == "L"]
    fre = [t[0] for t in R.ROSTER if R.GRP.get(t[0]) == "F"]
    return lad, fre


def phase_accounts():
    p = os.path.join(OUT_DIR, "gates_777081.json")
    if os.path.exists(p):
        try:
            g = json.load(open(p))
            pa = g.get("phase_accts") or []
            if pa:
                return pa
        except Exception:
            pass
    return [t[0] for t in R.ROSTER]


# ---------------- counters / parse hooks ----------------

def _acc(phase, acct, region, row):
    st = row.get("status")
    ch = int(row.get("chars") or 0)
    lat = float(row.get("lat") or 0.0)
    with CNT_LK:
        d = CNT.get((phase, acct, region))
        if d is None:
            d = {"att": 0, "n200": 0, "n429": 0, "nise": 0, "nerr": 0,
                 "chars": 0, "lat_sum": 0.0, "lat_max": 0.0, "events": 0}
            CNT[(phase, acct, region)] = d
        d["att"] += 1
        if st == 200:
            d["n200"] += 1
        elif st == 429:
            d["n429"] += 1
        elif st == "ISE":
            d["nise"] += 1
        else:
            d["nerr"] += 1
        d["chars"] += ch
        d["events"] += int(row.get("events") or 0)
        d["lat_sum"] += lat
        d["lat_max"] = max(d["lat_max"], lat)
        slot = int(float(row.get("t_rel") or 0.0) // 30)
        b = BUCK.get((phase, acct, region, slot))
        if b is None:
            b = {"att": 0, "n200": 0, "n429": 0, "nise": 0, "chars": 0}
            BUCK[(phase, acct, region, slot)] = b
        b["att"] += 1
        if st == 200:
            b["n200"] += 1
        elif st == 429:
            b["n429"] += 1
        elif st == "ISE":
            b["nise"] += 1
        b["chars"] += ch


def _finalize_row(row):
    phase = row.get("phase") or "?"
    row["via"] = "textPrompt" if int(row.get("chars") or 0) > 0 else "none"
    _acc(phase, row["acct"], row["region"], row)
    R.emit("fires_%s.jsonl" % phase, row)


def _parse_and_finalize(row, resp):
    try:
        chars, events, text, raw = R.parse_op_stream(resp)
        row["chars"] = chars
        row["events"] = events
        row["head"] = (text or "")[:80]
        row["tail"] = (text or "")[-80:]
        if chars <= 0:
            row["raw_head"] = (raw or "")[:2000]
    except R.OpStreamErr as e:
        row["status"] = "ISE"
        row["chars"] = int(getattr(e, "chars", 0) or 0)
        row["events"] = int(getattr(e, "events", 0) or 0)
        row["err"] = "OpStreamErr(%s) events=%d" % (str(e)[:120], row["events"])
        row["raw_head"] = (getattr(e, "raw", "") or "")[:2000]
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


def drain_parses(timeout=240.0):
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


# ---------------- lanes / pacer / phase ----------------

def lane_worker(q, phase):
    while True:
        item = q.get()
        if item is None:
            break
        try:
            row = R.fire_head(item["acct"], item["region"], MODEL, item["nonce"],
                              extra={"phase": phase, "stage": item["stage"],
                                     "t_rel": item["t_rel"], "nonce": item["nonce"]})
            if row is not None:
                _finalize_row(row)
        except Exception as e:
            row = {"ts": R.iso(), "t_epoch": round(R.now(), 3), "acct": item["acct"],
                   "region": item["region"], "model": MODEL, "phase": phase,
                   "stage": item["stage"], "t_rel": item["t_rel"], "nonce": item["nonce"],
                   "status": "ERR", "chars": 0, "events": 0, "lat": 0.0,
                   "err": type(e).__name__ + ":" + str(e)[:300], "reqid": "",
                   "body_sha": R.BODY_SHA256[:12]}
            _finalize_row(row)


def pacer(cell, q, t_begin, t_end):
    acct, region = cell
    next_t = t_begin
    while True:
        nowt = time.time()
        if nowt >= t_end or R.STOP.is_set():
            break
        el = nowt - t_begin
        rate = RATE / 2.0 if el < RAMP_S else RATE
        stage = "ramp" if el < RAMP_S else "obs"
        if nowt < next_t:
            time.sleep(min(next_t - nowt, 0.2))
            continue
        if nowt - next_t > 5.0 / rate:
            next_t = nowt
        q.put({"acct": acct, "region": region, "stage": stage,
               "t_rel": round(nowt - t_begin, 2), "nonce": nonce()})
        next_t += 1.0 / rate


def _cellrows(phase):
    out = []
    with CNT_LK:
        items = [(k, v) for k, v in CNT.items() if k[0] == phase]
    for (ph, acct, region), d in sorted(items):
        p429 = (d["n429"] / d["att"]) if d["att"] else 0.0
        out.append({"phase": ph, "acct": acct, "region": region,
                    "att": d["att"], "n200": d["n200"], "n429": d["n429"],
                    "nise": d["nise"], "nerr": d["nerr"], "chars": d["chars"],
                    "events": d["events"], "p429": round(p429, 4),
                    "lat_avg": round(d["lat_sum"] / d["att"], 3) if d["att"] else 0.0,
                    "lat_max": round(d["lat_max"], 3)})
    return out


def persist_phase(label):
    rows = _cellrows(label)
    tot = {}
    for r in rows:
        d = tot.setdefault(r["acct"], {"att": 0, "n200": 0, "n429": 0, "nise": 0,
                                       "nerr": 0, "chars": 0, "events": 0})
        for k in d:
            d[k] += r[k]
    for a, d in tot.items():
        d["p429"] = round(d["n429"] / d["att"], 4) if d["att"] else 0.0
    cells = 5 * len(phase_accounts())
    nominal_cell = RATE / 2.0 * RAMP_S + RATE * OBS_S
    obj = {"tag": TAG, "intent": INTENT, "phase": label, "t0": T0, "p1": P1, "p2": P2,
           "rate": RATE, "ramp_s": RAMP_S, "obs_s": OBS_S, "cool_s": COOL_S,
           "lanes": LANES, "regions": REGIONS5, "n_cells": cells,
           "nominal_per_cell": round(nominal_cell, 3),
           "nominal_total": round(nominal_cell * cells, 1),
           "cell_rows": rows, "account_totals": tot, "completed_at": R.iso()}
    with open(os.path.join(OUT_DIR, "phase_%s.json" % label), "w") as f:
        json.dump(obj, f, ensure_ascii=False)
    with CNT_LK:
        bs = [{"acct": k[1], "region": k[2], "slot": k[3], **v}
              for k, v in BUCK.items() if k[0] == label]
    with open(os.path.join(OUT_DIR, "buckets_%s.json" % label), "w") as f:
        json.dump(bs, f, ensure_ascii=False)
    n_att = sum(r["att"] for r in rows)
    log("PHASE_%s_DONE cells=%d attempts=%d nominal=%.1f" % (label, cells, n_att, nominal_cell * cells))


def run_phase(label):
    accts = phase_accounts()
    with PHASE_ACCTS_LK:
        pass
    cells = [(a, r) for a in accts for r in REGIONS5]
    R.STOP.clear()
    R.FIRED["n"] = 0
    t_begin = time.time()
    t_end = t_begin + RAMP_S + OBS_S + COOL_S
    log("PHASE_%s_START accounts=%d cells=%d" % (label, len(accts), len(cells)))
    qs = {c: queue.Queue() for c in cells}
    lanes = []
    for c in cells:
        for _ in range(LANES):
            th = threading.Thread(target=lane_worker, args=(qs[c], label), daemon=True)
            th.start()
            lanes.append(th)
    pacers = []
    for c in cells:
        th = threading.Thread(target=pacer, args=(c, qs[c], t_begin, t_end), daemon=True)
        th.start()
        pacers.append(th)
    while time.time() < t_end and not R.STOP.is_set():
        time.sleep(0.3)
    for th in pacers:
        th.join(timeout=5)
    for c in cells:
        for _ in range(LANES):
            qs[c].put(None)
    for th in lanes:
        th.join(timeout=120)
    drain_parses(timeout=240.0)
    persist_phase(label)


# ---------------- commands ----------------

def cmd_wait(tag):
    target = WAIT_TARGETS.get(tag)
    if not target:
        log("WAIT_BAD_TAG %s" % tag)
        return 2
    if target <= 0:
        log("WAIT_NO_T0")
        return 2
    left = target - R.now()
    if left <= 2:
        log("WAIT_DONE %s left=%.1f" % (tag, left))
        return 0
    nap = min(535.0, left)
    time.sleep(nap)
    log("WAIT_SLEPT %s %.0fs left_after=%.1f" % (tag, nap, target - R.now()))
    return 0


def cmd_selftest():
    lad, fre = roster_groups()
    body_sha12 = hashlib.sha256(R.BODY.encode()).hexdigest()[:12]
    checks = [
        ("roster_total", len(R.ROSTER), 10),
        ("ladder_n", len(lad), 8),
        ("fresh_n", len(fre), 2),
        ("zero_overlap", len(set(lad) & set(fre)), 0),
        ("regions_n", len(REGIONS5), 5),
        ("body_chars", len(R.BODY), R.BODY_SIZE),
        ("t0_set", T0 > 0, True),
        ("p1_delta", P1 - T0, 3600),
        ("p2_delta", P2 - T0, 7200),
    ]
    bad = []
    for name, got, want in checks:
        ok = (got == want)
        print("SELFTEST %s got=%s want=%s %s" % (name, got, want, "OK" if ok else "FAIL"), flush=True)
        if not ok:
            bad.append(name)
    print("SELFTEST body_sha12=%s (expect 8119a90a)" % body_sha12, flush=True)
    if not body_sha12.startswith("8119a90a"):
        bad.append("body_sha12")
    if bad:
        print("SELFTEST_FAIL %s" % ",".join(bad), flush=True)
        return 3
    print("SELFTEST_OK", flush=True)
    return 0


def _fake_resp(text):
    return {"ResponseMetadata": {"RequestId": "dry-pos"},
            "optimizedPrompt": {"Events": [
                {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": text}}}}]}}


class _FakeClient(object):
    def __init__(self, text):
        self.text = text

    def optimize_prompt(self, **kw):
        return _fake_resp(self.text)


def cmd_dryfire():
    """Two-state regression: negative (no creds -> KeyError) + positive (real sealed
    load path, mocked transport -> chars>0 via textPrompt) + mock phase machinery."""
    lad, fre = roster_groups()
    all_accts = lad + fre
    ok = True
    # 1) negative regression: fire_head without load_creds must raise KeyError
    R.CREDS.clear()
    neg_ok = False
    try:
        R.mk_client(lad[0], "us-east-1")
    except KeyError as e:
        neg_ok = True
        print("DRYFIRE_NEG_OK KeyError(%s)" % str(e)[:40], flush=True)
    except Exception as e:
        print("DRYFIRE_NEG_WRONG_EXC %s:%s" % (type(e).__name__, str(e)[:120]), flush=True)
    if not neg_ok:
        ok = False
    # 2) positive regression through the real sealed-load path, mocked transport
    try:
        R.load_creds()
    except Exception as e:
        print("DRYFIRE_LOAD_FAIL %s:%s" % (type(e).__name__, str(e)[:200]), flush=True)
        return 3
    real_fire = R.fire_head
    real_mk = R.mk_client
    R.mk_client = lambda acct, region: _FakeClient("D" * 2048)
    R.PARSE_SUBMIT["fn"] = None
    try:
        row = R.fire_head(lad[0], "us-east-1", MODEL, "dry-pos",
                          extra={"phase": "DRY", "stage": "pos", "nonce": "dry-pos"})
        pos_ok = bool(row and row.get("status") == 200 and int(row.get("chars") or 0) > 0
                      and row.get("via") == "textPrompt")
        print("DRYFIRE_POS_SYNC chars=%s via=%s %s" % (
            (row or {}).get("chars"), (row or {}).get("via"), "OK" if pos_ok else "FAIL"), flush=True)
        if not pos_ok:
            ok = False
    finally:
        R.PARSE_SUBMIT["fn"] = _submit_parse
    # 3) async path: fire_head returns None then parse pool finalizes chars>0
    rows_before = len(_cellrows("DRY"))
    q = queue.Queue()
    q.put({"acct": lad[0], "region": "us-east-1", "stage": "posa",
           "t_rel": 0.0, "nonce": "dry-posa"})
    q.put(None)
    th = threading.Thread(target=lane_worker, args=(q, "DRY"), daemon=True)
    th.start()
    th.join(timeout=60)
    drain_parses(timeout=60.0)
    rows_after = len(_cellrows("DRY"))
    async_ok = rows_after > rows_before
    print("DRYFIRE_POS_ASYNC rows=%d->%d %s" % (rows_before, rows_after, "OK" if async_ok else "FAIL"), flush=True)
    if not async_ok:
        ok = False
    # 4) mock phase machinery: all 10 accounts x 5 regions, shortened windows
    global RAMP_S, OBS_S, COOL_S
    keep = (RAMP_S, OBS_S, COOL_S)
    RAMP_S, OBS_S, COOL_S = 1.0, 2.0, 1.0
    try:
        R.mk_client = lambda acct, region: _FakeClient("M" * 4096)
        run_phase("DRY")
        rows = _cellrows("DRY")
        n_att = sum(r["att"] for r in rows if r.get("region"))
        all_acct = sorted({r["acct"] for r in rows})
        mock_ok = (n_att > 0) and set(all_accts) <= set(all_acct)
        print("DRYFIRE_MOCKPHASE attempts=%d accounts=%d %s" % (
            n_att, len(all_acct), "OK" if mock_ok else "FAIL"), flush=True)
        if not mock_ok:
            ok = False
    finally:
        RAMP_S, OBS_S, COOL_S = keep
        R.mk_client = real_mk
        R.PARSE_SUBMIT["fn"] = _submit_parse
    # cleanup dry rows (never part of real data)
    for fn in ("phase_DRY.json", "buckets_DRY.json"):
        p = os.path.join(OUT_DIR, fn)
        if os.path.exists(p):
            os.remove(p)
    p = os.path.join(OUT_DIR, "fires_DRY.jsonl")
    if os.path.exists(p):
        os.remove(p)
    if ok:
        print("DRYFIRE_ALL_PASS", flush=True)
        return 0
    print("DRYFIRE_FAIL", flush=True)
    return 3


def all_accounts(keep=None):
    return [t[0] for t in R.ROSTER]


def cmd_gates():
    R.load_creds()
    R.precreate_clients()
    lad, fre = roster_groups()
    gmap = {}
    s0map = {}
    for acct in lad + fre:
        row = R.s0(acct)
        row["phase"] = "GATE"
        s0map[acct] = bool(row.get("ok"))
        R.emit("gates_777081.jsonl", row)
    for acct in lad + fre:
        ok = False
        last = None
        for attempt in (1, 2):
            row = R.fire_head(acct, "us-east-1", MODEL, nonce(),
                              extra={"phase": "GATE", "stage": "S05", "attempt": attempt,
                                     "t_rel": 0.0, "nonce": nonce()})
            if row is None:
                continue
            row["phase"] = "GATE"
            R.emit("gates_777081.jsonl", row)
            last = row
            ok = (row.get("status") == 200 and int(row.get("chars") or 0) > 0
                  and row.get("via") == "textPrompt")
            if ok:
                break
        gmap[acct] = {"ok": ok, "last_status": (last or {}).get("status"),
                      "chars": (last or {}).get("chars", 0)}
    g_ok = {a: (s0map.get(a, False) and gmap.get(a, {}).get("ok", False)) for a in lad + fre}
    phase_accts = [a for a in lad if g_ok[a]] + [a for a in fre if g_ok[a]]
    obj = {"tag": TAG, "intent": INTENT, "t0": T0, "p1": P1, "p2": P2,
           "s0": s0map, "s05": gmap, "gate_ok": g_ok, "ladder": lad, "fresh": fre,
           "phase_accts": phase_accts, "ts": R.iso()}
    with open(os.path.join(OUT_DIR, "gates_777081.json"), "w") as f:
        json.dump(obj, f, ensure_ascii=False)
    bad_l = [a for a in lad if not g_ok[a]]
    nf_ok = sum(1 for a in fre if g_ok[a])
    log("GATES ladder_ok=%d/%d fresh_ok=%d/%d" % (len(lad) - len(bad_l), len(lad), nf_ok, len(fre)))
    if bad_l:
        log("GATE_FAIL_ABORT ladder_bad=%s" % ",".join(bad_l))
        return 3
    if nf_ok == 0:
        log("GATE_FAIL_ABORT no_fresh_ref")
        return 3
    return 0


def cmd_phase(label):
    if label not in PHASE_TARGET:
        log("PHASE_BAD %s" % label)
        return 2
    R.load_creds()
    R.precreate_clients()
    R.PARSE_SUBMIT["fn"] = _submit_parse
    target = WAIT_TARGETS[PHASE_TARGET[label]]
    if target > 0:
        left = target - R.now()
        if left > 5:
            nap = min(left - 5, 900.0)
            log("PHASE_%s_PRESLEEP %.0fs" % (label, nap))
            time.sleep(nap)
    run_phase(label)
    return 0


def cmd_preflight():
    R.load_creds()
    lad, fre = roster_groups()
    all_accts = lad + fre
    miss = [a for a in all_accts if a not in R.CREDS]
    if miss:
        log("PREFLIGHT_FAIL missing=%s" % ",".join(miss))
        return 3
    print("PREFLIGHT_OK accts=%d ladder=%d fresh=%d t0=%d p1=%d p2=%d regions=%d lanes=%d rate=%s"
          % (len(all_accts), len(lad), len(fre), T0, P1, P2, len(REGIONS5), LANES, RATE), flush=True)
    print("PREFLIGHT_ROSTER_SHA12 %s" % R.sha256_hex(json.dumps(sorted(all_accts)))[:12], flush=True)
    return 0


def cmd_finalize():
    gates = {}
    gp = os.path.join(OUT_DIR, "gates_777081.json")
    if os.path.exists(gp):
        gates = json.load(open(gp))
    phases = {}
    for label in PHASE_TARGET:
        p = os.path.join(OUT_DIR, "phase_%s.json" % label)
        if os.path.exists(p):
            phases[label] = json.load(open(p))
    final = {"tag": TAG, "intent": INTENT,
             "t0": T0, "p1": P1, "p2": P2,
             "t0_iso": R.iso() if not T0 else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(T0)),
             "p1_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(P1)) if P1 else "",
             "p2_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(P2)) if P2 else "",
             "rate": RATE, "ramp_s": RAMP_S, "obs_s": OBS_S, "cool_s": COOL_S,
             "lanes": LANES, "regions": REGIONS5,
             "roster_entries": [{"acct": t[0], "grp": R.GRP.get(t[0]),
                                 "ak_sha12": t[1], "sk_sha12": t[2]}
                                for t in R.ROSTER],
             "gates": gates, "phases": phases,
             "body_sha12": R.BODY_SHA256[:12],
             "completed_at": R.iso()}
    with open(os.path.join(OUT_DIR, "FINAL_acctrecover_777081.json"), "w") as f:
        json.dump(final, f, ensure_ascii=False)
    summ = {"phases": {k: {"attempts": sum(r["att"] for r in v["cell_rows"]),
                           "n429": sum(r["n429"] for r in v["cell_rows"]),
                           "p429": round(sum(r["n429"] for r in v["cell_rows"]) /
                                         max(1, sum(r["att"] for r in v["cell_rows"])), 4),
                           "chars": sum(r["chars"] for r in v["cell_rows"])}
                       for k, v in phases.items()}}
    print("FINALIZE_OK " + json.dumps(summ, ensure_ascii=False)[:1800], flush=True)
    return 0


def main():
    os.makedirs(OUT_DIR, exist_ok=True)
    if len(sys.argv) < 2:
        print("usage: runner_acctrecover_777081.py <preflight|selftest|dryfire|gates|wait|phase|finalize>")
        return 2
    cmd = sys.argv[1]
    if cmd == "preflight":
        return cmd_preflight()
    if cmd == "selftest":
        return cmd_selftest()
    if cmd == "dryfire":
        return cmd_dryfire()
    if cmd == "gates":
        return cmd_gates()
    if cmd == "wait":
        return cmd_wait(sys.argv[2] if len(sys.argv) > 2 else "")
    if cmd == "phase":
        return cmd_phase(sys.argv[2] if len(sys.argv) > 2 else "")
    if cmd == "finalize":
        return cmd_finalize()
    print("unknown cmd " + cmd)
    return 2


if __name__ == "__main__":
    sys.exit(main())
