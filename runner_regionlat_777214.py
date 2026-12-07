#!/usr/bin/env python3
"""REGIONLATTICE-1 (intent 777214): region-axis expansion probe.

Phases (all fires after T0, invoke only inside GH runner):
  G0  S0 STS Account exact match per roster account (ordered primary->backup)
  G0.5 us-east-1 OP-200 16K gate (chars>0 via=textPrompt, no Throttling) on first S0-ok acct
  A   availability vector: 2 single OP-16K shots per candidate region (stagger 2s), serial
  C   us-east-1 positive control window: 0.7425 att/s x 60s (<=45 fires)
  W   per available new region window: 0.7425 att/s x 60s (<=90 fires), serial, stop on 1st 429/ISE
Footprint: 1 account used for fires (2nd only if S0/S0.5 fails on first), <=650 fires total.
"""
import os, sys, json, time, threading, hashlib, re
from concurrent.futures import ThreadPoolExecutor

import runner_regionlat_base_777214 as R
from botocore.exceptions import ClientError

TAG = "REGIONLAT"
INTENT = 777214

REGIONS_CTRL = ["us-east-1"]
REGIONS_CAND = ["us-east-2", "us-west-1", "eu-north-1", "eu-south-1", "eu-south-2",
                "me-south-1", "me-central-1", "af-south-1", "il-central-1"]

AVAIL_SHOTS = 2
AVAIL_STAGGER = 2.0
WIN_RATE = 0.7425          # att/s/cell (single cell = single region, single account)
WIN_SEC = 60.0
WIN_MAX = 90
MAX_TOTAL = 650
FIRES_FN = "fires_regionlat_777214.jsonl"
FINAL_FN = "FINAL_regionlat_777214.json"
AVAIL_FN = "avail_regionlat_777214.jsonl"

LOCK = threading.Lock()
POOL = ThreadPoolExecutor(max_workers=64)
PENDING = {"n": 0}
CNT = {}   # label -> counters


def _blank():
    return {"n": 0, "ok200": 0, "chars": 0, "s429": 0, "sise": 0, "s403": 0,
            "s400": 0, "sexc": 0, "first_status": "", "first_err": "", "first_ts": ""}


def _cnt(label):
    if label not in CNT:
        CNT[label] = _blank()
    return CNT[label]


def _acc(row):
    label = row.get("win") or row.get("region") or "?"
    with LOCK:
        c = _cnt(label)
        c["n"] += 1
        st = row.get("status")
        if st == 200:
            c["ok200"] += 1
            c["chars"] += int(row.get("chars") or 0)
        elif st == 429:
            c["s429"] += 1
        elif st == "ISE":
            c["sise"] += 1
        elif st == 403:
            c["s403"] += 1
        elif st == 400:
            c["s400"] += 1
        else:
            c["sexc"] += 1
        if not c["first_status"] and st != 200:
            c["first_status"] = str(st)
            c["first_err"] = (row.get("err") or "")[:300]
            c["first_ts"] = row.get("ts", "")


def _append_row(row):
    with LOCK:
        R.emit(FIRES_FN, row)


def _parse_and_finalize(row, resp):
    try:
        chars, events, text, raw = R.parse_op_stream(resp)
        row.update(chars=chars, events=events, head=(text or "")[:80],
                   tail=(text or "")[-80:], via="textPrompt" if chars > 0 else "none")
        if chars <= 0:
            row["raw_head"] = (raw or "")[:2000]
    except R.OpStreamErr as e:
        row.update(status="ISE", events=e.events,
                   err="OpStreamErr(%s) events=%d %s" % (str(e)[:120], e.events, (e.raw or "")[:200]),
                   raw_head=(e.raw or "")[:2000])
    except Exception as e:
        row.update(status="EXC", err=type(e).__name__ + ":" + str(e)[:200])
    finally:
        _append_row(row)
        _acc(row)
        with LOCK:
            PENDING["n"] -= 1


def _submit_parse(row, resp):
    with LOCK:
        PENDING["n"] += 1
    POOL.submit(_parse_and_finalize, row, resp)


def drain(timeout=180.0):
    t0 = time.time()
    while True:
        with LOCK:
            p = PENDING["n"]
        if p <= 0 or time.time() - t0 > timeout:
            return p
        time.sleep(0.25)


def _avail_class(row):
    st = row.get("status")
    err = row.get("err") or ""
    if st == 200 and int(row.get("chars") or 0) > 0:
        return "AVAILABLE"
    if st == "ISE" and ("EndpointConnectionError" in err or "Could not connect to the endpoint" in err
                        or "Name or service not known" in err or "Failed to establish" in err
                        or "Connection refused" in err or "nodename nor servname" in err):
        return "ENDPOINT"
    if st == 429:
        return "THROTTLE"
    if st == 403:
        return "DENIED"
    if st == 400:
        return "INVALID"
    if st == "ISE":
        return "ISE"
    if st == 200:
        return "EMPTY200"
    return "ERR:%s" % st


def wait_until_t0(max_wait=3600.0):
    t_end = time.time() + max_wait
    while time.time() < R.SYNC_T0 and time.time() < t_end:
        left = R.SYNC_T0 - time.time()
        s = min(535.0, max(1.0, left))
        print("WAIT_INJOB slept=%.0f left=%.0f" % (s, left - s))
        time.sleep(s)
    print("T0_REACHED now=%s t0=%s" % (R.iso(), time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(R.SYNC_T0))))


def s05_gate(acct):
    """us-east-1 OP-200 16K gate (sync parse, 2 attempts)."""
    rows = []
    for i in range(2):
        if i:
            time.sleep(1.0)
        before = R.FIRED["n"]
        row = R.fire_head(acct, "us-east-1", R.MODEL_OPUS, "s05_%d_%d" % (INTENT, i),
                          extra={"phase": "S05", "gate": "S05"})
        if row is not None:
            _append_row(row)
        rows.append(row)
        if row and row.get("status") == 200 and int(row.get("chars") or 0) > 0 \
                and row.get("via") == "textPrompt" and "Throttling" not in (row.get("err") or ""):
            return True, rows
    return False, rows


def run_availability(acct):
    out = {}
    for reg in REGIONS_CAND:
        rows = []
        for i in range(AVAIL_SHOTS):
            if i:
                time.sleep(AVAIL_STAGGER)
            prev = R.PARSE_SUBMIT.get("fn")
            R.PARSE_SUBMIT["fn"] = None  # sync parse so chars is known per shot
            try:
                row = R.fire_head(acct, reg, R.MODEL_OPUS, "av_%s_%d" % (reg, i),
                                  extra={"phase": "AV", "shot": i})
            finally:
                R.PARSE_SUBMIT["fn"] = prev
            with LOCK:
                R.emit(AVAIL_FN, row)
            rows.append(row)
            R.emit("fires_avail_%s.jsonl" % R.safe_name(reg), row)
        cls = [_avail_class(r) for r in rows]
        best = "AVAILABLE" if "AVAILABLE" in cls else (cls[-1] if cls else "NONE")
        out[reg] = {"classes": cls, "class": best,
                    "status": [r.get("status") for r in rows],
                    "chars": [int(r.get("chars") or 0) for r in rows],
                    "err": [(r.get("err") or "")[:200] for r in rows],
                    "reqid": [r.get("reqid", "") for r in rows]}
        print("AVAIL %s %s chars=%s err=%s" % (reg, cls, out[reg]["chars"],
                                               out[reg]["err"][0][:80]))
    return out


def run_window(acct, region, label):
    R.PARSE_SUBMIT["fn"] = _submit_parse
    _cnt(label)
    t_start = time.time()
    t_end = t_start + WIN_SEC
    interval = 1.0 / WIN_RATE
    slot = 0
    attempts = 0
    stop_reason = ""
    while True:
        now = time.time()
        if now >= t_end:
            break
        if attempts >= WIN_MAX:
            stop_reason = "WIN_MAX"
            break
        if R.STOP.is_set():
            stop_reason = "STOP"
            break
        t_next = t_start + slot * interval
        if t_next > now:
            time.sleep(min(t_next - now, 0.25))
            continue
        row = R.fire_head(acct, region, R.MODEL_OPUS, "w_%s_%d" % (label, slot),
                          extra={"phase": "W_" + label, "win": label})
        attempts += 1
        slot += 1
        if row is not None:
            _acc(row)
            if row.get("status") == 429:
                stop_reason = "429"
                break
            if row.get("status") == "ISE":
                stop_reason = "ISE"
                break
        c = _cnt(label)
        if c["s429"] > 0:
            stop_reason = "429"
            break
        if c["sise"] > 0:
            stop_reason = "ISE"
            break
    drain(180.0)
    span = max(0.001, time.time() - t_start)
    with LOCK:
        c = dict(_cnt(label))
    c.update({"label": label, "region": region, "attempts": attempts,
              "t_start": round(t_start, 3), "span_s": round(span, 2),
              "nominal_rate": WIN_RATE, "stop_reason": stop_reason or "full_window",
              "chars_s": round(c["chars"] / span, 2) if span > 0 else 0})
    print("WINDOW %s attempts=%d ok200=%d chars=%d s429=%d sise=%d p429=%.4f stop=%s" % (
        label, c["attempts"], c["ok200"], c["chars"], c["s429"], c["sise"],
        (c["s429"] / max(1, c["attempts"])), c["stop_reason"]))
    return c


def judge_summary(avail, windows, control):
    failed = [r for r in REGIONS_CAND if avail.get(r, {}).get("class") != "AVAILABLE"]
    ok_regions, partial = [], {}
    for r in REGIONS_CAND:
        if avail.get(r, {}).get("class") != "AVAILABLE":
            continue
        w = windows.get(r) or {}
        if not w:
            partial[r] = "NO_WINDOW"
            continue
        p429 = (w.get("s429", 0) / max(1, w.get("attempts", 1)))
        if w.get("ok200", 0) >= 1 and p429 <= 0.02 and w.get("sise", 0) == 0:
            ok_regions.append(r)
        else:
            partial[r] = "p429=%.3f sise=%d ok200=%d stop=%s" % (
                p429, w.get("sise", 0), w.get("ok200", 0), w.get("stop_reason", ""))
    sigma = round(sum((windows[r]["chars_s"] for r in ok_regions)), 2)
    k = len(ok_regions)
    if k >= 1:
        verdict = "REGIONLATTICE_NEW_%d_%s_%d" % (k, "+".join(ok_regions), int(round(sigma)))
        kind = "NEW"
    elif not any(avail.get(r, {}).get("class") == "AVAILABLE" for r in REGIONS_CAND):
        verdict = "REGIONLATTICE_CLOSED_8"
        kind = "CLOSED"
    else:
        verdict = "REGIONLATTICE_PARTIAL_%d_%d" % (k, len(partial))
        kind = "PARTIAL"
    ctrl_ok = bool(control and control.get("ok200", 0) > 0)
    ctrl_kind = "ok"
    if not ctrl_ok:
        if control and (control.get("s429", 0) > 0 or control.get("first_status") == "429"):
            ctrl_kind = "CTRL429"
            verdict = "REGIONLATTICE_INCONCLUSIVE_CTRL429"
            kind = "INCONCLUSIVE"
        else:
            ctrl_kind = "CTRL_DEVICE"
            verdict = "DEVICE_BLOCKED"
            kind = "DEVICE_BLOCKED"
    return {"verdict": verdict, "kind": kind, "k": k, "ok_regions": ok_regions,
            "partial": partial, "failed": failed, "sigma_chars_s": sigma,
            "control_ok": ctrl_ok, "control_kind": ctrl_kind}


def cmd_fire():
    R.PARSE_SUBMIT["fn"] = None
    creds = R.load_creds()
    R.preflight()
    os.makedirs(R.OUT_DIR, exist_ok=True)

    allow = os.environ.get("REGIONLAT_ACCT", "").strip()
    order = [a for a, _, _ in R.ROSTER]
    if allow and allow in order:
        order = [allow] + [a for a in order if a != allow]

    chosen = None
    gate_log = []
    for acct in order:
        s0row = R.s0(acct)
        R.emit("gate_s0_regionlat_777214.json", s0row)
        s0ok = bool(s0row.get("ok")) and s0row.get("account") == acct
        gate_log.append({"acct": acct, "s0_ok": s0ok, "s0_account": s0row.get("account"),
                         "s0_err": (s0row.get("err") or "")[:200]})
        print("GATE_S0 %s ok=%s account=%s" % (acct, s0ok, s0row.get("account")))
        if not s0ok:
            continue
        ok05, rows05 = s05_gate(acct)
        gate_log.append({"acct": acct, "s05_ok": ok05,
                         "s05_status": [r.get("status") for r in rows05 if r],
                         "s05_chars": [int(r.get("chars") or 0) for r in rows05 if r]})
        print("GATE_S05 %s ok=%s" % (acct, ok05))
        if ok05:
            chosen = acct
            break
    if not chosen:
        R.emit(FINAL_FN, {"verdict": "DEVICE_BLOCKED", "reason": "GATE_FAIL",
                          "gates": gate_log, "ts": R.iso()})
        print("FIRE_ABORT GATE_FAIL")
        return 1

    print("CHOSEN %s" % chosen)
    wait_until_t0()
    if R.STOP.is_set():
        print("STOP_BEFORE_AVAIL")
        return 1

    avail = run_availability(chosen)
    available = [r for r in REGIONS_CAND if avail.get(r, {}).get("class") == "AVAILABLE"]
    print("AVAILABLE_REGIONS %s" % (available or "NONE"))

    control = run_window(chosen, "us-east-1", "ctrl_use1")
    windows = {}
    for reg in available:
        if R.STOP.is_set():
            break
        windows[reg] = run_window(chosen, reg, "reg_%s" % R.safe_name(reg))

    summary = judge_summary(avail, windows, control)
    fires_total = R.FIRED["n"]
    final = {"tag": TAG, "intent": INTENT, "ts": R.iso(), "chosen": chosen,
             "acct": chosen, "roster_sha12": R.ROSTER_SHA12, "body_sha": R.BODY_SHA256[:12],
             "regions_cand": REGIONS_CAND, "regions_ctrl": REGIONS_CTRL,
             "avail": avail, "control_window": control, "windows": windows,
             "summary": summary, "gates": gate_log, "fires_total": fires_total,
             "win_rate": WIN_RATE, "win_sec": WIN_SEC, "avail_shots": AVAIL_SHOTS,
             "max_total": MAX_TOTAL}
    R.emit(FINAL_FN, final)
    print("FINAL %s fires=%d" % (summary["verdict"], fires_total))
    return 0


# ---------------- dryfire (no AWS; fake client through real fire_head) ----------------
class FakeClient:
    def __init__(self, region, kind):
        self.region = region
        self.kind = kind

    def optimize_prompt(self, input=None, targetModelId=None):
        k = self.kind
        if k == "ok":
            return {"optimizedPrompt": [{"optimizedPromptEvent": {
                "optimizedPrompt": {"textPrompt": {"text": "X" * 64}}}}],
                "ResponseMetadata": {"RequestId": "fake-%s-ok" % self.region}}
        if k == "empty":
            return {"optimizedPrompt": [], "ResponseMetadata": {"RequestId": "fake-%s-empty" % self.region}}
        if k == "throttle":
            raise ClientError({"Error": {"Code": "ThrottlingException", "Message": "Too many requests, please wait"}},
                              "OptimizePrompt")
        if k == "endpoint":
            raise Exception("EndpointConnectionError: Could not connect to the endpoint URL: "
                            "https://bedrock-agent-runtime.%s.amazonaws.com" % self.region)
        if k == "invalid":
            raise ClientError({"Error": {"Code": "ValidationException",
                                         "Message": "The provided model identifier is invalid."}},
                              "OptimizePrompt")
        if k == "denied":
            raise ClientError({"Error": {"Code": "AccessDeniedException", "Message": "no identity-based policy"}},
                              "OptimizePrompt")
        raise ClientError({"Error": {"Code": "ThrottlingException", "Message": "x"}}, "OptimizePrompt")


def cmd_dryfire():
    """Real sealed path + fake clients; dual-state regression must pass before dispatch."""
    import runner_regionlat_base_777214 as B
    checks = []
    # 1. sealed path through the real loader
    if not os.environ.get("REGIONLAT_KEYS"):
        os.environ["REGIONLAT_KEYS"] = open("sealed_regionlat_777214.json").read()
    creds = B.load_creds()
    checks.append(("creds_n", len(creds) == len(B.ROSTER), (len(creds), len(B.ROSTER))))
    # 2. fake clients: exercise the real fire_head row builder + classifier
    fakenet = {}

    def fake_mk(acct, region):
        key = (acct, region)
        if key not in fakenet:
            kind = fakenet.get("default", "ok")
            kind = {"us-east-2": "ok", "us-west-1": "throttle", "eu-north-1": "endpoint",
                    "eu-south-1": "invalid", "eu-south-2": "empty"}.get(region, "denied")
            fakenet[key] = FakeClient(region, kind)
        return fakenet[key]

    orig_mk = B.mk_client
    orig_ps = B.PARSE_SUBMIT.get("fn")
    B.mk_client = fake_mk
    B.PARSE_SUBMIT["fn"] = None
    try:
        acct = B.ROSTER[0][0]
        rows = {}
        for reg in ["us-east-2", "us-west-1", "eu-north-1", "eu-south-1", "eu-south-2", "me-south-1"]:
            rows[reg] = B.fire_head(acct, reg, B.MODEL_OPUS, "dry_%s" % reg)
        cls = {r: _avail_class(row) for r, row in rows.items()}
        checks.append(("cls_ok", cls["us-east-2"] == "AVAILABLE", cls["us-east-2"]))
        checks.append(("cls_throttle", cls["us-west-1"] == "THROTTLE", cls["us-west-1"]))
        checks.append(("cls_endpoint", cls["eu-north-1"] == "ENDPOINT", cls["eu-north-1"]))
        checks.append(("cls_invalid", cls["eu-south-1"] == "INVALID", cls["eu-south-1"]))
        checks.append(("cls_empty200", cls["eu-south-2"] == "EMPTY200", cls["eu-south-2"]))
        checks.append(("cls_denied", cls["me-south-1"] == "DENIED", cls["me-south-1"]))
        # positive parse regression: nested textPrompt chars=64 via textPrompt
        checks.append(("parse_nested_via", rows["us-east-2"].get("chars") == 64
                       and rows["us-east-2"].get("via") == "textPrompt",
                       (rows["us-east-2"].get("chars"), rows["us-east-2"].get("via"))))
        # negative regression: empty body must NOT count as available
        checks.append(("neg_empty_not_avail", cls["eu-south-2"] != "AVAILABLE", cls["eu-south-2"]))
        # window stop-on-429 with a tiny accelerated window (2s, 20/s): 5th fire throttles
        global WIN_SEC, WIN_RATE, WIN_MAX
        osec, orate, omax = WIN_SEC, WIN_RATE, WIN_MAX
        WIN_SEC, WIN_RATE, WIN_MAX = 2.0, 20.0, 40
        state = {"n": 0}

        class WinFake:
            def optimize_prompt(self, input=None, targetModelId=None):
                state["n"] += 1
                if state["n"] >= 5:
                    raise ClientError({"Error": {"Code": "ThrottlingException", "Message": "throttle"}},
                                      "OptimizePrompt")
                return {"optimizedPrompt": [{"optimizedPromptEvent": {
                    "optimizedPrompt": {"textPrompt": {"text": "Z" * 32}}}}],
                    "ResponseMetadata": {"RequestId": "fake-w-%d" % state["n"]}}

        fakenet[(acct, "us-east-2")] = WinFake()
        w = run_window(acct, "us-east-2", "drywin")
        WIN_SEC, WIN_RATE, WIN_MAX = osec, orate, omax
        checks.append(("win_stop_429", w.get("stop_reason") == "429", w.get("stop_reason")))
        checks.append(("win_first_status", w.get("first_status") == "429", w.get("first_status")))
        checks.append(("win_attempts_lt_max", w.get("attempts") <= 8, w.get("attempts")))
        # judgment smoke: control ok + one ok region -> NEW_1
        avail = {r: {"class": "ENDPOINT"} for r in REGIONS_CAND}
        avail["us-east-2"] = {"class": "AVAILABLE"}
        wins = {"us-east-2": {"attempts": 45, "ok200": 45, "chars": 45 * 16000, "s429": 0,
                              "sise": 0, "chars_s": 12000.0}}
        ctrl = {"attempts": 45, "ok200": 45, "chars": 45 * 16000, "s429": 0, "sise": 0}
        js = judge_summary(avail, wins, ctrl)
        checks.append(("judge_new1", js["verdict"].startswith("REGIONLATTICE_NEW_1_us-east-2_"),
                       js["verdict"]))
        # closed case
        avail2 = {r: {"class": "ENDPOINT"} for r in REGIONS_CAND}
        js2 = judge_summary(avail2, {}, {"ok200": 45})
        checks.append(("judge_closed", js2["verdict"] == "REGIONLATTICE_CLOSED_8", js2["verdict"]))
        # device blocked when control fails
        js3 = judge_summary(avail2, {}, {"ok200": 0})
        checks.append(("judge_devblock", js3["verdict"] == "DEVICE_BLOCKED", js3["verdict"]))
    finally:
        B.mk_client = orig_mk
        B.PARSE_SUBMIT["fn"] = orig_ps
    ok = all(c[1] for c in checks)
    for name, good, got in checks:
        print("DRYFIRE %s %s got=%s" % (name, "OK" if good else "FAIL", got))
    print("DRYFIRE_ALL_PASS" if ok else "DRYFIRE_FAIL")
    return 0 if ok else 1


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(R.OUT_DIR, exist_ok=True)
    if cmd == "wait":
        R.wait_phase()
    elif cmd == "preflight":
        R.preflight()
    elif cmd == "selftest":
        ok = R.selftest_base()
        print("RUNNER_SELFTEST_OK" if ok else "RUNNER_SELFTEST_FAIL")
        if not ok:
            raise SystemExit(1)
    elif cmd == "dryfire":
        raise SystemExit(cmd_dryfire())
    elif cmd == "fire":
        raise SystemExit(cmd_fire())
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
