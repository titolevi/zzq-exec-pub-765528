#!/usr/bin/env python3
"""FLEETPROD runner (intent 773794). Execution point: GitHub Actions runner only.
Merged clean fleet (~30 accts) sustained-production validation at the REGIONSCALE DUAL_LIMIT
safe point: 8 non-AP regions x 6 lanes x fixed token bucket 1.0*R0 (per-acct ~2.4-2.6 offered/s)
x duty 1.0 x 16K EN body sha12 8119a90a x steady 3420s (ramp 60s excluded).
S0 STS exact-account + S0.5 OP-200 gate (chars>0, via=textPrompt, no ThrottlingException).
Per-account / per-region / per-bin(60s) aggregates to jsonl. All invoke here; platform side zero AWS.
"""
import json, os, re, sys, time, threading

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_fleetcompfix_768478 as R

OUT = os.environ.get("FLEETPROD_OUT") or os.path.join(HERE, "out_fleetprod_773794")
os.makedirs(OUT, exist_ok=True)
R.OUT_DIR = OUT
R.SECRET_ENV = "FLEETPROD_KEYS"
R.CAP = 700000

MODEL = "anthropic.claude-opus-5-5"
REGIONS8 = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
            "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
R0 = float(os.environ.get("FLEETPROD_R0", "2.97"))
MULT = float(os.environ.get("FLEETPROD_MULT", "1.0"))
LANES = int(os.environ.get("FLEETPROD_LANES", "6"))
RAMP_S = float(os.environ.get("FLEETPROD_RAMP", "60"))
OBS_S = float(os.environ.get("FLEETPROD_OBS", "3420"))
OPEN_DELAY = float(os.environ.get("FLEETPROD_OPEN_DELAY", "2.2"))


def log(msg):
    line = "[%s] %s" % (time.strftime("%H:%M:%SZ", time.gmtime()), msg)
    print(line, flush=True)
    try:
        with open(os.path.join(OUT, "trace.txt"), "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


# ---------- parse (D1 chain + via detection) ----------
def parse_v(resp):
    chars = 0; events = 0; parts = []; raws = []; via = "none"
    for ev in R._iter_stream((resp or {}).get("optimizedPrompt")):
        events += 1
        if not isinstance(ev, dict):
            if len(raws) < 4:
                raws.append(repr(ev)[:600])
            continue
        if len(raws) < 4:
            raws.append(repr(ev)[:600])
        keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
        errkeys = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
        if errkeys:
            raise R.OpStreamErr("err_event:" + ",".join(errkeys), "".join(raws)[:2000], chars, events)
        ev2 = ev.get("optimizedPromptEvent")
        if isinstance(ev2, dict):
            tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
            t = tp.get("text")
            if isinstance(t, str) and t:
                chars += len(t); parts.append(t); via = "textPrompt"
                continue
        t2 = R._longest_str(ev)
        if isinstance(t2, str) and len(t2) >= 20:
            chars += len(t2); parts.append(t2)
            if via == "none":
                via = "fallback"
    return chars, events, "".join(parts), "".join(raws)[:2000], via


def fire_v(acct, region, model, nonce):
    """full row (gates + errors)."""
    t_call = R.now()
    row = {"ts": R.iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "model": model, "nonce": nonce, "status": 0, "chars": 0, "events": 0,
           "lat": None, "err": "", "reqid": "", "head": "", "tail": "", "raw_head": "",
           "body_sha": R.BODY_SHA256[:12], "via": "none"}
    try:
        cl = R.mk_client(acct, region)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": R.BODY}}, targetModelId=model)
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
        row["lat"] = round(R.now() - t_call, 3)
        chars, events, text, raw, via = parse_v(resp)
        row["chars"] = chars; row["events"] = events; row["via"] = via
        row["status"] = 200
        row["head"] = text[:80]; row["tail"] = text[-80:]
        row["raw_head"] = raw[:2000] if chars == 0 else ""
    except Exception as e:
        row["lat"] = round(R.now() - t_call, 3)
        try:
            from botocore.exceptions import ClientError
        except Exception:
            ClientError = ()
        if ClientError and isinstance(e, ClientError):
            md = e.response.get("ResponseMetadata") or {}
            row["status"] = int(md.get("HTTPStatusCode") or 0)
            row["reqid"] = md.get("RequestId") or ""
            err = e.response.get("Error") or {}
            code = str(err.get("Code") or "")
            row["err"] = ("%s: %s" % (code, err.get("Message")))[:400]
            row["err_code"] = code
            if code in ("ThrottlingException", "TooManyRequestsException"):
                row["status"] = 429
        elif isinstance(e, R.OpStreamErr):
            msg = str(e).lower(); rawl = (e.raw or "").lower()
            if "throttl" in msg or "toomanyrequests" in msg or "throttl" in rawl:
                row["status"] = 429
            elif "accessdenied" in msg or "accessdenied" in rawl:
                row["status"] = 403
            else:
                row["status"] = 200
            row["chars"] = e.chars; row["events"] = e.events
            row["err"] = str(e)[:400]; row["raw_head"] = (e.raw or "")[:2000]
        else:
            msg = str(e)
            m = re.search(r"StatusCode: (\d+)", msg)
            row["status"] = int(m.group(1)) if m else 0
            if row["status"] == 0 and ("Throttling" in msg or "Too many requests" in msg):
                row["status"] = 429
            row["err"] = msg[:400]
            rq = re.search(r"RequestId: ([0-9a-fA-F-]{8,})", msg)
            if rq:
                row["reqid"] = rq.group(1)
    with R.LOCK:
        R.FIRED["n"] += 1
        if R.FIRED["n"] > R.CAP:
            R.STOP.set()
    return row


def compact(row, phase, lane):
    """compact per-fire row for the steady phase (keeps judge recomputable)."""
    return {"t": row["t_epoch"], "acct": row["acct"], "reg": row["region"], "st": row["status"],
            "ch": row["chars"], "lat": row["lat"], "ec": (row.get("err_code") or "")[:60],
            "ph": phase, "ln": int(lane), "via": row.get("via") or "none"}


def emit_row(path, row):
    R.emit(path, row)


# ---------- token bucket ----------
class Bucket:
    def __init__(self, rate):
        self.rate = float(rate); self.tokens = 1.0; self.ts = time.time(); self.lk = threading.Lock()

    def acquire(self, t_end=None):
        while True:
            with self.lk:
                now = time.time()
                self.tokens = min(1.0, self.tokens + (now - self.ts) * self.rate)
                self.ts = now
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return True
                need = (1.0 - self.tokens) / self.rate
            if t_end is not None and time.time() + need > t_end:
                return False
            time.sleep(min(need, 0.25))


# ---------- S0 / S0.5 gates ----------
def s0_check(acct):
    row = {"ts": R.iso(), "acct": acct, "ok": False, "account": "", "arn": "", "err": ""}
    try:
        import boto3
        from botocore.config import Config
        cl = boto3.client("sts", region_name="us-east-1",
                          aws_access_key_id=R.CREDS[acct]["ak"], aws_secret_access_key=R.CREDS[acct]["sk"],
                          config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=30))
        r = cl.get_caller_identity()
        row["account"] = r.get("Account", ""); row["arn"] = r.get("Arn", "")
        row["ok"] = (r.get("Account") == acct)
        if not row["ok"]:
            row["err"] = "account_mismatch"
    except Exception as e:
        row["err"] = ("%s: %s" % (type(e).__name__, e))[:300]
    return row


def s05_gate(creds):
    passed = set(); rows = []
    for c in creds:
        acct = c["acct"]
        ok_all = True; best = None
        for attempt in range(1, 4):
            time.sleep(OPEN_DELAY)
            nonce = "GATE-%s-%d-%d" % (acct[-4:], attempt, int(time.time() * 1000) % 100000)
            row = fire_v(acct, "us-east-1", MODEL, nonce)
            row["gate"] = "S0.5"; row["attempt"] = attempt
            rows.append(row)
            emit_row("gate.jsonl", row)
            if row["status"] == 200 and row["chars"] > 0 and row.get("via") == "textPrompt":
                ok_all = True; best = row
                break
            if row["status"] == 429:
                ok_all = False; best = row
                continue
            ok_all = False; best = row
        good = bool(best and best["status"] == 200 and best["chars"] > 0 and best.get("via") == "textPrompt")
        if good:
            passed.add(acct)
        log("S05 %s %s status=%s chars=%s via=%s err=%s" %
            (acct, "PASS" if good else "FAIL", best["status"] if best else "?", best["chars"] if best else "?",
             best.get("via") if best else "?", (best.get("err") or "")[:120] if best else ""))
    return passed, rows


def precreate_all(regions):
    import boto3
    from botocore.config import Config
    for acct in R.CREDS:
        for reg in regions:
            R.CLIENTS[(acct, reg)] = boto3.client(
                "bedrock-agent-runtime", region_name=reg,
                aws_access_key_id=R.CREDS[acct]["ak"], aws_secret_access_key=R.CREDS[acct]["sk"],
                config=Config(retries={"max_attempts": 0}, max_pool_connections=128,
                              connect_timeout=10, read_timeout=90))


# ---------- steady phase ----------
def run_steady(creds):
    t_arm = time.time()
    t_ramp_end = t_arm + RAMP_S
    t_end = t_arm + RAMP_S + OBS_S
    rate = R0 * MULT / len(REGIONS8)
    buckets = {}
    for c in creds:
        for reg in REGIONS8:
            buckets[(c["acct"], reg)] = Bucket(rate)
    log("STEADY start t_arm=%.0f ramp=%.0fs obs=%.0fs rate/cell=%.5f per_acct=%.3f lanethreads=%d" %
        (t_arm, RAMP_S, OBS_S, rate, R0 * MULT, len(creds) * len(REGIONS8) * LANES))

    def lane_loop(acct, reg, li):
        b = buckets[(acct, reg)]
        while time.time() < t_end and not R.STOP.is_set():
            if not b.acquire(t_end):
                break
            nonce = "F1-%s-%02d-%d" % (reg[-3:], li % 100, int(time.time() * 1000) % 100000)
            row = fire_v(acct, reg, MODEL, nonce)
            phase = "ramp" if row["t_epoch"] < t_ramp_end else "obs"
            emit_row("fires_F1.jsonl", compact(row, phase, li))

    ths = []
    for c in creds:
        for reg in REGIONS8:
            for li in range(LANES):
                ths.append(threading.Thread(target=lane_loop, args=(c["acct"], reg, li), daemon=True))
    for t in ths:
        t.start()
    while time.time() < t_end and not R.STOP.is_set():
        time.sleep(min(30, max(1, t_end - time.time())))
    for t in ths:
        t.join(timeout=30)
    span = max(0.0, min(time.time(), t_end) - t_ramp_end)
    log("STEADY done span=%.0fs fired_total=%d" % (span, R.FIRED["n"]))
    return {"t_arm_epoch": round(t_arm, 1), "t_ramp_end": round(t_ramp_end, 1), "t_end": round(t_end, 1),
            "span_s": round(span, 1), "per_cell_rate": rate, "per_acct_offered": R0 * MULT,
            "lanes": LANES, "regions": REGIONS8}


# ---------- summaries ----------
def agg(rows):
    n = len(rows); ok = sum(1 for r in rows if r["st"] == 200 and r["ch"] > 0)
    n429 = sum(1 for r in rows if r["st"] == 429)
    nise = sum(1 for r in rows if r["st"] >= 500)
    other = n - ok - n429 - nise
    chars = sum(r["ch"] for r in rows if r["st"] == 200)
    ts = [r["t"] for r in rows]
    span = (max(ts) - min(ts)) if len(ts) > 1 else 0.0
    lat = [r["lat"] for r in rows if r.get("lat")]
    return {"n": n, "ok200": ok, "n429": n429, "ise": nise, "other": other,
            "chars": chars, "span": round(span, 1),
            "attempts_per_s": round(n / span, 4) if span else 0,
            "ok200_per_s": round(ok / span, 4) if span else 0,
            "chars_per_s": round(chars / span, 1) if span else 0,
            "p429": round(n429 / n, 4) if n else 0,
            "p_ise": round(nise / n, 4) if n else 0,
            "p_ok": round(ok / n, 4) if n else 0,
            "lat_p50": round(sorted(lat)[len(lat) // 2], 3) if lat else None}


def build_summaries():
    rows = [r for r in R.read_jsonl("F1") if r.get("ph") == "obs"]
    log("SUMMARY obs rows=%d" % len(rows))
    g = agg(rows)
    t_min = min((r["t"] for r in rows), default=0)
    by_acct = {}; by_reg = {}; by_cell = {}; by_bin = {}
    for r in rows:
        by_acct.setdefault(r["acct"], []).append(r)
        by_reg.setdefault(r["reg"], []).append(r)
        by_cell.setdefault((r["acct"], r["reg"]), []).append(r)
    bins = {}
    for r in rows:
        b = int((r["t"] - t_min) // 60)
        bins.setdefault(b, []).append(r)
    for b in sorted(bins):
        bb = agg(bins[b])
        bb["bin"] = b
        bb["chars_per_s"] = round(bb["chars"] / 60.0, 1)
        by_bin[b] = bb
    acct_rows = []
    for a in sorted(by_acct):
        s = agg(by_acct[a]); s["acct"] = a; acct_rows.append(s)
    reg_rows = []
    for rg in sorted(by_reg):
        s = agg(by_reg[rg]); s["region"] = rg; reg_rows.append(s)
    cell_rows = []
    for (a, rg) in sorted(by_cell):
        s = agg(by_cell[(a, rg)]); s["acct"] = a; s["region"] = rg; cell_rows.append(s)
    for path, data in (("sum_acct.jsonl", acct_rows), ("sum_region.jsonl", reg_rows),
                       ("sum_acct_region.jsonl", cell_rows), ("bins60.jsonl", [by_bin[b] for b in sorted(by_bin)])):
        with open(os.path.join(OUT, path), "w", encoding="utf-8") as f:
            for x in data:
                f.write(json.dumps(x) + "\n")
    return g, acct_rows, reg_rows, cell_rows, by_bin


# ---------- selftest / preflight / fire ----------
def selftest():
    checks = []
    import hashlib
    body = R.build_prompt()
    got = hashlib.sha256(body.encode()).hexdigest()[:12]
    checks.append(("body_sha12", got, R.BODY_SHA256[:12], got == R.BODY_SHA256[:12]))
    fixture = {"optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "X" * 64}}}}]}
    c, ev, t, raw, via = parse_v(fixture)
    checks.append(("parse_v_nested", "chars=%d via=%s" % (c, via), "64/textPrompt", c == 64 and via == "textPrompt"))
    old_ok = False
    for e in fixture["optimizedPrompt"]:
        st = (e.get("textPrompt") or {}).get("text") if isinstance(e, dict) else None
        if st:
            old_ok = True
    checks.append(("d1_negative_old_chain", old_ok, "False", old_ok is False))
    b = Bucket(2.0)
    t0 = time.time(); n = 0
    while time.time() - t0 < 0.75:
        if b.acquire(time.time() + 1):
            n += 1
    checks.append(("bucket_2rps_075s", n, "1-3", 1 <= n <= 3))
    ok = all(x[3] for x in checks)
    for name, gotv, expv, good in checks:
        log("SELFTEST %s got=%s exp=%s %s" % (name, gotv, expv, "OK" if good else "FAIL"))
    return ok


def main(mode):
    log("MODE=%s out=%s pid=%d" % (mode, OUT, os.getpid()))
    if mode == "selftest":
        return 0 if selftest() else 3
    if mode == "preflight":
        raw = os.environ.get(R.SECRET_ENV, "")
        if not raw:
            log("PREFLIGHT_FAIL missing %s" % R.SECRET_ENV)
            return 2
        d = json.loads(raw)
        creds = d.get("creds") or []
        log("PREFLIGHT tag=%s intent=%s n_creds=%d" % (d.get("tag"), d.get("intent"), len(creds)))
        log("PREFLIGHT body_sha12=%s R0=%s ramp=%s obs=%s lanes=%s regions=%d" %
            (R.BODY_SHA256[:12], R0, RAMP_S, OBS_S, LANES, len(REGIONS8)))
        if len(creds) < 4:
            log("PREFLIGHT_FAIL n_creds<4")
            return 2
        return 0
    if mode == "fire":
        return fire_main()
    log("unknown mode " + mode)
    return 2


def fire_main():
    if not selftest():
        log("FIRE_ABORT selftest failed")
        return 4
    creds = R.load_creds()
    log("creds n=%d" % len(creds))
    precreate_all(REGIONS8 + ["us-east-2"])
    t0 = int(os.environ.get("FLEETPROD_SYNC_T0", "0"))
    log("SYNC_T0=%d now=%.0f left=%.0f" % (t0, time.time(), t0 - time.time()))
    while True:
        left = t0 - time.time()
        if left <= 0:
            break
        time.sleep(min(left, 540))
    t_main = time.time()
    json.dump({"t_main_epoch": round(t_main, 1), "t_main_iso": R.iso(), "sync_t0": t0},
              open(os.path.join(OUT, "main_epoch.json"), "w"))
    log("T0 reached, starting S0")

    s0rows = []
    for c in creds:
        r = s0_check(c["acct"]); s0rows.append(r); time.sleep(0.2)
    for r in s0rows:
        emit_row("gate_s0.jsonl", r)
    n_s0 = sum(1 for r in s0rows if r.get("ok"))
    log("S0 ok=%d/%d" % (n_s0, len(s0rows)))
    for r in [x for x in s0rows if not x.get("ok")][:3]:
        log("S0_FAIL %s err=%s" % (r.get("acct"), (r.get("err") or "")[:200]))
    if n_s0 < 4:
        json.dump({"verdict_hint": "S0_FAIL", "s0_ok": n_s0, "n": len(s0rows), "s0": s0rows},
                  open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
        log("FIRE_ABORT S0<4")
        return 5

    good = {c["acct"] for c in creds if any(r.get("acct") == c["acct"] and r.get("ok") for r in s0rows)}
    gate_creds = [c for c in creds if c["acct"] in good]
    passed, gate_rows = s05_gate(gate_creds)
    log("S0.5 passed=%d/%d" % (len(passed), len(gate_creds)))
    if len(passed) < 4:
        json.dump({"verdict_hint": "S05_GATE_FAIL", "s05_passed": len(passed), "n": len(gate_creds),
                   "s0_ok": n_s0, "s0": s0rows, "gate": gate_rows},
                  open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
        log("FIRE_ABORT S0.5<4")
        return 6
    active = [c for c in gate_creds if c["acct"] in passed]
    log("active accounts n=%d" % len(active))

    phase = run_steady(active)
    g, acct_rows, reg_rows, cell_rows, by_bin = build_summaries()
    total = sum(a["chars_per_s"] for a in acct_rows)
    final = {"tag": "FLEETPROD", "intent": 773794, "model": MODEL, "r0": R0, "mult": MULT,
             "lanes": LANES, "regions8": REGIONS8, "ramp_s": RAMP_S, "obs_s": OBS_S,
             "body_sha12": R.BODY_SHA256[:12],
             "n_accounts": len(active), "accounts": [c["acct"] for c in active],
             "s0_ok": n_s0, "s05_passed": len(passed),
             "phase": phase, "steady": g,
             "sum_acct_chars_per_s": round(total, 1),
             "chars_per_s_per_acct": round(total / len(active), 1) if active else 0,
             "day_projection_chars": round(total * 86400),
             "day_projection_per_acct_chars": round((total / len(active)) * 86400) if active else 0,
             "fired_total": R.FIRED["n"], "t_main_epoch": round(t_main, 1),
             "t_end_epoch": round(time.time(), 1), "t_end_iso": R.iso(),
             "n_bins": len(by_bin)}
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    log("FINAL written: active=%d steady_chars_per_s=%.1f p429=%.4f day=%d" %
        (len(active), total, g["p429"], final["day_projection_chars"]))
    return 0


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    sys.exit(main(mode))
