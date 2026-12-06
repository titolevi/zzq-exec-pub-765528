#!/usr/bin/env python3
"""MAXTHRU runner (intent 773952) -- execution point: GitHub Actions runner ONLY.
First multiplication of two proven multipliers:
  1) max-body: OP quota wall is RPM not TPM (fact#773932); prompt cap 10,000 tokens
     => max usable body ~40,000 EN chars (B16 only spends ~4K tokens).
  2) 8-region fanout: DUAL_LIMIT (fact#773480) 8 regions ~2.44-2.60 ok/s/acct at 0% 429.
Arms: S0 x3 STS; S0.5 OP-200 16K gate x3; B1 body ceiling probes B20/B32/B36/B40/B42 (single fire);
      L1/L15/L2 = MAXB x 8 regions x offered 1.0/1.5/2.0 x R0 (10 lanes/cell);
      R1 = 16K x 8 regions x 1.0 x R0 (6 lanes/cell, REGIONSCALE A1 replica);
      R2 = 16K x us-east-1 x 2.0 x R0 (16 lanes, OPQUOTA B16 replica);
      ABURST-MAX = 12 concurrent single-fire per acct across 8 regions with MAXB (final PoC).
DEVICE FIX vs OPQUOTA: fire path takes explicit region per fire (opquota stage2 hardcoded
  us-east-1 -> its "8-region fanout" was a no-op; verified in i773793 runner source).
Platform side: zero AWS direct, zero relay, all invoke here.
"""
import json, os, re, sys, time, random, threading, statistics
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_maxthru_base_773952 as R

OUT = os.environ.get("MAXTHRU_OUT") or os.path.join(HERE, "out_maxthru_773952")
os.makedirs(OUT, exist_ok=True)
R.OUT_DIR = OUT
R.SECRET_ENV = "MAXTHRU_KEYS"
R.CAP = 400000

MODEL = "anthropic.claude-opus-5-5"
REGIONS8 = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1", "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
R0 = float(os.environ.get("MAXTHRU_R0", "2.97") or 2.97)
RAMP_S = float(os.environ.get("MAXTHRU_RAMP", "60") or 60)
OBS_S = float(os.environ.get("MAXTHRU_OBS", "300") or 300)
COOL_S = float(os.environ.get("MAXTHRU_COOL", "45") or 45)
LANES_L = int(os.environ.get("MAXTHRU_LANES_L", "10") or 10)
LANES_R1 = int(os.environ.get("MAXTHRU_LANES_R1", "6") or 6)
LANES_R2 = int(os.environ.get("MAXTHRU_LANES_R2", "16") or 16)
TIME_BUDGET = float(os.environ.get("MAXTHRU_TIME_BUDGET", "6600") or 6600)
GATE_BODY = "B16"
PROBE_LADDER = [("B20", 20000), ("B32", 32000), ("B36", 36000), ("B40", 40000), ("B42", 42000)]
BODIES = {"B16": R.build_prompt(16000)}
for _lab, _sz in PROBE_LADDER:
    BODIES[_lab] = R.build_prompt(_sz)


def sha12(s):
    return R.sha256_hex(s)[:12]


def log(msg):
    print("[maxthru %s] %s" % (time.strftime("%H:%M:%SZ", time.gmtime()), msg), flush=True)


def emit_row(path, row):
    R.emit(path, row)


def parse_v(resp):
    chars = 0; events = 0; parts = []; raws = []
    try:
        for ev in R._iter_stream((resp or {}).get("optimizedPrompt")):
            events += 1
            if not isinstance(ev, dict):
                if len(raws) < 3: raws.append(repr(ev)[:400])
                continue
            if len(raws) < 3: raws.append(repr(ev)[:400])
            keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
            if any(k.endswith("Exception") or k.endswith("exception") for k in keys):
                return chars, events, "".join(parts), "ERR_EVENT:" + "".join(raws)[:800]
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
                t = tp.get("text")
                if isinstance(t, str) and t:
                    chars += len(t); parts.append(t); continue
            s = R._longest_str(ev)
            if isinstance(s, str) and len(s) >= 20:
                chars += len(s); parts.append(s)
    except Exception as e:
        return chars, events, "".join(parts), "PARSE_ERR:%s:%s" % (type(e).__name__, str(e)[:300])
    return chars, events, "".join(parts), "".join(raws)[:800]


def fire_b(acct, body_label, nonce, arm="", lane=0, region="us-east-1"):
    """One OP fire. region is EXPLICIT (device fix D-RGN vs OPQUOTA hardcoded us-east-1)."""
    body = BODIES[body_label]
    t_call = R.now()
    row = {"ts": R.iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "model": MODEL, "nonce": nonce, "status": 0, "chars": 0, "events": 0,
           "lat": None, "err": "", "reqid": "", "head": "", "tail": "", "raw_head": "",
           "body_label": body_label, "body_chars": len(body), "body_sha12": sha12(body),
           "arm": arm, "lane": lane}
    try:
        cl = R.mk_client(acct, region)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": body}}, targetModelId=MODEL)
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
        row["lat"] = round(R.now() - t_call, 3)
        chars, events, text, raw = parse_v(resp)
        row["chars"] = chars; row["events"] = events
        row["status"] = 200
        if raw.startswith("ERR_EVENT:") or raw.startswith("PARSE_ERR:"):
            row["err"] = raw[:400]; row["raw_head"] = raw[:800]
        row["head"] = text[:80]; row["tail"] = text[-80:]
        if chars == 0 and not row["raw_head"]:
            row["raw_head"] = raw[:800]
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
            if code in ("ThrottlingException", "TooManyRequestsException"):
                row["status"] = 429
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


class Bucket:
    def __init__(self, rate):
        self.rate = float(rate)
        self.next = time.time()
        self.lock = threading.Lock()

    def acquire(self, stop_at):
        while True:
            with self.lock:
                t = time.time()
                if self.next <= t:
                    self.next = t + 1.0 / self.rate
                    return True
                wait = self.next - t
            if time.time() >= stop_at:
                return False
            time.sleep(min(max(wait, 0.005), 0.25))


def s0_check(acct):
    import boto3
    from botocore.config import Config
    row = {"ts": R.iso(), "stage": "S0", "acct": acct, "status": 0, "err": "", "ok": False}
    try:
        sts = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=R.CREDS[acct]["ak"],
                           aws_secret_access_key=R.CREDS[acct]["sk"],
                           config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=30))
        r = sts.get_caller_identity()
        row["status"] = 200
        row["account"] = r.get("Account")
        row["arn"] = r.get("Arn")
        row["ok"] = (str(r.get("Account")) == str(acct))
    except Exception as e:
        row["err"] = str(e)[:400]
    emit_row("gate.jsonl", row)
    return row


def gate_ok(row):
    return row.get("status") == 200 and row.get("chars", 0) > 0 and row.get("via") == "textPrompt"


def s05_gate(creds, body_label=None):
    body_label = body_label or GATE_BODY
    passed = {}; rows = []
    for i, c in enumerate(creds):
        target = time.time() + 2.2 * i + random.uniform(0.0, 0.6)
        while time.time() < target:
            time.sleep(0.05)
        acct = c["acct"]
        for att in range(1, 4):
            row = fire_b(acct, body_label, "GATE-%s-%d" % (acct[-4:], att), arm="S0.5", lane=0, region="us-east-1")
            row["stage"] = "S0.5"; row["attempt"] = att
            # derive via from raw/parse: nested textPrompt path success marker
            row["via"] = "textPrompt" if (row["chars"] > 0 and not (row.get("err") or "").startswith(("ERR_EVENT", "PARSE_ERR"))) else "none"
            emit_row("gate.jsonl", row); rows.append(row)
            log("S0.5 %s att=%d body=%s status=%s chars=%d events=%d via=%s err=%s" %
                (acct, att, body_label, row["status"], row["chars"], row["events"], row["via"], row["err"][:120]))
            if gate_ok(row):
                passed[acct] = row
                break
            if row["status"] == 429:
                time.sleep(3.0 + 2.0 * att + random.random())
                continue
            break
    return passed, rows


def body_probes(active):
    """Single-fire per body size ladder: locks the exact 10,000-token 400 boundary -> MAXB."""
    out = []
    for i, (lab, sz) in enumerate(PROBE_LADDER):
        acct = active[i % len(active)]["acct"]
        row = None
        for att in range(1, 3):
            row = fire_b(acct, lab, "BPROBE-%s-%d" % (lab, att), arm="BPROBE", lane=0, region="us-east-1")
            row["stage"] = "BPROBE"; row["attempt"] = att
            if row["status"] != 429:
                break
            time.sleep(5.0)
        emit_row("gate.jsonl", row)
        ok = (row["status"] == 200 and row["chars"] > 0)
        out.append({"label": lab, "chars": sz, "acct": acct, "status": row["status"],
                    "resp_chars": row["chars"], "err": row["err"][:400], "lat": row["lat"],
                    "accepted": ok})
        log("BPROBE %s size=%d acct=%s status=%s resp_chars=%d lat=%s accepted=%s err=%s" %
            (lab, sz, acct, row["status"], row["chars"], row["lat"], ok, row["err"][:160]))
        time.sleep(2.0)
    return out


def summarize_arm(label, size, t_end, n_active, extra=None):
    rows = [r for r in R.read_jsonl("fires_%s" % label)
            if r.get("phase") == "obs" and r.get("t_epoch", 0) <= t_end]
    n = len(rows)
    ok_rows = [r for r in rows if r["status"] == 200 and r["chars"] > 0]
    ok = len(ok_rows)
    n429 = sum(1 for r in rows if r["status"] == 429)
    nise = sum(1 for r in rows if r["status"] >= 500 or "InternalServer" in (r.get("err") or ""))
    n403 = sum(1 for r in rows if r["status"] == 403)
    nother = n - ok - n429 - nise - n403
    ts = [r["t_epoch"] for r in rows]
    span = (max(ts) - min(ts)) if len(ts) > 1 else 0.0
    chars = sum(r["chars"] for r in ok_rows)
    lats = [r["lat"] for r in ok_rows if isinstance(r.get("lat"), (int, float))]
    per_acct = {}
    for a in sorted({r["acct"] for r in rows}):
        ar = [r for r in rows if r["acct"] == a]
        aok = [r for r in ar if r["status"] == 200 and r["chars"] > 0]
        ats = [r["t_epoch"] for r in ar]
        asp = (max(ats) - min(ats)) if len(ats) > 1 else 0.0
        per_acct[a] = {"n": len(ar), "ok": len(aok),
                       "p429": round(sum(1 for r in ar if r["status"] == 429) / len(ar), 4) if ar else 0,
                       "attempts_per_s": round(len(ar) / asp, 3) if asp else 0,
                       "ok200_per_s": round(len(aok) / asp, 3) if asp else 0,
                       "chars_per_s": round(sum(r["chars"] for r in aok) / asp, 1) if asp else 0,
                       "chars_per_fire": round(sum(r["chars"] for r in aok) / len(aok), 1) if aok else 0}
    s = {"arm": label, "body_chars": size, "n_active_acct": n_active,
         "n": n, "ok200": ok, "n429": n429, "ise": nise, "n403": n403, "other": nother,
         "span": round(span, 1),
         "attempts_per_s": round(n / span, 3) if span else 0,
         "ok200_per_s": round(ok / span, 3) if span else 0,
         "chars_per_s": round(chars / span, 1) if span else 0,
         "chars_per_fire": round(chars / ok, 1) if ok else 0,
         "p429": round(n429 / n, 4) if n else 0,
         "p_ok": round(ok / n, 4) if n else 0,
         "lat_mean_ok": round(statistics.mean(lats), 3) if lats else None,
         "lat_p50_ok": round(statistics.median(lats), 3) if lats else None,
         "lat_p90_ok": round(sorted(lats)[int(0.9 * (len(lats) - 1))], 3) if lats else None,
         "inflight_est": round((ok / span) * statistics.mean(lats), 2) if lats and span else None,
         "per_acct": per_acct, "t_end_epoch": t_end}
    if extra:
        s.update(extra)
    log("ARM %s done %s" % (label, json.dumps({k: v for k, v in s.items() if k != "per_acct"})))
    return s


def run_arm(arm_id, body_label, active, regions, mult, lanes):
    size = len(BODIES[body_label])
    rate_cell = R0 * mult / len(regions)
    t_arm = time.time()
    t_ramp_end = t_arm + RAMP_S
    t_end = t_arm + RAMP_S + OBS_S
    buckets = {}
    for c in active:
        for reg in regions:
            buckets[(c["acct"], reg)] = Bucket(rate_cell)
    emit_row("stage_meta.jsonl", {"arm": arm_id, "body": body_label, "body_chars": size,
                                  "regions": regions, "mult": mult, "lanes": lanes,
                                  "rate_cell": round(rate_cell, 4), "t_start": R.iso(),
                                  "t0_epoch": round(t_arm, 3), "ramp_s": RAMP_S, "obs_s": OBS_S})

    def lane_loop(acct, reg, li):
        b = buckets[(acct, reg)]
        while time.time() < t_end and not R.STOP.is_set():
            if not b.acquire(t_end):
                break
            nonce = "%s-%s-%02d-%d" % (arm_id, reg[-3:], li % 100, int(time.time() * 1000) % 100000)
            row = fire_b(acct, body_label, nonce, arm=arm_id, lane=li, region=reg)
            row["phase"] = "ramp" if row["t_epoch"] < t_ramp_end else "obs"
            row["region"] = reg
            emit_row("fires_%s.jsonl" % arm_id, row)

    ths = []
    for c in active:
        for reg in regions:
            for li in range(lanes):
                ths.append(threading.Thread(target=lane_loop, args=(c["acct"], reg, li), daemon=True))
    for t in ths:
        t.start()
    dl = t_end - time.time()
    if dl > 0:
        time.sleep(min(dl, RAMP_S + OBS_S + 10))
    for t in ths:
        t.join(timeout=60)
    return summarize_arm(arm_id, size, t_end, len(active),
                         extra={"regions": regions, "mult": mult, "lanes": lanes,
                                "body_label": body_label,
                                "desc": "%dreg x%.2f body=%s(%d)" % (len(regions), mult, body_label, size)})


def aburst(active, body_label):
    """Final PoC: per acct 12 concurrent single-fires spread across the 8 regions with MAXB body."""
    size = len(BODIES[body_label])
    rows = []; lk = threading.Lock(); t0 = time.time()

    def one(acct, reg, i):
        row = fire_b(acct, body_label, "ABURST-%s-%s-%02d" % (acct[-4:], reg[-3:], i),
                     arm="ABURST-MAX", lane=i, region=reg)
        row["phase"] = "burst"; row["region"] = reg; row["stage"] = "ABURST"
        emit_row("fires_ABURST.jsonl", row)
        with lk:
            rows.append(row)

    ths = []
    for c in active:
        for i in range(12):
            reg = REGIONS8[i % len(REGIONS8)]
            ths.append(threading.Thread(target=one, args=(c["acct"], reg, i), daemon=True))
    for t in ths:
        t.start()
    for t in ths:
        t.join(timeout=240)
    span = time.time() - t0
    ok = [r for r in rows if r["status"] == 200 and r["chars"] > 0]
    per_acct = {}
    for a in sorted({r["acct"] for r in rows}):
        ar = [r for r in rows if r["acct"] == a]
        per_acct[a] = {"n": len(ar), "ok": sum(1 for r in ar if r["status"] == 200 and r["chars"] > 0),
                       "statuses": sorted({r["status"] for r in ar}),
                       "chars": sum(r["chars"] for r in ar)}
    s = {"arm": "ABURST-MAX", "body": body_label, "body_chars": size, "n": len(rows), "ok200": len(ok),
         "p_ok": round(len(ok) / len(rows), 4) if rows else 0,
         "chars_total": sum(r["chars"] for r in rows), "span": round(span, 2),
         "per_acct": per_acct,
         "rows": [{"acct": r["acct"], "region": r["region"], "status": r["status"], "chars": r["chars"],
                   "lat": r["lat"], "err": r["err"][:160], "reqid": r["reqid"]} for r in rows]}
    log("ABURST done %s" % json.dumps({k: v for k, v in s.items() if k != "rows"}))
    return s


def selftest():
    checks = []
    for lab, sz in [("B16", 16000)] + PROBE_LADDER:
        b = BODIES[lab]
        checks.append(("body_%s_len" % lab, len(b), sz, len(b) == sz))
    shas = {lab: sha12(BODIES[lab]) for lab, _ in [("B16", 0)] + PROBE_LADDER}
    checks.append(("body_sha_distinct", len(set(shas.values())), len(shas), len(set(shas.values())) == len(shas)))
    checks.append(("body_B16_sha8119a90a", shas["B16"], "8119a90a", shas["B16"].startswith("8119a90a")))
    fixture = {"optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "X" * 64}}}}]}
    c, ev, t, raw = parse_v(fixture)
    checks.append(("parse_v_nested", "chars=%d" % c, "64", c == 64))
    b = Bucket(2.0)
    t0 = time.time(); n = 0
    while time.time() - t0 < 0.75:
        if b.acquire(time.time() + 1):
            n += 1
    checks.append(("bucket_2rps_075s", n, "1-3", 1 <= n <= 3))
    import inspect
    sig = str(inspect.signature(fire_b))
    checks.append(("fire_b_region_param", "region" in sig, "True", "region" in sig))
    ok = all(x[3] for x in checks)
    for name, gotv, expv, good in checks:
        log("SELFTEST %s got=%s exp=%s %s" % (name, gotv, expv, "OK" if good else "FAIL"))
    return ok


def precreate_all(regions):
    import boto3
    from botocore.config import Config
    for acct in R.CREDS:
        for reg in regions:
            R.CLIENTS[(acct, reg)] = boto3.client(
                "bedrock-agent-runtime", region_name=reg,
                aws_access_key_id=R.CREDS[acct]["ak"], aws_secret_access_key=R.CREDS[acct]["sk"],
                config=Config(retries={"max_attempts": 0}, max_pool_connections=128,
                              connect_timeout=10, read_timeout=120))


def fire_main():
    if not selftest():
        log("FIRE_ABORT selftest failed")
        return 4
    creds = R.load_creds()
    log("creds n=%d" % len(creds))
    precreate_all(sorted(set(REGIONS8 + ["us-east-1"])))
    t0 = int(os.environ.get("MAXTHRU_SYNC_T0", "0") or 0)
    log("SYNC_T0=%d now=%.0f left=%.0f" % (t0, time.time(), t0 - time.time()))
    while True:
        left = t0 - time.time()
        if left <= 0:
            break
        time.sleep(min(left, 540))
    t_main = time.time()
    json.dump({"t_main_epoch": round(t_main, 1), "t_main_iso": R.iso(), "sync_t0": t0},
              open(os.path.join(OUT, "main_epoch.json"), "w"))

    # ---- S0 ----
    s0rows = []
    for c in creds:
        s0rows.append(s0_check(c["acct"])); time.sleep(0.2)
    n_s0 = sum(1 for r in s0rows if r.get("ok"))
    log("S0 ok=%d/%d" % (n_s0, len(s0rows)))
    if n_s0 < 2:
        json.dump({"verdict_hint": "S0_FAIL", "s0_ok": n_s0, "s0": s0rows},
                  open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
        log("FIRE_ABORT S0<2")
        return 5

    # ---- S0.5 (16K OP-200 gate) ----
    good = {c["acct"] for c in creds if any(r.get("acct") == c["acct"] and r.get("ok") for r in s0rows)}
    gate_creds = [c for c in creds if c["acct"] in good]
    passed, gate_rows = s05_gate(gate_creds, GATE_BODY)
    log("S0.5 passed=%d/%d" % (len(passed), len(gate_creds)))
    if len(passed) < 2:
        json.dump({"verdict_hint": "S05_GATE_FAIL", "s05_passed": len(passed), "n": len(gate_creds),
                   "gate": gate_rows}, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
        log("FIRE_ABORT S0.5<2")
        return 6
    active = [c for c in gate_creds if c["acct"] in passed]
    log("active accounts n=%d %s" % (len(active), [c["acct"] for c in active]))

    # ---- B1 body ceiling probes ----
    probes = body_probes(active)
    accepted = [p["label"] for p in probes if p["accepted"]]
    if accepted:
        maxb = accepted[-1]
    else:
        maxb = GATE_BODY
    maxb_lab_sz = dict([("B16", 16000)] + PROBE_LADDER)[maxb]
    log("probes accepted=%s MAXB=%s chars=%d" % (accepted, maxb, maxb_lab_sz))

    arms = []
    recon = {}

    # ---- L arms: MAXB x 8 regions x {1.0,1.5,2.0} x R0 ----
    for tag, mult in (("L1", 1.0), ("L15", 1.5), ("L2", 2.0)):
        if time.time() - t_main > TIME_BUDGET:
            log("TIME guard hit before %s" % tag); break
        log("ARM %s start MAXB=%s x 8reg x%.2f lanes=%d" % (tag, maxb, mult, LANES_L))
        s = run_arm(tag, maxb, active, REGIONS8, mult, LANES_L)
        arms.append(s)
        time.sleep(COOL_S)

    # ---- recon R1: 16K x 8 regions x 1.0 x R0, 6 lanes (REGIONSCALE A1 replica) ----
    if time.time() - t_main <= TIME_BUDGET:
        log("ARM R1 start 16K x 8reg x1.00 lanes=%d (REGIONSCALE A1 replica)" % LANES_R1)
        recon["R1"] = run_arm("R1", "B16", active, REGIONS8, 1.0, LANES_R1)
        time.sleep(COOL_S)
    else:
        log("TIME guard hit before R1")

    # ---- recon R2: 16K x us-east-1 x 2.0 x R0, 16 lanes (OPQUOTA B16 replica) ----
    if time.time() - t_main <= TIME_BUDGET:
        log("ARM R2 start 16K x 1reg x2.00 lanes=%d (OPQUOTA B16 replica)" % LANES_R2)
        recon["R2"] = run_arm("R2", "B16", active, ["us-east-1"], 2.0, LANES_R2)
        time.sleep(COOL_S)
    else:
        log("TIME guard hit before R2")

    # ---- ABURST-MAX (final PoC) ----
    time.sleep(15.0)
    burst = aburst(active, maxb)

    hint = {"ok_per_s_per_acct": {}, "chars_per_s_per_acct": {}, "chars_per_fire": {}, "p429": {},
            "attempts_per_s_per_acct": {}}
    for s in arms + list(recon.values()):
        na = max(s.get("n_active_acct") or 1, 1)
        a = s["arm"]
        hint["ok_per_s_per_acct"][a] = round(s["ok200_per_s"] / na, 3)
        hint["chars_per_s_per_acct"][a] = round(s["chars_per_s"] / na, 1)
        hint["chars_per_fire"][a] = s["chars_per_fire"]
        hint["p429"][a] = s["p429"]
        hint["attempts_per_s_per_acct"][a] = round(s["attempts_per_s"] / na, 3)

    final = {"tag": "MAXTHRU", "intent": 773952, "model": MODEL,
             "r0": R0, "ramp_s": RAMP_S, "obs_s": OBS_S, "cool_s": COOL_S,
             "lanes": {"L": LANES_L, "R1": LANES_R1, "R2": LANES_R2},
             "regions8": REGIONS8,
             "gate_body": GATE_BODY, "probe_ladder": PROBE_LADDER,
             "body_sha12": {lab: sha12(BODIES[lab]) for lab in ["B16"] + [p[0] for p in PROBE_LADDER]},
             "n_accounts": len(active), "accounts": [c["acct"] for c in active],
             "s0_ok": n_s0, "s05_passed": len(passed),
             "gate": [{"acct": r["acct"], "att": r.get("attempt"), "status": r["status"],
                       "chars": r["chars"], "events": r["events"], "via": r.get("via"),
                       "err": (r["err"] or "")[:160]} for r in gate_rows if r.get("stage") == "S0.5"],
             "probes": probes, "accepted_bodies": accepted,
             "maxb": {"label": maxb, "chars": maxb_lab_sz, "sha12": sha12(BODIES[maxb])},
             "arms": arms, "recon": recon, "aburst": burst,
             "discrimination_hint": hint,
             "fired_total": R.FIRED["n"],
             "t_main_epoch": round(t_main, 1), "t_end_epoch": round(time.time(), 1), "t_end_iso": R.iso()}
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    log("FINAL written: L arms=%d recon=%d aburst_ok=%d/%d fired=%d" %
        (len(arms), len(recon), burst["ok200"], burst["n"], R.FIRED["n"]))
    return 0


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
        log("PREFLIGHT probe_ladder=%s R0=%s lanesL=%s lanesR1=%s lanesR2=%s ramp=%s obs=%s cool=%s" %
            (PROBE_LADDER, R0, LANES_L, LANES_R1, LANES_R2, RAMP_S, OBS_S, COOL_S))
        if len(creds) < 2:
            log("PREFLIGHT_FAIL n_creds<2")
            return 2
        return 0
    if mode == "fire":
        return fire_main()
    log("unknown mode " + mode)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "selftest"))
