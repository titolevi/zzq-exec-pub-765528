#!/usr/bin/env python3
"""OPQUOTA runner (intent 773793). Execution point: GitHub Actions runner only.
OP (bedrock-agent-runtime OptimizePrompt) quota-wall STRUCTURE discrimination:
fixed us-east-1, fixed offered 2.0 x R0 (16 lanes/account, R0=2.97/s/acct measured in REGIONSCALE),
body ladder 4K/16K/48K/96K/160K EN. Records ok/s, 429%, textPrompt chars, chars/fire, latency.
  RPM wall  -> ok/s flat across body sizes, chars/fire scales with body (body size = throughput multiplier)
  TPM wall  -> ok/s inversely ~ body tokens, chars/s ~ flat (TPM ceiling)
  MIXED     -> neither; concurrency signature noted via Little's law inflight estimate.
Also records body ceiling (400/413 probe boundary). Optional stage2: 8 regions x best body x1.0/x2.0.
S0 STS exact-account + S0.5 OP-200 gate (chars>0 via textPrompt). All invoke here; platform side zero AWS.
"""
import json, os, re, sys, time, random, threading, statistics
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_opquota_base_773793 as R

OUT = os.environ.get("OPQUOTA_OUT") or os.path.join(HERE, "out_opquota_773793")
os.makedirs(OUT, exist_ok=True)
R.OUT_DIR = OUT
R.SECRET_ENV = "OPQUOTA_KEYS"
R.CAP = 200000

MODEL = "anthropic.claude-opus-5-5"
REGIONS8 = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
            "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
R0 = float(os.environ.get("OPQUOTA_R0", "2.97"))
MULT = float(os.environ.get("OPQUOTA_MULT", "2.0"))
LANES = int(os.environ.get("OPQUOTA_LANES", "16"))
RAMP_S = float(os.environ.get("OPQUOTA_RAMP", "20"))
OBS_S = float(os.environ.get("OPQUOTA_OBS", "160"))
COOL_S = float(os.environ.get("OPQUOTA_COOL", "25"))
GATE_BODY = "B16"
BODY_LADDER = [("B4", 4000), ("B16", 16000), ("B48", 48000), ("B96", 96000), ("B160", 160000)]
BODIES = {lab: R.build_prompt(sz) for lab, sz in BODY_LADDER}
STAGE2_ENABLE = os.environ.get("OPQUOTA_STAGE2", "1") == "1"


def log(msg):
    line = "[%s] %s" % (time.strftime("%H:%M:%SZ", time.gmtime()), msg)
    print(line, flush=True)
    try:
        with open(os.path.join(OUT, "trace.txt"), "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def sha12(s):
    import hashlib
    return hashlib.sha256(s.encode() if isinstance(s, str) else s).hexdigest()[:12]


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


def fire_b(acct, body_label, nonce, arm="", lane=0):
    body = BODIES[body_label]
    region = "us-east-1"
    t_call = R.now()
    row = {"ts": R.iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "model": MODEL, "nonce": nonce, "status": 0, "chars": 0, "events": 0,
           "lat": None, "err": "", "reqid": "", "head": "", "tail": "", "raw_head": "",
           "body_label": body_label, "body_chars": len(body), "body_sha": sha12(body)[:12],
           "via": "none", "arm": arm, "lane": int(lane)}
    try:
        cl = R.mk_client(acct, region)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": body}}, targetModelId=MODEL)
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


def emit_row(path, row):
    R.emit(path, row)


# ---------- token bucket ----------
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


# ---------- S0 / S0.5 / body probes ----------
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
    return row["status"] == 200 and row["chars"] > 0 and row["via"] == "textPrompt"


def s05_gate(creds, body_label=None):
    body_label = body_label or GATE_BODY
    passed = {}
    rows = []
    for i, c in enumerate(creds):
        target = time.time() + 2.2 * i + random.uniform(0.0, 0.6)
        while time.time() < target:
            time.sleep(0.05)
        acct = c["acct"]
        for att in range(1, 4):
            row = fire_b(acct, body_label, "GATE-%s-%d" % (acct[-4:], att), arm="S0.5", lane=0)
            row["stage"] = "S0.5"; row["attempt"] = att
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
    """Single-fire per body size: establishes accepted body ceiling (400/413 boundary)."""
    out = []
    for i, (lab, sz) in enumerate(BODY_LADDER):
        acct = active[i % len(active)]["acct"]
        row = None
        for att in range(1, 3):
            row = fire_b(acct, lab, "BPROBE-%s-%d" % (lab, att), arm="BPROBE", lane=0)
            row["stage"] = "BPROBE"; row["attempt"] = att
            if row["status"] != 429:
                break
            time.sleep(5.0)
        emit_row("gate.jsonl", row)
        ok = (row["status"] == 200 and row["chars"] > 0)
        out.append({"label": lab, "chars": sz, "acct": acct, "status": row["status"],
                    "resp_chars": row["chars"], "via": row["via"], "err": row["err"][:200],
                    "lat": row["lat"], "accepted": ok})
        log("BPROBE %s size=%d acct=%s status=%s resp_chars=%d via=%s lat=%s err=%s" %
            (lab, sz, acct, row["status"], row["chars"], row["via"], row["lat"], row["err"][:120]))
        time.sleep(2.0)
    return out


# ---------- arms ----------
def summarize_arm(label, size, t_end, n_active):
    rows = [r for r in R.read_jsonl("fires_%s" % label)
            if r.get("phase") == "obs" and r.get("t_epoch", 0) <= t_end]
    n = len(rows)
    ok_rows = [r for r in rows if r["status"] == 200 and r["chars"] > 0]
    ok = len(ok_rows)
    n429 = sum(1 for r in rows if r["status"] == 429)
    nise = sum(1 for r in rows if r["status"] >= 500 or "InternalServer" in (r.get("err") or ""))
    nother = n - ok - n429 - nise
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
                       "chars_per_s": round(sum(r["chars"] for r in aok) / asp, 1) if asp else 0}
    s = {"arm": label, "body_chars": size, "n_active_acct": n_active,
         "n": n, "ok200": ok, "n429": n429, "ise": nise, "other": nother,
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
    log("ARM %s done %s" % (label, json.dumps({k: v for k, v in s.items() if k != "per_acct"})))
    return s


def run_arm(label, size, active, regions, mult, lanes, name=None):
    name = name or label
    arm_id = name
    rate_cell = R0 * mult / len(regions)
    t_arm = time.time()
    t_ramp_end = t_arm + RAMP_S
    t_end = t_arm + RAMP_S + OBS_S
    buckets = {}
    for c in active:
        for reg in regions:
            buckets[(c["acct"], reg)] = Bucket(rate_cell)

    def lane_loop(acct, reg, li):
        b = buckets[(acct, reg)]
        while time.time() < t_end and not R.STOP.is_set():
            if not b.acquire(t_end):
                break
            nonce = "%s-%s-%02d-%d" % (arm_id, reg[-3:], li % 100, int(time.time() * 1000) % 100000)
            row = fire_b(acct, label, nonce, arm=arm_id, lane=li)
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
    s = summarize_arm(arm_id, size, t_end, len(active))
    s["regions"] = regions; s["mult"] = mult; s["lanes"] = lanes
    s["desc"] = "%dreg x%.1f body=%d" % (len(regions), mult, size)
    return s


# ---------- selftest ----------
def selftest():
    checks = []
    import hashlib
    for lab, sz in BODY_LADDER:
        b = BODIES[lab]
        checks.append(("body_%s_len" % lab, len(b), sz, len(b) == sz))
    if len({sha12(BODIES[l]) for l, _ in BODY_LADDER}) != len(BODY_LADDER):
        checks.append(("body_sha_distinct", "dup", "distinct", False))
    else:
        checks.append(("body_sha_distinct", "distinct", "distinct", True))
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


# ---------- main ----------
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
        log("PREFLIGHT bodies=%s R0=%s mult=%s lanes=%s ramp=%s obs=%s stage2=%s" %
            (BODY_LADDER, R0, MULT, LANES, RAMP_S, OBS_S, STAGE2_ENABLE))
        if len(creds) < 2:
            log("PREFLIGHT_FAIL n_creds<2")
            return 2
        return 0
    if mode == "fire":
        return fire_main()
    log("unknown mode " + mode)
    return 2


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
    t0 = int(os.environ.get("OPQUOTA_SYNC_T0", "0"))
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

    # S0
    s0rows = []
    for c in creds:
        r = s0_check(c["acct"]); s0rows.append(r)
        time.sleep(0.2)
    n_s0 = sum(1 for r in s0rows if r.get("ok"))
    log("S0 ok=%d/%d" % (n_s0, len(s0rows)))
    if n_s0 < 2:
        json.dump({"verdict_hint": "S0_FAIL", "s0_ok": n_s0, "n": len(s0rows)},
                  open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
        log("FIRE_ABORT S0<2")
        return 5

    # S0.5 (16K gate)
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

    # body ceiling probes
    probes = body_probes(active)
    accepted = [p["label"] for p in probes if p["accepted"]]
    log("body probes accepted=%s" % accepted)

    # body ladder arms (single region, fixed offered 2.0xR0, 16 lanes/acct)
    arm_summaries = []
    for lab, sz in BODY_LADDER:
        if lab not in accepted:
            log("ARM %s skipped (probe rejected)" % lab)
            continue
        log("ARM %s start body=%d size=%d single-region x%.1f lanes=%d" % (lab, sz, sz, MULT, LANES))
        s = run_arm(lab, sz, active, ["us-east-1"], MULT, LANES)
        arm_summaries.append(s)
        time.sleep(COOL_S)

    # discrimination hint (judge recomputes offline)
    hint = {"ok_per_s_per_acct": {}, "chars_per_s_per_acct": {}, "chars_per_fire": {}}
    for s in arm_summaries:
        na = max(s["n_active_acct"], 1)
        hint["ok_per_s_per_acct"][s["arm"]] = round(s["ok200_per_s"] / na, 3)
        hint["chars_per_s_per_acct"][s["arm"]] = round(s["chars_per_s"] / na, 1)
        hint["chars_per_fire"][s["arm"]] = s["chars_per_fire"]

    # optional stage2: 8 regions x best body x1.0 / x2.0 (fanout stacking with body multiplier)
    stage2 = []
    if STAGE2_ENABLE and len(accepted) >= 2:
        best = accepted[-1]
        best_sz = dict(BODY_LADDER)[best]
        elapsed = time.time() - t_main
        if elapsed < 2100 and best != "B4":
            for tag, mult in (("F1", 1.0), ("F2", 2.0)):
                if time.time() - t_main > 2700:
                    log("STAGE2 time guard hit before %s" % tag)
                    break
                nm = "S2%s_%s" % (tag, best)
                log("STAGE2 %s start 8reg x%.1f body=%s size=%d lanes=6" % (tag, mult, best, best_sz))
                s = run_arm(best, best_sz, active, REGIONS8, mult, 6, name=nm)
                s["arm"] = nm; s["stage"] = "STAGE2"
                stage2.append(s)
                time.sleep(COOL_S)
        else:
            log("STAGE2 skipped elapsed=%.0f best=%s" % (elapsed, best))

    final = {"tag": "OPQUOTA", "intent": 773793, "model": MODEL, "region": "us-east-1",
             "r0": R0, "mult": MULT, "lanes": LANES, "ramp_s": RAMP_S, "obs_s": OBS_S, "cool_s": COOL_S,
             "body_ladder": BODY_LADDER,
             "body_sha12": {lab: sha12(BODIES[lab]) for lab, _ in BODY_LADDER},
             "n_accounts": len(active), "accounts": [c["acct"] for c in active],
             "s0_ok": n_s0, "s05_passed": len(passed),
             "gate": [{"acct": r["acct"], "att": r.get("attempt"), "status": r["status"],
                       "chars": r["chars"], "via": r["via"], "err": r["err"][:120]}
                      for r in gate_rows if r.get("stage") == "S0.5"],
             "probes": probes, "accepted_bodies": accepted,
             "arms": arm_summaries, "stage2": stage2, "discrimination_hint": hint,
             "fired_total": R.FIRED["n"],
             "t_main_epoch": round(t_main, 1), "t_end_epoch": round(time.time(), 1), "t_end_iso": R.iso()}
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    log("FINAL written: arms=%d stage2=%d fired=%d" % (len(arm_summaries), len(stage2), R.FIRED["n"]))
    return 0


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    sys.exit(main(mode))
