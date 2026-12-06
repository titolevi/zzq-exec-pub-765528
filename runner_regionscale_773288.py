#!/usr/bin/env python3
"""REGIONSCALE runner (intent 773288). Execution point: GitHub Actions runner only.
2D quota-structure experiment on ONE key: per-account offered rate x parallel-region count.
Arms (fixed token buckets, NO adaptive region/cell rate control -> controlled offered rate):
  A1 8reg x1.0 lanes6 | A2 1reg x1.0 lanes12 | A3 4reg x1.0 lanes6
  A4 1reg x2.0 lanes24 | A5 1reg x4.0 lanes48 | A6 8reg x2.0 lanes6
Plus ABURST: per account, 12 truly-concurrent requests spread over 8 regions (single-key PoC).
S0 STS exact-account + S0.5 OP-200 gate (chars>0 via textPrompt). All invoke here; platform side zero AWS.
"""
import json, os, re, sys, time, random, threading

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_fleetcompfix_768478 as R

OUT = os.environ.get("REGIONSCALE_OUT") or os.path.join(HERE, "out_regionscale_773288")
os.makedirs(OUT, exist_ok=True)
R.OUT_DIR = OUT
R.SECRET_ENV = "REGIONSCALE_KEYS"
R.CAP = 200000

MODEL = "anthropic.claude-opus-5-5"
REGIONS8 = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
            "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
REGIONS4 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
R0 = float(os.environ.get("REGIONSCALE_R0", "2.97"))
RAMP_S = float(os.environ.get("REGIONSCALE_RAMP", "60"))
OBS_S = float(os.environ.get("REGIONSCALE_OBS", "240"))
COOL_S = float(os.environ.get("REGIONSCALE_COOL", "45"))
ARMS = [
    {"id": "A1", "desc": "8reg x1.0", "regions": REGIONS8, "mult": 1.0, "lanes": 6},
    {"id": "A2", "desc": "1reg x1.0", "regions": ["us-east-1"], "mult": 1.0, "lanes": 12},
    {"id": "A3", "desc": "4reg x1.0", "regions": REGIONS4, "mult": 1.0, "lanes": 6},
    {"id": "A4", "desc": "1reg x2.0", "regions": ["us-east-1"], "mult": 2.0, "lanes": 24},
    {"id": "A6", "desc": "8reg x2.0", "regions": REGIONS8, "mult": 2.0, "lanes": 6},
    {"id": "A5", "desc": "1reg x4.0", "regions": ["us-east-1"], "mult": 4.0, "lanes": 48},
]
OPEN_DELAY = float(os.environ.get("REGIONSCALE_OPEN_DELAY", "2.2"))  # D6 gate jitter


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


def fire_v(acct, region, model, nonce, arm="", lane=0):
    t_call = R.now()
    row = {"ts": R.iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "model": model, "nonce": nonce, "status": 0, "chars": 0, "events": 0,
           "lat": None, "err": "", "reqid": "", "head": "", "tail": "", "raw_head": "",
           "body_sha": R.BODY_SHA256[:12], "via": "none", "arm": arm, "lane": int(lane)}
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


# ---------- S0 / S0.5 ----------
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


def s05_gate(creds):
    t_gate0 = time.time()
    passed = {}
    rows = []
    for i, c in enumerate(creds):
        target = t_gate0 + OPEN_DELAY * i + random.uniform(0.0, 0.6)
        while time.time() < target:
            time.sleep(0.05)
        acct = c["acct"]
        for att in range(1, 4):
            row = fire_v(acct, "us-east-1", MODEL, "GATE-%s-%d" % (acct[-4:], att), arm="S0.5", lane=0)
            row["stage"] = "S0.5"; row["attempt"] = att
            emit_row("gate.jsonl", row); rows.append(row)
            log("S0.5 %s att=%d status=%s chars=%d events=%d via=%s err=%s" %
                (acct, att, row["status"], row["chars"], row["events"], row["via"], row["err"][:120]))
            if row["status"] == 200 and row["chars"] > 0 and row["via"] == "textPrompt":
                passed[acct] = row
                break
            if row["status"] == 429:
                time.sleep(3.0 + 2.0 * att + random.random())
                continue
            break
    return passed, rows


# ---------- burst (single-key cross-region concurrency PoC) ----------
def run_burst(creds):
    plan = list(REGIONS8)
    plan += ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]  # 12 total
    out = {}
    for c in creds:
        acct = c["acct"]
        barrier = threading.Barrier(len(plan))
        rows = []
        lock = threading.Lock()

        def one(reg, i):
            try:
                barrier.wait(timeout=15)
            except Exception:
                pass
            row = fire_v(acct, reg, MODEL, "BURST-%s-%02d" % (acct[-4:], i), arm="ABURST", lane=i)
            row["stage"] = "ABURST"
            with lock:
                rows.append(row)

        ths = [threading.Thread(target=one, args=(reg, i), daemon=True) for i, reg in enumerate(plan)]
        for t in ths:
            t.start()
        for t in ths:
            t.join(timeout=60)
        rows.sort(key=lambda r: (r["t_epoch"], r["region"]))
        for r in rows:
            emit_row("burst.jsonl", r)
        nok = sum(1 for r in rows if r["status"] == 200 and r["chars"] > 0)
        out[acct] = {"n": len(rows), "ok200": nok,
                     "statuses": [r["status"] for r in rows],
                     "regions": [r["region"] for r in rows]}
        log("ABURST %s ok=%d/%d statuses=%s" % (acct, nok, len(rows), [r["status"] for r in rows]))
        time.sleep(2.0)
    return out


# ---------- arms ----------
def run_arm(arm, creds):
    t_arm = time.time()
    t_ramp_end = t_arm + RAMP_S
    t_end = t_arm + RAMP_S + OBS_S
    k = len(arm["regions"])
    rate = R0 * arm["mult"] / k
    buckets = {}
    for c in creds:
        for reg in arm["regions"]:
            buckets[(c["acct"], reg)] = Bucket(rate)

    def lane_loop(acct, reg, li):
        b = buckets[(acct, reg)]
        while time.time() < t_end and not R.STOP.is_set():
            if not b.acquire(t_end):
                break
            nonce = "%s-%s-%02d-%d" % (arm["id"], reg[-3:], li % 100, int(time.time() * 1000) % 100000)
            row = fire_v(acct, reg, MODEL, nonce, arm=arm["id"], lane=li)
            row["phase"] = "ramp" if row["t_epoch"] < t_ramp_end else "obs"
            emit_row("fires_%s.jsonl" % arm["id"], row)

    ths = []
    for c in creds:
        for reg in arm["regions"]:
            for li in range(arm["lanes"]):
                ths.append(threading.Thread(target=lane_loop, args=(c["acct"], reg, li), daemon=True))
    for t in ths:
        t.start()
    dl = t_end - time.time()
    if dl > 0:
        time.sleep(min(dl, OBS_S + RAMP_S + 10))
    for t in ths:
        t.join(timeout=30)
    obs = [r for r in R.read_jsonl("fires_%s" % arm["id"]) if r.get("phase") == "obs"]
    n = len(obs)
    ok = sum(1 for r in obs if r["status"] == 200 and r["chars"] > 0)
    n429 = sum(1 for r in obs if r["status"] == 429)
    nise = sum(1 for r in obs if r["status"] >= 500 or "InternalServer" in (r.get("err") or ""))
    other = n - ok - n429 - nise
    ts = [r["t_epoch"] for r in obs]
    span = (max(ts) - min(ts)) if len(ts) > 1 else 0.0
    summ = {"arm": arm["id"], "desc": arm["desc"], "k_regions": k, "mult": arm["mult"],
            "lanes": arm["lanes"], "per_cell_rate": rate, "per_acct_offered": R0 * arm["mult"],
            "n": n, "ok200": ok, "n429": n429, "ise": nise, "other": other,
            "span": round(span, 1),
            "attempts_per_s": round(n / span, 3) if span else 0,
            "ok200_per_s": round(ok / span, 3) if span else 0,
            "p429": round(n429 / n, 4) if n else 0,
            "p_ok": round(ok / n, 4) if n else 0,
            "p_ise": round(nise / n, 4) if n else 0}
    log("ARM %s done %s" % (arm["id"], json.dumps(summ)))
    return summ


# ---------- selftest ----------
def selftest():
    checks = []
    body = R.build_prompt()
    import hashlib
    got = hashlib.sha256(body.encode()).hexdigest()[:12]
    checks.append(("body_sha12", got, R.BODY_SHA256[:12], got == R.BODY_SHA256[:12]))
    fixture = {"optimizedPrompt": [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "X" * 64}}}}]}
    c, ev, t, raw, via = parse_v(fixture)
    checks.append(("parse_v_nested", "chars=%d via=%s" % (c, via), "64/textPrompt", c == 64 and via == "textPrompt"))
    # D1 negative: old chain (ev.textPrompt) must fail on the real nested fixture
    old_ok = False
    for e in fixture["optimizedPrompt"]:
        st = (e.get("textPrompt") or {}).get("text") if isinstance(e, dict) else None
        if st:
            old_ok = True
    checks.append(("d1_negative_old_chain", old_ok, "False", old_ok is False))
    b = Bucket(2.0)
    t0 = time.time()
    n = 0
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
        ok = selftest()
        return 0 if ok else 3
    if mode == "preflight":
        raw = os.environ.get(R.SECRET_ENV, "")
        if not raw:
            log("PREFLIGHT_FAIL missing %s" % R.SECRET_ENV)
            return 2
        d = json.loads(raw)
        creds = d.get("creds") or []
        log("PREFLIGHT tag=%s intent=%s n_creds=%d" % (d.get("tag"), d.get("intent"), len(creds)))
        log("PREFLIGHT body_sha12=%s R0=%s ramp=%s obs=%s cool=%s arms=%s" %
            (R.BODY_SHA256[:12], R0, RAMP_S, OBS_S, COOL_S, [a["id"] for a in ARMS]))
        if len(creds) < 4:
            log("PREFLIGHT_FAIL n_creds<4")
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
                              connect_timeout=10, read_timeout=90))


def fire_main():
    if not selftest():
        log("FIRE_ABORT selftest failed")
        return 4
    creds = R.load_creds()
    log("creds n=%d" % len(creds))
    precreate_all(sorted(set(REGIONS8 + ["us-east-2"])))
    t0 = int(os.environ.get("REGIONSCALE_SYNC_T0", "0"))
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
        r = s0_check(c["acct"])
        s0rows.append(r)
        time.sleep(0.2)
    n_s0 = sum(1 for r in s0rows if r.get("ok"))
    log("S0 ok=%d/%d" % (n_s0, len(s0rows)))
    if n_s0 < 4:
        json.dump({"verdict_hint": "S0_FAIL", "s0_ok": n_s0, "n": len(s0rows)},
                  open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
        log("FIRE_ABORT S0<4")
        return 5

    # S0.5
    good = {c["acct"] for c in creds if any(r.get("acct") == c["acct"] and r.get("ok") for r in s0rows)}
    gate_creds = [c for c in creds if c["acct"] in good]
    passed, gate_rows = s05_gate(gate_creds)
    log("S0.5 passed=%d/%d" % (len(passed), len(gate_creds)))
    if len(passed) < 4:
        json.dump({"verdict_hint": "S05_GATE_FAIL", "s05_passed": len(passed), "n": len(gate_creds),
                   "gate": gate_rows}, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
        log("FIRE_ABORT S0.5<4")
        return 6
    active = [c for c in gate_creds if c["acct"] in passed]
    log("active accounts n=%d" % len(active))

    # Burst PoC
    burst = run_burst(active)

    # Arms
    arm_summaries = []
    for arm in ARMS:
        log("ARM %s start %s" % (arm["id"], arm["desc"]))
        s = run_arm(arm, active)
        arm_summaries.append(s)
        time.sleep(COOL_S)

    final = {"tag": "REGIONSCALE", "intent": 773288, "r0": R0, "ramp_s": RAMP_S, "obs_s": OBS_S,
             "cool_s": COOL_S, "regions8": REGIONS8, "regions4": REGIONS4,
             "body_sha12": R.BODY_SHA256[:12], "model": MODEL,
             "n_accounts": len(active), "accounts": [c["acct"] for c in active],
             "s0_ok": n_s0, "s05_passed": len(passed), "burst": burst,
             "arms": arm_summaries, "fired_total": R.FIRED["n"],
             "t_main_epoch": round(t_main, 1), "t_end_epoch": round(time.time(), 1),
             "t_end_iso": R.iso()}
    json.dump(final, open(os.path.join(OUT, "FINAL.json"), "w"), indent=1)
    log("FINAL written: arms=%d fired=%d" % (len(arm_summaries), R.FIRED["n"]))
    return 0


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    sys.exit(main(mode))
