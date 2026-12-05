#!/usr/bin/env python3
"""FLEETCOMPOSITEFIX-1 runner (intent 768478): N accts x R regions x M models on ONE GH runner.
Stages S0 / S0.5 / S1 / S2 / S3. Outputs under $FLEETCOMPFIX_OUT (default out_fleetcompfix).
Parser = FIXED EventStream chain (resp['optimizedPrompt'] -> optimizedPromptEvent.optimizedPrompt.textPrompt.text
+ longest-string fallback + raw error-event capture; D1 negative regression in selftest)."""
import json, os, re, sys, time, random, threading, hashlib
from datetime import datetime, timezone

TAG = "FLEETCOMPFIX"
INTENT = 768478
SECRET_ENV = "FLEETCOMPFIX_KEYS"
OUT_DIR = os.environ.get("FLEETCOMPFIX_OUT") or "out_fleetcompfix"
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
REPO = "titolevi/zzq-exec-pub-765528"
BRANCH = "fleetcompfix/768478"
WF = "fleetcompfix_768478.yml"

MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS4 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
CAP = 90000
STAGE_WALL = {"S1": 180, "S2": 180, "S3": 180}
MAX_ACCTS = 8
LANES_PER_ACCT_S1 = 4
LANES_PER_ACCT_S2 = 8

# priority order per intent; (acct, ak_sha12, sk_sha12)
ROSTER = [
    ("345594602684", "8fabca8f7890", "1de6426dd705"),
    ("082800947193", "ea1bb1e45ba5", "3cd2ff43f937"),
    ("984050800834", "73a856ec16c5", "5baed4799bff"),
    ("078383102047", "ec5d997729a9", "607f67e1973a"),
    ("862351449519", "645f3357bf9d", "3c2aad54707b"),
    ("714834357022", "ee261395fb4d", "c12ebd8de432"),
    ("654654426398", "2c8e701cbf45", "8989a5bdd347"),
    ("269142115505", "bf9612aa11ce", "bcac24ded98a"),
    ("067152886075", "61f75c2ab269", "00b18bae7d1c"),
]

LOCK = threading.Lock()
FIRED = {"n": 0}
CREDS = {}
CLIENTS = {}
STOP = threading.Event()
FIRE_START = [0.0]


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts or now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha256_hex(s):
    return hashlib.sha256(s.encode() if isinstance(s, str) else s).hexdigest()


def s12(s):
    return sha256_hex(s)[:12]


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt(BODY_SIZE)


def emit(path, obj):
    p = os.path.join(OUT_DIR, path)
    d = os.path.dirname(p)
    if d:
        os.makedirs(d, exist_ok=True)
    with LOCK:
        with open(p, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def _norm_stage(name):
    """Normalize a stage name: accept 'X', 'fires_X', 'fires_X.jsonl' or 'X.jsonl'.
    All collapse to 'X'. Fixes the fires_fires_ double-prefix defect (CELLREFILL i770599)."""
    name = (name or "").strip()
    if name.endswith(".jsonl"):
        name = name[:-6]
    while name.startswith("fires_"):
        name = name[len("fires_"):]
    return name


def read_jsonl(name):
    p = os.path.join(OUT_DIR, "fires_%s.jsonl" % _norm_stage(name))
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p, encoding="utf-8", errors="replace"):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing env " + SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    if not creds:
        raise SystemExit("empty creds in " + SECRET_ENV)
    for c in creds:
        CREDS[c["acct"]] = {"ak": c["ak"], "sk": c["sk"]}
    return creds


def precreate_clients():
    import boto3
    from botocore.config import Config
    for acct in CREDS:
        for reg in REGIONS4:
            CLIENTS[(acct, reg)] = boto3.client(
                "bedrock-agent-runtime", region_name=reg,
                aws_access_key_id=CREDS[acct]["ak"], aws_secret_access_key=CREDS[acct]["sk"],
                config=Config(retries={"max_attempts": 0}, max_pool_connections=128,
                              connect_timeout=10, read_timeout=90))


def mk_client(acct, region):
    key = (acct, region)
    c = CLIENTS.get(key)
    if c is not None:
        return c
    import boto3
    from botocore.config import Config
    c = boto3.client("bedrock-agent-runtime", region_name=region,
                     aws_access_key_id=CREDS[acct]["ak"], aws_secret_access_key=CREDS[acct]["sk"],
                     config=Config(retries={"max_attempts": 0}, max_pool_connections=128,
                                   connect_timeout=10, read_timeout=90))
    CLIENTS[key] = c
    return c


def _iter_stream(stream):
    """Iterate an EventStream / list / {'Events': [...]} / generator uniformly."""
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            for e in evs:
                yield e
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        for e in stream:
            yield e
        return
    for e in stream:
        yield e


def _longest_str(o, best=[None]):
    best[0] = None
    def walk(v):
        if isinstance(v, str):
            if best[0] is None or len(v) > len(best[0]):
                best[0] = v
        elif isinstance(v, dict):
            for vv in v.values():
                walk(vv)
        elif isinstance(v, (list, tuple, set)):
            for vv in v:
                walk(vv)
    walk(o)
    return best[0]


class OpStreamErr(Exception):
    def __init__(self, msg, raw, chars=0, events=0):
        super().__init__(msg)
        self.raw = raw
        self.chars = chars
        self.events = events


def parse_op_stream(resp):
    """Parse OptimizePrompt EventStream -> (chars, events, text, raw_head).
    FIXED chain (D1): resp['optimizedPrompt'] EventStream -> optimizedPromptEvent ->
    optimizedPrompt.textPrompt.text  (the old code missed the optimizedPrompt layer => chars=0).
    Plus longest-string fallback (>=20 chars) and raw first-events capture for device debugging."""
    chars = 0
    events = 0
    parts = []
    raws = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            events += 1
            if not isinstance(ev, dict):
                if len(raws) < 4:
                    raws.append(repr(ev)[:600])
                continue
            if len(raws) < 4:
                raws.append(repr(ev)[:600])
            keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
            errkeys = [k for k in keys
                       if k.endswith("Exception") or k.endswith("exception")]
            if errkeys:
                raise OpStreamErr("err_event:" + ",".join(errkeys),
                                  "".join(raws)[:2000], chars, events)
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
                t = tp.get("text")
                if isinstance(t, str) and t:
                    chars += len(t)
                    parts.append(t)
                    continue
            t2 = _longest_str(ev)
            if isinstance(t2, str) and len(t2) >= 20:
                chars += len(t2)
                parts.append(t2)
    except OpStreamErr:
        raise
    text = "".join(parts)
    return chars, events, text, "".join(raws)[:2000]


def fire_one(acct, region, model, nonce):
    t_call = now()
    row = {"ts": iso(), "t_epoch": round(t_call, 3), "acct": acct, "region": region,
           "model": model, "nonce": nonce, "status": 0, "chars": 0, "events": 0,
           "lat": None, "err": "", "reqid": "", "head": "", "tail": "", "raw_head": "",
           "body_sha": BODY_SHA256[:12]}
    try:
        cl = mk_client(acct, region)
        resp = cl.optimize_prompt(input={"textPrompt": {"text": BODY}}, targetModelId=model)
        row["reqid"] = (resp.get("ResponseMetadata") or {}).get("RequestId", "")
        row["lat"] = round(now() - t_call, 3)
        chars, events, text, raw = parse_op_stream(resp)
        row["chars"] = chars
        row["events"] = events
        row["status"] = 200
        row["head"] = text[:80]
        row["tail"] = text[-80:]
        row["raw_head"] = raw[:2000] if chars == 0 else ""
    except Exception as e:
        row["lat"] = round(now() - t_call, 3)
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
        elif isinstance(e, OpStreamErr):
            row["status"] = 200
            row["chars"] = e.chars
            row["events"] = e.events
            row["err"] = str(e)[:400]
            row["raw_head"] = (e.raw or "")[:2000]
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
    with LOCK:
        FIRED["n"] += 1
        if FIRED["n"] > CAP:
            STOP.set()
    return row


def s0(acct):
    import boto3
    from botocore.config import Config
    row = {"ts": iso(), "stage": "S0", "acct": acct, "status": 0, "err": "", "ok": False}
    try:
        sts = boto3.client("sts", region_name="us-east-1",
                           aws_access_key_id=CREDS[acct]["ak"],
                           aws_secret_access_key=CREDS[acct]["sk"],
                           config=Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=30))
        r = sts.get_caller_identity()
        row["status"] = 200
        row["account"] = r.get("Account")
        row["arn"] = r.get("Arn")
        row["userid"] = r.get("UserId")
        row["ok"] = (r.get("Account") == acct)
    except Exception as e:
        row["err"] = str(e)[:400]
        row["ok"] = False
    return row


def s05(acct):
    r = fire_one(acct, "us-east-1", MODEL_OPUS, "S05-%s-%04x" % (acct, random.randrange(65536)))
    r["stage"] = "S0_5"
    r["model_tag"] = "opus"
    emit("fires_S0_5.jsonl", r)
    return r


def lane_worker(stage, acct, region, model, wall_s, stagger_s):
    if stagger_s:
        time.sleep(random.uniform(0, stagger_s))
    mtag = model.split(".")[-1]
    while not STOP.is_set():
        if now() - stage["t_start"] >= wall_s:
            break
        nonce = "%s-%s-%s-%04x" % (stage["name"], acct, region, random.randrange(65536))
        row = fire_one(acct, region, model, nonce)
        row["stage"] = stage["name"]
        row["lane"] = "%s|%s|%s" % (acct, region, mtag)
        emit("fires_%s.jsonl" % stage["name"], row)
        st = row["status"]
        if st == 200 and row["chars"] > 0:
            time.sleep(0.05)
        elif st == 429:
            time.sleep(random.uniform(0.5, 1.0))
        elif st == 0:
            time.sleep(random.uniform(0.8, 1.5))
        else:
            time.sleep(random.uniform(0.4, 0.8))


def run_stage(name, plan, wall_s):
    stage = {"name": name, "t_start": now(), "lanes": len(plan), "wall_s": wall_s}
    threads = []
    for i, (acct, reg, model) in enumerate(plan):
        t = threading.Thread(target=lane_worker,
                             args=(stage, acct, reg, model, wall_s, min(3.0, wall_s * 0.02)),
                             name="%s-%d" % (name, i), daemon=True)
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=wall_s + 90)
    stage["t_end"] = now()
    stage["span"] = round(stage["t_end"] - stage["t_start"], 1)
    emit("stage_meta.jsonl", {k: stage[k] for k in ("name", "lanes", "wall_s", "t_start", "t_end", "span")})
    print("STAGE_DONE %s lanes=%d span=%.1f" % (name, len(plan), stage["span"]))
    return stage


def infer_metrics(rows):
    prim = [r for r in rows if not r.get("retry_n")]
    n = len(prim)
    ok = [r for r in prim if r.get("status") == 200 and int(r.get("chars") or 0) > 0]
    n429 = [r for r in prim if r.get("status") == 429]
    eps = sorted(float(r["t_epoch"]) for r in prim if r.get("t_epoch") is not None)
    span = (eps[-1] - eps[0]) if len(eps) >= 2 else 0.0
    chars = sum(int(r.get("chars") or 0) for r in ok)
    lats = sorted(float(r.get("lat") or 0) for r in ok)
    return {"n": n, "ok200": len(ok), "n429": len(n429),
            "rate429": round(100.0 * len(n429) / max(1, n), 2),
            "chars": chars, "span_s": round(span, 2),
            "chars_s": round(chars / span, 1) if span > 1 else 0.0,
            "ok_req_s": round(len(ok) / span, 4) if span > 1 else 0.0,
            "chars_req": round(chars / max(1, len(ok)), 1),
            "p50_lat": round(lats[len(lats) // 2], 3) if lats else 0.0,
            "p95_lat": round(lats[min(len(lats) - 1, int(len(lats) * 0.95))], 3) if lats else 0.0}


def group_metrics(rows, keyfn):
    import collections
    g = collections.defaultdict(list)
    for r in rows:
        g[keyfn(r)].append(r)
    return {k: infer_metrics(v) for k, v in g.items()}


def lane_429_median(rows):
    import collections
    g = collections.defaultdict(lambda: [0, 0])
    for r in rows:
        lane = r.get("lane") or ""
        g[lane][0] += 1
        if r.get("status") == 429:
            g[lane][1] += 1
    vals = sorted(100.0 * b / max(1, a) for a, b in g.values() if a)
    return round(vals[len(vals) // 2], 2) if vals else None


def gate_accts(s0rows=None, s05rows=None):
    s0rows = s0rows if s0rows is not None else read_jsonl("S0")
    s05rows = s05rows if s05rows is not None else read_jsonl("S0_5")
    s0map = {r.get("acct"): r for r in s0rows if r.get("acct")}
    s05map = {r.get("acct"): r for r in s05rows if r.get("acct") and r.get("model") == MODEL_OPUS}
    ok = []
    gate = {}
    for acct, ak12, sk12 in ROSTER:
        s0r = s0map.get(acct) or {}
        sm = s05map.get(acct) or {}
        passed = (bool(s0r.get("ok")) and sm.get("status") == 200
                  and int(sm.get("chars") or 0) > 0 and int(sm.get("events") or 0) >= 2)
        gate[acct] = {
            "s0": {"status": s0r.get("status"), "ok": s0r.get("ok"),
                   "account": s0r.get("account"), "err": (s0r.get("err") or "")[:160]},
            "s05": {"status": sm.get("status"), "chars": sm.get("chars"), "events": sm.get("events"),
                    "reqid": sm.get("reqid") or "", "err": (sm.get("err") or "")[:160],
                    "raw_head": (sm.get("raw_head") or "")[:800]},
            "passed": passed}
        if passed:
            ok.append(acct)
    return ok[:MAX_ACCTS], gate


def decide(n_ok, s1m, s2m, s3m, l429_s1, l429_s2):
    if not s1m or int(s1m.get("n") or 0) == 0:
        return "PARTIAL", "no S1 rows"
    r21 = None
    if s2m and int(s2m.get("n") or 0) > 0 and float(s1m.get("chars_s") or 0) > 0:
        r21 = round(float(s2m["chars_s"]) / float(s1m["chars_s"]), 3)
    r32 = None
    if s3m and int(s3m.get("n") or 0) > 0 and s2m and float(s2m.get("chars_s") or 0) > 0:
        r32 = round(float(s3m["chars_s"]) / float(s2m["chars_s"]), 3)
    med = max([x for x in (l429_s1, l429_s2) if x is not None] or [999.0])
    if r21 is None:
        core, why = "PARTIAL", "S2 missing"
    elif r21 >= 1.8 and (r32 is None or r32 >= 1.25):
        core = "OK_%.2f" % r21
        if r32 is not None:
            core += "_%.2f" % r32
        why = "S2/S1=%.2f S3/S2=%s -> region+model scaling holds" % (r21, r32)
    elif r21 < 1.3 and med < 30.0:
        core, why = "RUNNER_BOUND", "S2/S1=%.2f and median lane 429%%=%.1f<30 -> execution point limited" % (r21, med)
    elif r21 < 1.3:
        core, why = "ACCOUNT_BOUND", "S2/S1=%.2f and median lane 429%%=%.1f>=30 -> account-side quota" % (r21, med)
    else:
        core, why = "MID_%.2f" % r21, "S2/S1=%.2f (between 1.3 and 1.8)" % r21
    if n_ok < 6:
        core = "PARTIAL_" + core
        why += " | n_ok=%d<6 (degraded)" % n_ok
    return core, why


def lane_chars_s(rows):
    import collections
    g = collections.defaultdict(list)
    for r in rows:
        g[r.get("lane") or "?"].append(r)
    vals = []
    for lane, rs in g.items():
        m = infer_metrics(rs)
        if m["n"] > 0:
            vals.append(m["chars_s"])
    vals.sort()
    return (round(vals[len(vals) // 2], 1) if vals else 0.0), len(vals)


def sum_phase():
    ok, gate = gate_accts()
    stages = {}
    for sn in ("S1", "S2", "S3"):
        rows = read_jsonl(sn)
        stages[sn] = {
            "overall": infer_metrics(rows),
            "per_acct": group_metrics(rows, lambda r: r.get("acct") or "?"),
            "per_region": group_metrics(rows, lambda r: r.get("region") or "?"),
            "per_model": group_metrics(rows, lambda r: ((r.get("model") or "?").split(".")[-1])),
            "lane429_median": lane_429_median(rows),
            "per_lane_chars_s_median": lane_chars_s(rows)[0],
            "lane_count": lane_chars_s(rows)[1],
        }
    s1m, s2m, s3m = stages["S1"]["overall"], stages["S2"]["overall"], stages["S3"]["overall"]
    r21 = round(s2m["chars_s"] / s1m["chars_s"], 3) if s1m["chars_s"] > 0 and s2m["n"] > 0 else None
    r32 = round(s3m["chars_s"] / s2m["chars_s"], 3) if s2m["chars_s"] > 0 and s3m["n"] > 0 else None
    core, why = decide(len(ok), s1m, s2m, s3m,
                       stages["S1"]["lane429_median"], stages["S2"]["lane429_median"])
    src = "S2" if s2m["n"] > 0 else "S1"
    cs = {a: m["chars_s"] for a, m in stages[src]["per_acct"].items() if m["chars_s"] > 0}
    fairness = {"src": src,
                "min_chars_s": round(min(cs.values()), 1) if cs else 0,
                "max_chars_s": round(max(cs.values()), 1) if cs else 0,
                "min_max_ratio": round(min(cs.values()) / max(cs.values()), 3) if cs and max(cs.values()) > 0 else 0,
                "per_acct_chars_s": {a: round(v, 1) for a, v in cs.items()}}
    region_exp = round(__import__("math").log(r21) / __import__("math").log(4), 3) if r21 and r21 > 0 else None
    cap = {
        "formula": "Sigma chars/s ~= N_acct * R_live * M * lane_chars_s(measured)",
        "per_lane_chars_s_S3": stages["S3"]["per_lane_chars_s_median"],
        "per_lane_chars_s_S2": stages["S2"]["per_lane_chars_s_median"],
        "per_acct_chars_s_S2": round(s2m["chars_s"] / max(1, len(ok)), 1) if s2m["n"] > 0 else 0,
        "per_acct_chars_s_S1": round(s1m["chars_s"] / max(1, len(ok)), 1) if s1m["n"] > 0 else 0,
        "measured_region_multiplier_S2_over_S1": r21,
        "measured_model_multiplier_S3_over_S2": r32,
        "region_scaling_exponent_ln_ratio_ln4": region_exp,
        "s3_per_model_chars_s": {k: v["chars_s"] for k, v in stages["S3"]["per_model"].items()},
    }
    final = {"tag": TAG, "intent": INTENT, "ts": iso(), "verdict_core": core,
             "verdict": "FLEETCOMPFIX_" + core, "reason": why,
             "n_ok": len(ok), "accts": ok, "roster": [a for a, _, _ in ROSTER],
             "params": {"body_size": BODY_SIZE, "body_sha256": BODY_SHA256,
                        "stage_wall": STAGE_WALL, "regions": REGIONS4,
                        "models": [MODEL_OPUS, MODEL_FABLE], "max_accts": MAX_ACCTS,
                        "lanes_per_acct_s1": LANES_PER_ACCT_S1, "lanes_per_acct_s2": LANES_PER_ACCT_S2,
                        "sync_t0": SYNC_T0},
             "gate": gate, "stages": stages,
             "ratios": {"S2_over_S1": r21, "S3_over_S2": r32},
             "fairness": fairness, "capacity": cap,
             "fired_total": FIRED["n"]}
    p = os.path.join(OUT_DIR, "FINAL.json")
    with open(p, "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)
    return final


def selftest():
    checks = []

    def ck(name, cond):
        checks.append((name, bool(cond)))

    ck("BODY_SHA", sha256_hex(BODY) == BODY_SHA256)
    real = [{"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "x" * 100}}}},
            {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "y" * 50}}}}]
    c, e, t, raw = parse_op_stream({"optimizedPrompt": real})
    ck("PARSE_NEW_CHAIN_POS", c == 150 and e == 2 and t.startswith("x"))
    old = 0
    for ev in real:
        tp = (ev.get("optimizedPromptEvent") or {}).get("textPrompt") or {}
        old += len(tp.get("text") or "")
    ck("D1_NEG_OLD_CHAIN_FALSE", old == 0 and c > 0)
    def _gen():
        yield {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "z" * 40}}}}
    c2, e2, t2, raw2 = parse_op_stream({"optimizedPrompt": _gen()})
    ck("PARSE_EVENTSTREAM_GEN", c2 == 40 and e2 == 1)
    c3, e3, t3, raw3 = parse_op_stream({"optimizedPrompt": {"Events": real}})
    ck("PARSE_EVENTS_WRAPPER", c3 == 150 and e3 == 2)
    bad = False
    try:
        parse_op_stream({"optimizedPrompt": [{"accessDeniedException": {"message": "nope"}}]})
    except OpStreamErr as ex:
        bad = bool(ex.raw)
    ck("ERR_EVENT_RAW", bad)
    ck("S12", len(s12("AKIAABCDEFGHIJKLMNOP")) == 12)
    s1 = {"n": 1000, "chars_s": 19000.0, "rate429": 20.0}
    s2 = {"n": 2000, "chars_s": 43000.0, "rate429": 22.0}
    s3 = {"n": 2000, "chars_s": 60000.0, "rate429": 25.0}
    ck("DECIDE_OK", decide(8, s1, s2, s3, 10, 10)[0].startswith("OK_"))
    ck("DECIDE_RUNNER", decide(8, s1, {"n": 2000, "chars_s": 20000.0, "rate429": 10.0}, None, 10, 10)[0] == "RUNNER_BOUND")
    ck("DECIDE_ACCT", decide(8, {"n": 1000, "chars_s": 19000.0, "rate429": 70.0},
                             {"n": 2000, "chars_s": 20000.0, "rate429": 70.0}, None, 70, 70)[0] == "ACCOUNT_BOUND")
    ck("DECIDE_PARTIAL", decide(4, s1, s2, s3, 10, 10)[0].startswith("PARTIAL_"))
    ck("METRICS", infer_metrics([{"status": 200, "chars": 100, "t_epoch": 0},
                                 {"status": 200, "chars": 200, "t_epoch": 100}])["chars_s"] == 3.0)
    passed = sum(1 for _, v in checks if v)
    for n, v in checks:
        if not v:
            print("SELFTEST_FAIL " + n)
    print("RUNNER_SELFTEST_OK %d/%d" % (passed, len(checks)))
    if passed != len(checks):
        raise SystemExit(1)


def preflight():
    creds = load_creds()
    exp = {a: (ak, sk) for a, ak, sk in ROSTER}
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
    if sha256_hex(BODY) != BODY_SHA256:
        raise SystemExit("body sha mismatch")
    print("PREFLIGHT_OK accts=%d body_sha=%s roster=%s" % (len(creds), BODY_SHA256[:12], ",".join(a for a, _, _ in ROSTER)))


def wait_phase():
    left = SYNC_T0 - now()
    print("WAIT_ENTER left=%.0f now=%s" % (left, iso()))
    if left <= 0:
        print("WAIT_PAST_T0")
        return
    s = min(535.0, left)
    time.sleep(s)
    left2 = SYNC_T0 - now()
    print("WAIT_STEP slept=%.0f left=%.0f" % (s, left2))
    if left2 <= 5:
        print("WAIT_DONE_T0")


def write_final_blocked(gate):
    final = {"tag": TAG, "intent": INTENT, "ts": iso(), "verdict_core": "BLOCKED",
             "verdict": "FLEETCOMPFIX_BLOCKED", "reason": "no account passed S0+S0.5 gate",
             "n_ok": 0, "accts": [], "roster": [a for a, _, _ in ROSTER],
             "params": {"body_size": BODY_SIZE, "body_sha256": BODY_SHA256, "stage_wall": STAGE_WALL,
                        "regions": REGIONS4, "models": [MODEL_OPUS, MODEL_FABLE], "sync_t0": SYNC_T0},
             "gate": gate, "stages": {}, "ratios": {}, "fairness": {}, "capacity": {},
             "fired_total": FIRED["n"]}
    with open(os.path.join(OUT_DIR, "FINAL.json"), "w", encoding="utf-8") as f:
        json.dump(final, f, ensure_ascii=False, indent=1)


def fire_phase():
    FIRE_START[0] = now()
    print("FIRE_ENTER ts=%s t=%.3f sync_t0=%d" % (iso(), FIRE_START[0], SYNC_T0))
    load_creds()
    precreate_clients()
    s0rows = []
    for acct, ak12, sk12 in ROSTER:
        r = s0(acct)
        r["acct"] = acct
        emit("fires_S0.jsonl", r)
        s0rows.append(r)
        print("S0 acct=%s status=%s ok=%s err=%s" % (acct, r.get("status"), r.get("ok"), (r.get("err") or "")[:80]))
    s05rows = []
    for acct, ak12, sk12 in ROSTER:
        s0r = [x for x in s0rows if x["acct"] == acct][0]
        if not s0r.get("ok"):
            continue
        r = s05(acct)
        s05rows.append(r)
        print("S05 acct=%s status=%s chars=%s events=%s reqid=%s" % (
            acct, r.get("status"), r.get("chars"), r.get("events"), (r.get("reqid") or "")[:20]))
    ok, gate = gate_accts(s0rows, s05rows)
    print("GATE ok=%d accts=%s" % (len(ok), ",".join(ok)))
    emit("gate.jsonl", {"ok": ok, "gate": gate, "ts": iso()})
    if not ok:
        write_final_blocked(gate)
        print("FINAL_VERDICT=FLEETCOMPFIX_BLOCKED")
        return
    plan1 = [(a, "us-east-1", MODEL_OPUS) for a in ok for _ in range(LANES_PER_ACCT_S1)]
    run_stage("S1", plan1, STAGE_WALL["S1"])
    live = {}
    for acct in ok:
        live[acct] = []
        for reg in REGIONS4:
            r = fire_one(acct, reg, MODEL_OPUS, "S2P-%s-%s-%04x" % (acct, reg, random.randrange(65536)))
            r["stage"] = "S2_PROBE"
            r["lane"] = "probe|%s|%s" % (acct, reg)
            emit("fires_S2_PROBE.jsonl", r)
            alive = (r["status"] == 200 and r["chars"] > 0) or r["status"] == 429
            print("S2PROBE %s %s status=%s chars=%s alive=%s" % (acct, reg, r["status"], r["chars"], alive))
            if alive:
                live[acct].append(reg)
            time.sleep(0.6)
    emit("live_regions.jsonl", {"live": live, "ts": iso()})
    plan2 = []
    for acct in ok:
        regs = live.get(acct) or []
        if not regs:
            print("S2_SKIP_ACCT %s no live region" % acct)
            continue
        for i in range(LANES_PER_ACCT_S2):
            plan2.append((acct, regs[i % len(regs)], MODEL_OPUS))
    run_stage("S2", plan2, STAGE_WALL["S2"])
    if now() - FIRE_START[0] < 1500:
        plan3 = []
        for acct in ok:
            for reg in (live.get(acct) or []):
                plan3.append((acct, reg, MODEL_OPUS))
                plan3.append((acct, reg, MODEL_FABLE))
        run_stage("S3", plan3, STAGE_WALL["S3"])
    else:
        print("S3_SKIPPED budget")
    final = sum_phase()
    print("FINAL_VERDICT=%s" % final["verdict"])


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    os.makedirs(OUT_DIR, exist_ok=True)
    if cmd == "wait":
        wait_phase()
    elif cmd == "preflight":
        preflight()
    elif cmd == "selftest":
        selftest()
    elif cmd == "fire":
        fire_phase()
    elif cmd == "sum":
        final = sum_phase()
        print("FINAL_VERDICT=%s" % final["verdict"])
    elif cmd == "judge":
        final = sum_phase()
        print(json.dumps({k: final.get(k) for k in ("verdict", "verdict_core", "reason", "n_ok", "ratios")},
                         ensure_ascii=False))
    else:
        raise SystemExit("unknown cmd " + cmd)


if __name__ == "__main__":
    main()
