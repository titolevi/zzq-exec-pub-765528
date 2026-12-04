#!/usr/bin/env python3
# MANTLEFABLE-1 runner (intent 758541)
# Runner-only AWS/mantle execution. Modes: preflight | wait | fire | sum | stub | parseselftest
import os, sys, json, time, re, base64, hashlib, urllib.request, urllib.error, urllib.parse, datetime, random, string

TAG = "MANTLEFABLE"
INTENT = 758541
REGION = "us-east-1"
MANTLE = "https://bedrock-mantle.us-east-1.api.aws"
M_FABLE = "anthropic.claude-fable-5"
M_OPUS = "anthropic.claude-opus-5-5"
PROMPT = "What is 17*23? Reply with just the number."
OUT = "out_mantlefable"
STATE = os.path.join(os.environ.get("RUNNER_TEMP", "/tmp"), "mantlefable_ssc_758541.json")
CAP = 300
WALL = 600.0

def now():
    return time.time()

def iso(ts=None):
    return datetime.datetime.fromtimestamp(ts or now(), datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def jd(o):
    return json.dumps(o, ensure_ascii=False, sort_keys=True)

def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]

def ensure_out():
    os.makedirs(OUT, exist_ok=True)
    os.makedirs(os.path.join(OUT, "logs"), exist_ok=True)

def append_jsonl(name, row):
    ensure_out()
    with open(os.path.join(OUT, name), "a") as f:
        f.write(jd(row) + "\n")

def load_plan():
    raw = os.environ.get("MANTLEFABLE_KEYS", "")
    if not raw:
        raise SystemExit("MANTLEFABLE_KEYS missing")
    plan = json.loads(raw)
    if plan.get("tag") != TAG:
        raise SystemExit("plan tag mismatch: %r" % plan.get("tag"))
    creds = plan.get("creds") or []
    if len(creds) < 5:
        raise SystemExit("plan creds < 5: %d" % len(creds))
    return plan

# ---------------- token minting ----------------
def token_gen(ak, sk):
    """460B bedrock-api-key- token. SDK first, inline SigV4 presign fallback."""
    try:
        from aws_bedrock_token_generator import provide_token
        tok = provide_token(region=REGION, aws_access_key_id=ak, aws_secret_access_key=sk)
        if tok and len(tok) > 200:
            return tok, "sdk", None
        err = "sdk_short:%d" % (len(tok or ""))
    except Exception as e:
        err = "sdk_err:%s:%s" % (type(e).__name__, str(e)[:120])
    try:
        tok = inline_sigv4_token(ak, sk, REGION)
        return tok, "inline", err
    except Exception as e:
        return None, "none", err + "|inline_err:%s:%s" % (type(e).__name__, str(e)[:120])

def inline_sigv4_token(ak, sk, region=REGION, expires=43200):
    """Faithful replica of aws-bedrock-token-generator (proven 460B in MANTLESWEEP):
    SigV4QueryAuth POST https://bedrock.amazonaws.com/ with Action=CallWithBearerToken + Version=1."""
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials as BCCredentials
    request = AWSRequest(method="POST", url="https://bedrock.amazonaws.com/",
                         headers={"host": "bedrock.amazonaws.com"},
                         params={"Action": "CallWithBearerToken"})
    SigV4QueryAuth(BCCredentials(ak, sk), "bedrock", region, expires=expires).add_auth(request)
    presigned_url = request.url.replace("https://", "") + "&Version=1"
    return "bedrock-api-key-" + base64.b64encode(presigned_url.encode()).decode()

def ssc_mint(ak, sk, user, mode="auto"):
    """Mint bedrock service-specific credential; returns (secret, api, err)."""
    import boto3
    cli = boto3.client("iam", region_name="us-east-1", aws_access_key_id=ak, aws_secret_access_key=sk)
    last = None
    for api in (["create"] if mode == "create" else ["reset"] if mode == "reset" else ["create", "reset"]):
        try:
            if api == "create":
                r = cli.create_service_specific_credential(UserName=user, ServiceName="bedrock.amazonaws.com")
            else:
                r = cli.reset_service_specific_credential(UserName=user, ServiceName="bedrock.amazonaws.com")
            sec = r.get("ServiceCredentialSecret") or r.get("ServiceSpecificCredential", {}).get("ServiceCredentialSecret")
            if sec:
                return sec, api, None
            last = api + ":empty"
        except Exception as e:
            last = "%s:%s:%s" % (api, type(e).__name__, str(e)[:160])
    return None, "none", last

# ---------------- HTTP ----------------
def http_json(method, url, headers, body=None, timeout=45):
    t0 = now()
    data = None
    if body is not None:
        data = jd(body).encode()
        headers = dict(headers); headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return {"http": r.status, "ctype": r.headers.get("Content-Type", ""), "raw": raw,
                    "reqid": r.headers.get("x-amzn-requestid") or r.headers.get("x-amzn-RequestId") or "",
                    "lat": round((now() - t0) * 1000, 1)}
    except urllib.error.HTTPError as e:
        raw = e.read()
        return {"http": e.code, "ctype": e.headers.get("Content-Type", ""), "raw": raw,
                "reqid": e.headers.get("x-amzn-requestid") or e.headers.get("x-amzn-RequestId") or "",
                "lat": round((now() - t0) * 1000, 1)}
    except Exception as e:
        return {"http": 0, "ctype": "", "raw": ("%s:%s" % (type(e).__name__, str(e)[:200])).encode(),
                "reqid": "", "lat": round((now() - t0) * 1000, 1)}

def _dig_text(d):
    parts = []
    if isinstance(d, dict):
        c = d.get("content")
        if isinstance(c, list):
            for it in c:
                if isinstance(it, dict) and isinstance(it.get("text"), str):
                    parts.append(it["text"])
        elif isinstance(c, str):
            parts.append(c)
        ch = d.get("choices")
        if isinstance(ch, list):
            for it in ch:
                if isinstance(it, dict):
                    msg = it.get("message") or {}
                    if isinstance(msg, dict) and isinstance(msg.get("content"), str):
                        parts.append(msg["content"])
                    if isinstance(it.get("text"), str):
                        parts.append(it["text"])
        dl = d.get("delta")
        if isinstance(dl, dict) and isinstance(dl.get("text"), str):
            parts.append(dl["text"])
        for k in ("output_text", "completion", "text", "delta_text"):
            if isinstance(d.get(k), str):
                parts.append(d[k])
    return "".join(parts)

def parse_text(raw, ctype=""):
    if not raw:
        return "", "empty"
    s = raw.decode("utf-8", "replace")
    st = s.lstrip()
    if "event-stream" in (ctype or "") or st.startswith("event:") or st.startswith("data:"):
        out = []
        for line in s.splitlines():
            line = line.strip()
            if not line.startswith("data:"):
                continue
            payload = line[5:].strip()
            if payload in ("", "[DONE]"):
                continue
            try:
                d = json.loads(payload)
            except Exception:
                continue
            t = _dig_text(d)
            if t:
                out.append(t)
        return "".join(out), "sse"
    try:
        d = json.loads(s)
    except Exception:
        return "", "unparsed"
    return _dig_text(d), "json"

def body_snip(raw, n=260):
    try:
        s = raw.decode("utf-8", "replace")
    except Exception:
        return ""
    return s[:n].replace("\n", "\\n")

# ---------------- preflight ----------------
def mode_preflight():
    plan = load_plan()
    creds = plan["creds"]
    exp = os.environ.get("EXPECT_T0", "")
    if exp:
        e = datetime.datetime.strptime(exp, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc).timestamp()
        if abs(int(plan["t0_epoch"]) - int(e)) > 1:
            raise SystemExit("T0_MISMATCH plan=%s expect=%s" % (plan["t0_epoch"], int(e)))
        print("T0_ASSERT_OK %s" % exp)
    groups = {}
    for c in creds:
        groups[c["group"]] = groups.get(c["group"], 0) + 1
        if not c.get("acct") or not c.get("ak") or not c.get("sk"):
            raise SystemExit("bad cred row: %s" % c.get("acct"))
        if c["group"] in ("B_V2", "CTRL_NQ") and not c.get("user"):
            raise SystemExit("ssc row missing user: %s" % c.get("acct"))
    meta = {"tag": TAG, "intent": INTENT, "t0": plan.get("t0"), "groups": groups,
            "n": len(creds),
            "roster": [{"group": c["group"], "acct_sha12": c["acct_sha12"], "ak_sha12": c["ak_sha12"],
                        "user": c.get("user", ""), "pool_id": c.get("pool_id")} for c in creds]}
    ensure_out()
    with open(os.path.join(OUT, "plan_meta.json"), "w") as f:
        json.dump(meta, f, indent=1)
    # mint SSC in preflight for max propagation
    ssc_state = {}
    for c in creds:
        if c["group"] not in ("B_V2", "CTRL_NQ"):
            continue
        sec, api, err = ssc_mint(c["ak"], c["sk"], c["user"])
        rec = {"acct": c["acct"], "acct_sha12": c["acct_sha12"], "api": api,
               "mint_epoch": now(), "mint_iso": iso(), "err": err}
        if sec:
            rec["secret"] = sec
            rec["secret_len"] = len(sec)
            rec["secret_form"] = "absk" if sec.startswith("ABSK") else sec[:12]
        ssc_state[c["acct"]] = rec
        print("SSC %s api=%s len=%s err=%s" % (c["acct_sha12"], api, rec.get("secret_len"), (err or "")[:100]))
    with open(STATE, "w") as f:
        json.dump(ssc_state, f)
    # tokengen smoke test on first A_POP (does not call AWS API)
    sm = None
    for c in creds:
        if c["group"] == "A_POP":
            tok, api, err = token_gen(c["ak"], c["sk"])
            sm = {"api": api, "len": len(tok or ""), "err": (err or "")[:160]}
            break
    print("PREFLIGHT_OK n=%d groups=%s ssc_minted=%d tokgen_smoke=%s"
          % (len(creds), jd(groups), sum(1 for v in ssc_state.values() if v.get("secret")), jd(sm)))
    with open(os.path.join(OUT, "preflight.json"), "w") as f:
        json.dump({"ts": iso(), "groups": groups, "ssc": {k: {kk: vv for kk, vv in v.items() if kk != "secret"} for k, v in ssc_state.items()},
                   "tokgen_smoke": sm}, f, indent=1)

# ---------------- wait ----------------
def mode_wait():
    plan = load_plan()
    t0 = int(plan["t0_epoch"])
    d = t0 - now()
    if d <= 0:
        print("WAIT_DONE_ALREADY")
        return
    time.sleep(min(d + 1, 540))
    print("WAIT_CHUNK_OK remaining=%ds" % int(max(0, t0 - now())))

# ---------------- fire ----------------
def load_state():
    try:
        with open(STATE) as f:
            return json.load(f)
    except Exception:
        return {}

def save_state(st):
    with open(STATE, "w") as f:
        json.dump(st, f)

def load_ssc_secret(c, st):
    rec = st.get(c["acct"])
    if rec and rec.get("secret"):
        return rec["secret"], rec.get("api", "reset"), rec.get("mint_epoch", 0), None
    sec, api, err = ssc_mint(c["ak"], c["sk"], c["user"])
    if sec:
        st[c["acct"]] = {"acct": c["acct"], "acct_sha12": c["acct_sha12"], "api": api,
                         "mint_epoch": now(), "mint_iso": iso(), "err": err,
                         "secret": sec, "secret_len": len(sec),
                         "secret_form": "absk" if sec.startswith("ABSK") else sec[:12]}
        save_state(st)
        return sec, api, now(), err
    return None, "none", 0, err

def mode_fire():
    plan = load_plan()
    creds = plan["creds"]
    t0 = int(plan["t0_epoch"])
    if now() < t0 - 90:
        print("TOO_EARLY now=%s t0=%s" % (iso(), iso(t0)))
        return 5
    ensure_out()
    st = load_state()
    started = now()
    used = 0
    rows0, rows1, rows2, rows3 = [], [], [], []

    def budget_ok():
        return used < CAP and (now() - started) < WALL

    # Phase 0: mint all tokens first (SSC fallback -> measure propagation)
    minted = {}
    for c in creds:
        if not budget_ok():
            minted[c["acct_sha12"]] = {"tok": None, "api": "budget", "len": 0, "err": "budget"}
            continue
        if c["group"] in ("A_POP", "GOLD"):
            tok, api, err = token_gen(c["ak"], c["sk"])
            used += 1
            minted[c["acct_sha12"]] = {"tok": tok, "api": "tokgen_" + api, "len": len(tok or ""), "err": err}
        else:
            sec, api, me, err = load_ssc_secret(c, st)
            minted[c["acct_sha12"]] = {"tok": sec, "api": "ssc_" + api, "len": len(sec or ""),
                                        "err": err, "mint_epoch": me}
    # SSC propagation guard: if any SSC minted <120s ago, wait (max 150s)
    waits = [120 - (now() - m.get("mint_epoch", 0)) for m in minted.values()
             if m.get("tok") and str(m.get("api", "")).startswith("ssc_") and m.get("mint_epoch")]
    if waits and max(waits) > 0:
        w = min(max(waits), 150)
        print("SSC_PROP_WAIT %.0fs" % w)
        time.sleep(w)

    # S0: models
    for c in creds:
        if not budget_ok():
            break
        m = minted.get(c["acct_sha12"], {})
        tok = m.get("tok")
        row = {"stage": "S0", "ts": iso(), "group": c["group"], "acct_sha12": c["acct_sha12"],
               "mint_api": m.get("api"), "mint_len": m.get("len"), "mint_err": (m.get("err") or "")[:200],
               "models_path": "/v1/models"}
        if not tok:
            row.update({"http": None, "ids_n": 0, "err": "no_token"})
            rows0.append(row); append_jsonl("fires_s0.jsonl", row); continue
        r = http_json("GET", MANTLE + "/v1/models", {"Authorization": "Bearer " + tok, "User-Agent": "mntl/%s" % TAG}, timeout=40)
        used += 1
        text, pt = parse_text(r["raw"], r["ctype"])
        ids = []
        try:
            d = json.loads(r["raw"].decode("utf-8", "replace"))
            arr = d.get("data") or d.get("models") or []
            ids = [x.get("id") for x in arr if isinstance(x, dict) and x.get("id")]
        except Exception:
            pass
        fids = [i for i in ids if "fable" in i.lower()][:6]
        oids = [i for i in ids if "opus" in i.lower()][:6]
        row.update({"http": r["http"], "ids_n": len(ids), "fable_ids": fids, "opus_ids": oids,
                    "reqid": r["reqid"], "lat": r["lat"], "snip": body_snip(r["raw"])})
        rows0.append(row); append_jsonl("fires_s0.jsonl", row)

    s0_by_acct = {r["acct_sha12"]: r for r in rows0}
    eligible = set()
    for c in creds:
        r0 = s0_by_acct.get(c["acct_sha12"], {})
        if r0.get("http") == 200 and int(r0.get("ids_n") or 0) > 0:
            eligible.add(c["acct_sha12"])
    print("S0 done valid=%d/%d" % (len(eligible), len(rows0)))

    # S1 fable /anthropic/v1/messages (2 shots)
    for c in creds:
        if not budget_ok():
            break
        m = minted.get(c["acct_sha12"], {}); tok = m.get("tok")
        if not tok:
            continue
        if c["acct_sha12"] not in eligible:
            r0 = s0_by_acct.get(c["acct_sha12"], {})
            rows1.append({"stage": "S1", "ts": iso(), "group": c["group"], "acct_sha12": c["acct_sha12"],
                          "http": None, "skip": "s0_%s" % r0.get("http"), "chars": 0, "model": M_FABLE})
            append_jsonl("fires_s1.jsonl", rows1[-1]); continue
        for shot in (1, 2):
            if not budget_ok():
                break
            body = {"model": M_FABLE, "max_tokens": 64,
                    "messages": [{"role": "user", "content": PROMPT}]}
            r = http_json("POST", MANTLE + "/anthropic/v1/messages",
                          {"Authorization": "Bearer " + tok, "User-Agent": "mntl/%s" % TAG, "anthropic-version": "2023-06-01"},
                          body=body, timeout=90)
            used += 1
            text, pt = parse_text(r["raw"], r["ctype"])
            row = {"stage": "S1", "ts": iso(), "group": c["group"], "acct_sha12": c["acct_sha12"],
                   "shot": shot, "model": M_FABLE, "http": r["http"], "chars": len(text),
                   "answer_ok": ("391" in text), "text": text[:200], "ptype": pt,
                   "reqid": r["reqid"], "lat": r["lat"], "err": (body_snip(r["raw"]) if r["http"] != 200 else "")[:260],
                   "snip": body_snip(r["raw"], 160)}
            rows1.append(row); append_jsonl("fires_s1.jsonl", row)
            if r["http"] in (401, 403):
                break

    # S2 opus control (2 shots)
    for c in creds:
        if not budget_ok():
            break
        m = minted.get(c["acct_sha12"], {}); tok = m.get("tok")
        if not tok or c["acct_sha12"] not in eligible:
            continue
        for shot in (1, 2):
            if not budget_ok():
                break
            body = {"model": M_OPUS, "max_tokens": 64,
                    "messages": [{"role": "user", "content": PROMPT}]}
            r = http_json("POST", MANTLE + "/anthropic/v1/messages",
                          {"Authorization": "Bearer " + tok, "User-Agent": "mntl/%s" % TAG, "anthropic-version": "2023-06-01"},
                          body=body, timeout=90)
            used += 1
            text, pt = parse_text(r["raw"], r["ctype"])
            row = {"stage": "S2", "ts": iso(), "group": c["group"], "acct_sha12": c["acct_sha12"],
                   "shot": shot, "model": M_OPUS, "http": r["http"], "chars": len(text),
                   "answer_ok": ("391" in text), "text": text[:200], "ptype": pt,
                   "reqid": r["reqid"], "lat": r["lat"], "err": (body_snip(r["raw"]) if r["http"] != 200 else "")[:260]}
            rows2.append(row); append_jsonl("fires_s2.jsonl", row)
            if r["http"] in (401, 403):
                break

    # S3 openai chat
    for c in creds:
        if not budget_ok():
            break
        m = minted.get(c["acct_sha12"], {}); tok = m.get("tok")
        if not tok or c["acct_sha12"] not in eligible:
            continue
        body = {"model": M_FABLE, "messages": [{"role": "user", "content": PROMPT}], "max_tokens": 64}
        r = http_json("POST", MANTLE + "/openai/v1/chat/completions",
                      {"Authorization": "Bearer " + tok, "User-Agent": "mntl/%s" % TAG}, body=body, timeout=90)
        used += 1
        text, pt = parse_text(r["raw"], r["ctype"])
        row = {"stage": "S3", "ts": iso(), "group": c["group"], "acct_sha12": c["acct_sha12"],
               "shot": 1, "model": M_FABLE, "http": r["http"], "chars": len(text),
               "answer_ok": ("391" in text), "text": text[:200], "ptype": pt,
               "reqid": r["reqid"], "lat": r["lat"], "err": (body_snip(r["raw"]) if r["http"] != 200 else "")[:260]}
        rows3.append(row); append_jsonl("fires_s3.jsonl", row)

    # summarize
    from collections import Counter
    def hc(rows):
        return dict(Counter(str(r.get("http")) for r in rows))
    final = {"tag": TAG, "intent": INTENT, "ts": iso(), "t0": iso(t0), "wall_s": round(now() - started, 1),
             "used": used, "cap": CAP,
             "counts": {"s0": len(rows0), "s0_200": sum(1 for r in rows0 if r.get("http") == 200),
                        "s0_401": sum(1 for r in rows0 if r.get("http") == 401),
                        "s1": len(rows1), "s1_http": hc(rows1),
                        "s2": len(rows2), "s2_http": hc(rows2),
                        "s3": len(rows3), "s3_http": hc(rows3),
                        "fable_200_correct": sum(1 for r in rows1 + rows3 if r.get("http") == 200 and r.get("answer_ok"))},
             "eligible": sorted(eligible)}
    with open(os.path.join(OUT, "FINAL.json"), "w") as f:
        json.dump(final, f, indent=1)
    print("FIRE_DONE " + jd(final["counts"]))
    return 0

# ---------------- sum ----------------
def mode_sum():
    rows = {}
    for name in ("fires_s0.jsonl", "fires_s1.jsonl", "fires_s2.jsonl", "fires_s3.jsonl"):
        p = os.path.join(OUT, name)
        if os.path.exists(p):
            rows[name] = [json.loads(l) for l in open(p) if l.strip()]
    print("SUM " + jd({k: len(v) for k, v in rows.items()}))

# ---------------- stub ----------------
def mode_stub():
    ensure_out()
    plan = load_plan()
    stubdir = os.path.join(OUT, "stub")
    os.makedirs(stubdir, exist_ok=True)
    r0 = {"stage": "S0", "group": "A_POP", "acct_sha12": "stub12345678", "http": 200, "ids_n": 63,
          "fable_ids": [M_FABLE], "opus_ids": [M_OPUS], "mint_api": "tokgen_sdk", "mint_len": 460}
    r1 = {"stage": "S1", "group": "A_POP", "acct_sha12": "stub12345678", "model": M_FABLE,
          "http": 200, "chars": 3, "answer_ok": True, "text": "391", "ptype": "json"}
    r2 = {"stage": "S2", "group": "A_POP", "acct_sha12": "stub12345678", "model": M_OPUS,
          "http": 403, "chars": 0, "answer_ok": False, "err": "not available for this account"}
    r3 = {"stage": "S3", "group": "A_POP", "acct_sha12": "stub12345678", "model": M_FABLE,
          "http": 200, "chars": 3, "answer_ok": True, "text": "391", "ptype": "json"}
    for name, row in (("fires_s0.jsonl", r0), ("fires_s1.jsonl", r1), ("fires_s2.jsonl", r2), ("fires_s3.jsonl", r3)):
        with open(os.path.join(stubdir, name), "w") as f:
            f.write(jd(row) + "\n")
    print("STUB_OK " + stubdir)

# ---------------- parseselftest ----------------
def mode_parseselftest():
    fixtures = [
        ("json_anthropic", json.dumps({"id": "msg_1", "content": [{"type": "text", "text": "391"}]}).encode(), "application/json", "391", "json"),
        ("json_openai", json.dumps({"choices": [{"message": {"content": "391"}}]}).encode(), "application/json", "391", "json"),
        ("sse_anthropic", b'event: content_block_delta\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"39"}}\n\nevent: content_block_delta\ndata: {"type":"content_block_delta","delta":{"type":"text_delta","text":"1"}}\n\nevent: message_stop\ndata: {"type":"message_stop"}\n', "text/event-stream", "391", "sse"),
        ("empty", b"", "application/json", "", "empty"),
    ]
    ok = 0
    for name, raw, ctype, want, want_pt in fixtures:
        txt, pt = parse_text(raw, ctype)
        good = (txt == want and pt == want_pt)
        ok += 1 if good else 0
        print("PARSE %-14s pt=%-8s chars=%d ok=%s" % (name, pt, len(txt), good))
    print("PARSESELFTEST %d/%d" % (ok, len(fixtures)))
    return 0 if ok == len(fixtures) else 1

if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else ""
    if mode == "preflight":
        mode_preflight()
    elif mode == "wait":
        mode_wait()
    elif mode == "fire":
        sys.exit(mode_fire() or 0)
    elif mode == "sum":
        mode_sum()
    elif mode == "stub":
        mode_stub()
    elif mode == "parseselftest":
        sys.exit(mode_parseselftest())
    else:
        print("usage: preflight|wait|fire|sum|stub|parseselftest")
        sys.exit(2)
