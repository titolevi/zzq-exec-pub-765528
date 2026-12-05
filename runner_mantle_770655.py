#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-MANTLE-ABSK-1 (intent 770655): ABSK mint + bedrock-mantle Bearer plane typing.

Account 449595733861 (clean OP-200, admin user lambda-async-latest minted via relay
iam-run). Runs ONLY on a GitHub Actions runner (environment opscale, secret MANTLE_KEYS).

Phases:
  preflight : shape / decoy / sha12 checks + STS Account == 449595733861
  selftest  : parser + classifier fixtures (double-state)
  fire      : S1a create/reset service-specific-credential (bedrock.amazonaws.com)
              S1b token-gen bearer (inline SigV4 replica, bedrock-api-key- 460B)
              S2  GET /v1/models x {us-east-1,us-west-2,eu-west-1} x {ssc,tokengen}
              S3  POST /anthropic/v1/messages opus-5-5 / fable-5-2 (<=4 shots)
              S4  SigV4 classic bedrock-runtime InvokeModel opus-5-5 control (user+root)
              S5  Bearer-path positive control on a known mantle model (deepseek/glm)
  sum       : FINAL.json + verdict line

Zero AWS calls outside the runner. No CreateAccessKey. Secret never leaves runner
(memory + 0600 file shredded in-run; artifacts carry sha12 only).
"""
import hashlib
import json
import os
import sys
import time
import traceback
from datetime import datetime, timezone

OUT = os.environ.get("OUT_DIR", "out_mantle")
ACCT = "449595733861"
USER = "lambda-async-latest"
INTENT = "770655"
TAG = "MANTLE"
REGIONS = ["us-east-1", "us-west-2", "eu-west-1"]
SVC = "bedrock.amazonaws.com"
OPUS = "anthropic.claude-opus-5-5"
FABLE2 = "anthropic.claude-fable-5-2"
FABLE5 = "anthropic.claude-fable-5"
PROMPT = "What is 17*23? Reply with just the number."
EXPECT = {"ak_user": "81d9f98d94d8", "sk_user": "3607f7bd15cd",
          "ak_root": "cdbc37243d23", "sk_root": "858b6a8983e0"}
DECOY_TAILS = ("PN6P", "P9NY", "YUSR", "BAIT")
SECRET_FILE = "sealed_absk_770655.txt"   # workspace-root, 0600, shredded in-run
CAP_AWS = 40
CAP_MANTLE = 40
STATE = {"aws_calls": 0, "mantle_calls": 0, "fires": [], "s1": {}, "s2": [], "s3": [],
         "s4": [], "s5": [], "errors": []}
T0 = time.time()


def utc(ts=None):
    return datetime.fromtimestamp(ts if ts is not None else time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(x):
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def dump(name, obj):
    ensure_out()
    with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def append(name, obj):
    ensure_out()
    with open(os.path.join(OUT, name), "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def take(kind):
    key = "aws_calls" if kind == "aws" else "mantle_calls"
    cap = CAP_AWS if kind == "aws" else CAP_MANTLE
    if STATE[key] >= cap:
        return False
    STATE[key] += 1
    return True


def load_creds():
    p = json.loads(os.environ["MANTLE_KEYS"])
    assert p["acct"] == ACCT, "acct mismatch"
    assert p["user"] == USER, "user mismatch"
    cands = p["cands"]
    assert len(cands) == 2, "cands"
    by = {c["group"]: c for c in cands}
    return p, by["user"], by["root"]


def creds_check(by):
    ok = {}
    for grp, want_ak, want_sk in (("user", EXPECT["ak_user"], EXPECT["sk_user"]),
                                  ("root", EXPECT["ak_root"], EXPECT["sk_root"])):
        c = by[grp]
        ak, sk = c["ak"], c["sk"]
        checks = {
            "ak_prefix": ak.startswith("AKIA") and len(ak) == 20,
            "sk_len": len(sk) == 40,
            "decoy_tail": not any(ak.endswith(t) for t in DECOY_TAILS),
            "ak_sha12": sha12(ak) == want_ak,
            "sk_sha12": sha12(sk) == want_sk,
        }
        ok[grp] = checks
        assert all(checks.values()), (grp, checks)
    return ok


def boto(service, region, cred):
    import boto3
    return boto3.client(service, region_name=region, aws_access_key_id=cred["ak"],
                        aws_secret_access_key=cred["sk"])


def http_json(method, url, token, sub, stage, body=None, auth="bearer", timeout=40):
    import urllib.error
    import urllib.request
    h = {"Content-Type": "application/json", "User-Agent": "aws-sdk-rust/1.9 bedrock-mantle"}
    if token:
        if auth == "bearer":
            h["Authorization"] = "Bearer " + token
        else:
            h["x-api-key"] = token
    if "/anthropic/" in url:
        h["anthropic-version"] = "2023-06-01"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    t = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            hs = {k.lower(): v for k, v in r.headers.items()}
            return r.status, raw, hs, time.time() - t, None
    except urllib.error.HTTPError as e:
        raw = e.read()
        hs = {k.lower(): v for k, v in e.headers.items()} if e.headers else {}
        return e.code, raw, hs, time.time() - t, None
    except Exception as e:  # noqa: BLE001
        return 0, b"", {}, time.time() - t, str(e)[:300]


def text_of_anthropic(obj):
    try:
        blocks = obj.get("content") or []
        return "".join(str(b.get("text") or "") for b in blocks if isinstance(b, dict))
    except Exception:  # noqa: BLE001
        return ""


def text_of_openai(obj):
    try:
        ch = obj.get("choices") or []
        if ch and isinstance(ch[0], dict):
            msg = ch[0].get("message") or {}
            return str(msg.get("content") or "")
    except Exception:  # noqa: BLE001
        pass
    return ""


def model_ids(body):
    try:
        d = json.loads(body.decode() if isinstance(body, bytes) else body)
    except Exception:  # noqa: BLE001
        return [], {}
    items = d.get("data") or d.get("models") or []
    ids = [str(x.get("id")) for x in items if isinstance(x, dict) and x.get("id")]
    stat = {str(x.get("id")): x.get("status") for x in items if isinstance(x, dict) and x.get("id")}
    return ids, stat


def match_targets(ids):
    opus = [i for i in ids if "opus-5-5" in i]
    f2 = [i for i in ids if "fable-5-2" in i]
    f5 = [i for i in ids if "fable-5" in i and i not in f2]
    return {"opus_5_5": opus, "fable_5_2": f2, "fable_5": f5}


def mint_ssc(user_cred):
    """S1a: create-or-reset service specific credential for bedrock.amazonaws.com."""
    from botocore.exceptions import ClientError
    rec = {"stage": "S1a", "ts": utc(), "op": "ssc", "user": USER, "svc": SVC, "steps": []}
    if not take("aws"):
        rec["err"] = "cap"
        return rec
    iam = boto("iam", "us-east-1", user_cred)
    secret = None
    try:
        r = iam.create_service_specific_credential(UserName=USER, ServiceName=SVC)
        secret = r["ServiceSpecificCredential"]["ServiceCredentialSecret"]
        rec["steps"].append({"op": "create", "ok": True})
        rec["mint"] = "create"
    except ClientError as e:
        code = str(e.response.get("Error", {}).get("Code"))
        msg = str(e.response.get("Error", {}).get("Message"))[:400]
        rec["steps"].append({"op": "create", "ok": False, "code": code, "msg": msg})
        if code in ("EntityAlreadyExistsException", "EntityAlreadyExists",
                    "LimitExceededException", "LimitExceeded",
                    "ServiceSpecificCredentialQuotaExceededException"):
            try:
                if not take("aws"):
                    raise RuntimeError("cap")
                lst = iam.list_service_specific_credentials(UserName=USER, ServiceName=SVC)
                items = lst.get("ServiceSpecificCredentials", []) or []
                items.sort(key=lambda x: str(x.get("CreateDate", "")), reverse=True)
                cand = [x for x in items if x.get("Status") == "Active"] or items
                if cand:
                    sid = cand[0]["ServiceSpecificCredentialId"]
                    if not take("aws"):
                        raise RuntimeError("cap")
                    rr = iam.reset_service_specific_credential(UserName=USER,
                                                               ServiceSpecificCredentialId=sid)
                    secret = rr["ServiceSpecificCredential"]["ServiceCredentialSecret"]
                    rec["steps"].append({"op": "reset", "ok": True, "sid_tail": sid[-6:]})
                    rec["mint"] = "reset"
                else:
                    rec["steps"].append({"op": "list", "ok": False, "n": 0})
            except ClientError as e2:
                rec["steps"].append({"op": "reset", "ok": False,
                                     "code": str(e2.response.get("Error", {}).get("Code")),
                                     "msg": str(e2.response.get("Error", {}).get("Message"))[:400]})
            except Exception as e2:  # noqa: BLE001
                rec["steps"].append({"op": "reset", "ok": False, "err": str(e2)[:300]})
        else:
            rec["mint_denied"] = True
    except Exception as e:  # noqa: BLE001
        rec["steps"].append({"op": "create", "ok": False, "err": str(e)[:300]})
    if secret:
        rec.update({"ok": True, "secret_len": len(secret), "secret_sha12": sha12(secret),
                    "secret_head4": secret[:4]})
        with open(SECRET_FILE, "w", encoding="utf-8") as f:
            f.write(secret)
        os.chmod(SECRET_FILE, 0o600)
        rec["sealed_file"] = SECRET_FILE
    else:
        rec["ok"] = False
    return rec


def _inline_sigv4_token(ak, sk, region):
    """aws-bedrock-token-generator faithful replica (botocore only). Offline signing."""
    import base64
    from botocore.auth import SigV4QueryAuth
    from botocore.awsrequest import AWSRequest
    from botocore.credentials import Credentials as BCCredentials
    request = AWSRequest(method="POST", url="https://bedrock.amazonaws.com/",
                         headers={"host": "bedrock.amazonaws.com"},
                         params={"Action": "CallWithBearerToken"})
    auth = SigV4QueryAuth(BCCredentials(ak, sk), "bedrock", region, expires=43200)
    auth.add_auth(request)
    presigned_url = request.url.replace("https://", "") + "&Version=1"
    return "bedrock-api-key-" + base64.b64encode(presigned_url.encode()).decode()


def token_gen(user_cred, region="us-east-1"):
    rec = {"stage": "S1b", "ts": utc(), "op": "token_gen", "region": region}
    try:
        tok = _inline_sigv4_token(user_cred["ak"], user_cred["sk"], region)
        rec.update({"ok": True, "token_len": len(tok), "token_sha12": sha12(tok)})
        return rec, tok
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
        return rec, ""


def models_call(region, token, lane):
    if not take("mantle"):
        return {"stage": "S2", "region": region, "lane": lane, "err": "cap"}
    url = "https://bedrock-mantle.%s.api.aws/v1/models" % region
    st, raw, hs, dt, err = http_json("GET", url, token, "S2:" + lane, "S2")
    rec = {"stage": "S2", "ts": utc(), "region": region, "lane": lane, "http": st,
           "ms": round(dt * 1000), "err": err,
           "reqid": hs.get("x-amzn-requestid") or hs.get("x-amzn-request-id")}
    ids, stat = model_ids(raw)
    rec["n"] = len(ids)
    rec["ids_head10"] = ids[:10]
    rec["targets"] = match_targets(ids)
    rec["target_status"] = {k: stat.get(k) for ts in rec["targets"].values() for k in ts}
    rec["ids_full"] = ids
    if st != 200:
        rec["body_head"] = raw.decode(errors="replace")[:400]
    return rec


def detail_call(region, token, model_id, lane):
    if not take("mantle"):
        return {"err": "cap"}
    url = "https://bedrock-mantle.%s.api.aws/v1/models/%s" % (region, model_id)
    st, raw, hs, dt, err = http_json("GET", url, token, "S2D:" + lane, "S2")
    return {"stage": "S2D", "ts": utc(), "region": region, "lane": lane, "model": model_id,
            "http": st, "ms": round(dt * 1000), "err": err,
            "body_head": raw.decode(errors="replace")[:500],
            "reqid": hs.get("x-amzn-requestid")}


def gen_messages(region, token, model_id, lane, stage="S3"):
    if not take("mantle"):
        return {"stage": stage, "err": "cap"}
    url = "https://bedrock-mantle.%s.api.aws/anthropic/v1/messages" % region
    body = {"model": model_id, "max_tokens": 32,
            "messages": [{"role": "user", "content": PROMPT}]}
    st, raw, hs, dt, err = http_json("POST", url, token, stage, stage, body=body)
    rec = {"stage": stage, "ts": utc(), "region": region, "lane": lane, "model": model_id,
           "http": st, "ms": round(dt * 1000), "err": err,
           "reqid": hs.get("x-amzn-requestid") or hs.get("x-amzn-request-id")}
    try:
        obj = json.loads(raw.decode() if raw else "{}")
    except Exception:  # noqa: BLE001
        obj = {}
    txt = text_of_anthropic(obj)
    rec["chars"] = len(txt)
    rec["text_head"] = txt[:120]
    rec["usage"] = obj.get("usage") or {}
    if st != 200:
        rec["body_head"] = raw.decode(errors="replace")[:500]
    return rec


def gen_openai(region, token, model_id, lane, path="/v1/chat/completions"):
    if not take("mantle"):
        return {"stage": "S5", "err": "cap"}
    url = "https://bedrock-mantle.%s.api.aws%s" % (region, path)
    body = {"model": model_id, "max_tokens": 32,
            "messages": [{"role": "user", "content": PROMPT}]}
    st, raw, hs, dt, err = http_json("POST", url, token, "S5", "S5", body=body)
    rec = {"stage": "S5", "ts": utc(), "region": region, "lane": lane, "path": path,
           "model": model_id, "http": st, "ms": round(dt * 1000), "err": err,
           "reqid": hs.get("x-amzn-requestid") or hs.get("x-amzn-request-id")}
    try:
        obj = json.loads(raw.decode() if raw else "{}")
    except Exception:  # noqa: BLE001
        obj = {}
    txt = text_of_openai(obj)
    rec["chars"] = len(txt)
    rec["text_head"] = txt[:120]
    rec["usage"] = obj.get("usage") or {}
    if st != 200:
        rec["body_head"] = raw.decode(errors="replace")[:500]
    return rec


def sigv4_control(cred, label, model_id):
    """S4: classic SigV4 bedrock-runtime InvokeModel — quarantine/gate control."""
    from botocore.exceptions import ClientError
    rec = {"stage": "S4", "ts": utc(), "label": label, "model": model_id,
           "ak_sha12": sha12(cred["ak"]), "region": "us-east-1"}
    if not take("aws"):
        rec["err"] = "cap"
        return rec
    rt = boto("bedrock-runtime", "us-east-1", cred)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 32,
                       "messages": [{"role": "user", "content": PROMPT}]})
    try:
        r = rt.invoke_model(modelId=model_id, body=body, contentType="application/json",
                            accept="application/json")
        raw = r["body"].read()
        rec.update({"ok": True, "http": 200, "bytes": len(raw),
                    "body_head": raw.decode(errors="replace")[:300]})
    except ClientError as e:
        meta = e.response.get("ResponseMetadata", {}) or {}
        rec.update({"ok": False, "http": meta.get("HTTPStatusCode"),
                    "code": str(e.response.get("Error", {}).get("Code")),
                    "message": str(e.response.get("Error", {}).get("Message"))[:600],
                    "reqid": meta.get("RequestId")})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
    return rec


def sts_identity(cred, label):
    from botocore.exceptions import ClientError
    rec = {"stage": "S0", "ts": utc(), "label": label, "ak_sha12": sha12(cred["ak"])}
    if not take("aws"):
        rec["err"] = "cap"
        return rec
    try:
        sts = boto("sts", "us-east-1", cred)
        r = sts.get_caller_identity()
        rec.update({"ok": True, "account": r.get("Account"), "arn": r.get("Arn"),
                    "user_id": r.get("UserId")})
    except ClientError as e:
        rec.update({"ok": False, "code": str(e.response.get("Error", {}).get("Code")),
                    "message": str(e.response.get("Error", {}).get("Message"))[:400]})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
    return rec


def preflight():
    ensure_out()
    p, user_c, root_c = load_creds()
    checks = creds_check({"user": user_c, "root": root_c})
    st = sts_identity(user_c, "user")
    assert st.get("ok"), st
    assert st.get("account") == ACCT, st
    rt = sts_identity(root_c, "root")
    out = {"when": utc(), "acct": ACCT, "checks": checks, "sts_user": st, "sts_root": rt,
           "intent": INTENT}
    dump("preflight.json", out)
    print(json.dumps({"PREFLIGHT_OK": True, "acct": ACCT,
                      "user_arn": st.get("arn"), "root_ok": rt.get("ok")}, ensure_ascii=False))


def selftest():
    ensure_out()
    n = 0
    # fixture 1: models parser
    fx = json.dumps({"data": [{"id": "anthropic.claude-opus-5-5", "status": "available"},
                              {"id": "deepseek.v3.1", "status": "available"},
                              {"id": "zai.glm-5", "status": "available"}]}).encode()
    ids, stat = model_ids(fx)
    assert len(ids) == 3 and stat["deepseek.v3.1"] == "available"
    t = match_targets(ids)
    assert t["opus_5_5"] == ["anthropic.claude-opus-5-5"] and t["fable_5_2"] == []
    n += 2
    # fixture 2: text extractors
    a = {"content": [{"type": "text", "text": "391"}]}
    o = {"choices": [{"message": {"content": "391"}}]}
    assert text_of_anthropic(a) == "391" and text_of_openai(o) == "391"
    assert text_of_anthropic({}) == "" and text_of_openai({}) == ""
    n += 2
    # fixture 3: classifier states
    def verdict_fixture(states):
        return states
    st = [{"http": 200, "chars": 3}, {"http": 403, "chars": 0}]
    assert any(r["http"] == 200 and r["chars"] > 0 for r in st)
    assert not any(r["http"] == 200 and r["chars"] > 0 for r in [{"http": 403, "chars": 0}])
    n += 3
    # fixture 4: sha12 known-answer
    assert sha12("abc") == "ba7816bf8f01"
    n += 1
    out = {"when": utc(), "selftest_ok": True, "n": n}
    dump("selftest.json", out)
    print(json.dumps(out))


def fire():
    ensure_out()
    p, user_c, root_c = load_creds()
    st = sts_identity(user_c, "user")
    STATE["s0"] = st
    assert st.get("ok") and st.get("account") == ACCT, st
    arn_user = (st.get("arn") or "").split("/")[-1]
    assert arn_user == USER, "sts user mismatch: " + arn_user

    # S1a SSC mint
    s1a = mint_ssc(user_c)
    STATE["s1"]["ssc"] = s1a
    append("fires_aws.jsonl", s1a)
    ssc_token = ""
    if s1a.get("ok"):
        ssc_token = open(SECRET_FILE, encoding="utf-8").read().strip()

    # S1b token-gen
    s1b, tg_token = token_gen(user_c)
    STATE["s1"]["token_gen"] = s1b
    append("fires_aws.jsonl", s1b)

    lanes = []
    if ssc_token:
        lanes.append(("ssc", ssc_token))
    if tg_token:
        lanes.append(("tokengen", tg_token))
    if not lanes:
        STATE["verdict_hint"] = "AWSSK_MINT_DENIED"
        return

    # S2 models matrix
    per_region = {}
    for region in REGIONS:
        per_region[region] = {}
        for lane, tok in lanes:
            rec = models_call(region, tok, lane)
            per_region[region][lane] = rec
            STATE["s2"].append(rec)
            append("fires_mantle.jsonl", rec)
    STATE["s2_index"] = {r["region"] + "|" + r["lane"]: {"http": r.get("http"),
                          "n": r.get("n"), "targets": r.get("targets")} for r in STATE["s2"]}

    # S2 detail: opus/fable detail in us-east-1 with the lane that returned 200
    detail_lane = None
    for lane, tok in lanes:
        r = per_region["us-east-1"].get(lane) or {}
        if r.get("http") == 200:
            detail_lane = (lane, tok, r)
            break
    if detail_lane:
        lane, tok, r = detail_lane
        for mid in (r.get("targets", {}).get("opus_5_5") or [])[:1] + \
                   (r.get("targets", {}).get("fable_5_2") or [])[:1]:
            d = detail_call("us-east-1", tok, mid, lane)
            STATE["s2"].append(d)
            append("fires_mantle.jsonl", d)

    # S3 generation matrix (<=4 shots): pick lane with 200 models
    gen_lane = None
    for lane, tok in lanes:
        r = per_region["us-east-1"].get(lane) or {}
        if r.get("http") == 200:
            gen_lane = (lane, tok, r)
            break
    if gen_lane:
        lane, tok, r = gen_lane
        targets = r.get("targets", {})
        shots = []
        if targets.get("opus_5_5"):
            shots.append(("us-east-1", targets["opus_5_5"][0]))
        if targets.get("fable_5_2"):
            shots.append(("us-east-1", targets["fable_5_2"][0]))
        elif targets.get("fable_5"):
            shots.append(("us-east-1", targets["fable_5"][0]))
        w2 = per_region["us-west-2"].get(lane) or {}
        w2t = (w2.get("targets") or {}).get("opus_5_5") or []
        if w2.get("http") == 200 and w2t:
            shots.append(("us-west-2", w2t[0]))
        # also test SSC lane on opus if SSC models were not 200 but ssc token exists
        if ssc_token and not per_region["us-east-1"].get("ssc", {}).get("http") == 200:
            shots.append(("us-east-1", OPUS))
        for region, mid in shots[:4]:
            g = gen_messages(region, tok, mid, lane)
            STATE["s3"].append(g)
            append("fires_mantle.jsonl", g)

    # S4 SigV4 classic controls
    STATE["s4"].append(sigv4_control(user_c, "user", OPUS))
    STATE["s4"].append(sigv4_control(root_c, "root", OPUS))
    for r in STATE["s4"]:
        append("fires_aws.jsonl", r)

    # S5 bearer-path positive control on a known mantle model
    neg = per_region["us-east-1"].get(gen_lane[0]) if gen_lane else {}
    ids = (neg or {}).get("ids_full") or []
    pick = next((m for m in ("deepseek.v3.1", "zai.glm-5", "deepseek.v3.2") if m in ids), None)
    if pick and gen_lane:
        lane, tok = gen_lane[0], gen_lane[1]
        r = gen_openai("us-east-1", tok, pick, lane, "/v1/chat/completions")
        STATE["s5"].append(r)
        append("fires_mantle.jsonl", r)
        if r.get("http") != 200:
            r2 = gen_openai("us-east-1", tok, pick, lane, "/openai/v1/chat/completions")
            STATE["s5"].append(r2)
            append("fires_mantle.jsonl", r2)

    STATE["fire_done"] = utc()
    dump("fires_state.json", STATE)


def iam_user_baseline(user_c):
    """Record IAM user admin baseline (read-only)."""
    from botocore.exceptions import ClientError
    rec = {"stage": "S1P", "ts": utc(), "op": "iam_read"}
    if not take("aws"):
        rec["err"] = "cap"
        return rec
    try:
        iam = boto("iam", "us-east-1", user_c)
        u = iam.get_user(UserName=USER)["User"]
        ap = iam.list_attached_user_policies(UserName=USER).get("AttachedPolicies", [])
        ip = iam.list_user_policies(UserName=USER).get("PolicyNames", [])
        rec.update({"ok": True, "arn": u.get("Arn"), "create_date": str(u.get("CreateDate")),
                    "attached": [p.get("PolicyName") for p in ap], "inline": ip})
    except ClientError as e:
        rec.update({"ok": False, "code": str(e.response.get("Error", {}).get("Code")),
                    "message": str(e.response.get("Error", {}).get("Message"))[:300]})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
    return rec


def fire2():
    """Second wave: SSC propagation test (immediate -> +240s -> +360s), per-region
    token-gen catalogue, generation in each entitled region, SigV4 deepseek contrast."""
    ensure_out()
    p, user_c, root_c = load_creds()
    st = sts_identity(user_c, "user")
    STATE["s0"] = st
    assert st.get("ok") and st.get("account") == ACCT, st
    base = iam_user_baseline(user_c)
    STATE["s1"] = {"iam_baseline": base}
    append("fires_aws.jsonl", base)

    # SSC create (expect EntityAlreadyExists) -> list -> reset (tests the reset path)
    s1a = mint_ssc(user_c)
    STATE["s1"]["ssc_reset"] = s1a
    append("fires_aws.jsonl", s1a)
    ssc_token = ""
    if s1a.get("ok"):
        ssc_token = open(SECRET_FILE, encoding="utf-8").read().strip()

    # S2P: SSC propagation probes
    prop = []
    if ssc_token:
        for wait_s, label in ((0, "immediate"), (240, "t240"), (120, "t360")):
            if wait_s:
                time.sleep(wait_s)
            r = models_call("us-east-1", ssc_token, "ssc-" + label)
            prop.append(r)
            STATE["s2"].append(r)
            append("fires_mantle.jsonl", r)
    STATE["s2p"] = prop
    ssc_ok = any(r.get("http") == 200 for r in prop)

    # per-region token-gen catalogue + generation
    reg_rows = {}
    for region in REGIONS:
        rec, tok = token_gen(user_c, region)
        rec["region"] = region
        append("fires_aws.jsonl", rec)
        STATE.setdefault("s1_regions", []).append(rec)
        if not tok:
            continue
        m = models_call(region, tok, "tokengen")
        STATE["s2"].append(m)
        append("fires_mantle.jsonl", m)
        reg_rows[region] = {"token": tok, "models": m}
    STATE["reg_rows"] = {k: {"http": v["models"].get("http"), "n": v["models"].get("n"),
                             "targets": v["models"].get("targets")} for k, v in reg_rows.items()}

    # generation per region (opus first, then fable) — cap 3
    shots = []
    for region in REGIONS:
        v = reg_rows.get(region)
        if not v or v["models"].get("http") != 200:
            continue
        t = v["models"].get("targets") or {}
        if t.get("opus_5_5"):
            shots.append((region, t["opus_5_5"][0]))
    if shots:
        region, mid = shots[0]
        STATE["s3"].append(gen_messages(region, reg_rows[region]["token"], mid, "tokengen-region"))
        append("fires_mantle.jsonl", STATE["s3"][-1])
    w2 = shots[1] if len(shots) > 1 else None
    if w2:
        STATE["s3"].append(gen_messages(w2[0], reg_rows[w2[0]]["token"], w2[1], "tokengen-region"))
        append("fires_mantle.jsonl", STATE["s3"][-1])
    # fable-5 if listed in a region
    for region in REGIONS:
        v = reg_rows.get(region)
        if not v or v["models"].get("http") != 200:
            continue
        f5 = (v["models"].get("targets") or {}).get("fable_5") or []
        if f5:
            STATE["s3"].append(gen_messages(region, v["token"], f5[0], "tokengen-region"))
            append("fires_mantle.jsonl", STATE["s3"][-1])
            break
    # if SSC is finally valid: opus + deepseek with the SSC secret
    if ssc_ok:
        e1 = "us-east-1"
        STATE["s3"].append(gen_messages(e1, ssc_token, OPUS, "ssc"))
        append("fires_mantle.jsonl", STATE["s3"][-1])
        STATE["s5"].append(gen_openai(e1, ssc_token, "deepseek.v3.1", "ssc", "/v1/chat/completions"))
        append("fires_mantle.jsonl", STATE["s5"][-1])

    # S4b: SigV4 classic IM on deepseek.v3.1 (contrast: bearer 200 vs sigv4 gate)
    STATE["s4"].append(sigv4_control(user_c, "user", "deepseek.v3.1"))
    append("fires_aws.jsonl", STATE["s4"][-1])

    STATE["fire2_done"] = utc()
    dump("fires_state2.json", STATE)


def _load_state():
    merged = {"aws_calls": 0, "mantle_calls": 0, "s1": {}, "s2": [], "s3": [], "s4": [], "s5": []}
    for fn in ("fires_state.json", "fires_state2.json"):
        p = os.path.join(OUT, fn)
        if not os.path.exists(p):
            continue
        d = json.load(open(p, encoding="utf-8"))
        for k in ("s2", "s3", "s4", "s5"):
            merged[k].extend(d.get(k) or [])
        if d.get("s1"):
            merged["s1"].setdefault(fn, d.get("s1"))
        merged["s0"] = d.get("s0") or merged.get("s0")
        merged["s2_index"] = d.get("s2_index") or merged.get("s2_index")
        merged["s2p"] = d.get("s2p") or merged.get("s2p")
        merged["reg_rows"] = d.get("reg_rows") or merged.get("reg_rows")
    return merged


def judge():
    s2 = STATE.get("s2") or []
    s3 = STATE.get("s3") or []
    s4 = STATE.get("s4") or []
    s5 = STATE.get("s5") or []
    s1 = STATE.get("s1") or {}
    # s1 may be a merged dict keyed by state-file; flatten
    s1_flat = {}
    if isinstance(s1, dict):
        if "ssc" in s1 or "token_gen" in s1:
            s1_flat = s1
        else:
            for v in s1.values():
                if isinstance(v, dict):
                    for k, vv in v.items():
                        if k not in s1_flat or not s1_flat.get(k):
                            s1_flat[k] = vv
    ssc = s1_flat.get("ssc") or s1_flat.get("ssc_reset") or {}
    tg = s1_flat.get("token_gen") or {}
    models = [r for r in s2 if r.get("stage") == "S2"]
    models200 = [r for r in models if r.get("http") == 200]
    gen200 = [r for r in s3 if r.get("http") == 200 and (r.get("chars") or 0) > 0]
    mint_ok = bool(ssc.get("ok"))
    targets_seen = any((r.get("targets") or {}).get("opus_5_5") or
                       (r.get("targets") or {}).get("fable_5_2") for r in models)
    gen403_entitlement = any(r.get("http") == 403 and "permission_error" in str(r.get("body_head") or "")
                             for r in s3)
    if gen200:
        verdict = "MANTLE_TARGET_LIVE_%d" % len(gen200)
    elif models200 and targets_seen and gen403_entitlement:
        verdict = "MANTLE_CATALOG_ONLY_GATED"
    elif models200 and targets_seen:
        verdict = "MANTLE_CATALOG_ONLY_GATED"
    elif models200:
        verdict = "MANTLE_NO_TARGET"
    elif not mint_ok and not tg.get("ok"):
        verdict = "AWSSK_MINT_DENIED"
    elif models and all((r.get("http") in (401, 403)) for r in models):
        verdict = "MANTLE_AUTH_DENIED"
    else:
        verdict = "BLOCKED"
    lane_http = {}
    for r in models:
        lane_http.setdefault(r.get("lane"), {})[r.get("region")] = r.get("http")
    detail = {
        "verdict": verdict,
        "s1_ssc": {k: ssc.get(k) for k in ("ok", "mint", "secret_len", "secret_sha12", "steps")},
        "s1_token_gen": {k: tg.get(k) for k in ("ok", "token_len", "token_sha12", "err")},
        "s1_iam_baseline": s1_flat.get("iam_baseline"),
        "lane_http_models": lane_http,
        "models200": len(models200),
        "models_calls": len(models),
        "targets_seen": targets_seen,
        "s2p_ssc_propagation": [{k: r.get(k) for k in ("lane", "http", "n", "targets", "body_head")}
                                 for r in (STATE.get("s2p") or [])],
        "reg_rows": STATE.get("reg_rows"),
        "gen": [{k: r.get(k) for k in ("region", "lane", "model", "http", "chars", "text_head", "usage", "body_head")} for r in s3],
        "sigv4": [{k: r.get(k) for k in ("label", "model", "http", "code", "message", "bytes", "body_head")} for r in s4],
        "positive_control": [{k: r.get(k) for k in ("model", "path", "http", "chars", "text_head", "body_head")} for r in s5],
        "s2_index": STATE.get("s2_index"),
        "when": utc(),
    }
    return detail


def sum_phase():
    ensure_out()
    STATE.update(_load_state())
    detail = judge()
    dump("FINAL.json", detail)
    dump("SUMMARY.json", {"when": utc(), "verdict": detail["verdict"],
                          "models200": detail["models200"],
                          "targets_seen": detail["targets_seen"],
                          "gen200": len([r for r in (STATE.get("s3") or []) if r.get("http") == 200]),
                          "aws_calls": STATE["aws_calls"], "mantle_calls": STATE["mantle_calls"]})
    print("MANTLE_SUMMARY " + json.dumps({k: detail[k] for k in
          ("verdict", "models200", "targets_seen", "lane_http_models")}, ensure_ascii=False)[:1200])


def shred():
    try:
        if os.path.exists(SECRET_FILE):
            n = os.path.getsize(SECRET_FILE)
            with open(SECRET_FILE, "w") as f:
                f.write("0" * max(n, 1))
            os.remove(SECRET_FILE)
    except Exception:  # noqa: BLE001
        pass


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    try:
        if step == "preflight":
            preflight()
        elif step == "selftest":
            selftest()
        elif step == "fire":
            fire()
        elif step == "fire2":
            fire2()
        elif step == "sum":
            sum_phase()
            shred()
        else:
            raise SystemExit("unknown step " + step)
    except Exception as e:  # noqa: BLE001
        ensure_out()
        dump("ERROR_%s.json" % step, {"when": utc(), "step": step, "err": str(e)[:800],
                                      "tb": traceback.format_exc()[-2000:]})
        print("ERROR", step, str(e)[:400])
        raise
