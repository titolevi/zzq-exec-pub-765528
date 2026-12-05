#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CURREAD (intent 770742): read the account's legacy hourly CUR report from S3 and
attribute Bedrock / bedrock-agent-runtime (OptimizePrompt) spend for the
2026-12-05 08:45:50-08:53:39Z window (142 x HTTP 200 OP calls, fact#770495).

Runs ONLY on a GitHub Actions runner (environment opscale, secret CURREAD_KEYS).
Zero Bedrock invoke / zero IAM / zero relay. STS GetCallerIdentity + S3 read-only.

Phases: preflight / selftest / fire / sum
"""
import csv
import gzip
import hashlib
import json
import os
import sys
import time
from datetime import datetime, timezone

OUT = os.environ.get("OUT_DIR", "out_curread")
ACCT = "449595733861"
BUCKET = "billaudit-733861-766381-c4c1cd"
PREFIX = "billaudit/766381/"
TARGET_HOUR = "2026-12-05T08:00:00Z"          # OP calls 08:45:50-08:53:39Z
WIN_HOURS = ("2026-12-05T07:00:00Z", "2026-12-05T08:00:00Z",
             "2026-12-05T09:00:00Z", "2026-12-05T10:00:00Z")
MAX_OBJECTS = 10
MAX_BYTES = 200 * 1024 * 1024
RAW_KEEP_LIMIT = 120 * 1024 * 1024
CAP_ROWS = 2000
CAP_PRODUCTS = 40
BEDROCK_KW = ("bedrock", "optimizeprompt", "optimizedprompt", "generateoptimizedprompt",
              "invokeinlineagent", "invokemodel", "invoke_model")


def utc(ts=None):
    return datetime.fromtimestamp(ts if ts is not None else time.time(),
                                  timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def sha12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def jdump(name, obj):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, name)
    with open(p, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1, default=str)
    print("WROTE %s (%dB)" % (p, os.path.getsize(p)))
    return p


def jload(name):
    try:
        return json.load(open(os.path.join(OUT, name), encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def get_creds():
    p = json.loads(os.environ["CURREAD_KEYS"])
    assert str(p["acct"]) == ACCT, "secret acct mismatch"
    assert p.get("ak_root") and p.get("sk_root"), "root key absent in secret"
    return p


def boto_client(svc, ak, sk, region="us-east-1", read_to=180):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 3}, connect_timeout=10, read_timeout=read_to)
    return boto3.client(svc, region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


def norm_hour(s):
    if not s:
        return None
    t = s.strip()
    if t.endswith("Z"):
        t = t[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(t)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:00:00Z")


def fnum(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def is_bedrock(prod_code, prod_name, usage_type, operation, desc):
    s = " ".join((prod_code or "", prod_name or "", usage_type or "",
                  operation or "", desc or "")).lower()
    return any(k in s for k in BEDROCK_KW)


class Acc:
    """Streaming accumulator over legacy CUR line items."""

    def __init__(self):
        self.n_rows = 0
        self.total_cost = 0.0
        self.usage_cost = 0.0
        self.min_hour = None
        self.max_hour = None
        self.payers = set()
        self.usage_accts = set()
        self.line_types = {}
        self.bedrock_rows_total = 0
        self.bedrock_cost_total = 0.0
        self.bedrock_rows = []
        self.bedrock_hourly = {}
        self.window = {}
        self.top = {}
        self.distinct = set()
        self.kw_hits = set()
        self.errors = []

    def add(self, row):
        usage_type = (row.get("lineItem/UsageType") or "").strip()
        prod_code = (row.get("lineItem/ProductCode") or "").strip()
        prod_name = (row.get("product/ProductName") or "").strip()
        op = (row.get("lineItem/Operation") or "").strip()
        desc = (row.get("lineItem/LineItemDescription") or "").strip()
        hour = norm_hour(row.get("lineItem/UsageStartDate"))
        cost = fnum(row.get("lineItem/UnblendedCost"))
        amount = fnum(row.get("lineItem/UsageAmount"))
        lt = (row.get("lineItem/LineItemType") or "").strip()
        acct = (row.get("lineItem/UsageAccountId") or "").strip()
        payer = (row.get("bill/PayerAccountId") or "").strip()
        if acct:
            self.usage_accts.add(acct)
        if payer:
            self.payers.add(payer)
        self.n_rows += 1
        self.total_cost += cost
        if lt == "Usage":
            self.usage_cost += cost
        self.line_types[lt] = self.line_types.get(lt, 0) + 1
        if hour:
            if self.min_hour is None or hour < self.min_hour:
                self.min_hour = hour
            if self.max_hour is None or hour > self.max_hour:
                self.max_hour = hour
        key = (prod_code, usage_type)
        t = self.top.get(key)
        if t is None:
            t = self.top[key] = [0.0, 0.0, 0]
        t[0] += cost
        t[1] += amount
        t[2] += 1
        if len(self.distinct) < 5000:
            self.distinct.add(key)
        low = " ".join(key).lower() + " " + op.lower()
        for kw in ("optimizeprompt", "optimizedprompt", "generateoptimizedprompt",
                   "invokeinlineagent", "invokemodel", "bedrock"):
            if kw in low:
                self.kw_hits.add((key[0], key[1], op))
                break
        bed = is_bedrock(prod_code, prod_name, usage_type, op, desc)
        if bed:
            self.bedrock_rows_total += 1
            self.bedrock_cost_total += cost
            if len(self.bedrock_rows) < CAP_ROWS:
                self.bedrock_rows.append({
                    "hour": hour, "product_code": prod_code, "product_name": prod_name,
                    "usage_type": usage_type, "operation": op, "amount": round(amount, 6),
                    "cost": round(cost, 6), "line_type": lt,
                    "resource_id": (row.get("lineItem/ResourceId") or "")[:160],
                    "desc": desc[:160]})
            hk = (hour, prod_code, usage_type, op)
            h = self.bedrock_hourly.get(hk)
            if h is None:
                h = self.bedrock_hourly[hk] = [0.0, 0.0, 0]
            h[0] += cost
            h[1] += amount
            h[2] += 1
        if hour in WIN_HOURS:
            byprod = self.window.setdefault(hour, {})
            p = byprod.get(prod_code)
            if p is None:
                p = byprod[prod_code] = [0.0, 0.0, 0, 0.0, 0]
            p[0] += cost
            p[1] += amount
            p[2] += 1
            if bed:
                p[3] += cost
                p[4] += 1

    def summary(self):
        def rnd(x):
            return round(x, 6)
        win = {}
        for hour in WIN_HOURS:
            byprod = self.window.get(hour, {})
            prods = sorted(([k, rnd(v[0]), rnd(v[1]), v[2], rnd(v[3]), v[4]]
                            for k, v in byprod.items()), key=lambda x: -x[1])[:CAP_PRODUCTS]
            all_rows = sum(v[2] for v in byprod.values())
            b_rows = sum(v[4] for v in byprod.values())
            win[hour] = {
                "all_rows": all_rows, "all_cost": rnd(sum(v[0] for v in byprod.values())),
                "bedrock_rows": b_rows,
                "bedrock_cost": rnd(sum(v[3] for v in byprod.values())),
                "non_bedrock_rows": all_rows - b_rows,
                "products": prods, "distinct_products": len(byprod)}
        bh = sorted(([k[0], k[1], k[2], k[3], rnd(v[0]), rnd(v[1]), v[2]]
                     for k, v in self.bedrock_hourly.items()), key=lambda x: (x[0] or "", x[1]))
        top = sorted(([k[0], k[1], rnd(v[0]), rnd(v[1]), v[2]]
                      for k, v in self.top.items()), key=lambda x: -x[2])
        grand = rnd(self.total_cost)
        return {
            "n_rows": self.n_rows, "total_cost": grand, "usage_cost": rnd(self.usage_cost),
            "coverage": {"min_hour": self.min_hour, "max_hour": self.max_hour},
            "payers": sorted(self.payers)[:10], "usage_accounts": sorted(self.usage_accts)[:10],
            "line_types": self.line_types,
            "bedrock_rows_total": self.bedrock_rows_total,
            "bedrock_cost_total": rnd(self.bedrock_cost_total),
            "bedrock_rows": self.bedrock_rows[:CAP_ROWS],
            "bedrock_hourly": bh,
            "window": win,
            "top_usage_types": top[:10],
            "top_usage_types_total_keys": len(top),
            "top_usage_types_all_capped": top[:200],
            "kw_hits": sorted([[a, b, c] for a, b, c in self.kw_hits])[:200],
            "errors": self.errors[:20],
        }


def parse_csv_bytes(raw, acc):
    """Parse a (possibly gzipped) CUR csv byte blob into acc."""
    if raw[:2] == b"\x1f\x8b":
        raw = gzip.decompress(raw)
    text = raw.decode("utf-8-sig", errors="replace")
    rd = csv.DictReader(text.splitlines())
    if not rd.fieldnames:
        acc.errors.append("no_header")
        return 0
    n = 0
    for row in rd:
        try:
            acc.add(row)
            n += 1
        except Exception as e:  # noqa: BLE001
            if len(acc.errors) < 20:
                acc.errors.append("row:%s" % str(e)[:160])
    return n


# ------------------------------------------------------------------ preflight

def phase_preflight():
    p = get_creds()
    res = {"when": utc(), "intent": "770742", "acct_sha12": sha12(ACCT),
           "ak_root_sha12": sha12(p["ak_root"])}
    r = boto_client("sts", p["ak_root"], p["sk_root"]).get_caller_identity()
    res["root"] = {"Account": r.get("Account"), "Arn": r.get("Arn")}
    res["identity_ok"] = (r.get("Account") == ACCT)
    jdump("identity.json", res)
    if not res["identity_ok"]:
        raise SystemExit("PREFLIGHT_FAIL acct mismatch: %s" % res)
    print("PREFLIGHT_OK acct=%s arn=%s" % (r.get("Account"), r.get("Arn")))


# ------------------------------------------------------------------ selftest

FIX_HEADER = ("bill/PayerAccountId,lineItem/UsageAccountId,lineItem/UsageStartDate,"
              "lineItem/ProductCode,lineItem/UsageType,lineItem/Operation,"
              "lineItem/UsageAmount,lineItem/UnblendedCost,lineItem/LineItemType,"
              "lineItem/LineItemDescription,lineItem/ResourceId,product/ProductName")


def classify(summary, listing_error=None, access_denied=None, no_objects=False):
    """CURREAD verdict per intent: CUR_OP_BILLED / CUR_OP_FREE / CUR_NO_DATA_YET /
    CUR_ACCESS_DENIED / BLOCKED."""
    if access_denied:
        return {"verdict": "CUR_ACCESS_DENIED", "reason": str(access_denied)[:500]}
    if listing_error:
        return {"verdict": "BLOCKED", "reason": "listing_error: %s" % str(listing_error)[:480]}
    if no_objects or not summary:
        return {"verdict": "CUR_NO_DATA_YET",
                "reason": "no CUR objects delivered yet under %s" % PREFIX}
    cov = summary.get("coverage") or {}
    cov_max = cov.get("max_hour")
    win = summary.get("window") or {}
    th = win.get(TARGET_HOUR) or {}
    b_rows = int(th.get("bedrock_rows") or 0)
    b_cost = float(th.get("bedrock_cost") or 0.0)
    nb_rows = int(th.get("non_bedrock_rows") or 0)
    later_covered = bool(cov_max and cov_max >= "2026-12-05T09:00:00Z")
    hour_present = bool(cov_max and cov_max >= TARGET_HOUR)
    base = {"coverage_max": cov_max, "target_bedrock_rows": b_rows,
            "target_bedrock_cost": round(b_cost, 6),
            "target_non_bedrock_rows": nb_rows, "later_covered": later_covered}
    if b_rows > 0 and b_cost > 0:
        base.update({"verdict": "CUR_OP_BILLED",
                     "reason": "bedrock rows with cost>0 inside 2026-12-05T08:00Z hour"})
        return base
    if not hour_present:
        base.update({"verdict": "CUR_NO_DATA_YET",
                     "reason": "CUR coverage ends at %s (before target hour)" % cov_max})
        return base
    if nb_rows > 0:
        base.update({"verdict": "CUR_OP_FREE",
                     "reason": "target hour covered, other AWS service rows present (%d), "
                               "bedrock rows=%d cost=%s" % (nb_rows, b_rows, b_cost)})
        return base
    adj = sum(int((win.get(h) or {}).get("all_rows") or 0)
              for h in WIN_HOURS if h != TARGET_HOUR)
    if hour_present and adj > 0:
        base.update({"verdict": "CUR_OP_FREE",
                     "reason": "target hour covered (max=%s) with 0 rows, adjacent hours "
                               "have %d rows; no bedrock line" % (cov_max, adj)})
        return base
    base.update({"verdict": "CUR_NO_DATA_YET",
                 "reason": "target hour at coverage edge with no control rows; late "
                           "refresh may still deliver data"})
    return base


def fixture(rows):
    a = Acc()
    body = FIX_HEADER + "\n" + "\n".join(rows) + "\n"
    parse_csv_bytes(body.encode(), a)
    return a.summary()


def phase_selftest():
    res = {"when": utc()}
    fx_billed = fixture([
        "449595733861,449595733861,2026-12-05 07:00:00+00:00,AmazonS3,TimedStorage,PutObject,1,0.5,Usage,,",
        "449595733861,449595733861,2026-12-05 08:00:00+00:00,AmazonBedrock,USE1-GenerateOptimizedPrompt,OptimizePrompt,1,0.12,Usage,,,Amazon Bedrock",
        "449595733861,449595733861,2026-12-05 08:00:00+00:00,AmazonEC2,BoxUsage,RunInstances,1,1.0,Usage,,",
    ])
    fx_free = fixture([
        "449595733861,449595733861,2026-12-05 08:00:00+00:00,AmazonEC2,BoxUsage,RunInstances,1,1.0,Usage,,",
        "449595733861,449595733861,2026-12-05 09:00:00+00:00,AmazonEC2,BoxUsage,RunInstances,1,1.0,Usage,,",
    ])
    fx_nodata = fixture([
        "449595733861,449595733861,2026-12-04 23:00:00+00:00,AmazonEC2,BoxUsage,RunInstances,1,1.0,Usage,,",
    ])
    got = [classify(fx_billed)["verdict"], classify(fx_free)["verdict"],
           classify(fx_nodata)["verdict"],
           classify(None, access_denied="AccessDenied: denied")["verdict"]]
    want = ["CUR_OP_BILLED", "CUR_OP_FREE", "CUR_NO_DATA_YET", "CUR_ACCESS_DENIED"]
    # gzip roundtrip of the billed fixture
    import gzip as _gz
    raw = _gz.compress((FIX_HEADER + "\n" + "449595733861,449595733861,"
                        "2026-12-05 08:00:00+00:00,AmazonBedrock,USE1-GenerateOptimizedPrompt,"
                        "OptimizePrompt,1,0.12,Usage,,,Amazon Bedrock\n").encode())
    a2 = Acc()
    n2 = parse_csv_bytes(raw, a2)
    res.update({"fixtures": list(zip(want, got)), "gz_roundtrip_rows": n2,
                "billed_probe": {k: fx_billed["window"][TARGET_HOUR].get(k)
                                 for k in ("bedrock_rows", "bedrock_cost", "non_bedrock_rows")},
                "selftest_ok": got == want and n2 == 1 and fx_billed["bedrock_rows_total"] == 1})
    jdump("selftest.json", res)
    if not res["selftest_ok"]:
        raise SystemExit("SELFTEST_FAIL %s" % res)
    print("SELFTEST_OK fixtures=%s" % got)


# ------------------------------------------------------------------ fire

def phase_fire():
    p = get_creds()
    ak, sk = p["ak_root"], p["sk_root"]
    out = {"when": utc(), "intent": "770742", "bucket": BUCKET, "prefix": PREFIX,
           "listing_error": None, "access_denied": None, "objects": [],
           "downloaded": [], "parse": {}, "manifest": {}, "summary": None}
    s3 = boto_client("s3", ak, sk, "us-east-1", read_to=300)
    keys = []
    try:
        tok = None
        for _ in range(4):
            kw = {"Bucket": BUCKET, "Prefix": PREFIX, "MaxKeys": 1000}
            if tok:
                kw["ContinuationToken"] = tok
            r = s3.list_objects_v2(**kw)
            for o in r.get("Contents", []):
                keys.append({"Key": o["Key"], "Size": o.get("Size"),
                             "LastModified": o.get("LastModified").isoformat()
                             if o.get("LastModified") else None,
                             "ETag": (o.get("ETag") or "").strip('"')})
            if not r.get("IsTruncated"):
                break
            tok = r.get("NextContinuationToken")
    except Exception as e:  # noqa: BLE001
        msg = str(e)
        if "AccessDenied" in msg or "403" in msg:
            out["access_denied"] = msg[:800]
        else:
            out["listing_error"] = msg[:800]
        jdump("s3_listing.json", out)
        print("LIST_FAIL %s" % msg[:400])
        return
    out["objects"] = keys[:200]
    out["objects_total"] = len(keys)
    print("LIST_OK objects=%d" % len(keys))
    manifests = [k for k in keys if k["Key"].endswith("Manifest.json")]
    shards = [k for k in keys if k["Key"].endswith(".csv.gz")]
    if not manifests and not shards:
        jdump("s3_listing.json", out)
        return
    # newest manifest
    manifests.sort(key=lambda k: k["LastModified"] or "", reverse=True)
    man_key = manifests[0]["Key"] if manifests else None
    man = None
    if man_key:
        try:
            r = s3.get_object(Bucket=BUCKET, Key=man_key)
            raw = r["Body"].read()
            jdump("manifest_raw.json", {"key": man_key, "bytes": len(raw),
                                        "body": raw.decode("utf-8", errors="replace")[:8000]})
            man = json.loads(raw.decode("utf-8", errors="replace"))
            cols = [c.get("name") if isinstance(c, dict) else str(c)
                    for c in (man.get("columns") or [])]
            out["manifest"] = {"key": man_key, "bytes": len(raw),
                               "reportName": man.get("reportName"),
                               "billingPeriod": man.get("billingPeriod"),
                               "reportCreationDate": man.get("reportCreationDate"),
                               "compression": man.get("compression"),
                               "dataFiles": (man.get("dataFiles") or [])[:MAX_OBJECTS],
                               "columns_n": len(cols),
                               "has_cols": {c: (c in cols) for c in
                                            ("lineItem/UsageStartDate", "lineItem/ProductCode",
                                             "lineItem/UsageType", "lineItem/UnblendedCost",
                                             "lineItem/UsageAmount", "lineItem/Operation")}}
        except Exception as e:  # noqa: BLE001
            out["manifest"] = {"key": man_key, "error": str(e)[:500]}
    # shard selection: manifest dataFiles first, else listing csv.gz
    files = []
    if man and man.get("dataFiles"):
        for d in man["dataFiles"]:
            files.append({"Key": d.get("key"), "Size": d.get("size"),
                          "md5": d.get("md5")})
    if not files:
        shards.sort(key=lambda k: k["LastModified"] or "", reverse=True)
        files = [{"Key": k["Key"], "Size": k["Size"], "md5": None} for k in shards]
    files = [f for f in files if f.get("Key")][:MAX_OBJECTS]
    total = 0
    acc = Acc()
    os.makedirs(os.path.join(OUT, "raw"), exist_ok=True)
    for f in files:
        key = f["Key"]
        sz = f.get("Size") or 0
        if total + sz > MAX_BYTES:
            out.setdefault("skipped", []).append({"key": key, "reason": "over_200MB_cap"})
            continue
        try:
            r = s3.get_object(Bucket=BUCKET, Key=key)
            raw = r["Body"].read()
        except Exception as e:  # noqa: BLE001
            out.setdefault("download_errors", []).append({"key": key, "err": str(e)[:300]})
            continue
        total += len(raw)
        h = hashlib.sha256(raw).hexdigest()
        md5 = hashlib.md5(raw).hexdigest()
        saved = False
        base = os.path.basename(key)
        if len(raw) <= RAW_KEEP_LIMIT:
            with open(os.path.join(OUT, "raw", base), "wb") as fh:
                fh.write(raw)
            saved = True
        n = parse_csv_bytes(raw, acc)
        out["downloaded"].append({"key": key, "bytes": len(raw), "sha256": h,
                                  "md5": md5, "md5_manifest": f.get("md5"),
                                  "md5_ok": (f.get("md5") or md5) == md5,
                                  "parsed_rows": n, "raw_saved": saved})
        print("GOT %s bytes=%d rows=%d md5_ok=%s" % (base, len(raw), n, (f.get("md5") or md5) == md5))
    out["bytes_total"] = total
    out["summary"] = acc.summary()
    jdump("s3_listing.json", out)
    jdump("bedrock_rows.json", {"total": out["summary"]["bedrock_rows_total"],
                                "rows": out["summary"]["bedrock_rows"]})
    jdump("bedrock_hourly.json", {"rows": out["summary"]["bedrock_hourly"]})
    jdump("dec5_window.json", {"window": out["summary"]["window"]})
    jdump("top_usage_types.json", {"grand_total": out["summary"]["total_cost"],
                                   "usage_total": out["summary"]["usage_cost"],
                                   "top10": out["summary"]["top_usage_types"],
                                   "all_keys": out["summary"]["top_usage_types_total_keys"],
                                   "kw_hits": out["summary"]["kw_hits"]})
    jdump("summary.json", out["summary"])
    print("FIRE_DONE rows=%d coverage=%s bedrock_rows=%d bedrock_cost=%s"
          % (out["summary"]["n_rows"], out["summary"]["coverage"],
             out["summary"]["bedrock_rows_total"], out["summary"]["bedrock_cost_total"]))


def phase_sum():
    s = jload("s3_listing.json") or {}
    summary = jload("summary.json")
    no_objects = not (s.get("downloaded") or [])
    c = classify(summary, listing_error=s.get("listing_error"),
                 access_denied=s.get("access_denied"), no_objects=no_objects)
    c["when"] = utc()
    c["intent"] = "770742"
    c["manifest"] = s.get("manifest")
    c["downloaded"] = s.get("downloaded")
    c["bytes_total"] = s.get("bytes_total")
    jdump("classification.json", c)
    print("CURREAD_SUMMARY " + json.dumps({k: c.get(k) for k in
          ("verdict", "coverage_max", "target_bedrock_rows", "target_bedrock_cost",
           "target_non_bedrock_rows", "reason")}, ensure_ascii=False)[:900])


if __name__ == "__main__":
    step = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    try:
        if step == "preflight":
            phase_preflight()
        elif step == "selftest":
            phase_selftest()
        elif step == "fire":
            phase_fire()
        elif step == "sum":
            phase_sum()
        else:
            raise SystemExit("unknown step " + step)
    except SystemExit:
        raise
    except Exception:  # noqa: BLE001
        traceback = sys.exc_info()[2]
        import traceback as tb
        tb.print_exc()
        jdump("error_%s.json" % step, {"when": utc(), "step": step,
                                       "error": tb.format_exc()[-2000:]})
        raise
