#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""BILLAUDIT-DEC7 (intent 774668): re-read the account's legacy hourly CUR report from S3
(read-only) and export FULL line items for the incremental billing audit.

Runs ONLY on a GitHub Actions runner (environment opscale, secret BILLAUDIT7_KEYS).
STS GetCallerIdentity + S3 ListBucket/GetObject read-only.
Zero Bedrock invoke / zero IAM writes / zero relay.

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

OUT = os.environ.get("OUT_DIR", "out_billaudit7")
ACCT = "449595733861"
BUCKET = "billaudit-733861-766381-c4c1cd"
PREFIX = "billaudit/766381/"
MAX_OBJECTS = 10
MAX_BYTES = 200 * 1024 * 1024
RAW_KEEP_LIMIT = 120 * 1024 * 1024
CAP_ROWS_ALL = 50000
CAP_HOURLY = 20000
CAP_RATE = 3000
CAP_BEDROCK_HOURLY = 20000

# previous delivery fingerprint (i773498 BILLAUDIT-DEC6 2026-12-06T11:41Z, 305 rows,
# coverage max 2026-12-05T19:00:00Z, object LastModified 2026-12-06T02:38:08Z)
# -- used only for freshness comparison
PRIOR_MD5 = "fbc5f85b11cdc92e03a2d469bc8882e3"
PRIOR_SHA256 = "5fbc45c0c20c8a0ca4163e06e33c8e101f166a00201bffacc30fe806908eebeb"
PRIOR_LAST_MODIFIED = "2026-12-06T12:54:04+00:00"
PRIOR_COVERAGE_MAX = "2026-12-06T02:00:00Z"
# bounded in-runner wait: the next delivery is due soon; poll with <=3 slices of <=500s
WAIT_SLICES = int(os.environ.get("WAIT_SLICES", "2"))
WAIT_SLICE_SEC = int(os.environ.get("WAIT_SLICE_SEC", "420"))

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
        json.dump(obj, f, ensure_ascii=False, indent=None, default=str)
    sz = os.path.getsize(p)
    print("WROTE %s (%dB)" % (p, sz))
    return p


def jload(name):
    try:
        return json.load(open(os.path.join(OUT, name), encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def get_creds():
    p = json.loads(os.environ["BILLAUDIT7_KEYS"])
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
    """Streaming accumulator over legacy CUR line items (FULL export)."""

    def __init__(self):
        self.n_rows = 0
        self.total_cost = 0.0
        self.usage_cost = 0.0
        self.min_hour = None
        self.max_hour = None
        self.hours = set()
        self.payers = set()
        self.usage_accts = set()
        self.line_types = {}
        self.rows_all = []
        self.hourly = {}
        self.rates = {}
        self.bedrock_rows_total = 0
        self.bedrock_cost_total = 0.0
        self.bedrock_hourly = {}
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
        rate = fnum(row.get("lineItem/UnblendedRate"))
        podr = fnum(row.get("pricing/publicOnDemandRate"))
        unit = (row.get("pricing/unit") or "").strip()
        region = (row.get("product/region") or "").strip()
        rid = (row.get("lineItem/ResourceId") or "").strip()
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
            self.hours.add(hour)
            if self.min_hour is None or hour < self.min_hour:
                self.min_hour = hour
            if self.max_hour is None or hour > self.max_hour:
                self.max_hour = hour
        if len(self.rows_all) < CAP_ROWS_ALL:
            self.rows_all.append([
                hour, lt, prod_code, usage_type, op,
                round(amount, 8), round(rate, 8), round(cost, 8), round(podr, 8),
                unit, region, prod_name[:60], desc[:120], rid[:100]])
        hk = (hour, prod_code, usage_type, op)
        if hk in self.hourly or len(self.hourly) < CAP_HOURLY:
            h = self.hourly.get(hk)
            if h is None:
                h = self.hourly[hk] = [0.0, 0.0, 0]
            h[0] += amount
            h[1] += cost
            h[2] += 1
        rk = (usage_type, unit, "%0.8f" % rate, "%0.8f" % podr)
        if rk in self.rates or len(self.rates) < CAP_RATE:
            self.rates[rk] = self.rates.get(rk, 0) + 1
        low = (prod_code + " " + usage_type + " " + op).lower()
        for kw in ("optimizeprompt", "optimizedprompt", "generateoptimizedprompt",
                   "invokeinlineagent", "invokemodel", "bedrock"):
            if kw in low:
                self.kw_hits.add((prod_code, usage_type, op))
                break
        if is_bedrock(prod_code, prod_name, usage_type, op, desc):
            self.bedrock_rows_total += 1
            self.bedrock_cost_total += cost
            bh = self.bedrock_hourly.get(hk)
            if bh is None or len(self.bedrock_hourly) < CAP_BEDROCK_HOURLY:
                if bh is None:
                    bh = self.bedrock_hourly[hk] = [0.0, 0.0, 0]
                bh[0] += amount
                bh[1] += cost
                bh[2] += 1

    def summary(self):
        def rnd(x):
            return round(x, 8)
        bh = sorted(([k[0], k[1], k[2], k[3], rnd(v[0]), rnd(v[1]), v[2]]
                     for k, v in self.bedrock_hourly.items()), key=lambda x: (x[0] or "", x[1]))
        hourly = sorted(([k[0], k[1], k[2], k[3], rnd(v[0]), rnd(v[1]), v[2]]
                         for k, v in self.hourly.items()),
                        key=lambda x: (x[0] or "", x[1], x[2]))
        rates = sorted(([k[0], k[1], k[2], k[3], v] for k, v in self.rates.items()),
                       key=lambda x: (x[0], x[2]))
        grand = rnd(self.total_cost)
        return {
            "n_rows": self.n_rows, "total_cost": grand, "usage_cost": rnd(self.usage_cost),
            "coverage": {"min_hour": self.min_hour, "max_hour": self.max_hour,
                         "hours_n": len(self.hours),
                         "hours": sorted(self.hours)[:400]},
            "payers": sorted(self.payers)[:10], "usage_accounts": sorted(self.usage_accts)[:10],
            "line_types": self.line_types,
            "bedrock_rows_total": self.bedrock_rows_total,
            "bedrock_cost_total": rnd(self.bedrock_cost_total),
            "bedrock_hourly": bh[:CAP_BEDROCK_HOURLY],
            "hourly_all": hourly[:CAP_HOURLY],
            "rates": rates[:CAP_RATE],
            "rows_all": self.rows_all,
            "kw_hits": sorted([[a, b, c] for a, b, c in self.kw_hits])[:200],
            "errors": self.errors[:20],
        }


def parse_csv_bytes(raw, acc):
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
    res = {"when": utc(), "intent": "774668", "acct_sha12": sha12(ACCT),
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
              "lineItem/UsageAmount,lineItem/UnblendedRate,lineItem/UnblendedCost,"
              "lineItem/LineItemType,lineItem/LineItemDescription,lineItem/ResourceId,"
              "product/ProductName,pricing/unit,product/region,pricing/publicOnDemandRate")


def fixture(rows):
    a = Acc()
    body = FIX_HEADER + "\n" + "\n".join(rows) + "\n"
    parse_csv_bytes(body.encode(), a)
    return a.summary()


def phase_selftest():
    res = {"when": utc()}
    fx = fixture([
        "449595733861,449595733861,2026-12-05 07:00:00+00:00,AmazonS3,TimedStorage,PutObject,"
        "1,0.5,0.5,Usage,,,,Amazon S3,GB-Mo,,",
        "449595733861,449595733861,2026-12-05 08:00:00+00:00,AmazonBedrock,USE1-GenerateOptimizedPrompt,"
        "OptimizePrompt,1729.543,0.03,51.88629,Usage,,,Amazon Bedrock,1K tokens,US East (N. Virginia),0.03",
        "449595733861,449595733861,2026-12-05 08:00:00+00:00,AmazonEC2,BoxUsage,RunInstances,"
        "1,1.0,1.0,Usage,,,,Amazon EC2,Hrs,US East (N. Virginia),1.0",
    ])
    ok = (fx["n_rows"] == 3 and fx["bedrock_rows_total"] == 1
          and len(fx["rows_all"]) == 3 and len(fx["hourly_all"]) == 3
          and fx["coverage"]["max_hour"] == "2026-12-05T08:00:00Z"
          and abs(fx["bedrock_hourly"][0][5] - 51.88629) < 1e-6)
    # gzip roundtrip
    import gzip as _gz
    raw = _gz.compress((FIX_HEADER + "\n" + "449595733861,449595733861,"
                        "2026-12-05 08:00:00+00:00,AmazonBedrock,USE1-GenerateOptimizedPrompt,"
                        "OptimizePrompt,1,0.03,0.03,Usage,,,Amazon Bedrock,1K tokens,,0.03\n").encode())
    a2 = Acc()
    n2 = parse_csv_bytes(raw, a2)
    res.update({"fixture_rows": fx["n_rows"], "fixture_rows_all": len(fx["rows_all"]),
                "fixture_hourly": len(fx["hourly_all"]), "gz_roundtrip_rows": n2,
                "selftest_ok": bool(ok and n2 == 1)})
    jdump("selftest.json", res)
    if not res["selftest_ok"]:
        raise SystemExit("SELFTEST_FAIL %s" % res)
    print("SELFTEST_OK %s" % json.dumps(res)[:300])


# ------------------------------------------------------------------ fire

def phase_fire():
    p = get_creds()
    ak, sk = p["ak_root"], p["sk_root"]
    out = {"when": utc(), "intent": "774668", "bucket": BUCKET, "prefix": PREFIX,
           "listing_error": None, "access_denied": None, "objects": [],
           "downloaded": [], "manifest": {}, "summary": None}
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
    out["objects_newest_last_modified"] = max([k["LastModified"] or "" for k in keys] or [""])
    print("LIST_OK objects=%d newest=%s" % (len(keys), out["objects_newest_last_modified"]))

    manifests = [k for k in keys if k["Key"].endswith("Manifest.json")]
    if manifests:
        manifests.sort(key=lambda k: k["LastModified"] or "", reverse=True)
        mk = manifests[0]["Key"]
        try:
            r = s3.get_object(Bucket=BUCKET, Key=mk)
            raw = r["Body"].read()
            man = json.loads(raw.decode("utf-8", errors="replace"))
            out["manifest"] = {"key": mk, "bytes": len(raw),
                               "reportName": man.get("reportName"),
                               "billingPeriod": man.get("billingPeriod"),
                               "reportVersioning": man.get("reportVersioning"),
                               "reportCreationDate": man.get("reportCreationDate"),
                               "lastDelivered": man.get("lastDelivered"),
                               "compression": man.get("compression"),
                               "columns_n": len(man.get("columns") or [])}
        except Exception as e:  # noqa: BLE001
            out["manifest"] = {"key": mk, "error": str(e)[:500]}

    # ---- bounded wait for a newer delivery (single dispatch, <=WAIT_SLICES x <=500s)
    def _newest_csv(ks):
        cs = [k for k in ks if k["Key"].endswith(".csv.gz")]
        cs.sort(key=lambda k: k["LastModified"] or "", reverse=True)
        return cs[0] if cs else None
    wait_log = []
    out["wait_log"] = wait_log
    _n = _newest_csv(keys)
    out["first_newest_last_modified"] = _n["LastModified"] if _n else None
    if (not _n) or ((_n["LastModified"] or "") <= PRIOR_LAST_MODIFIED):
        for i in range(1, WAIT_SLICES + 1):
            t0w = time.time()
            print("WAIT_SLICE %d/%d sleep=%ds" % (i, WAIT_SLICES, WAIT_SLICE_SEC))
            time.sleep(WAIT_SLICE_SEC)
            try:
                r2 = s3.list_objects_v2(Bucket=BUCKET, Prefix=PREFIX, MaxKeys=1000)
                keys2 = [{"Key": o["Key"], "Size": o.get("Size"),
                          "LastModified": o.get("LastModified").isoformat()
                          if o.get("LastModified") else None,
                          "ETag": (o.get("ETag") or "").strip('"')}
                         for o in r2.get("Contents", [])]
                n2 = _newest_csv(keys2)
                ent = {"slice": i, "when": utc(), "slept_s": round(time.time() - t0w, 1),
                       "newest_after": n2["LastModified"] if n2 else None,
                       "objects": len(keys2)}
                wait_log.append(ent)
                print("WAIT_RELIST %d newest=%s" % (i, ent["newest_after"]))
                if n2 and ((n2["LastModified"] or "") > PRIOR_LAST_MODIFIED):
                    keys = keys2
                    out["objects"] = keys2[:200]
                    out["objects_total"] = len(keys2)
                    out["objects_newest_last_modified"] = max(
                        [k["LastModified"] or "" for k in keys2] or [""])
                    out["wait_log"] = wait_log
                    print("WAIT_NEW_DELIVERY slice=%d" % i)
                    break
            except Exception as e:  # noqa: BLE001
                wait_log.append({"slice": i, "when": utc(), "error": str(e)[:300]})
                print("WAIT_RELIST_ERR %s" % str(e)[:200])
    else:
        wait_log.append({"skipped": True, "when": utc(),
                         "reason": "first read already newer than prior",
                         "newest": _n["LastModified"]})
    jdump("s3_listing.json", out)

    shards = [k for k in keys if k["Key"].endswith(".csv.gz")]
    shards.sort(key=lambda k: k["LastModified"] or "", reverse=True)
    files = shards[:MAX_OBJECTS]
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
                                  "md5": md5, "parsed_rows": n, "raw_saved": saved,
                                  "last_modified": f["LastModified"],
                                  "etag": f["ETag"],
                                  "matches_prior_md5": md5 == PRIOR_MD5,
                                  "matches_prior_sha256": h == PRIOR_SHA256})
        print("GOT %s bytes=%d rows=%d" % (base, len(raw), n))
    out["bytes_total"] = total
    out["summary"] = acc.summary()
    jdump("s3_listing.json", out)
    jdump("summary.json", out["summary"])
    jdump("rows_all.json", {"n": len(acc.rows_all), "rows": acc.rows_all})
    print("FIRE_DONE rows=%d coverage=%s min=%s max=%s bedrock_rows=%d bedrock_cost=%s"
          % (acc.n_rows, acc.summary()["coverage"]["hours_n"],
             acc.summary()["coverage"]["min_hour"], acc.summary()["coverage"]["max_hour"],
             acc.bedrock_rows_total, acc.summary()["bedrock_cost_total"]))


def phase_sum():
    s = jload("s3_listing.json") or {}
    summary = jload("summary.json")
    res = {"when": utc(), "intent": "774668", "prior": {
        "md5": PRIOR_MD5, "sha256": PRIOR_SHA256,
        "last_modified": PRIOR_LAST_MODIFIED, "coverage_max": PRIOR_COVERAGE_MAX}}
    if s.get("access_denied"):
        res["verdict"] = "CUR_ACCESS_DENIED"
        res["reason"] = str(s["access_denied"])[:500]
    elif s.get("listing_error"):
        res["verdict"] = "BLOCKED"
        res["reason"] = str(s["listing_error"])[:500]
    elif not s.get("downloaded"):
        res["verdict"] = "BILLAUDIT_NO_NEW_DATA"
        res["reason"] = "no csv.gz object under prefix"
    else:
        d = s["downloaded"][0]
        cov = (summary or {}).get("coverage") or {}
        res.update({
            "newest_last_modified": d.get("last_modified"),
            "md5": d.get("md5"), "sha256": d.get("sha256"),
            "matches_prior_md5": d.get("matches_prior_md5"),
            "matches_prior_sha256": d.get("matches_prior_sha256"),
            "coverage_min": cov.get("min_hour"), "coverage_max": cov.get("max_hour"),
            "n_rows": (summary or {}).get("n_rows"),
            "total_cost": (summary or {}).get("total_cost"),
            "bedrock_cost_total": (summary or {}).get("bedrock_cost_total")})
        if d.get("matches_prior_sha256") or d.get("matches_prior_md5"):
            res["verdict"] = "BILLAUDIT7_NO_NEW_DATA"
            res["reason"] = "delivery identical to prior (md5=%s)" % d.get("md5")
        else:
            cmax = cov.get("max_hour") or ""
            if cmax >= "2026-12-07T00:00:00Z":
                res["verdict"] = "BILLAUDIT7_NEW_DATA_FULL_DEC6"
                res["reason"] = "new delivery covers 2026-12-06 full day (max=%s)" % cmax
            elif cmax >= "2026-12-06T07:00:00Z":
                res["verdict"] = "BILLAUDIT7_NEW_DATA_DEC6_COVERED"
                res["reason"] = "new delivery covers 2026-12-06 experiment window from >=07Z (max=%s)" % cmax
            elif cmax > PRIOR_COVERAGE_MAX:
                res["verdict"] = "BILLAUDIT7_NEW_DATA_SHALLOW"
                res["reason"] = ("delivery advances %s -> %s but stays below 2026-12-06T07Z "
                                 "(WAIT per pre-registered gate)" % (PRIOR_COVERAGE_MAX, cmax))
            else:
                res["verdict"] = "BILLAUDIT7_NO_NEW_DATA"
                res["reason"] = ("delivery changed (md5=%s) but coverage max=%s not beyond prior %s"
                                 % (d.get("md5"), cmax, PRIOR_COVERAGE_MAX))
    jdump("classification.json", res)
    print("BILLAUDIT7_SUMMARY " + json.dumps(res, ensure_ascii=False)[:1200])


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
    except Exception as e:  # noqa: BLE001
        import traceback
        traceback.print_exc()
        print("PHASE_FAIL %s: %s" % (step, str(e)[:400]))
        sys.exit(2)
