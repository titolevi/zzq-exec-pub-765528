#!/usr/bin/env python3
"""BILLVIS-CE runner (intent 774760): read-only Cost Explorer probe, per-account.
Only ce:GetCostAndUsage / ce:GetDimensionValues. Zero invoke, zero resource write.
All AWS calls happen inside the GH runner; platform side has zero AWS direct.
Modes: preflight | selftest | fire."""
import json, os, sys, time, hashlib
from datetime import datetime, timezone

TAG = "BILLVIS"
INTENT = 774760
SECRET_ENV = "BILLVIS_KEYS"
OUT_DIR = os.environ.get("BILLVIS_OUT") or "out_billvis_774760"
W_START = os.environ.get("BILLVIS_START", "2026-12-05T00:00:00Z")
W_END = os.environ.get("BILLVIS_END", "2026-12-07T00:00:00Z")
CE_REGION = "us-east-1"
PER_ACCT_REQUEST_CAP = 30


def iso(ts=None):
    return datetime.fromtimestamp(ts or time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def s12(s):
    return hashlib.sha256(s.encode() if isinstance(s, str) else s).hexdigest()[:12]


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    assert raw, "missing %s" % SECRET_ENV
    j = json.loads(raw)
    cr = j.get("creds") or []
    assert len(cr) == 5, "n=%d" % len(cr)
    for c in cr:
        assert c["ak"].startswith("AKIA") and len(c["ak"]) == 20, "ak shape"
        assert len(c["sk"]) == 40, "sk shape"
        assert s12(c["ak"]) == c["ak_sha12"], "ak sha mismatch"
    return cr


def ce_client(c):
    import boto3
    return boto3.client(
        "ce", region_name=CE_REGION,
        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
        config=None)


def err_info(e):
    code = msg = None
    if hasattr(e, "response"):
        er = (e.response or {}).get("Error") or {}
        code, msg = er.get("Code"), er.get("Message")
        hs = (e.response or {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
    else:
        hs = None
    return {"etype": type(e).__name__, "code": code, "msg": (msg or str(e))[:600], "http": hs}


def paginate(fn, kw, max_pages=4, sleep=0.35):
    """bounded pagination; returns list of response pages + error (if any)."""
    pages, tok, nreq = [], None, 0
    while True:
        k = dict(kw)
        if tok:
            k["NextPageToken"] = tok
        nreq += 1
        try:
            r = fn(**k)
        except Exception as e:
            return pages, err_info(e), nreq
        pages.append(r)
        tok = r.get("NextPageToken")
        if not tok or nreq >= max_pages:
            break
        time.sleep(sleep)
    return pages, None, nreq


def slim_hourly(pages):
    out = []
    for r in pages:
        for b in r.get("ResultsByTime", []):
            groups = []
            for g in b.get("Groups", []):
                groups.append({"keys": g.get("Keys"), "metrics": g.get("Metrics")})
            out.append({"start": (b.get("TimePeriod") or {}).get("Start"),
                        "end": (b.get("TimePeriod") or {}).get("End"),
                        "est": b.get("Estimated"), "total": b.get("Total"),
                        "groups": groups})
    return out


def sum_metrics(rows):
    """per bucket: prefer Total for each metric; fall back to summing groups per metric."""
    usd = qty = 0.0
    for b in rows:
        tot = b.get("total") or {}
        gblobs = [g.get("metrics") or {} for g in b.get("groups", [])]
        for name, acc in (("UnblendedCost", "usd"), ("UsageQuantity", "qty")):
            srcs = [tot] if name in tot else gblobs
            v = 0.0
            for blob in srcs:
                if name in blob:
                    try:
                        v += float(blob[name].get("Amount", 0) or 0)
                    except Exception:
                        pass
            if acc == "usd":
                usd += v
            else:
                qty += v
    return usd, qty


def fire_one(c):
    cli = ce_client(c)
    res = {"acct": c["acct"], "grp": c["grp"], "ak_sha12": c["ak_sha12"],
           "calls": {}, "reqs": 0}
    t0h = {"Start": W_START, "End": W_END}          # hourly needs ISO timestamps
    t0d = {"Start": W_START[:10], "End": W_END[:10]}  # daily needs yyyy-MM-dd
    bedrock_filter = {"Dimensions": {"Key": "SERVICE", "Values": ["Amazon Bedrock"]}}

    # 1) hourly bedrock (expected opt-in-only ValidationException; captures exact msg)
    pages, err, n = paginate(cli.get_cost_and_usage, dict(
        TimePeriod=t0h, Granularity="HOURLY",
        Metrics=["UnblendedCost", "UsageQuantity"],
        Filter=bedrock_filter,
        GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}]))
    res["reqs"] += n
    res["calls"]["hourly_bedrock"] = {"err": err, "rows": slim_hourly(pages),
                                      "usd_qty": list(sum_metrics(slim_hourly(pages)))}
    time.sleep(0.4)

    # 2) DAILY bedrock grouped by usage type (date-only period)
    pages, err, n = paginate(cli.get_cost_and_usage, dict(
        TimePeriod=t0d, Granularity="DAILY",
        Metrics=["UnblendedCost", "UsageQuantity"],
        Filter=bedrock_filter,
        GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}]))
    res["reqs"] += n
    rows = slim_hourly(pages)
    res["calls"]["daily_bedrock"] = {"err": err, "rows": rows,
                                     "usd_qty": list(sum_metrics(rows))}
    time.sleep(0.4)

    # 3) DAILY all-services total (CE readability control)
    pages, err, n = paginate(cli.get_cost_and_usage, dict(
        TimePeriod=t0d, Granularity="DAILY", Metrics=["UnblendedCost"]), max_pages=2)
    res["reqs"] += n
    ctrl = []
    for r in pages:
        for b in r.get("ResultsByTime", []):
            tot = (b.get("Total") or {}).get("UnblendedCost") or {}
            ctrl.append({"start": (b.get("TimePeriod") or {}).get("Start"),
                         "est": b.get("Estimated"), "usd": tot.get("Amount")})
    res["calls"]["daily_all"] = {"err": err, "rows": ctrl}
    time.sleep(0.4)

    # 4) SERVICE dimension values (exact service-name sanity + data coverage)
    pages, err, n = paginate(cli.get_dimension_values, dict(
        TimePeriod=t0d, Dimension="SERVICE", Context="COST_AND_USAGE", MaxResults=100),
        max_pages=2)
    res["reqs"] += n
    vals = []
    for r in pages:
        vals.extend(r.get("DimensionValues", []))
    res["calls"]["services"] = {"err": err,
                                "values": [{"Value": d.get("Value"), "Attrs": d.get("Attributes")}
                                           for d in vals][:300]}
    return res


def cmd_preflight():
    cr = load_creds()
    print("PREFLIGHT_OK n=%d roster_sha12=%s" % (
        len(cr), s12(json.dumps([[c["acct"], c["ak_sha12"]] for c in cr]))))
    for c in cr:
        print("  %s %s ak=%s" % (c["acct"], c["grp"], c["ak_sha12"]))
    return 0


def cmd_selftest():
    import boto3  # noqa
    sample = {"ResultsByTime": [{"TimePeriod": {"Start": "2026-12-06T13:00:00Z",
                                                "End": "2026-12-06T14:00:00Z"},
                                 "Estimated": False,
                                 "Total": {"UnblendedCost": {"Amount": "0.5", "Unit": "USD"}},
                                 "Groups": [{"Keys": ["USE1-Bedrock:opus-5-5-input-tokens"],
                                             "Metrics": {"UnblendedCost": {"Amount": "0.5", "Unit": "USD"},
                                                         "UsageQuantity": {"Amount": "1000", "Unit": "Tokens"}}}]}]}
    rows = slim_hourly([sample])
    usd, qty = sum_metrics(rows)
    assert abs(usd - 0.5) < 1e-9 and abs(qty - 1000) < 1e-9, (usd, qty)
    e = {"etype": "ClientError", "code": "AccessDeniedException", "msg": "x", "http": 400}
    assert e["code"] == "AccessDeniedException"
    print("SELFTEST_OK parse=ok boto3=%s window=%s..%s" % (boto3.__version__, W_START, W_END))
    return 0


def cmd_fire():
    cr = load_creds()
    os.makedirs(OUT_DIR, exist_ok=True)
    out = {"tag": TAG, "intent": INTENT, "started": iso(), "window": [W_START, W_END],
           "ce_region": CE_REGION, "accounts": []}
    for i, c in enumerate(cr):
        t = time.time()
        try:
            r = fire_one(c)
        except Exception as e:
            r = {"acct": c["acct"], "grp": c["grp"], "ak_sha12": c["ak_sha12"],
                 "calls": {}, "reqs": 0, "fatal": err_info(e)}
        r["dur_s"] = round(time.time() - t, 2)
        out["accounts"].append(r)
        print("ACCT %s reqs=%d dur=%.1fs hourly_err=%s" % (
            c["acct"], r.get("reqs", 0), r["dur_s"],
            json.dumps((r.get("calls", {}).get("hourly_bedrock") or {}).get("err"))[:180]))
        time.sleep(1.2)
    out["finished"] = iso()
    p = os.path.join(OUT_DIR, "results.json")
    json.dump(out, open(p, "w"), indent=1)
    print("FIRE_DONE %s bytes=%d" % (p, os.path.getsize(p)))
    return 0


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    raise SystemExit({"preflight": cmd_preflight, "selftest": cmd_selftest, "fire": cmd_fire}[mode]())
