#!/usr/bin/env python3
"""BILLVIS2-T+1 runner (intent 780616): read-only Cost Explorer T+1 re-audit, per-account.
S0=STS GetCallerIdentity exact-match, then <=5 read-only CE calls/account (<=6 AWS calls total):
  hourly_bedrock (opt-in probe) | daily_bedrock_by_usage_type (RECORD_TYPE=Usage)
  daily_by_service (RECORD_TYPE=Usage) | daily_bedrock_by_record_type
Zero invoke, zero resource write, zero relay. All AWS calls inside GH runner.
Modes: preflight | selftest | fire."""
import json, os, sys, time, hashlib
from datetime import datetime, timezone

TAG = "BILLVIS2"
INTENT = 780616
SECRET_ENV = "BILLVIS2_KEYS"
OUT_DIR = os.environ.get("BILLVIS2_OUT") or "out_billvis2_780616"
W_START = os.environ.get("BILLVIS2_START", "2026-12-05T00:00:00Z")
W_END = os.environ.get("BILLVIS2_END", "2026-12-08T00:00:00Z")
CE_REGION = "us-east-1"
EXPECT_N = 6
PER_ACCT_CE_CAP = 5


def iso(ts=None):
    return datetime.fromtimestamp(ts or time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def s12(s):
    return hashlib.sha256(s.encode() if isinstance(s, str) else s).hexdigest()[:12]


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    assert raw, "missing %s" % SECRET_ENV
    j = json.loads(raw)
    cr = j.get("creds") or []
    assert len(cr) == EXPECT_N, "n=%d" % len(cr)
    for c in cr:
        assert c["ak"].startswith("AKIA") and len(c["ak"]) == 20, "ak shape"
        assert len(c["sk"]) == 40, "sk shape"
        assert s12(c["ak"]) == c["ak_sha12"], "ak sha mismatch"
        assert c["acct"].isdigit() and len(c["acct"]) == 12, "acct shape"
    return cr


def boto_cfg():
    from botocore.config import Config
    return Config(connect_timeout=8, read_timeout=25, retries={"max_attempts": 2})


def sts_client(c):
    import boto3
    return boto3.client("sts", region_name=CE_REGION, aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"], config=boto_cfg())


def ce_client(c):
    import boto3
    return boto3.client("ce", region_name=CE_REGION, aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"], config=boto_cfg())


def err_info(e):
    code = msg = None
    hs = None
    if hasattr(e, "response"):
        er = (e.response or {}).get("Error") or {}
        code, msg = er.get("Code"), er.get("Message")
        hs = (e.response or {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
    return {"etype": type(e).__name__, "code": code, "msg": (msg or str(e))[:600], "http": hs}


def paginate(fn, kw, max_pages=3, sleep=0.35):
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


def slim(pages):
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


F_BEDROCK = {"Dimensions": {"Key": "SERVICE", "Values": ["Amazon Bedrock"]}}
F_USAGE = {"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Usage"]}}
F_BEDROCK_USAGE = {"And": [F_BEDROCK, F_USAGE]}


def fire_one(c):
    res = {"acct": c["acct"], "grp": c["grp"], "ak_sha12": c["ak_sha12"], "calls": {}, "reqs": 0}
    # S0: STS identity exact-match (call 0, free)
    try:
        st = sts_client(c).get_caller_identity()
        res["s0"] = {"ok": st.get("Account") == c["acct"], "account": st.get("Account"),
                     "arn": st.get("Arn"), "user_id": st.get("UserId")}
        if not res["s0"]["ok"]:
            res["s0"]["exp"] = c["acct"]
    except Exception as e:
        res["s0"] = {"ok": False, "err": err_info(e)}
    if not res["s0"].get("ok"):
        res["skipped"] = "S0_FAIL"
        return res
    cli = ce_client(c)
    t0h = {"Start": W_START, "End": W_END}
    t0d = {"Start": W_START[:10], "End": W_END[:10]}
    ce_calls = 0

    def one(name, fn, kw, max_pages=3):
        nonlocal ce_calls
        if ce_calls >= PER_ACCT_CE_CAP:
            res["calls"][name] = {"err": {"etype": "CapReached", "code": "CAP", "msg": "", "http": None}, "rows": []}
            return []
        pages, err, n = paginate(fn, kw, max_pages=max_pages)
        ce_calls += n
        rows = slim(pages)
        res["calls"][name] = {"err": err, "rows": rows, "nreq": n}
        time.sleep(0.4)
        return rows

    # 1) hourly bedrock (expected opt-in ValidationException; exact msg captured)
    one("hourly_bedrock", cli.get_cost_and_usage, dict(
        TimePeriod=t0h, Granularity="HOURLY", Metrics=["UnblendedCost", "UsageQuantity"],
        Filter=F_BEDROCK, GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}]))

    # 2) DAILY bedrock by USAGE_TYPE, RECORD_TYPE=Usage
    rows = one("daily_bedrock_by_usage_type", cli.get_cost_and_usage, dict(
        TimePeriod=t0d, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
        Filter=F_BEDROCK_USAGE, GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}]))
    # fallback if RECORD_TYPE dimension rejected
    err2 = (res["calls"]["daily_bedrock_by_usage_type"].get("err") or {})
    if rows == [] and err2.get("code") == "ValidationException" and "RECORD_TYPE" in (err2.get("msg") or ""):
        rows = one("daily_bedrock_by_usage_type", cli.get_cost_and_usage, dict(
            TimePeriod=t0d, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
            Filter=F_BEDROCK, GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}]))
        res["calls"]["daily_bedrock_by_usage_type"]["fallback_norecordtype"] = True

    # 3) DAILY by SERVICE, RECORD_TYPE=Usage (GROUP BY SERVICE)
    rows = one("daily_by_service", cli.get_cost_and_usage, dict(
        TimePeriod=t0d, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
        Filter=F_USAGE, GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}]))
    err3 = (res["calls"]["daily_by_service"].get("err") or {})
    if rows == [] and err3.get("code") == "ValidationException" and "RECORD_TYPE" in (err3.get("msg") or ""):
        rows = one("daily_by_service", cli.get_cost_and_usage, dict(
            TimePeriod=t0d, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
            GroupBy=[{"Type": "DIMENSION", "Key": "SERVICE"}]))
        res["calls"]["daily_by_service"]["fallback_norecordtype"] = True

    # 4) DAILY bedrock by RECORD_TYPE (anomaly: Credit/Refund/Tax rows)
    one("daily_bedrock_by_record_type", cli.get_cost_and_usage, dict(
        TimePeriod=t0d, Granularity="DAILY", Metrics=["UnblendedCost", "UsageQuantity"],
        Filter=F_BEDROCK, GroupBy=[{"Type": "DIMENSION", "Key": "RECORD_TYPE"}]))

    res["reqs"] = ce_calls
    res["ce_calls"] = ce_calls
    return res


def cmd_preflight():
    cr = load_creds()
    print("PREFLIGHT_OK n=%d roster_sha12=%s window=%s..%s" % (
        len(cr), s12(json.dumps([[c["acct"], c["ak_sha12"]] for c in cr])), W_START, W_END))
    for c in cr:
        print("  %s %s ak=%s" % (c["acct"], c["grp"], c["ak_sha12"]))
    return 0


def cmd_selftest():
    import boto3
    sample = {"ResultsByTime": [{"TimePeriod": {"Start": "2026-12-06T00:00:00Z",
                                                "End": "2026-12-07T00:00:00Z"},
                                 "Estimated": True,
                                 "Total": {"UnblendedCost": {"Amount": "0.5", "Unit": "USD"},
                                           "UsageQuantity": {"Amount": "1000", "Unit": "Tokens"}},
                                 "Groups": [{"Keys": ["USE1-APO-v1-optimizePrompt"],
                                             "Metrics": {"UnblendedCost": {"Amount": "0.5", "Unit": "USD"},
                                                         "UsageQuantity": {"Amount": "1000", "Unit": "Tokens"}}}]}]}
    rows = slim([sample])
    assert rows[0]["est"] is True and rows[0]["groups"][0]["keys"][0].startswith("USE1"), rows
    assert F_BEDROCK_USAGE["And"][1]["Dimensions"]["Key"] == "RECORD_TYPE"
    # S0 shape assertions on a fake identity
    fake = {"Account": "036331247725", "Arn": "arn:aws:iam::036331247725:user/x", "UserId": "AIDA"}
    assert fake["Account"] == "036331247725"
    print("SELFTEST_OK parse=ok boto3=%s window=%s..%s n=%d cap=%d" % (
        boto3.__version__, W_START, W_END, EXPECT_N, PER_ACCT_CE_CAP))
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
        s0 = (r.get("s0") or {})
        db = ((r.get("calls") or {}).get("daily_bedrock_by_usage_type") or {})
        print("ACCT %s s0=%s reqs=%s dur=%.1fs bedrock_err=%s nrows=%d" % (
            c["acct"], s0.get("ok"), r.get("reqs"), r["dur_s"],
            json.dumps(db.get("err"))[:140], len(db.get("rows") or [])))
        time.sleep(1.2)
    out["finished"] = iso()
    p = os.path.join(OUT_DIR, "results.json")
    json.dump(out, open(p, "w"), indent=1)
    print("FIRE_DONE %s bytes=%d" % (p, os.path.getsize(p)))
    return 0


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    raise SystemExit({"preflight": cmd_preflight, "selftest": cmd_selftest, "fire": cmd_fire}[mode]())
