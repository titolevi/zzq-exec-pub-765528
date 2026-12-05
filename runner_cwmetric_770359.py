#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CWMETRIC (intent 770359): does the OptimizePrompt (bedrock-agent-runtime) plane
appear in AWS/Bedrock CloudWatch runtime metrics on account 4495***861?

Runs ONLY on a GitHub Actions runner (environment opscale, secret CWMETRIC_KEYS).
Phases:
  preflight : STS identity check (user key, fallback root)
  selftest  : 16K body sha256 == 8119a90a... + classifier fixtures
  fire      : audit1 (ListMetrics + GetMetricData 2026-12-05T00:00Z->now, 3 regions)
              -> 3 x 16K EN OptimizePrompt markers (us-east-1, opus-5-5, exact ts+reqid)
              -> sleep 360 -> audit2 (1-min resolution around marker)
              -> sleep 240 -> audit3 (final) -> classification inputs
  sum       : classification.json + CWMETRIC_SUMMARY line
Zero AWS calls outside the runner.
"""
import hashlib
import json
import os
import sys
import time
import traceback
from datetime import datetime, timedelta, timezone

OUT = os.environ.get("OUT_DIR", "out_cwmetric")
ACCT = "449595733861"
INTENT = "770359"
REGIONS = ["us-east-1", "us-west-2", "eu-west-1"]
BEDROCK_NS = ["AWS/Bedrock", "AWS/Bedrock/Agents", "AWS/Bedrock/Runtime"]
MODEL = "anthropic.claude-opus-5-5"
START_FULL = datetime(2026, 12, 5, 0, 0, 0, tzinfo=timezone.utc)
BODY_SIZE = 16000
PROMPT_SHA_WANT = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
CAP = 200  # max rows in any artifact list

MARK = {"fires": []}


def utc(ts=None):
    return datetime.fromtimestamp(ts if ts is not None else time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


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
    p = os.path.join(OUT, name)
    try:
        return json.load(open(p, encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return None


def build_prompt(size, marker=None):
    """Byte-identical to OPFUSION/OPCOMBO2 16K body (sha256 8119a90a...)."""
    if size < 64:
        return "x" * size
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    if size <= len(instr):
        return instr[:size]
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    out = instr + (body * reps)[:need]
    assert len(out) == size
    return out


PROMPT = build_prompt(BODY_SIZE)
PROMPT_SHA = hashlib.sha256(PROMPT.encode()).hexdigest()


def get_creds():
    p = json.loads(os.environ["CWMETRIC_KEYS"])
    assert str(p["acct"]) == ACCT, "secret acct mismatch"
    return p


def boto_client(svc, ak, sk, region="us-east-1", read_to=60):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 2}, connect_timeout=10, read_timeout=read_to)
    return boto3.client(svc, region_name=region, aws_access_key_id=ak,
                        aws_secret_access_key=sk, config=cfg)


# ------------------------------------------------------------------ preflight

def phase_preflight():
    p = get_creds()
    res = {"when": utc(), "intent": INTENT, "acct_last4": ACCT[-4:], "acct_sha12": sha12(ACCT)}
    ok = False
    for label in ("user", "root"):
        ak, sk = p.get("ak_" + label), p.get("sk_" + label)
        if not ak or not sk:
            res[label] = {"error": "absent_in_secret"}
            continue
        try:
            r = boto_client("sts", ak, sk).get_caller_identity()
            res[label] = {"Account": r.get("Account"), "Arn": r.get("Arn"),
                          "ak_sha12": sha12(ak)}
            ok = ok or (r.get("Account") == ACCT)
        except Exception as e:  # noqa: BLE001
            res[label] = {"error": str(e)[:240], "ak_sha12": sha12(ak)}
    res["identity_ok"] = ok
    jdump("identity.json", res)
    if not ok:
        raise SystemExit("PREFLIGHT_FAIL identity mismatch / all creds dead")


# ------------------------------------------------------------------ selftest

def _classify_fixture(fx):
    return classify(fx, fixture=True)


def phase_selftest():
    res = {"when": utc(), "prompt_len": len(PROMPT), "prompt_sha256": PROMPT_SHA,
           "prompt_sha_ok": PROMPT_SHA == PROMPT_SHA_WANT}
    fixtures = []
    fx1 = {"identity_ok": True, "bedrock_metric_counts": {"us-east-1": 5},
           "marker_hits": [{"ns": "AWS/Bedrock", "name": "InvocationCount",
                            "dims": [["ModelId", "anthropic.claude-opus-5-5"]],
                            "points": [{"t": "2026-12-06T01:00:00Z", "v": 3.0}]}],
           "cw_errors": [], "ns_all": ["AWS/Bedrock", "AWS/EC2"], "usage_bedrock": []}
    fx2 = {"identity_ok": True, "bedrock_metric_counts": {"us-east-1": 0, "us-west-2": 0,
                                                          "eu-west-1": 0},
           "marker_hits": [], "cw_errors": [], "ns_all": ["AWS/EC2", "AWS/S3"],
           "usage_bedrock": []}
    fx3 = {"identity_ok": True, "bedrock_metric_counts": {}, "marker_hits": [],
           "cw_errors": ["AccessDenied us-east-1"], "ns_all": [], "usage_bedrock": []}
    want = ["CWMETRIC_METERED", "CWMETRIC_NO_METRIC", "CWMETRIC_NO_ACCESS"]
    got = [_classify_fixture(x)["verdict"] for x in (fx1, fx2, fx3)]
    res["fixtures"] = list(zip(want, got))
    res["selftest_ok"] = (res["prompt_sha_ok"] and got == want)
    jdump("selftest.json", res)
    if not res["selftest_ok"]:
        raise SystemExit("SELFTEST_FAIL %s" % res)
    print("SELFTEST_OK prompt_sha=%s fixtures=%s" % (PROMPT_SHA[:12], got))


# ------------------------------------------------------------------ cw helpers

def list_metrics(cw, ns=None, cap=600):
    ms = []
    kw = {}
    if ns:
        kw["Namespace"] = ns
    for _ in range(8):
        r = cw.list_metrics(**kw)
        ms.extend(r.get("Metrics", []))
        if not r.get("NextToken") or len(ms) >= cap:
            break
        kw["NextToken"] = r["NextToken"]
    return ms[:cap]


def dims_of(m):
    return [[d["Name"], d["Value"]] for d in m.get("Dimensions", [])]


def spec_of(ns, m):
    return {"ns": ns, "name": m["MetricName"], "dims": dims_of(m)}


def build_specs(cw):
    """Candidate metric specs: AWS/Bedrock* namespaces + AWS/Usage Service~Bedrock + AWS/Billing."""
    specs, meta = [], {"by_ns": {}, "bigbedrock": [], "billing": []}
    for ns in BEDROCK_NS:
        try:
            ms = list_metrics(cw, ns, cap=400)
        except Exception as e:  # noqa: BLE001
            meta.setdefault("errors", []).append("list:%s:%s" % (ns, str(e)[:160]))
            ms = []
        meta["by_ns"][ns] = len(ms)
        for m in ms:
            specs.append(spec_of(ns, m))
            sv = "|".join(v for _, v in dims_of(m)).lower()
            if "opus-5-5" in sv or "fable-5-2" in sv:
                meta["bigbedrock"].append({"ns": ns, "name": m["MetricName"], "dims": dims_of(m)})
    try:
        us = list_metrics(cw, "AWS/Usage", cap=400)
        for m in us:
            sv = "|".join(v for _, v in dims_of(m)).lower()
            if "bedrock" in sv:
                specs.append(spec_of("AWS/Usage", m))
                meta.setdefault("usage", []).append({"name": m["MetricName"], "dims": dims_of(m)})
    except Exception as e:  # noqa: BLE001
        meta.setdefault("errors", []).append("list:AWS/Usage:%s" % str(e)[:160])
    try:
        bl = list_metrics(cw, "AWS/Billing", cap=100)
        for m in bl:
            if m["MetricName"] == "EstimatedCharges":
                specs.append(spec_of("AWS/Billing", m))
                meta["billing"].append({"name": m["MetricName"], "dims": dims_of(m)})
    except Exception as e:  # noqa: BLE001
        meta.setdefault("errors", []).append("list:AWS/Billing:%s" % str(e)[:160])
    return specs, meta


def gm(cw, specs, start, end, period, cap_specs=180):
    """GetMetricData over specs; returns rows with points."""
    rows = []
    specs = specs[:cap_specs]
    for i in range(0, len(specs), 100):
        chunk = specs[i:i + 100]
        qs = []
        idmap = {}
        for j, s in enumerate(chunk):
            qid = "q%d" % j
            stat = "Average" if "Latency" in s["name"] else (
                "Maximum" if s["ns"] == "AWS/Billing" else "Sum")
            qs.append({"Id": qid, "ReturnData": True,
                       "MetricStat": {"Metric": {"Namespace": s["ns"], "MetricName": s["name"],
                                                 "Dimensions": [{"Name": n, "Value": v}
                                                                for n, v in s["dims"]]},
                                      "Period": period, "Stat": stat}})
            idmap[qid] = s
        kw = dict(MetricDataQueries=qs, StartTime=start, EndTime=end,
                  ScanBy="TimestampAscending", MaxDatapoints=100000)
        pages = 0
        while pages < 6:
            pages += 1
            try:
                r = cw.get_metric_data(**kw)
            except Exception as e:  # noqa: BLE001
                rows.append({"error": str(e)[:200], "chunk_start": i})
                break
            for res in r.get("MetricDataResults", []):
                s = idmap.get(res.get("Id"))
                if s is None:
                    continue
                pts = [{"t": p.isoformat().replace("+00:00", "Z"), "v": float(v)}
                       for p, v in zip(res.get("Timestamps", []), res.get("Values", []))]
                vals = [p["v"] for p in pts]
                rows.append({"ns": s["ns"], "name": s["name"], "dims": s["dims"],
                             "n": len(pts), "sum": round(sum(vals), 4) if vals else 0.0,
                             "first": pts[0]["t"] if pts else None,
                             "last": pts[-1]["t"] if pts else None,
                             "points": pts[:120]})
            tok = r.get("NextToken")
            if not tok:
                break
            kw["NextToken"] = tok
    return rows


def cw_audit(phase, marker_ts=None):
    p = get_creds()
    ak = p.get("ak_user") or p.get("ak_root")
    sk = p.get("sk_user") or p.get("sk_root")
    out = {"phase": phase, "when": utc(), "regions": {}, "marker_ts": marker_ts,
           "errors": []}
    # namespace survey (us-east-1, bounded scan)
    try:
        cw1 = boto_client("cloudwatch", ak, sk, "us-east-1")
        allm = list_metrics(cw1, None, cap=3000)
        nss = sorted(set(m["Namespace"] for m in allm))
        hits = []
        for m in allm:
            sv = "|".join(v for _, v in dims_of(m)).lower()
            if "opus-5-5" in sv or "fable-5-2" in sv or "bedrock" in m["Namespace"].lower():
                hits.append({"ns": m["Namespace"], "name": m["MetricName"], "dims": dims_of(m)})
        out["ns_all"] = nss[:CAP]
        out["ns_all_total"] = len(nss)
        out["ns_scan_metrics"] = len(allm)
        out["ns_scan_hits"] = hits[:CAP]
    except Exception as e:  # noqa: BLE001
        out["errors"].append("ns_scan:%s" % str(e)[:200])

    for region in REGIONS:
        r = {"region": region}
        try:
            cw = boto_client("cloudwatch", ak, sk, region)
            specs, meta = build_specs(cw)
            r["spec_count"] = len(specs)
            r["meta"] = meta
            full = gm(cw, specs, START_FULL, datetime.now(timezone.utc), 300)
            r["full"] = [x for x in full if x.get("n")][:CAP]
            r["full_rows"] = len([x for x in full if x.get("n")])
            r["full_errors"] = [x for x in full if x.get("error")][:10]
            if marker_ts:
                ms = datetime.fromtimestamp(marker_ts - 600, timezone.utc)
                mk = gm(cw, specs, ms, datetime.now(timezone.utc), 60)
                r["marker"] = [x for x in mk if x.get("n")][:CAP]
                r["marker_rows"] = len([x for x in mk if x.get("n")])
            # ListMetrics summary
            r["list_summary"] = {ns: meta["by_ns"].get(ns, 0) for ns in BEDROCK_NS}
        except Exception as e:  # noqa: BLE001
            r["error"] = str(e)[:240]
        out["regions"][region] = r
        print("AUDIT %s %s specs=%s full_rows=%s marker_rows=%s"
              % (phase, region, r.get("spec_count"), r.get("full_rows"), r.get("marker_rows")))
    jdump("audit_%s.json" % phase, out)
    return out


def billing_probe():
    p = get_creds()
    ak = p.get("ak_user") or p.get("ak_root")
    sk = p.get("sk_user") or p.get("sk_root")
    res = {"when": utc()}
    try:
        b = boto_client("budgets", ak, sk)
        r = b.describe_budgets(AccountId=ACCT)
        res["budgets"] = [{"Name": x.get("BudgetName"), "Type": x.get("BudgetType"),
                           "Limit": x.get("BudgetLimit"),
                           "Actual": ((x.get("CalculatedSpend") or {}).get("ActualSpend")),
                           "Forecast": ((x.get("CalculatedSpend") or {}).get("ForecastedSpend"))}
                          for x in r.get("Budgets", [])[:20]]
    except Exception as e:  # noqa: BLE001
        res["budgets_error"] = str(e)[:240]
    try:
        c = boto_client("cur", ak, sk)
        r = c.describe_report_definitions()
        res["cur_reports"] = [{k: x.get(k) for k in ("ReportName", "TimeUnit", "Format",
                                                     "S3Bucket", "S3Prefix", "S3Region")}
                              for x in r.get("ReportDefinitions", [])[:10]]
    except Exception as e:  # noqa: BLE001
        res["cur_error"] = str(e)[:240]
    try:
        s3 = boto_client("s3", ak, sk)
        bl = s3.list_buckets().get("Buckets", [])
        res["bucket_total"] = len(bl)
        res["buckets"] = [b["Name"] for b in bl][:60]
        cand = [b["Name"] for b in bl if any(k in b["Name"].lower()
                                             for k in ("cur", "billing", "billaudit", "cost"))]
        res["cur_like_buckets"] = cand[:20]
        objs = {}
        for b in cand[:6]:
            try:
                lo = s3.list_objects_v2(Bucket=b, MaxKeys=20)
                objs[b] = [o["Key"] for o in lo.get("Contents", [])][:20]
            except Exception as e:  # noqa: BLE001
                objs[b] = ["ERR:" + str(e)[:120]]
        res["cur_like_objects"] = objs
    except Exception as e:  # noqa: BLE001
        res["s3_error"] = str(e)[:240]
    jdump("billing_probe.json", res)
    print("BILLING budgets=%s cur=%s cur_like_buckets=%s"
          % (len(res.get("budgets", [])), len(res.get("cur_reports", [])),
             res.get("cur_like_buckets")))
    return res


# ------------------------------------------------------------------ markers

def phase_fire():
    p = get_creds()
    ak = p.get("ak_user") or p.get("ak_root")
    sk = p.get("sk_user") or p.get("sk_root")
    audit1 = cw_audit("audit1")
    billing = billing_probe()

    # 3 x 16K EN markers us-east-1 (exact timestamps + request ids)
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10, read_timeout=120)
    ar = boto3.client("bedrock-agent-runtime", region_name="us-east-1",
                      aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)
    fires = []
    t_first = None
    for i in range(3):
        t0 = time.time()
        rec = {"i": i, "ts": utc(t0), "epoch": round(t0, 3)}
        try:
            resp = ar.optimize_prompt(input={"textPrompt": {"text": PROMPT}},
                                      targetModelId=MODEL)
            text = accumulate_op(resp)
            rec.update({"status": 200, "chars": len(text), "events": OP_DIAG.get("n_events", 0),
                        "via": OP_DIAG.get("via"),
                        "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", "")})
            if i == 0:
                t_first = t0
        except Exception as e:  # noqa: BLE001
            code = (getattr(e, "response", None) or {}).get("ResponseMetadata", {}).get("HTTPStatusCode")
            rec.update({"status": code or 0, "chars": 0,
                        "err": str(e)[:300],
                        "reqid": (getattr(e, "response", None) or {}).get("ResponseMetadata", {}).get("RequestId", "")})
        rec["lat"] = round(time.time() - t0, 3)
        fires.append(rec)
        print("MARK %s" % json.dumps(rec, ensure_ascii=False)[:400])
        if rec["status"] != 200:
            break
        time.sleep(15)
    MARK["fires"] = fires
    jdump("mark.json", {"when": utc(), "model": MODEL, "region": "us-east-1",
                        "body_size": BODY_SIZE, "body_sha256": PROMPT_SHA, "fires": fires,
                        "t_first": t_first})
    if not fires or fires[0]["status"] != 200:
        # OP no longer 200: metering question cannot be tested with fresh markers;
        # still finish audit2/audit3 over the prior 08:45Z batch window.
        print("MARK_NO_LIVE first_status=%s" % (fires[0]["status"] if fires else "none"))

    marker_ts = fires[0]["epoch"] if fires else time.time()
    time.sleep(360)
    audit2 = cw_audit("audit2", marker_ts=marker_ts)
    time.sleep(240)
    audit3 = cw_audit("audit3", marker_ts=marker_ts)
    jdump("run_meta.json", {"when": utc(), "marker_ts": marker_ts, "audits": ["audit1", "audit2", "audit3"],
                            "billing_probe": "billing_probe.json"})


# ------------------------------------------------------------------ parse OP

OP_DIAG = {}


def _iter_stream(stream):
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("events")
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


def _longest_str(obj):
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            t = _longest_str(v)
            if len(t) > len(best):
                best = t
    return best


def accumulate_op(resp):
    diag = {"n_events": 0, "via": "none", "errs": []}
    parts = []
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            diag["n_events"] += 1
            if not isinstance(ev, dict):
                continue
            keys = [str(k) for k in ev.keys()]
            exc = [k for k in keys if k.endswith("Exception") or k.endswith("exception")]
            if exc:
                diag["errs"].append("event_error:%s:%s" % (exc[0], str(ev.get(exc[0]))[:180]))
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                t = (((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {}).get("text"))
                if isinstance(t, str) and t:
                    parts.append(t)
                    if diag["via"] != "model_chain":
                        diag["via"] = "model_chain"
                    continue
            t = _longest_str(ev)
            if t:
                parts.append(t)
                if diag["via"] == "none":
                    diag["via"] = "fallback"
    except Exception as e:  # noqa: BLE001
        diag["errs"].append("%s:%s" % (type(e).__name__, str(e)[:180]))
    OP_DIAG.clear()
    OP_DIAG.update(diag)
    return "".join(parts)


# ------------------------------------------------------------------ classify

def _op_dims(dims):
    s = "|".join(v for _, v in dims).lower()
    return ("opus-5-5" in s) or ("fable-5-2" in s)


def classify(d, fixture=False):
    """d: merged artifact dict. Returns verdict object."""
    verdict = {"verdict": "BLOCKED", "reason": "", "detail": {}}
    if not d.get("identity_ok", True):
        verdict.update(verdict="BLOCKED", reason="identity/dead")
        return verdict
    regions = (d.get("audits") or {}).get("audit3", {}).get("regions", {}) or \
              (d.get("audits") or {}).get("audit2", {}).get("regions", {}) or \
              (d.get("audits") or {}).get("audit1", {}).get("regions", {})
    if fixture:
        regions = {}
    cw_errors = list(d.get("cw_errors") or [])
    bedrock_counts = d.get("bedrock_metric_counts")
    marker_hits = d.get("marker_hits") or []
    usage = d.get("usage_bedrock") or []
    if fixture:
        bedrock_counts = d.get("bedrock_metric_counts") or {}
    if bedrock_counts is None:
        bedrock_counts = {}
        for reg, r in regions.items():
            tot = 0
            if isinstance(r, dict):
                tot = sum(int((r.get("list_summary") or {}).get(ns, 0)) for ns in BEDROCK_NS)
                cw_errors.extend((r.get("full_errors") or []))
                if r.get("error"):
                    cw_errors.append("%s:%s" % (reg, r["error"]))
                if tot:
                    for x in (r.get("marker") or []):
                        if x.get("n") and any(p.get("v", 0) > 0 for p in x.get("points", [])):
                            marker_hits.append({"ns": x["ns"], "name": x["name"],
                                                "dims": x["dims"],
                                                "points": [p for p in x["points"] if p.get("v", 0) > 0][:20]})
            bedrock_counts[reg] = tot
    verdict["detail"]["bedrock_metric_counts"] = bedrock_counts
    verdict["detail"]["marker_hits"] = marker_hits[:20]
    if cw_errors and not any(bedrock_counts.values()) and any("AccessDenied" in str(e) or "not authorized" in str(e).lower() for e in cw_errors):
        verdict.update(verdict="CWMETRIC_NO_ACCESS", reason="cloudwatch read denied: %s" % cw_errors[:3])
        return verdict
    # METERED: a Bedrock metric datapoint in the marker window (any dim) with value > 0
    real_hits = [h for h in marker_hits
                 if str(h.get("ns", "")).startswith("AWS/Bedrock")
                 and any(float(p.get("v", 0)) > 0 for p in h.get("points", []))]
    if real_hits:
        verdict.update(verdict="CWMETRIC_METERED",
                       reason="AWS/Bedrock datapoints move inside marker window (%d metrics)" % len(real_hits))
        return verdict
    if usage:
        verdict.update(verdict="CWMETRIC_METERED", reason="AWS/Usage Bedrock CallCount datapoints present")
        return verdict
    if not any((bedrock_counts or {}).values()):
        verdict.update(verdict="CWMETRIC_NO_METRIC",
                       reason="AWS/Bedrock namespace empty in all regions; no OP-correlated metric")
        return verdict
    verdict.update(verdict="CWMETRIC_NO_METRIC",
                   reason="AWS/Bedrock metrics exist but none in marker window (no OP correlation)")
    return verdict


def phase_sum():
    audits = {}
    for ph in ("audit1", "audit2", "audit3"):
        a = jload("audit_%s.json" % ph)
        if a:
            audits[ph] = a
    ident = jload("identity.json") or {}
    billing = jload("billing_probe.json") or {}
    mark = jload("mark.json") or {}
    merged = {"identity_ok": bool(ident.get("identity_ok")),
              "audits": audits, "billing": billing, "mark": mark,
              "cw_errors": []}
    v = classify(merged)
    # metered extras: token/chars ratio from marker-window token counts
    hits = v["detail"].get("marker_hits", [])
    tok = {}
    for h in hits:
        if h["name"] in ("InputTokenCount", "OutputTokenCount"):
            tok[h["name"]] = tok.get(h["name"], 0) + sum(p["v"] for p in h["points"])
    chars = sum(f.get("chars", 0) for f in mark.get("fires", []) if f.get("status") == 200)
    v["detail"]["marker_fires"] = [{k: f.get(k) for k in ("i", "ts", "status", "chars", "reqid", "lat")}
                                   for f in mark.get("fires", [])]
    v["detail"]["marker_chars_total"] = chars
    v["detail"]["token_counts_marker_window"] = tok
    if chars and tok:
        v["detail"]["token_per_char"] = round(sum(tok.values()) / chars, 4)
    # prior 08:45Z 142-fire batch trace (full-window rows on OP dims)
    prior = []
    for reg, r in (audits.get("audit3") or audits.get("audit2") or audits.get("audit1") or {}).get("regions", {}).items():
        for x in (r.get("full") or []):
            if _op_dims(x.get("dims", [])) and x.get("n"):
                prior.append({"region": reg, "ns": x["ns"], "name": x["name"],
                              "dims": x["dims"], "n": x["n"], "sum": x["sum"],
                              "first": x["first"], "last": x["last"]})
    v["detail"]["op_dim_full_window"] = prior[:40]
    v["detail"]["billing"] = {"budgets": len(billing.get("budgets", [])),
                              "cur_reports": len(billing.get("cur_reports", [])),
                              "bucket_total": billing.get("bucket_total"),
                              "cur_like_buckets": billing.get("cur_like_buckets"),
                              "budgets_error": billing.get("budgets_error"),
                              "cur_error": billing.get("cur_error")}
    v["when"] = utc()
    v["intent"] = INTENT
    jdump("classification.json", v)
    line = json.dumps({k: v[k] for k in ("verdict", "reason", "when")}, ensure_ascii=False)
    print("CWMETRIC_SUMMARY " + line[:1800])
    return v


if __name__ == "__main__":
    phase = sys.argv[1] if len(sys.argv) > 1 else "sum"
    os.makedirs(OUT, exist_ok=True)
    try:
        if phase == "preflight":
            phase_preflight()
        elif phase == "selftest":
            phase_selftest()
        elif phase == "fire":
            phase_fire()
        elif phase == "sum":
            phase_sum()
        elif phase == "billing":
            billing_probe()
        else:
            raise SystemExit("unknown phase " + phase)
    except SystemExit:
        raise
    except Exception:  # noqa: BLE001
        print("PHASE_ERROR " + traceback.format_exc()[:2000])
        jdump("error_%s.json" % phase, {"when": utc(), "traceback": traceback.format_exc()[:4000]})
        raise
