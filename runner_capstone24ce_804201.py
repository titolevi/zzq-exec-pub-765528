#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-CAPSTONE24-CE-PREP runner (intent 804201). EXECUTES ONLY INSIDE THE SELF-OWNED
GITHUB ACTIONS RUNNER (job env: opscale; sealed secret CE24CE_KEYS).

Per account: STS GetCallerIdentity exact-match, then Cost Explorer DAILY 2026-12-11 read
(Bedrock service filter, date-only TimePeriod -- BillVIS3 lesson).

CE query contract:
  TimePeriod={"Start":"2026-12-11","End":"2026-12-12"}  (date-only, NEVER datetime)
  Granularity="DAILY", Metrics=["UnblendedCost","UsageQuantity"]
  Filter=And[SERVICE=Amazon Bedrock, RECORD_TYPE=Usage]; on ValidationException about
  RECORD_TYPE retry ONCE with SERVICE-only filter (BillVIS5 proven path).
All AWS calls happen only in this runner. Platform-side use is --dry-run only: it reads
the frozen payload and prints the plan, constructing no boto3 client.

Env: CE24CE_KEYS (sealed JSON {"creds":[{tag,acct,kp,ak,sk}...],"chunks":{...}}), CHUNK
Output: out/fire_<chunk>.json  (units[].ce_d11)
"""
import json
import os
import sys
import time
from datetime import datetime, timezone

TAG = "CAPSTONE24CE"
D11 = {"Start": "2026-12-11", "End": "2026-12-12"}  # date-only, never datetime
SERVICE = "Amazon Bedrock"


def now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def dry_run():
    raw = os.environ.get("CE24CE_KEYS", "")
    if not raw:
        p = None
        for i, x in enumerate(sys.argv):
            if x == "--payload" and i + 1 < len(sys.argv):
                p = sys.argv[i + 1]
        if p and os.path.exists(p):
            raw = open(p).read()
    if not raw:
        print("### FATAL dry-run needs CE24CE_KEYS or --payload")
        return 3
    blob = json.loads(raw)
    chunk = os.environ.get("CE24CE_CHUNK", os.environ.get("CHUNK", "c00"))
    creds, chunks = blob.get("creds") or [], blob.get("chunks") or {}
    mine = [c for c in creds if not chunks or c.get("tag") in set(chunks.get(chunk, []))]
    print(json.dumps({"mode": "dry-run", "chunk": chunk, "d11": D11["Start"],
                      "payload_sha12": blob.get("payload_sha12"),
                      "n_units": len(mine),
                      "plan": [{"tag": c["tag"], "acct": str(c["acct"]),
                                "ce": "get_cost_and_usage %s..%s DAILY UnblendedCost+UsageQuantity SERVICE=Amazon Bedrock" % (D11["Start"], D11["End"])}
                               for c in mine]}, ensure_ascii=False, indent=1))
    print("### DRYRUN_OK chunk=%s n_units=%d network_calls=0" % (chunk, len(mine)))
    return 0


def fire():
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 3, "mode": "standard"}, connect_timeout=10, read_timeout=30)

    def client(svc, ak, sk):
        return boto3.client(svc, region_name="us-east-1",
                            aws_access_key_id=ak, aws_secret_access_key=sk, config=cfg)

    def sts_check(ak, sk, acct):
        out = {"match": False, "arn": None, "err": None, "code": None}
        try:
            r = client("sts", ak, sk).get_caller_identity()
            out["arn"] = r.get("Arn")
            out["match"] = (r.get("Account") == acct) or (("::%s:" % acct) in (r.get("Arn") or ""))
        except Exception as e:
            out["err"] = str(e)[:200]
            out["code"] = getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__
        return out

    def ce_read(ak, sk):
        out = {"ok": False, "err": None, "code": None, "estimated": None,
               "cost_usd": 0.0, "qty": 0.0, "usage_types": [], "attempts": 0}
        ce = client("ce", ak, sk)
        f_usage = {"And": [
            {"Dimensions": {"Key": "SERVICE", "Values": [SERVICE]}},
            {"Dimensions": {"Key": "RECORD_TYPE", "Values": ["Usage"]}}]}
        f_svc = {"Dimensions": {"Key": "SERVICE", "Values": [SERVICE]}}
        resp = None
        for filt in (f_usage, f_svc):
            out["attempts"] += 1
            try:
                resp = ce.get_cost_and_usage(
                    TimePeriod=D11, Granularity="DAILY",
                    Metrics=["UnblendedCost", "UsageQuantity"],
                    Filter=filt,
                    GroupBy=[{"Type": "DIMENSION", "Key": "USAGE_TYPE"}])
                break
            except Exception as e:
                code = getattr(e, "response", {}).get("Error", {}).get("Code") or type(e).__name__
                msg = str(e)
                out["code"], out["err"] = code, msg[:200]
                if out["attempts"] == 1 and code == "ValidationException" and "RECORD_TYPE" in msg:
                    continue
                return out
        if resp is None:
            return out
        try:
            rb = (resp.get("ResultsByTime") or [])
            out["estimated"] = bool(rb[0].get("Estimated")) if rb else None
            cost = qty = 0.0
            groups = []
            for r in rb:
                for g in (r.get("Groups") or []):
                    m = g.get("Metrics") or {}
                    c = float(m.get("UnblendedCost", {}).get("Amount", 0) or 0)
                    q = float(m.get("UsageQuantity", {}).get("Amount", 0) or 0)
                    cost += c
                    qty += q
                    if c or q:
                        groups.append({"usage_type": (g.get("Keys") or [""])[0],
                                       "cost_usd": round(c, 6), "qty": round(q, 3)})
            groups.sort(key=lambda x: -x["cost_usd"])
            out.update(ok=True, code=None, err=None, cost_usd=round(cost, 6), qty=round(qty, 3),
                       usage_types=groups[:10])
        except Exception as e:
            out["err"] = ("parse:" + str(e))[:200]
            out["code"] = "PARSE_ERROR"
        return out

    chunk = os.environ.get("CHUNK", os.environ.get("CE24CE_CHUNK", ""))
    raw = os.environ.get("CE24CE_KEYS", "")
    if not raw:
        print("### FATAL missing CE24CE_KEYS")
        return 3
    blob = json.loads(raw)
    creds, chunks = blob.get("creds") or [], blob.get("chunks") or {}
    mine = [c for c in creds if c.get("tag") in set(chunks.get(chunk, []))] if chunk and chunks else creds
    print("### %s chunk=%s units=%d t0=%s" % (TAG, chunk, len(mine), now_iso()))
    os.makedirs("out", exist_ok=True)
    units = []
    for c in mine:
        t0 = time.time()
        acct = str(c.get("acct"))
        st = sts_check(c["ak"], c["sk"], acct)
        rec = {"tag": c.get("tag"), "acct": acct, "kp": c.get("kp"),
               "sts": st, "ce_d11": None, "reqs": 1, "dt_s": 0.0, "ts": now_iso()}
        if st["match"]:
            ce = ce_read(c["ak"], c["sk"])
            rec["ce_d11"] = ce
            rec["reqs"] += ce.get("attempts", 0)
        rec["dt_s"] = round(time.time() - t0, 2)
        units.append(rec)
        ce = rec["ce_d11"] or {}
        print("### UNIT %s acct=%s sts=%s ce=%s cost=%s qty=%s est=%s dt=%.2fs" % (
            rec["tag"], acct, "match" if st["match"] else ("fail:" + str(st.get("code"))),
            "ok" if ce.get("ok") else ("err:" + str(ce.get("code")) if ce else "skip"),
            ce.get("cost_usd"), ce.get("qty"), ce.get("estimated"), rec["dt_s"]))
    doc = {"tag": TAG, "chunk": chunk, "d11": D11["Start"], "units": units,
           "meta": {"finished_utc": now_iso(), "n_units": len(units),
                    "n_sts": sum(1 for u in units if u["sts"]["match"]),
                    "n_ce_ok": sum(1 for u in units if (u["ce_d11"] or {}).get("ok"))}}
    p = os.path.join("out", "fire_%s.json" % (chunk or "all"))
    json.dump(doc, open(p, "w"), indent=1, ensure_ascii=False)
    print("### WROTE %s n_units=%d n_sts=%d n_ce_ok=%d" % (p, doc["meta"]["n_units"], doc["meta"]["n_sts"], doc["meta"]["n_ce_ok"]))
    return 0


def main():
    if "--dry-run" in sys.argv:
        return dry_run()
    if len(sys.argv) < 2 or sys.argv[1] not in ("fire", "preflight"):
        print("usage: runner_capstone24ce_804201.py fire|preflight|--dry-run [--payload P]")
        return 2
    if sys.argv[1] == "preflight":
        raw = os.environ.get("CE24CE_KEYS", "")
        if not raw:
            print("### FATAL missing CE24CE_KEYS"); return 3
        blob = json.loads(raw)
        chunk = os.environ.get("CHUNK", "")
        mine = [c for c in blob.get("creds") or [] if not chunk or c.get("tag") in set((blob.get("chunks") or {}).get(chunk, []))]
        print("### PREFLIGHT_OK chunk=%s units=%d payload_sha12=%s" % (chunk, len(mine), blob.get("payload_sha12")))
        return 0
    return fire()


if __name__ == "__main__":
    sys.exit(main())
