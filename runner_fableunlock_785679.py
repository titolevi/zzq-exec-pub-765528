#!/usr/bin/env python3
# FABLE-UNLOCK-2 attempt2 (RESTORE FIX ONLY).
# Device defect in attempt1: fire-budget was double-counted (reserve() inside both
# rt_invoke and barrier_round), so the mandatory retention restore only issued the
# us-east-1 PUT and aborted the rest with fire_budget_exceeded.
# attempt1 baseline for ALL 4 regions was {"mode":"inherit","updatedAt":null};
# us-east-1 restore PUT already returned 200 {"mode":"inherit"} (no readback done).
# This runner: STS sanity -> per-region GET -> PUT inherit if needed -> GET verify
# (retry <=2) -> summary. No other AWS calls. <=40 shots. GH runner only.
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

TAG = "FABLEUNLOCK_RESTOREFIX"
INTENT = 785679
PIN = {"acct": "895026715468", "ak_sha12": "5b18f2a78ada",
       "sk_sha12": "21ba033a0349"}
HONEY = ("PN6P", "P9NY", "YUSR")
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1"]
TARGET_MODE = "inherit"  # attempt1 recorded baseline for all 4 regions
MAX_FIRES = 40
T0 = time.time()
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
os.makedirs(OUT, exist_ok=True)
FIRES = os.path.join(OUT, "fires.jsonl")
STATE = {"fires": 0}


def sha12(s):
    return hashlib.sha256(s.encode()).hexdigest()[:12]


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def emit(rec):
    rec = dict(rec)
    rec["ts"] = utc()
    rec.setdefault("t_rel", round(time.time() - T0, 2))
    s = json.dumps(rec, ensure_ascii=False, default=str)
    with open(FIRES, "a") as f:
        f.write(s + "\n")
    print("FIRE " + s[:300], flush=True)


def reserve(n=1):
    if STATE["fires"] + n > MAX_FIRES:
        raise RuntimeError("fire_budget_exceeded(%d+%d>%d)" %
                           (STATE["fires"], n, MAX_FIRES))
    STATE["fires"] += n


def creds():
    sp = os.path.join(HERE, "sealed", "FABLEUNLOCK_KEYS.json")
    if not os.path.exists(sp):
        os.makedirs(os.path.dirname(sp), exist_ok=True)
        payload = os.environ.get("FABLEUNLOCK_KEYS") or \
            os.environ.get(os.environ.get("SECRET_NAME", "FABLEUNLOCK_KEYS"))
        if not payload:
            sys.exit("sealed missing and env secret absent")
        with open(sp, "w") as f:
            f.write(payload)
        os.chmod(sp, 0o600)
        emit({"stage": "sealed_from_env", "bytes": len(payload)})
    c = json.load(open(sp))
    keys = c.get("keys") or [c]
    c = keys[0]
    ok = (c.get("acct") == PIN["acct"] and
          sha12(c.get("ak", "")) == PIN["ak_sha12"] and
          sha12(c.get("sk", "")) == PIN["sk_sha12"] and
          not any((c.get("ak") or "").endswith(t) for t in HONEY))
    emit({"stage": "seal_check", "ok": ok, "acct": c.get("acct"),
          "ak_head": (c.get("ak") or "")[:8]})
    if not ok:
        sys.exit("seal pin mismatch")
    return c


def boto3_client(service, c, region, read_timeout=60):
    import boto3
    from botocore.config import Config
    cfg = Config(retries={"max_attempts": 0}, connect_timeout=10,
                 read_timeout=read_timeout)
    return boto3.client(service, region_name=region,
                        aws_access_key_id=c["ak"],
                        aws_secret_access_key=c["sk"], config=cfg)


def sts_check(c):
    reserve()
    try:
        j = boto3_client("sts", c, "us-east-1", 30).get_caller_identity()
        rec = {"stage": "s0_sts", "account": j.get("Account"),
               "match": j.get("Account") == PIN["acct"],
               "arn": (j.get("Arn") or "")[:90], "http": 200}
    except Exception as e:
        rec = {"stage": "s0_sts", "err": str(e)[:300]}
    emit(rec)
    return rec


def _sigv4(method, region, body, c):
    import botocore.auth
    import botocore.awsrequest
    import botocore.credentials
    cred = botocore.credentials.Credentials(c["ak"], c["sk"])
    url = "https://bedrock.%s.amazonaws.com/data-retention" % region
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = botocore.awsrequest.AWSRequest(method=method, url=url, data=body,
                                         headers=headers)
    botocore.auth.SigV4Auth(cred, "bedrock", region).add_auth(req)
    p = req.prepare()
    try:
        r = urllib.request.urlopen(
            urllib.request.Request(url, data=p.body, headers=dict(p.headers),
                                   method=method), timeout=40)
        code, txt = r.status, r.read(65536).decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        code, txt = e.code, e.read(65536).decode("utf-8", "replace")
    except Exception as e:
        return {"http": 0, "err": str(e)[:300]}
    j = None
    try:
        j = json.loads(txt)
    except Exception:
        pass
    return {"http": code, "json": j, "text": txt}


def retention_get(c, region, stage):
    reserve()
    r = _sigv4("GET", region, None, c)
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "http": r.get("http"),
           "mode": j.get("mode"), "updatedAt": j.get("updatedAt"),
           "raw": (r.get("text") or r.get("err") or "")[:400]}
    emit(rec)
    return rec


def retention_put(c, region, mode, stage):
    reserve()
    r = _sigv4("PUT", region, json.dumps({"mode": mode}).encode(), c)
    j = r.get("json") or {}
    rec = {"stage": stage, "region": region, "mode_written": mode,
           "http": r.get("http"), "resp_mode": j.get("mode"),
           "raw": (r.get("text") or r.get("err") or "")[:500]}
    emit(rec)
    return rec


def main():
    summary = {"tag": TAG, "intent": INTENT, "utc_start": utc(),
               "target_mode": TARGET_MODE, "cap": MAX_FIRES,
               "regions": REGIONS, "per_region": {}}
    c = creds()
    summary["s0"] = sts_check(c)
    for reg in REGIONS:
        rec = {"tries": 0}
        try:
            g0 = retention_get(c, reg, "fix_get0_" + reg)
            rec["mode0"] = g0.get("mode")
            rec["ok"] = (g0.get("mode") == TARGET_MODE)
            if not rec["ok"]:
                p1 = retention_put(c, reg, TARGET_MODE, "fix_put_" + reg)
                g1 = retention_get(c, reg, "fix_get1_" + reg)
                rec.update({"tries": 1, "put1_http": p1.get("http"),
                            "mode1": g1.get("mode"),
                            "ok": g1.get("mode") == TARGET_MODE})
                if not rec["ok"]:
                    p2 = retention_put(c, reg, TARGET_MODE,
                                       "fix_put2_" + reg)
                    g2 = retention_get(c, reg, "fix_get2_" + reg)
                    rec.update({"tries": 2, "put2_http": p2.get("http"),
                                "mode2": g2.get("mode"),
                                "ok": g2.get("mode") == TARGET_MODE})
        except Exception as e:
            rec["error"] = str(e)[:200]
            rec["ok"] = False
        summary["per_region"][reg] = rec
        emit({"stage": "fix_region_done", "region": reg, "ok": rec["ok"],
              "mode": rec.get("mode0") if rec.get("tries", 0) == 0
              else rec.get("mode1") or rec.get("mode2")})
    summary["restore_ok"] = all(v.get("ok") for v in
                                summary["per_region"].values())
    summary["n_fired"] = STATE["fires"]
    summary["utc_end"] = utc()
    with open(os.path.join(OUT, "summary.json"), "w") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1, default=str)
    print("SUMMARY " + json.dumps(summary, ensure_ascii=False,
                                  default=str)[:1500], flush=True)


if __name__ == "__main__":
    main()
