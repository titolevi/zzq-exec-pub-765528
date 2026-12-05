#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""OPRETEST runner (intent 770360): reclassify pool NO_INVOKE accounts on the
bedrock-agent-runtime OptimizePrompt plane.

Pipeline (single run, fire-on-deploy):
  S0   : STS GetCallerIdentity per account -> exact Account match
  S0_5 : OptimizePrompt opus-5-5 us-east-1 16K EN (body sha 8119a90a) -> 200 & chars>0 & events>=2
  CONF : if S0_5 pass -> 1 x fable-5-2 us-west-2 (model + region confirmation)
  SUM  : FINAL.json with per-account rows + verdict OPRETEST_<n_op200>

Reuses the mature base module (runner_fleetcompfix_768478.py): load_creds,
s0, s05, fire_one, parse_op_stream (optimizedPrompt -> optimizedPromptEvent ->
optimizedPrompt.textPrompt.text + _longest_str fallback), selftest.
"""
import json
import os
import random
import sys
import threading
import time
from datetime import datetime, timezone

import runner_fleetcompfix_768478 as R

TAG = "OPRETEST"
INTENT = 770360
SECRET_ENV = "OPRETEST_KEYS"
OUT_DIR = os.environ.get("OPRETEST_OUT", "out_opretest")

R.TAG = TAG
R.INTENT = INTENT
R.SECRET_ENV = SECRET_ENV
R.OUT_DIR = OUT_DIR
R.CAP = 90000

ROSTER = [('007282969382', 200620, '26e59d7e1b1d', 'afef75053941'), ('094958105590', 43935, '95f2ea5442f8', 'be59e9cbc051'), ('140714644961', 208064, '720dcf243732', '870a5ffbb73c'), ('142414728108', 199871, 'a19ffc17bb17', '088848fd8c08'), ('160197526927', 224215, '26248a95b78b', 'fd1e4694db79'), ('164795983320', 201140, '505db166b427', '48dc376211f0'), ('185247685586', 44234, '248f42ea4d98', 'acab8590d35a'), ('191146115609', 199950, '766ce3cce511', 'ea89809536eb'), ('218330904438', 224304, 'c8d21ad2cacd', 'cb513989b7e8'), ('246970091045', 199784, '7ab09aa79412', '18c80f42f3f6'), ('252263028176', 200019, 'c233aa736197', '373d4f71ebc2'), ('288081897797', 201141, 'bb481438180f', 'c71dc10db2d7'), ('313615718903', 199746, '9cc2665bbe99', '4da190a80825'), ('347203202101', 199773, 'f48656936a4f', '3ffb45c859fa'), ('365194109079', 199445, 'a3eaeb276eb8', 'fa637491335f'), ('449808177294', 208054, 'd5bb227d7305', '597d88ddf364'), ('465853822642', 199786, 'ca55de09e5b4', 'ad0e7ba140f2'), ('501148942752', 199853, '39a654b82b64', '5ee16daaa235'), ('537124973316', 44337, '38c7b01fb023', 'ecd815c454b8'), ('575242150631', 199774, '6bb87d85e94a', 'ee23bbc3a572')]  # INJECTED

WLOCK = threading.Lock()
EXPECT_BODY_SHA_PREFIX = "8119a90a"
DECOY_TAILS = ("PN6P", "P9NY", "YUSR", "BAIT")


def iso(t=None):
    return datetime.fromtimestamp(t or time.time(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def jdump(name, obj, append=False):
    p = os.path.join(OUT_DIR, name)
    d = os.path.dirname(p)
    if d:
        os.makedirs(d, exist_ok=True)
    with WLOCK:
        with open(p, "a" if append else "w", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def read_jsonl(name):
    p = os.path.join(OUT_DIR, name)
    out = []
    if not os.path.exists(p):
        return out
    for line in open(p, encoding="utf-8", errors="replace"):
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except Exception:
            pass
    return out


def emit(name, obj):
    jdump(name, obj, append=True)


def selftest():
    R.selftest()
    body_sha = R.BODY_SHA256
    if not (R.sha256_hex(R.BODY) == body_sha and body_sha.startswith(EXPECT_BODY_SHA_PREFIX)):
        raise SystemExit("BODY_SHA mismatch %s" % body_sha)
    if not (0 < len(ROSTER) <= 20):
        raise SystemExit("ROSTER size %d out of cap" % len(ROSTER))
    for acct, pid, ak12, sk12 in ROSTER:
        if not (len(str(acct)) == 12 and str(acct).isdigit()):
            raise SystemExit("bad acct %r" % (acct,))
        for v in (ak12, sk12):
            if not (isinstance(v, str) and len(v) == 12):
                raise SystemExit("bad sha12 %r" % (v,))
    print("OPRETEST_SELFTEST_OK roster=%d body_sha=%s" % (len(ROSTER), body_sha[:12]))


def preflight():
    creds = R.load_creds()
    if len(creds) != len(ROSTER):
        raise SystemExit("cred count %d != roster %d" % (len(creds), len(ROSTER)))
    exp = {str(a): (ak12, sk12) for a, pid, ak12, sk12 in ROSTER}
    seen = set()
    for c in creds:
        a = str(c.get("acct"))
        ak = str(c.get("ak") or "")
        sk = str(c.get("sk") or "")
        if a not in exp:
            raise SystemExit("unexpected acct in creds: %s" % a)
        seen.add(a)
        ak12, sk12 = exp[a]
        if R.s12(ak) != ak12 or R.s12(sk) != sk12:
            raise SystemExit("sha12 mismatch acct=%s" % a)
        if not (ak.startswith("AKIA") and len(ak) == 20 and len(sk) == 40):
            raise SystemExit("shape fail acct=%s aklen=%d sklen=%d" % (a, len(ak), len(sk)))
        if ak[-4:].upper() in DECOY_TAILS:
            raise SystemExit("decoy tail acct=%s" % a)
    if seen != set(exp):
        raise SystemExit("missing creds: %s" % (set(exp) - seen))
    if R.sha256_hex(R.BODY) != R.BODY_SHA256:
        raise SystemExit("body sha drift")
    print("OPRETEST_PREFLIGHT_OK accts=%d body_sha=%s" % (len(ROSTER), R.BODY_SHA256[:12]))


def gate_phase():
    R.load_creds()
    R.precreate_clients()
    from concurrent.futures import ThreadPoolExecutor
    s0_ok = {"n": 0}
    s5_ok = {"n": 0}

    def work(t):
        acct = str(t[0])
        r0 = R.s0(acct)
        emit("fires_S0.jsonl", r0)
        if r0.get("ok"):
            with WLOCK:
                s0_ok["n"] += 1
            r5 = R.s05(acct)
            if r5.get("status") == 200 and (r5.get("chars") or 0) > 0 and (r5.get("events") or 0) >= 2:
                with WLOCK:
                    s5_ok["n"] += 1
        else:
            print("S0_FAIL", acct, str(r0.get("err"))[:120])

    with ThreadPoolExecutor(max_workers=6) as ex:
        list(ex.map(work, ROSTER))
    print("GATE_DONE s0_ok=%d/%d s05_op200=%d" % (s0_ok["n"], len(ROSTER), s5_ok["n"]))


def fire_phase():
    s5 = read_jsonl("fires_S0_5.jsonl")
    targets = [r for r in s5 if r.get("status") == 200 and (r.get("chars") or 0) > 0
               and (r.get("events") or 0) >= 2]
    if not targets:
        print("CONF_SKIP no S0.5 pass")
        return
    R.load_creds()
    R.precreate_clients()
    from concurrent.futures import ThreadPoolExecutor

    def work(r):
        acct = str(r["acct"])
        nonce = "CONF-%s-us-west-2-%04x" % (acct, random.randrange(65536))
        row = R.fire_one(acct, "us-west-2", R.MODEL_FABLE, nonce)
        row["stage"] = "CONF"
        row["model_tag"] = "fable"
        emit("fires_CONF.jsonl", row)
        return row

    with ThreadPoolExecutor(max_workers=6) as ex:
        rows = list(ex.map(work, targets))
    ok = sum(1 for r in rows if r.get("status") == 200 and (r.get("chars") or 0) > 0)
    print("CONF_DONE tried=%d ok=%d" % (len(rows), ok))


def sum_phase():
    s0 = {r["acct"]: r for r in read_jsonl("fires_S0.jsonl")}
    s5 = {r["acct"]: r for r in read_jsonl("fires_S0_5.jsonl")}
    conf = {r["acct"]: r for r in read_jsonl("fires_CONF.jsonl")}
    rows = []
    for acct, pid, ak12, sk12 in ROSTER:
        a = {"acct": str(acct), "pool_id": pid, "ak_sha12": ak12, "sk_sha12": sk12}
        r0 = s0.get(str(acct)) or {}
        a.update({"s0_status": r0.get("status"), "s0_ok": bool(r0.get("ok")),
                  "s0_arn": r0.get("arn"), "s0_err": (r0.get("err") or "")[:200]})
        r5 = s5.get(str(acct)) or {}
        op200 = bool(r5.get("status") == 200 and (r5.get("chars") or 0) > 0
                     and (r5.get("events") or 0) >= 2)
        a.update({"op_status": r5.get("status"), "op_chars": r5.get("chars"),
                  "op_events": r5.get("events"), "op_reqid": r5.get("reqid"),
                  "op_err": (r5.get("err") or "")[:300], "op200": op200})
        rc = conf.get(str(acct)) or {}
        a.update({"conf_status": rc.get("status"), "conf_chars": rc.get("chars"),
                  "conf_err": (rc.get("err") or "")[:200],
                  "conf_ok": bool(rc.get("status") == 200 and (rc.get("chars") or 0) > 0)})
        rows.append(a)
    op200_accts = [x["acct"] for x in rows if x["op200"]]
    conf_ok = [x["acct"] for x in rows if x.get("conf_ok")]
    final = {"tag": TAG, "intent": INTENT, "ts": iso(), "roster": len(ROSTER),
             "s0_ok": sum(1 for x in rows if x["s0_ok"]),
             "s05_pass": len(op200_accts), "op200_accounts": op200_accts,
             "conf_ok_accounts": conf_ok, "n_op200": len(op200_accts),
             "body_sha": R.BODY_SHA256, "model_smoke": R.MODEL_OPUS,
             "region_smoke": "us-east-1", "conf_model": R.MODEL_FABLE,
             "conf_region": "us-west-2",
             "verdict": "OPRETEST_%d" % len(op200_accts), "rows": rows}
    jdump("FINAL.json", final)
    print("OPRETEST_SUM n_op200=%d conf_ok=%d s0_ok=%d/%d s05=%d verdict=%s"
          % (len(op200_accts), len(conf_ok), final["s0_ok"], len(ROSTER),
             len(op200_accts), final["verdict"]))


def fire():
    gate_phase()
    fire_phase()
    sum_phase()


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "status"
    if cmd == "selftest":
        selftest()
    elif cmd == "preflight":
        preflight()
    elif cmd == "fire":
        fire()
    elif cmd == "sum":
        sum_phase()
    else:
        print("unknown cmd", cmd)
        raise SystemExit(2)


if __name__ == "__main__":
    main()
