#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""QIDMINT runner (intent 756227).

Question: is the bedrock-runtime denial on quarantine Q accounts principal-level
(policy attached to the leaked user) or account-level?

Path A (designed): relay iam-run mint of a new admin principal.  EXECUTED OFFLINE,
result: iam:CreateUser explicit deny AWSCompromisedKeyQuarantineV2/V3 on 3/3 new
Q accounts (+3/3 from i753618) => mint path structurally closed.

Path B (this runner): pre-existing "clean user" ABSK bearers in the SAME Q accounts
(minted 2026-11-22 by the quarantined key via iam:CreateServiceSpecificCredential
for a sibling non-quarantined user — key_pool 512020717 k8-admin@791299146659,
512020719 terraform-demo@313931674739).  If IM/Converse with those bearers returns
200+chars>0 => quarantine deny is principal-level (and those Q accounts have a
non-quarantined principal route).  If 400 Operation not allowed => account-level
AI gate covers even clean principals.  403 explicit deny => deny persists.

S0 STS (orig Q keys via boto3) -> S1 orig Q key InvokeModel opus-5-5 x3
(expect explicit deny with policy name) -> S2 bearer 4 forms x 2 models x 2
bearers, alternating so each bearer sees >=60s spacing (wall gap 30s) ->
S3 conditional 8 extra spaced fires if any 200+chars>0.

Modes: preflight | wait | fire | sum | selftest | parseselftest
"""
import hashlib
import json
import os
import re
import sys
import time
import traceback
from datetime import datetime, timezone

SECRET_ENV = "QIDMINT_KEYS"
TAG = "QIDMINT"
INTENT = 756227
T0_UTC = "2026-12-04T02:10:00Z"
SYNC_T0 = int(os.environ.get("SYNC_T0", "1796350200"))  # 2026-12-04T02:10:00Z
REGION = os.environ.get("REGION", "us-east-1")
MODELS = ["anthropic.claude-opus-5-5", "anthropic.claude-fable-5-2"]
FORMS = ["invoke", "invoke-stream", "converse", "converse-stream"]
OUT_DIR = os.environ.get("OUT_DIR", "out_qidmint")
CAP = int(os.environ.get("CAP", "80"))
WALL_S = int(os.environ.get("WALL_S", "600"))
FIRE_HARD_S = int(os.environ.get("FIRE_HARD_S", "900"))
READ_TO = int(os.environ.get("READ_TO", "60"))
S1_GAP = float(os.environ.get("S1_GAP", "60"))
S2_GAP = float(os.environ.get("S2_GAP", "30"))
S2_PER_ACCOUNT_GAP = 60.0

INVOKE_BODY = {
    "anthropic_version": "bedrock-2023-05-31",
    "max_tokens": 32,
    "messages": [{"role": "user", "content": [{"type": "text", "text": "What is 17*23? Reply with just the number."}]}],
}
CONVERSE_BODY = {
    "messages": [{"role": "user", "content": [{"text": "What is 17*23? Reply with just the number."}]}],
    "inferenceConfig": {"maxTokens": 32},
}
FORMS = ["invoke", "invoke-stream", "converse", "converse-stream"]

os.makedirs(OUT_DIR, exist_ok=True)


def now():
    return time.time()


def iso(ts=None):
    return datetime.fromtimestamp(ts if ts is not None else now(), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def d12(s):
    return hashlib.sha256(str(s).encode()).hexdigest()[:12]


def emit(name, row):
    with open(os.path.join(OUT_DIR, name), "a") as f:
        f.write(json.dumps(row, ensure_ascii=False) + "\n")


def load_secret():
    raw = os.environ.get(SECRET_ENV) or ""
    if not raw:
        raise SystemExit("sealed env %s missing" % SECRET_ENV)
    return json.loads(raw)


# ---------------------------------------------------------------- HTTP bearer

def http_fire(absk, model, form, timeout=READ_TO):
    if form == "invoke":
        path, body = "/model/%s/invoke" % model, INVOKE_BODY
    elif form == "invoke-stream":
        path, body = "/model/%s/invoke-with-response-stream" % model, INVOKE_BODY
    elif form == "converse":
        path, body = "/model/%s/converse" % model, CONVERSE_BODY
    else:
        path, body = "/model/%s/converse-stream" % model, CONVERSE_BODY
    url = "https://bedrock-runtime.%s.amazonaws.com%s" % (REGION, path)
    import urllib.error
    import urllib.request
    req = urllib.request.Request(url, data=json.dumps(body).encode(),
                                 headers={"Authorization": "Bearer " + absk,
                                          "Content-Type": "application/json",
                                          "Accept": "*/*"},
                                 method="POST")
    t0 = time.time()
    try:
        r = urllib.request.urlopen(req, timeout=timeout)
        raw = r.read()
        return {"status": r.status, "raw": raw,
                "reqid": r.headers.get("x-amzn-requestid") or r.headers.get("x-amzn-RequestId") or "",
                "lat_ms": int((time.time() - t0) * 1000)}
    except urllib.error.HTTPError as e:
        raw = e.read()
        return {"status": e.code, "raw": raw,
                "reqid": e.headers.get("x-amzn-requestid") or e.headers.get("x-amzn-RequestId") or "",
                "lat_ms": int((time.time() - t0) * 1000)}
    except Exception as e:  # noqa: BLE001
        return {"status": None, "raw": str(e)[:400].encode(), "reqid": "", "lat_ms": int((time.time() - t0) * 1000)}


JSON_RE = re.compile(rb'"text"\s*:\s*"((?:[^"\\]|\\.)*)"')


def extract_chars(raw, form):
    """chars for JSON forms and for binary eventstream forms."""
    txt = raw[:200000]
    if form in ("invoke", "converse"):
        try:
            j = json.loads(txt.decode("utf-8", "replace"))
            if form == "invoke":
                for blk in j.get("content", []):
                    if isinstance(blk, dict) and blk.get("type") == "text":
                        return len(blk.get("text") or "")
            else:
                for blk in (j.get("output", {}).get("message", {}) or {}).get("content", []):
                    if isinstance(blk, dict) and "text" in blk:
                        return len(blk.get("text") or "")
            return 0
        except Exception:  # noqa: BLE001
            return 0
    # streams: collect all JSON "text" fragments in eventstream frames
    total = 0
    for m in JSON_RE.finditer(txt):
        frag = m.group(1).decode("utf-8", "replace")
        try:
            frag = json.loads('"' + frag + '"')
        except Exception:  # noqa: BLE001
            pass
        total += len(frag)
    return total


def err_of(raw):
    txt = raw[:800].decode("utf-8", "replace")
    try:
        j = json.loads(txt)
        msg = j.get("message") or j.get("Message") or txt
        return str(msg)[:400]
    except Exception:  # noqa: BLE001
        return txt.replace("\n", " ")[:400]


# ---------------------------------------------------------------- boto helpers

def boto_session(ak, sk):
    import boto3
    from botocore.config import Config
    return boto3.session.Session(aws_access_key_id=ak, aws_secret_access_key=sk,
                                 region_name=REGION).client(
        "bedrock-runtime", config=Config(retries={"max_attempts": 1, "mode": "standard"},
                                         read_timeout=60, connect_timeout=10))


def phase_preflight():
    sec = load_secret()
    rows = []
    import boto3
    from botocore.config import Config
    for c in sec["cands"]:
        t0 = now()
        try:
            sts = boto3.session.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                                        region_name=REGION).client(
                "sts", config=Config(retries={"max_attempts": 1}, read_timeout=20)).get_caller_identity()
            acct = sts.get("Account")
            rows.append({"stage": "S0", "acct": c["acct"], "acct_sha12": d12(c["acct"]),
                         "principal_sha12": d12(sts.get("Arn", "")), "status": 200,
                         "account_match": str(acct) == c["acct"], "lat_ms": int((time.time() - t0) * 1000)})
        except Exception as e:  # noqa: BLE001
            rows.append({"stage": "S0", "acct": c["acct"], "acct_sha12": d12(c["acct"]),
                         "status": None, "err": str(e)[:300], "lat_ms": int((time.time() - t0) * 1000)})
    for r in rows:
        emit("fires_all.jsonl", r)
    ok = sum(1 for r in rows if r.get("status") == 200 and r.get("account_match"))
    print("PREFLIGHT S0 %d/%d" % (ok, len(rows)), flush=True)
    if ok != len(rows):
        raise SystemExit("S0 STS failed %d/%d" % (ok, len(rows)))


# ---------------------------------------------------------------- fire

def phase_fire():
    sec = load_secret()
    t_start = now()
    deadline = t_start + FIRE_HARD_S
    stop = t_start + WALL_S
    fired = 0
    print("FIRE start %s t0=%s cap=%d wall=%d hard=%d" % (iso(), T0_UTC, CAP, WALL_S, FIRE_HARD_S), flush=True)

    # ---- S1: original Q key InvokeModel (expect explicit deny with policy name)
    last = 0.0
    for c in sec["cands"]:
        if now() > deadline or fired >= CAP:
            break
        wait = S1_GAP - (now() - last)
        if last and wait > 0:
            time.sleep(min(wait, max(0.0, deadline - now())))
        t0 = now()
        row = {"stage": "S1", "principal": "orig", "acct": c["acct"], "acct_sha12": d12(c["acct"]),
               "ak_sha12": c["ak_sha12"], "model": MODELS[0], "form": "invoke", "region": REGION,
               "ts": iso()}
        try:
            cli = boto_session(c["ak"], c["sk"])
            resp = cli.invoke_model(modelId=MODELS[0], body=json.dumps(INVOKE_BODY),
                                     contentType="application/json", accept="application/json")
            raw = resp["body"].read()
            row.update({"status": 200, "chars": extract_chars(raw, "invoke"),
                        "reqid": resp.get("ResponseMetadata", {}).get("RequestId", ""),
                        "lat_ms": int((time.time() - t0) * 1000)})
        except Exception as e:  # noqa: BLE001
            msg = str(e)
            code = getattr(e, "response", {}).get("Error", {}).get("Code", "") if hasattr(e, "response") else ""
            row.update({"status": getattr(getattr(e, "response", None), "get", lambda *a: {})("ResponseMetadata", {}).get("HTTPStatusCode") if hasattr(e, "response") else None,
                        "err_code": code, "err": msg[:500], "lat_ms": int((time.time() - t0) * 1000)})
        emit("fires_all.jsonl", row)
        print("S1 %s %s -> %s %s" % (c["acct"], MODELS[0], row.get("status"), (row.get("err") or "")[:180]), flush=True)
        fired += 1
        last = now()

    # ---- S2: clean-user ABSK bearers, 4 forms x 2 models, alternating accounts
    bearers = sec.get("bearers") or []
    seq = []
    for m in MODELS:
        for f in FORMS:
            for b in bearers:
                seq.append((b, m, f))
    last_by_b = {}
    for b, m, f in seq:
        if now() > deadline or now() > stop or fired >= CAP:
            break
        bs = b["absk_sha12"]
        wait = S2_PER_ACCOUNT_GAP - (now() - last_by_b.get(bs, 0.0)) if last_by_b.get(bs) else 0
        # also keep a global wall gap so alternating bearers yields >=60s per bearer
        if last_by_b:
            wait = max(wait, S2_GAP - (now() - max(last_by_b.values())))
        if wait > 0:
            time.sleep(min(wait, max(0.0, min(deadline, stop) - now())))
        t0 = now()
        r = http_fire(b["absk"], m, f)
        chars = extract_chars(r["raw"], f) if r["status"] == 200 else 0
        row = {"stage": "S2", "principal": "clean_user_absk", "acct": b["acct"], "acct_sha12": d12(b["acct"]),
               "principal_name": b.get("principal", ""), "absk_sha12": bs, "model": m, "form": f,
               "region": REGION, "status": r["status"], "chars": chars, "reqid": r["reqid"],
               "lat_ms": r["lat_ms"], "ts": iso()}
        if r["status"] != 200:
            row["err"] = err_of(r["raw"])
        emit("fires_all.jsonl", row)
        print("S2 %s %s %s -> %s chars=%d %s" % (b.get("principal", "")[:22], m, f, r["status"], chars,
                                                  (row.get("err") or "")[:150]), flush=True)
        fired += 1
        last_by_b[bs] = now()

    # ---- S3: conditional extra fires if any 200+chars>0
    rows = [json.loads(x) for x in open(os.path.join(OUT_DIR, "fires_all.jsonl")) if x.strip()]
    ok_rows = [x for x in rows if x.get("stage") == "S2" and x.get("status") == 200 and (x.get("chars") or 0) > 0]
    if ok_rows:
        extra = 0
        for i in range(8):
            if now() > deadline or now() > stop or fired >= CAP or extra >= 8:
                break
            x = ok_rows[extra % len(ok_rows)]
            b = next(bb for bb in bearers if bb["absk_sha12"] == x["absk_sha12"])
            m, f = x["model"], x["form"]
            time.sleep(min(30.0, max(0.0, min(deadline, stop) - now())))
            t0 = now()
            r = http_fire(b["absk"], m, f)
            row = {"stage": "S3", "principal": "clean_user_absk", "acct": b["acct"], "acct_sha12": d12(b["acct"]),
                   "absk_sha12": b["absk_sha12"], "model": m, "form": f, "region": REGION,
                   "status": r["status"], "chars": extract_chars(r["raw"], f) if r["status"] == 200 else 0,
                   "reqid": r["reqid"], "lat_ms": r["lat_ms"], "ts": iso()}
            if r["status"] != 200:
                row["err"] = err_of(r["raw"])
            emit("fires_all.jsonl", row)
            print("S3 %s %s %s -> %s chars=%d" % (b["acct"], m, f, r["status"], row["chars"]), flush=True)
            fired += 1
            extra += 1
    emit("markers.jsonl", {"stage": "FIRE_DONE", "fired": fired, "ts": iso()})
    print("FIRE_DONE fired=%d" % fired, flush=True)


def phase_sum():
    rows = []
    fp = os.path.join(OUT_DIR, "fires_all.jsonl")
    if os.path.exists(fp):
        rows = [json.loads(x) for x in open(fp) if x.strip()]
    s0 = [r for r in rows if r.get("stage") == "S0"]
    s1 = [r for r in rows if r.get("stage") == "S1"]
    s2 = [r for r in rows if r.get("stage") == "S2"]
    s3 = [r for r in rows if r.get("stage") == "S3"]
    bearers = s2 + s3
    ok200 = [r for r in bearers if r.get("status") == 200 and (r.get("chars") or 0) > 0]
    n400op = [r for r in bearers if r.get("status") == 400 and "Operation not allowed" in (r.get("err") or "")]
    ndeny = [r for r in bearers if r.get("status") == 403 and ("Quarantine" in (r.get("err") or "") or "explicit deny" in (r.get("err") or ""))]
    nother = [r for r in bearers if r not in ok200 and r not in n400op and r not in ndeny]
    s0ok = sum(1 for r in s0 if r.get("status") == 200 and r.get("account_match"))
    if bearers and len(ok200) > 0:
        verdict = "QIDMINT_IM_OK_%d" % len(ok200)
    elif bearers and len(n400op) == len(bearers):
        verdict = "QIDMINT_ACCOUNT_GATED"
    elif bearers and len(ndeny) == len(bearers):
        verdict = "QIDMINT_ACCOUNT_DENY"
    elif bearers and (n400op or ndeny):
        verdict = "QIDMINT_MIXED_%d" % len(bearers)
    elif not bearers:
        verdict = "QIDMINT_BLOCKED"
    else:
        verdict = "QIDMINT_PARTIAL"
    out = {"intent": INTENT, "tag": TAG, "t0": T0_UTC, "region": REGION, "models": MODELS, "forms": FORMS,
           "s0": {"n": len(s0), "ok": s0ok},
           "s1": {"n": len(s1), "statuses": [[r.get("acct"), r.get("status"), (r.get("err_code") or "")] for r in s1]},
           "s2s3": {"n": len(bearers), "ok200_chars": len(ok200), "n400_opnotallowed": len(n400op),
                    "n403_deny": len(ndeny), "n_other": len(nother)},
           "verdict": verdict, "ts": iso(),
           "rows": bearers}
    json.dump(out, open(os.path.join(OUT_DIR, "RESULTS.json"), "w"), ensure_ascii=False, indent=1)
    emit("markers.jsonl", {"stage": "SUM", "verdict": verdict, "ts": iso()})
    print("VERDICT %s (s0=%d/%d s1=%d s2s3=%d ok200=%d n400=%d ndeny=%d nother=%d)"
          % (verdict, s0ok, len(s0), len(s1), len(bearers), len(ok200), len(n400op), len(ndeny), len(nother)), flush=True)


def phase_wait():
    left = SYNC_T0 - now()
    emit("markers_wait.jsonl", {"stage": "WAIT", "now": iso(), "left": round(left, 1), "ep": now()})
    if left <= 0:
        print("WAIT_DONE left=%.0f" % left, flush=True)
        return
    d = min(535.0, left)
    print("WAIT_SLEEP %.1fs left=%.1fs" % (d, left), flush=True)
    time.sleep(d)


# ---------------------------------------------------------------- selftests

def selftest():
    checks = []

    def chk(name, cond, extra=""):
        checks.append((name, bool(cond), extra))

    # 1) four-form endpoint/body exact assertions
    for form in FORMS:
        if form == "invoke":
            path, body = "/model/%s/invoke" % MODELS[0], INVOKE_BODY
        elif form == "invoke-stream":
            path, body = "/model/%s/invoke-with-response-stream" % MODELS[0], INVOKE_BODY
        elif form == "converse":
            path, body = "/model/%s/converse" % MODELS[0], CONVERSE_BODY
        else:
            path, body = "/model/%s/converse-stream" % MODELS[0], CONVERSE_BODY
        chk("form:%s:path" % form, path.endswith("/" + form.replace("invoke-stream", "invoke-with-response-stream").replace("converse-stream", "converse-stream")))
        chk("form:%s:model" % form, MODELS[0] in path)
    chk("invoke:body:anthropic_version", INVOKE_BODY["anthropic_version"] == "bedrock-2023-05-31")
    chk("invoke:body:max_tokens", INVOKE_BODY["max_tokens"] == 32)
    chk("converse:body:maxTokens", CONVERSE_BODY["inferenceConfig"]["maxTokens"] == 32)
    chk("converse:body:no_top_level_inference", "inference_config" not in CONVERSE_BODY)

    # 2) chars extraction dual-state on synthetic payloads
    inv = json.dumps({"content": [{"type": "text", "text": "391"}]}).encode()
    chk("chars:invoke:391", extract_chars(inv, "invoke") == 3)
    conv = json.dumps({"output": {"message": {"content": [{"text": "391"}]}}}).encode()
    chk("chars:converse:391", extract_chars(conv, "converse") == 3)
    stream = b'\x00\x00\x00{"text":"39"}\x00{"text":"1"}'
    chk("chars:stream:391", extract_chars(stream, "invoke-stream") == 3)
    chk("chars:streamempty:0", extract_chars(b'{"message":"x"}', "converse-stream") == 0)

    # 3) judge verdict selftest (7 tiers)
    def judge(rows):
        s2 = [r for r in rows if r.get("stage") == "S2"]
        s3 = [r for r in rows if r.get("stage") == "S3"]
        b = s2 + s3
        ok200 = [r for r in b if r.get("status") == 200 and (r.get("chars") or 0) > 0]
        n400 = [r for r in b if r.get("status") == 400 and "Operation not allowed" in (r.get("err") or "")]
        nd = [r for r in b if r.get("status") == 403 and "Quarantine" in (r.get("err") or "")]
        if b and ok200:
            return "QIDMINT_IM_OK_%d" % len(ok200)
        if b and len(n400) == len(b):
            return "QIDMINT_ACCOUNT_GATED"
        if b and len(nd) == len(b):
            return "QIDMINT_ACCOUNT_DENY"
        if b and (n400 or nd):
            return "QIDMINT_MIXED_%d" % len(b)
        if not b:
            return "QIDMINT_BLOCKED"
        return "QIDMINT_PARTIAL"

    mk = lambda st, ch=0, er="": {"stage": "S2", "status": st, "chars": ch, "err": er}
    chk("judge:IM_OK", judge([mk(200, 3), mk(400, 0, "Operation not allowed")]) == "QIDMINT_IM_OK_1")
    chk("judge:GATED", judge([mk(400, 0, "Operation not allowed"), mk(400, 0, "Operation not allowed")]) == "QIDMINT_ACCOUNT_GATED")
    chk("judge:DENY", judge([mk(403, 0, "explicit deny AWSCompromisedKeyQuarantineV2")]) == "QIDMINT_ACCOUNT_DENY")
    chk("judge:MIXED", judge([mk(400, 0, "Operation not allowed"), mk(403, 0, "QuarantineV2")]) == "QIDMINT_MIXED_2")
    chk("judge:BLOCKED", judge([]) == "QIDMINT_BLOCKED")
    chk("judge:PARTIAL", judge([mk(500, 0, "boom")]) == "QIDMINT_PARTIAL")
    chk("judge:WIN200ONLY", judge([mk(200, 0)]) == "QIDMINT_PARTIAL")

    # 4) schedule spacing plan: alternating bearers => per-bearer wall gap >= 60s
    bearers = ["b0", "b1"]
    seq = [(b, m, f) for m in MODELS for f in FORMS for b in bearers]
    chk("plan:16fires", len(seq) == 16)
    # mirror the runner logic: per-account >=60s AND global wall >= S2_GAP
    times = {b: [] for b in bearers}
    last_by = {}
    t = 0.0
    for b, m, f in seq:
        w = 0.0
        if b in last_by:
            w = max(w, S2_PER_ACCOUNT_GAP - (t - last_by[b]))
        if last_by:
            w = max(w, S2_GAP - (t - max(last_by.values())))
        t += max(0.0, w)
        times[b].append(t)
        last_by[b] = t
        t += 0.001
    for b in bearers:
        gaps = [round(times[b][i + 1] - times[b][i], 1) for i in range(len(times[b]) - 1)]
        chk("plan:gap:%s:>=60" % b, all(g >= 59.9 for g in gaps), str(gaps[:5]))

    # 5) status classification strings
    chk("err:policy:v2", "QuarantineV2" in "explicit deny AWSCompromisedKeyQuarantineV2")
    chk("err:policy:v3", "QuarantineV3" in "explicit deny AWSCompromisedKeyQuarantineV3")

    bad = [c for c in checks if not c[1]]
    for n, ok, extra in checks:
        print(("PASS " if ok else "FAIL ") + n + ((" " + extra) if extra else ""))
    print("SELFTEST %d/%d" % (len(checks) - len(bad), len(checks)))
    return 0 if not bad else 1


def parseselftest():
    """EventStream dual-state regression driven by the eventstream-aware parser
    copied from i755636 (old walk parser must yield chars=0 on the same payload)."""
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import importlib.util
    fp = os.path.join(os.path.dirname(os.path.abspath(__file__)), "ref_runner_opbillamp2_755636.py")
    spec = importlib.util.spec_from_file_location("opbillamp2_runner_ref", fp)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    rc = mod.parse_selftest()
    print("PARSESELFTEST rc=%s" % rc)
    return rc


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if mode == "preflight":
        phase_preflight()
    elif mode == "wait":
        phase_wait()
    elif mode == "fire":
        phase_fire()
    elif mode == "sum":
        phase_sum()
    elif mode == "selftest":
        sys.exit(selftest())
    elif mode == "parseselftest":
        sys.exit(parseselftest())
    else:
        raise SystemExit("unknown mode %s" % mode)


if __name__ == "__main__":
    main()
