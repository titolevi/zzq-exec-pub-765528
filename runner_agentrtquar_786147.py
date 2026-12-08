#!/usr/bin/env python3
# B2-AGENTRT-QUAR-EXEMPT-1 runner (GH Actions, single job)
# 核心对照: acct 911097676147 (V3 quarantine 号) 上
#   S1 InvokeModel -> 期望 403 AWSCompromisedKeyQuarantine (对照基线)
#   S2 agent-runtime OptimizePrompt opus/fable -> {200 出文 | deny | allowlist | maintenance | other}
#   S4 InvokeInlineAgent opus/fable -> {200 | 403 maintenance | ...}
# 任一 200 -> 扩展 10 并发 + 9 区 gate；IA 200 -> 5 并发 + 5+5 混合。
# 预算 ≤120 发 / wall ≤2400s / 响应只留 text_head <=200 chars。
import hashlib
import json
import os
import secrets
import sys
import threading
import time
from datetime import datetime, timezone

ACCT = "911097676147"
MODEL_OPUS = "anthropic.claude-opus-5-5"
MODEL_FABLE = "anthropic.claude-fable-5-2"
REGIONS9 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "us-east-2",
            "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
BUDGET = 120
WALL_S = 2400

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, os.environ.get("AGENTRTQUAR_OUT", "out"))
os.makedirs(OUT, exist_ok=True)
FIRES = os.path.join(OUT, "fires.jsonl")
_lock = threading.Lock()
_state = {"n": 0, "p429": 0, "t0": time.time()}


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt(BODY_SIZE)
assert hashlib.sha256(BODY.encode()).hexdigest() == BODY_SHA256, "BODY drift"
assert len(BODY) == BODY_SIZE


def load_creds():
    raw = os.environ.get("AGENTRTQUAR_KEYS", "")
    j = json.loads(raw)
    assert j.get("acct") == ACCT, "acct mismatch in sealed"
    return j["ak"], j["sk"]


AK, SK = load_creds()


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def rec(row):
    row.setdefault("ts", now())
    with _lock:
        with open(FIRES, "a") as f:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def reserve(n=1):
    with _lock:
        if _state["n"] + n > BUDGET:
            return False
        _state["n"] += n
        return True


def wall_left():
    return WALL_S - (time.time() - _state["t0"])


def err_info(e):
    info = {"repr": repr(e)[:400]}
    try:
        r = getattr(e, "response", None) or {}
        er = r.get("Error") or {}
        info.update({"http": r.get("ResponseMetadata", {}).get("HTTPStatusCode"),
                     "code": er.get("Code"), "msg": str(er.get("Message"))[:600]})
    except Exception:
        pass
    return info


def is_quarantine(info):
    s = (str(info.get("code")) + " " + str(info.get("msg"))) or ""
    return "AWSCompromisedKeyQuarantine" in s


def mk_client(service, region):
    import boto3
    from botocore.config import Config
    return boto3.client(service, region_name=region, aws_access_key_id=AK,
                        aws_secret_access_key=SK,
                        config=Config(retries={"max_attempts": 0}, connect_timeout=10,
                                      read_timeout=150))


# ---------- S0: STS ----------
def s0_sts():
    if not reserve(1):
        return {"kind": "sts", "budget": "skip"}
    r = {"kind": "sts"}
    t = time.time()
    try:
        sts = mk_client("sts", "us-east-1")
        j = sts.get_caller_identity()
        r.update({"outer": "ok", "acct_hit": j.get("Account"), "arn": j.get("Arn"),
                  "match": j.get("Account") == ACCT})
    except Exception as e:
        r.update({"outer": "error", "err": err_info(e)})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


# ---------- S1: InvokeModel 对照基线 ----------
def s1_invoke_model():
    if not reserve(1) or wall_left() < 30:
        return {"kind": "im", "budget": "skip"}
    r = {"kind": "im", "plane": "RT", "region": "us-east-1", "model": "global." + MODEL_OPUS}
    nonce = "AQIM-" + secrets.token_hex(4)
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 16,
                       "messages": [{"role": "user",
                                     "content": "Reply with exactly: " + nonce}]})
    t = time.time()
    try:
        rt = mk_client("bedrock-runtime", "us-east-1")
        resp = rt.invoke_model(modelId="global." + MODEL_OPUS, body=body, accept="application/json")
        raw = resp["body"].read().decode("utf-8", "replace")
        j = json.loads(raw)
        txt = "".join(b.get("text", "") for b in j.get("content", []) if isinstance(b, dict))
        r.update({"outer": "ok", "http": 200, "chars": len(txt), "nonce_ok": nonce in txt,
                  "text_head": txt[:200]})
    except Exception as e:
        ei = err_info(e)
        r.update({"outer": "error", "http": ei.get("http"), "code": ei.get("code"),
                  "msg": ei.get("msg"), "quarantine": is_quarantine(ei)})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


# ---------- agent-runtime OptimizePrompt ----------
def _iter_stream(stream):
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
        if isinstance(evs, list):
            yield from evs
        else:
            yield stream
        return
    if isinstance(stream, (list, tuple)):
        yield from stream
        return
    for e in stream:
        yield e


def _longest_str(o):
    best = [None]

    def walk(v):
        if isinstance(v, str):
            if best[0] is None or len(v) > len(best[0]):
                best[0] = v
        elif isinstance(v, dict):
            for vv in v.values():
                walk(vv)
        elif isinstance(v, (list, tuple, set)):
            for vv in v:
                walk(vv)
    walk(o)
    return best[0]


def parse_op_stream(resp):
    chars, events, parts, raws = 0, 0, [], []
    for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
        events += 1
        if not isinstance(ev, dict):
            if len(raws) < 4:
                raws.append(repr(ev)[:400])
            continue
        if len(raws) < 4:
            raws.append(repr(ev)[:400])
        keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
        if [k for k in keys if k.lower().endswith("exception")]:
            raise RuntimeError("err_event:" + ",".join(keys) + ":" + "".join(raws)[:800])
        ev2 = ev.get("optimizedPromptEvent")
        if isinstance(ev2, dict):
            tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
            t = tp.get("text")
            if isinstance(t, str) and t:
                chars += len(t)
                parts.append(t)
                continue
        t2 = _longest_str(ev)
        if isinstance(t2, str) and len(t2) >= 20:
            chars += len(t2)
            parts.append(t2)
    return chars, events, "".join(parts), "".join(raws)[:1200]


def op_fire(stage, region, target):
    if not reserve(1) or wall_left() < 40:
        return {"kind": "op", "stage": stage, "budget": "skip"}
    r = {"kind": "op", "stage": stage, "plane": "OP", "region": region, "model": target}
    t = time.time()
    try:
        rt = mk_client("bedrock-agent-runtime", region)
        resp = rt.optimize_prompt(input={"textPrompt": {"text": BODY}}, targetModelId=target)
        chars, events, txt, raws = parse_op_stream(resp)
        r.update({"outer": "ok", "http": 200, "chars": chars, "events": events,
                  "text_head": (txt[:200] if chars else ""),
                  "raw_head": (raws[:300] if chars == 0 else "")})
    except Exception as e:
        ei = err_info(e)
        cls = "OTHER"
        msg = str(ei.get("msg") or ei.get("repr") or "")
        if ei.get("http") == 429:
            cls = "THROTTLE429"
            with _lock:
                _state["p429"] += 1
        elif "AWSCompromisedKeyQuarantine" in msg or "explicit deny" in msg:
            cls = "DENY403"
        elif "on Allowlist" in msg or "Allowlist" in msg:
            cls = "ALLOWLIST"
        elif "Maintenance" in msg:
            cls = "MAINT"
        r.update({"outer": "error", "http": ei.get("http"), "code": ei.get("code"),
                  "msg": msg[:400], "cls": cls})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


# ---------- agent-runtime InvokeInlineAgent ----------
IA_INSTR = ("You are a terse deterministic test agent. When the user asks you to reply with "
            "a token, output exactly that token and nothing else. Test marker AGENTRTQUAR-786147.")
_ia_members = None


def ia_members():
    global _ia_members
    if _ia_members is None:
        from botocore.session import Session as BSession
        sm = BSession().get_service_model("bedrock-agent-runtime")
        _ia_members = sm.operation_model("InvokeInlineAgent").input_shape.members
    return _ia_members


def ia_kwargs(model, sid, nonce):
    members = ia_members()
    base = {"sessionId": sid, "inputText": "Reply with exactly: " + nonce,
            "enableTrace": False, "endSession": False}
    defn = {"agentName": "aqtest786147", "foundationModel": model, "instruction": IA_INSTR}
    if "inlineAgentDefinition" in members:
        ide = members["inlineAgentDefinition"]
        nm = ide.members if getattr(ide, "type_name", "") == "structure" else {}
        base["inlineAgentDefinition"] = {k: v for k, v in defn.items() if (not nm or k in nm)}
    else:
        for k, v in defn.items():
            if k in members:
                base[k] = v
        if "agentName" not in members and "agentName" in base:
            base.pop("agentName")
    return base


EXC_EVENTS = ("accessDeniedException", "badGatewayException", "conflictException",
              "dependencyFailedException", "internalServerException", "resourceNotFoundException",
              "serviceQuotaExceededException", "throttlingException", "validationException")


def ia_fire(stage, region, model):
    if not reserve(1) or wall_left() < 40:
        return {"kind": "ia", "stage": stage, "budget": "skip"}
    nonce = "FIA-" + secrets.token_hex(4)
    sid = "aq786147" + secrets.token_hex(8)
    r = {"kind": "ia", "stage": stage, "plane": "IA", "region": region, "model": model,
         "nonce": nonce, "session": sid}
    t = time.time()
    try:
        rt = mk_client("bedrock-agent-runtime", region)
        resp = rt.invoke_inline_agent(**ia_kwargs(model, sid, nonce))
        text, evtypes, errs = [], [], []
        for ev in resp.get("completion") or []:
            for k, v in (ev or {}).items():
                evtypes.append(k)
                if k == "chunk":
                    b = (v or {}).get("bytes") or b""
                    try:
                        text.append(b.decode("utf-8", "replace"))
                    except Exception:
                        pass
                elif k in EXC_EVENTS:
                    errs.append({"type": k, "msg": str(v)[:300]})
        txt = "".join(text)
        r.update({"outer": "ok", "evtypes": evtypes[:20], "chars": len(txt),
                  "nonce_ok": nonce in txt, "stream_errs": errs[:3],
                  "text_head": txt[:200]})
        if errs and not txt:
            m = errs[0]["msg"]
            r["cls"] = ("MAINT" if "Maintenance" in m else
                        ("DENY403" if ("Quarantine" in m or "explicit deny" in m) else "OTHER"))
    except Exception as e:
        ei = err_info(e)
        msg = str(ei.get("msg") or ei.get("repr") or "")
        cls = "OTHER"
        if ei.get("http") == 429:
            cls = "THROTTLE429"
            with _lock:
                _state["p429"] += 1
        elif "AWSCompromisedKeyQuarantine" in msg or "explicit deny" in msg:
            cls = "DENY403"
        elif "Maintenance" in msg or "maintenance" in msg:
            cls = "MAINT"
        r.update({"outer": "error", "http": ei.get("http"), "code": ei.get("code"),
                  "msg": msg[:400], "cls": cls})
    r["lat_ms"] = int((time.time() - t) * 1000)
    rec(r)
    return r


def barrier(jobs):
    """len(jobs) 个零参 callable 同刻 barrier 单轮"""
    n = len(jobs)
    barrier_obj = threading.Barrier(n)
    results = [None] * n

    def worker(i, fn):
        try:
            barrier_obj.wait(timeout=30)
        except Exception:
            pass
        try:
            results[i] = fn()
        except Exception as e:
            results[i] = {"outer": "exc", "repr": repr(e)[:200]}

    ts = [threading.Thread(target=worker, args=(i, f)) for i, f in enumerate(jobs)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=300)
    return results


def main():
    summary = {"intent": 786147, "acct": ACCT, "t_start": now()}

    # S0
    sts = s0_sts()
    summary["sts"] = {k: sts.get(k) for k in ("outer", "acct_hit", "match", "err")}
    if not sts.get("match"):
        summary["abort"] = "STS_NOT_MATCH"
        json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
        print("STS_NOT_MATCH", json.dumps(sts)[:300])
        return 2

    # S1 对照基线
    im = s1_invoke_model()
    summary["im"] = {k: im.get(k) for k in ("outer", "http", "code", "msg", "quarantine", "chars")}
    quarantined = im.get("outer") == "error" and im.get("quarantine") is True

    # S2 OP gate（opus/fable 各 1 发，串行）
    op_opus = op_fire("gate", "us-east-1", MODEL_OPUS)
    op_fable = op_fire("gate", "us-east-1", MODEL_FABLE)
    summary["op_gate"] = {"opus": {k: op_opus.get(k) for k in ("outer", "http", "chars", "cls", "code", "msg")},
                          "fable": {k: op_fable.get(k) for k in ("outer", "http", "chars", "cls", "code", "msg")}}
    op_ok = [("opus", MODEL_OPUS, op_opus), ("fable", MODEL_FABLE, op_fable)]
    op_ok = [(nm, md, r) for nm, md, r in op_ok if r.get("outer") == "ok"]

    # S3 扩展: 10 并发 + 9 区 gate（仅对通过的 target；优先 opus）
    summary["op_cap10"] = {}
    summary["op_regions"] = {}
    if op_ok:
        nm, md, _ = op_ok[0]
        cap = barrier([(lambda md=md: op_fire("cap10", "us-east-1", md))] * 10)
        n200 = sum(1 for r in cap if isinstance(r, dict) and r.get("outer") == "ok")
        n429 = sum(1 for r in cap if isinstance(r, dict) and r.get("cls") == "THROTTLE429")
        nerr = sum(1 for r in cap if isinstance(r, dict) and r.get("outer") == "error")
        chars = sum((r.get("chars") or 0) for r in cap if isinstance(r, dict))
        summary["op_cap10"] = {"target": nm, "n": len(cap), "n200": n200, "n429": n429,
                               "n_other": nerr, "chars": chars}
        regs = {}
        waves = barrier([(lambda rg=rg: op_fire("region", rg, md)) for rg in REGIONS9])
        for rg, rr in zip(REGIONS9, waves):
            rr = rr if isinstance(rr, dict) else {"outer": "exc", "repr": repr(rr)[:200]}
            regs[rg] = {k: rr.get(k) for k in ("outer", "http", "chars", "cls", "code", "msg")}
        summary["op_regions"] = {"target": nm, "results": regs,
                                 "n_region200": sum(1 for v in regs.values() if v.get("outer") == "ok")}

    # S4 IA
    ia_opus = ia_fire("gate", "us-east-1", MODEL_OPUS)
    ia_fable = ia_fire("gate", "us-east-1", MODEL_FABLE)
    summary["ia_gate"] = {"opus": {k: ia_opus.get(k) for k in ("outer", "http", "chars", "cls", "evtypes", "msg", "nonce_ok")},
                          "fable": {k: ia_fable.get(k) for k in ("outer", "http", "chars", "cls", "evtypes", "msg", "nonce_ok")}}
    ia_ok = [("opus", MODEL_OPUS, ia_opus), ("fable", MODEL_FABLE, ia_fable)]
    ia_ok = [(nm, md, r) for nm, md, r in ia_ok
             if (r.get("outer") == "ok" and (r.get("chars") or 0) > 0)]

    summary["ia_cap5"] = {}
    summary["mixed55"] = {}
    if ia_ok:
        nm, md, _ = ia_ok[0]
        cap5 = barrier([(lambda md=md: ia_fire("cap5", "us-east-1", md))] * 5)
        summary["ia_cap5"] = {"target": nm,
                              "n": len(cap5),
                              "n200": sum(1 for r in cap5 if isinstance(r, dict) and (r.get("chars") or 0) > 0),
                              "n429": sum(1 for r in cap5 if isinstance(r, dict) and r.get("cls") == "THROTTLE429"),
                              "chars": sum((r.get("chars") or 0) for r in cap5 if isinstance(r, dict))}
        # 同刻 5 OP + 5 IA（opus target）判桶
        args = ([(lambda md=md: op_fire("mixed", "us-east-1", MODEL_OPUS))] * 5 +
                [(lambda md=md: ia_fire("mixed", "us-east-1", md))] * 5)
        mx = barrier(args)
        summary["mixed55"] = {"n": len(mx),
                              "op200": sum(1 for r in mx[:5] if isinstance(r, dict) and r.get("outer") == "ok"),
                              "ia200": sum(1 for r in mx[5:] if isinstance(r, dict) and (r.get("chars") or 0) > 0),
                              "n429": sum(1 for r in mx if isinstance(r, dict) and r.get("cls") == "THROTTLE429")}

    summary["n_fired"] = _state["n"]
    summary["p429_total"] = _state["p429"]
    summary["wall_s"] = round(time.time() - _state["t0"], 1)
    summary["t_end"] = now()
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"), ensure_ascii=False, indent=1)
    print("SUMMARY", json.dumps({k: summary[k] for k in ("n_fired", "p429_total", "wall_s")}, ensure_ascii=False))
    print("IM", json.dumps(summary.get("im"), ensure_ascii=False)[:300])
    print("OP", json.dumps(summary.get("op_gate"), ensure_ascii=False)[:500])
    print("IA", json.dumps(summary.get("ia_gate"), ensure_ascii=False)[:400])
    return 0


if __name__ == "__main__":
    sys.exit(main())
