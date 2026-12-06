#!/usr/bin/env python3
"""ACTMATRIX runner (intent 773497). Execution point: GitHub Actions runner ONLY.
Full bedrock-agent-runtime action-surface matrix: S0 STS exact-account, S0.5 OptimizePrompt
positive control, then per (account x region) minimal-parameter probes for every
agent-runtime action of interest (plus bedrock-agent control-plane reads and
bedrock-runtime/bedrock controls). Platform side: zero AWS, zero relay fire.

Subcommands: selftest | fire
"""
import hashlib
import json
import os
import sys
import time
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ParamValidationError

TAG = "ACTMATRIX"
INTENT = 773497
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.environ.get("ACTMATRIX_OUT") or os.path.join(HERE, "out_actmatrix_773497")
SECRET_ENV = "ACTMATRIX_KEYS"
REGIONS = ["us-east-1", "us-west-2"]
MODEL = "anthropic.claude-opus-5-5"
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
S1_DEADLINE_S = 1500


def sha256_hex(s):
    return hashlib.sha256(s.encode()).hexdigest()


def build_prompt(size=BODY_SIZE):
    instr = ("Optimize the following text. Keep every line, preserve meaning, "
             "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
    body = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor "
            "incididunt ut labore et dolore magna aliqua. ")
    need = size - len(instr)
    reps = need // len(body) + 1
    return instr + (body * reps)[:need]


BODY = build_prompt()


def _iter_stream(stream):
    if stream is None:
        return
    if isinstance(stream, dict):
        evs = stream.get("Events")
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


def _longest_str(obj, depth=0):
    if depth > 5:
        return ""
    best = ""
    if isinstance(obj, str):
        return obj
    if isinstance(obj, dict):
        for v in obj.values():
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            s = _longest_str(v, depth + 1)
            if len(s) > len(best):
                best = s
    return best


def parse_op_stream(resp):
    """OptimizePrompt stream -> dict(chars, events, via, text_head, raw_head, err)."""
    chars, events, parts, raws, via = 0, 0, [], [], ""
    try:
        for ev in _iter_stream((resp or {}).get("optimizedPrompt")):
            events += 1
            if not isinstance(ev, dict):
                if len(raws) < 3:
                    raws.append(repr(ev)[:400])
                continue
            if len(raws) < 3:
                raws.append(repr(ev)[:400])
            keys = [str(k) for k in ev.keys() if k != "ResponseMetadata"]
            if any(k.endswith("Exception") or k.endswith("exception") for k in keys):
                return {"chars": chars, "events": events, "via": via,
                        "text_head": ("".join(parts))[:200],
                        "raw_head": "".join(raws)[:1200],
                        "err": "err_event:" + ",".join(keys)}
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
                t = tp.get("text")
                if isinstance(t, str) and t:
                    chars += len(t)
                    parts.append(t)
                    via = via or "textPrompt"
        if chars == 0:
            s = _longest_str(resp)
            if isinstance(s, str) and len(s) >= 20:
                chars = len(s)
                parts.append(s)
                via = "fallback_longest_str"
    except Exception as e:
        return {"chars": chars, "events": events, "via": via,
                "text_head": ("".join(parts))[:200], "raw_head": "".join(raws)[:1200],
                "err": "stream_exc:%s" % repr(e)[:200]}
    return {"chars": chars, "events": events, "via": via,
            "text_head": ("".join(parts))[:200], "raw_head": "".join(raws)[:1200], "err": ""}


def classify(status, code, msg):
    """Classify one probe outcome into a coarse reachability class."""
    m = msg or ""
    ml = m.lower()
    if status == 200:
        return "LIVE_200"
    if code in ("UnrecognizedClientException", "InvalidClientTokenId", "SignatureDoesNotMatch",
                "ExpiredToken", "InvalidSignatureException", "AuthFailure", "InvalidAccessKeyId"):
        return "AUTH_DEAD"
    if code == "ParamValidationError":
        return "DEVICE_PARAM"
    if status == 403:
        if "maintenance mode" in ml:
            return "GATED_MAINT"
        if "quarantine" in ml or "compromisedkeyquarantine" in ml:
            return "GATED_QUAR"
        if "not available for this account" in ml or "contact aws sales" in ml:
            return "GATED_ENTITLEMENT"
        return "DENIED_403"
    if status == 400:
        if "operation not allowed" in ml or "not allowed for this account" in ml:
            return "GATED_ACCOUNT"
        if "not authorized" in ml or "denied" in ml:
            return "GATED_ACCOUNT"
        return "REACHABLE_VALID"
    if status in (404, 409, 410):
        return "REACHABLE_VALID"
    if status == 429:
        return "THROTTLED"
    if status >= 500:
        return "SERVER_ERR"
    if status == 0:
        return "NET_ERR"
    return "OTHER_%s" % status


def mk_client(svc, c, region):
    cfg = Config(retries={"max_attempts": 0, "mode": "standard"},
                 connect_timeout=8, read_timeout=35)
    return boto3.client(svc, region_name=region,
                        aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                        config=cfg)


def load_creds():
    raw = os.environ.get(SECRET_ENV, "")
    if not raw:
        raise SystemExit("missing env %s" % SECRET_ENV)
    d = json.loads(raw)
    creds = d["creds"] if isinstance(d, dict) else d
    out = []
    for c in creds:
        out.append({"acct": str(c["acct"]), "ak": c["ak"], "sk": c["sk"]})
    return out


# ---------------- probe catalogue ----------------

def _arn(region):
    return "arn:aws:bedrock:%s::foundation-model/" % region


def p_rerank_amazon(ctx):
    return {"queries": [{"type": "TEXT", "textQuery": {"text": "capital of France"}}],
            "sources": [
                {"type": "INLINE", "inlineDocumentSource": {
                    "type": "TEXT", "textDocument": {"text": "Paris is the capital of France."}}},
                {"type": "INLINE", "inlineDocumentSource": {
                    "type": "TEXT", "textDocument": {"text": "Berlin is the capital of Germany."}}}],
            "rerankingConfiguration": {
                "type": "BEDROCK_RERANKING_MODEL",
                "bedrockRerankingConfiguration": {
                    "modelConfiguration": {"modelArn": _arn(ctx["region"]) + "amazon.rerank-v1:0"},
                    "numberOfResults": 2}}}


def p_rerank_cohere(ctx):
    kw = p_rerank_amazon(ctx)
    kw["rerankingConfiguration"]["bedrockRerankingConfiguration"]["modelConfiguration"]["modelArn"] = \
        _arn(ctx["region"]) + "cohere.rerank-v3.5"
    return kw


def p_retrieve(ctx):
    return {"knowledgeBaseId": "ACTMTXKBID", "retrievalQuery": {"text": "hello"}}


def p_rag(ctx):
    return {"input": {"text": "hello"}}


def p_invoke_agent(ctx):
    return {"agentId": "ACTMTXAGNT", "agentAliasId": "ACTMTXALIA",
            "sessionId": "actmatrix-none-" + ctx["uid"], "inputText": "hi"}


def _flow_inputs():
    return [{"content": {"document": {"text": "hi"}}, "nodeName": "actmatrix_node",
             "nodeOutputName": "doc"}]


def p_invoke_flow(ctx):
    return {"flowIdentifier": "ACTMTXFLOW", "flowAliasIdentifier": "ACTMTXFLA1", "inputs": _flow_inputs()}


def p_start_flow(ctx):
    return {"flowIdentifier": "ACTMTXFLOW", "flowAliasIdentifier": "ACTMTXFLA1", "inputs": _flow_inputs()}


def p_create_session(ctx):
    return {}


def p_get_session(ctx):
    return {"sessionIdentifier": "actmatrix-none-" + ctx["uid"]}


def p_list_sessions(ctx):
    return {}


def p_list_steps(ctx):
    return {"sessionIdentifier": "actmatrix-none-" + ctx["uid"]}


def p_get_step(ctx):
    return {"sessionIdentifier": "actmatrix-none-" + ctx["uid"],
            "invocationIdentifier": "actmatrix-inv", "invocationStepId": ctx["uuid"]}


def p_list_tags(ctx):
    return {"resourceArn": "arn:aws:bedrock:%s:%s:session/actmatrix-none" % (ctx["region"], ctx["acct"])}


def p_generate_query(ctx):
    return {"queryGenerationInput": {"text": "count rows", "type": "TEXT"},
            "transformationConfiguration": {
                "mode": "TEXT_TO_SQL",
                "textToSqlConfiguration": {
                    "type": "KNOWLEDGE_BASE",
                    "knowledgeBaseConfiguration": {
                        "knowledgeBaseArn": "arn:aws:bedrock:%s:%s:knowledge-base/ACTMTXKBID"
                                            % (ctx["region"], ctx["acct"])}}}}


def p_empty(ctx):
    return {}


def p_ctrl_im(ctx):
    body = json.dumps({"anthropic_version": "bedrock-2023-05-31", "max_tokens": 8,
                       "messages": [{"role": "user",
                                     "content": [{"type": "text", "text": "Reply with exactly: OK"}]}]}).encode()
    return {"modelId": MODEL, "body": body, "contentType": "application/json",
            "accept": "application/json"}


def p_ctrl_iia(ctx):
    return {"foundationModel": MODEL,
            "instruction": "You are a precise assistant. Reply with exactly ACTMTX and nothing else.",
            "sessionId": "actmatrix-inline-" + ctx["uid"], "inputText": "hi"}


PROBES = [
    # id, service, operation, kind, builder
    ("ctrl_lfm", "bedrock", "list_foundation_models", "control", p_empty),
    ("ctrl_im", "bedrock-runtime", "invoke_model", "control", p_ctrl_im),
    ("ctrl_iia", "bedrock-agent-runtime", "invoke_inline_agent", "control", p_ctrl_iia),
    ("rerank_amazon", "bedrock-agent-runtime", "rerank", "action", p_rerank_amazon),
    ("rerank_cohere", "bedrock-agent-runtime", "rerank", "action", p_rerank_cohere),
    ("retrieve", "bedrock-agent-runtime", "retrieve", "action", p_retrieve),
    ("retrieve_and_generate", "bedrock-agent-runtime", "retrieve_and_generate", "action", p_rag),
    ("invoke_agent", "bedrock-agent-runtime", "invoke_agent", "action", p_invoke_agent),
    ("invoke_flow", "bedrock-agent-runtime", "invoke_flow", "action", p_invoke_flow),
    ("start_flow_execution", "bedrock-agent-runtime", "start_flow_execution", "action", p_start_flow),
    ("generate_query", "bedrock-agent-runtime", "generate_query", "action", p_generate_query),
    ("create_session", "bedrock-agent-runtime", "create_session", "action", p_create_session),
    ("get_session", "bedrock-agent-runtime", "get_session", "action", p_get_session),
    ("list_sessions", "bedrock-agent-runtime", "list_sessions", "action", p_list_sessions),
    ("list_invocation_steps", "bedrock-agent-runtime", "list_invocation_steps", "action", p_list_steps),
    ("get_invocation_step", "bedrock-agent-runtime", "get_invocation_step", "action", p_get_step),
    ("list_tags_for_resource", "bedrock-agent-runtime", "list_tags_for_resource", "action", p_list_tags),
    ("agent_list_agents", "bedrock-agent", "list_agents", "action", p_empty),
    ("agent_get_agent", "bedrock-agent", "get_agent", "action",
     lambda ctx: {"agentId": "ACTMTXAGNT"}),
    ("agent_list_knowledge_bases", "bedrock-agent", "list_knowledge_bases", "action", p_empty),
    ("agent_list_flows", "bedrock-agent", "list_flows", "action", p_empty),
]


def ctx_base(region, acct, uid=None, uuid_s=None):
    return {"region": region, "acct": acct, "uid": uid or uuid.uuid4().hex,
            "uuid": uuid_s or str(uuid.uuid4())}


def probe_kwargs(svc, op, builder, ctx):
    kw = builder(ctx)
    if svc in ("bedrock", "bedrock-runtime", "bedrock-agent", "bedrock-agent-runtime"):
        pass
    return kw


# ---------------- selftest ----------------

def selftest():
    errs = []
    if sha256_hex(BODY) != BODY_SHA256:
        errs.append("BODY_SHA mismatch %s" % sha256_hex(BODY)[:12])
    if len(BODY) != BODY_SIZE:
        errs.append("BODY len %d" % len(BODY))

    # client-side shape validation of every probe against the real service model
    from botocore.validate import validate_parameters
    dummy = {"ak": "AKIAXXXXXXXXXXXXXXXX", "sk": "x" * 40}
    models, mapping = {}, {}
    for svc in ("bedrock", "bedrock-runtime", "bedrock-agent", "bedrock-agent-runtime"):
        cl = mk_client(svc, dummy, "us-east-1")
        models[svc] = cl.meta.service_model
        mapping[svc] = dict(cl.meta.method_to_api_mapping)
    n_ok = 0
    for pid, svc, op, kind, builder in PROBES:
        try:
            api = mapping[svc][op]
            om = models[svc].operation_model(api)
        except Exception:
            errs.append("missing op %s.%s" % (svc, op))
            continue
        ctx = ctx_base("us-east-1", "123456789012", uid="deadbeef" * 4,
                       uuid_s="11111111-2222-4333-8444-555555555555")
        kw = builder(ctx)
        try:
            validate_parameters(kw, om.input_shape)
            n_ok += 1
        except Exception as e:
            errs.append("client-shape %s: %s" % (pid, str(e)[:160]))

    # classify unit tests
    cases = [
        (200, "", "", "LIVE_200"),
        (403, "AccessDeniedException",
         "Bedrock Agents is in Maintenance Mode. New agent creation is not available for accounts without prior service usage.",
         "GATED_MAINT"),
        (403, "AccessDeniedException",
         "User: arn:aws:iam::1:user/x is not authorized to perform: bedrock:InvokeAgent with an explicit deny in an identity-based policy: AWSCompromisedKeyQuarantineV2",
         "GATED_QUAR"),
        (400, "ValidationException", "1 validation error detected: Value at 'knowledgeBaseId' failed",
         "REACHABLE_VALID"),
        (400, "ValidationException", "Operation not allowed", "GATED_ACCOUNT"),
        (403, "AccessDeniedException", "User is not authorized to perform: bedrock:InvokeAgent",
         "DENIED_403"),
        (403, "UnrecognizedClientException", "The security token included in the request is invalid.",
         "AUTH_DEAD"),
        (404, "ResourceNotFoundException", "agent not found", "REACHABLE_VALID"),
        (400, "ValidationException", "Error 002: Access to Bedrock models is not allowed for this account",
         "GATED_ACCOUNT"),
    ]
    for status, code, msg, want in cases:
        got = classify(status, code, msg)
        if got != want:
            errs.append("classify(%s,%s) -> %s want %s" % (status, code, got, want))

    if errs:
        print("SELFTEST_FAIL")
        for e in errs[:10]:
            print(" -", e)
        return 1
    print("SELFTEST_OK probes=%d shape_ok=%d body_sha12=%s" % (len(PROBES), n_ok, BODY_SHA256[:12]))
    return 0


# ---------------- fire ----------------

def _write(path, obj):
    with open(path, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False)


def _append(path, obj):
    with open(path, "a", encoding="utf-8") as f:
        f.write(json.dumps(obj, ensure_ascii=False) + "\n")


def fire():
    os.makedirs(OUT, exist_ok=True)
    creds = load_creds()
    t_start = time.time()
    rows = []

    s0 = []
    for c in creds:
        row = {"acct": c["acct"], "region": "us-east-1", "stage": "S0"}
        try:
            cl = mk_client("sts", c, "us-east-1")
            r = cl.get_caller_identity()
            row.update({"status": 200, "account": r.get("Account"), "arn": r.get("Arn"),
                        "ok": r.get("Account") == c["acct"],
                        "reqid": (r.get("ResponseMetadata") or {}).get("RequestId")})
        except ClientError as e:
            row.update({"status": e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0),
                        "code": e.response.get("Error", {}).get("Code"),
                        "msg": str(e.response.get("Error", {}).get("Message", ""))[:300],
                        "ok": False})
        except Exception as e:
            row.update({"status": 0, "err": repr(e)[:200], "ok": False})
        row["ts"] = round(time.time() - t_start, 2)
        s0.append(row)
        _append(os.path.join(OUT, "s0.jsonl"), row)
    print("S0_OK %d/%d" % (sum(1 for r in s0 if r.get("ok")), len(s0)))

    s05 = []
    for c in creds:
        row = {"acct": c["acct"], "region": "us-east-1", "stage": "S0.5", "model": MODEL}
        try:
            cl = mk_client("bedrock-agent-runtime", c, "us-east-1")
            t0 = time.time()
            resp = cl.optimize_prompt(input={"textPrompt": {"text": BODY}}, targetModelId=MODEL)
            pr = parse_op_stream(resp)
            row.update({"status": 200, "lat_ms": int((time.time() - t0) * 1000),
                        "chars": pr["chars"], "events": pr["events"], "via": pr["via"],
                        "text_head": pr["text_head"], "raw_head": pr["raw_head"],
                        "err": pr["err"],
                        "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId")})
            row["gate"] = bool(pr["chars"] > 0 and pr["via"] == "textPrompt" and not pr["err"])
        except ClientError as e:
            row.update({"status": e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0),
                        "code": e.response.get("Error", {}).get("Code"),
                        "msg": str(e.response.get("Error", {}).get("Message", ""))[:400],
                        "gate": False})
        except Exception as e:
            row.update({"status": 0, "err": repr(e)[:300], "gate": False})
        row["ts"] = round(time.time() - t_start, 2)
        s05.append(row)
        _append(os.path.join(OUT, "s05.jsonl"), row)
    gate_ok = sum(1 for r in s05 if r.get("gate"))
    print("S05_OP_OK %d/%d" % (gate_ok, len(s05)))

    # S1 matrix
    deadline = t_start + S1_DEADLINE_S
    truncated = False
    n_calls = 0
    for c in creds:
        for region in REGIONS:
            for pid, svc, op, kind, builder in PROBES:
                if time.time() > deadline:
                    truncated = True
                    break
                ctx = ctx_base(region, c["acct"])
                kw = builder(ctx)
                row = {"stage": "S1", "acct": c["acct"], "region": region, "probe": pid,
                       "svc": svc, "op": op, "kind": kind, "ts": round(time.time() - t_start, 2)}
                t0 = time.time()
                try:
                    cl = mk_client(svc, c, region)
                    resp = getattr(cl, op)(**kw)
                    meta = resp.get("ResponseMetadata") or {}
                    row.update({"status": meta.get("HTTPStatusCode", 200), "code": "",
                                "msg": "", "reqid": meta.get("RequestId"),
                                "resp_keys": sorted([k for k in resp.keys() if k != "ResponseMetadata"])[:8],
                                "class": "LIVE_200"})
                except ClientError as e:
                    status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
                    code = e.response.get("Error", {}).get("Code", "")
                    msg = str(e.response.get("Error", {}).get("Message", ""))
                    row.update({"status": status, "code": code, "msg": msg[:400],
                                "reqid": e.response.get("ResponseMetadata", {}).get("RequestId"),
                                "class": classify(status, code, msg)})
                except ParamValidationError as e:
                    row.update({"status": 0, "code": "ParamValidationError", "msg": str(e)[:300],
                                "class": "DEVICE_PARAM"})
                except Exception as e:
                    row.update({"status": 0, "code": type(e).__name__, "msg": repr(e)[:300],
                                "class": "NET_ERR"})
                row["lat_ms"] = int((time.time() - t0) * 1000)
                _append(os.path.join(OUT, "matrix.jsonl"), row)
                rows.append(row)
                n_calls += 1
                time.sleep(0.12)
            if truncated:
                break
        if truncated:
            break

    # best-effort cleanup for any real sessions we created
    cleanup = []
    for r in rows:
        if r["probe"] == "create_session" and r["class"] == "LIVE_200":
            try:
                c = next(x for x in creds if x["acct"] == r["acct"])
                cl = mk_client("bedrock-agent-runtime", c, r["region"])
                rr = cl.list_sessions(maxResults=5)
                for s in (rr.get("sessionSummaries") or []):
                    sid = s.get("sessionId")
                    if sid:
                        try:
                            cl.delete_session(sessionIdentifier=sid)
                            cleanup.append({"acct": r["acct"], "region": r["region"], "deleted": sid})
                        except Exception as e2:
                            cleanup.append({"acct": r["acct"], "region": r["region"], "delete_err": repr(e2)[:120]})
            except Exception as e:
                cleanup.append({"acct": r["acct"], "region": r["region"], "cleanup_err": repr(e)[:120]})
    if cleanup:
        _write(os.path.join(OUT, "session_cleanup.json"), cleanup)

    # summary aggregation
    agg = {}
    for r in rows:
        k = r["probe"]
        a = agg.setdefault(k, {"svc": r["svc"], "op": r["op"], "kind": r["kind"],
                               "n": 0, "classes": {}, "samples": []})
        a["n"] += 1
        a["classes"][r["class"]] = a["classes"].get(r["class"], 0) + 1
        if len(a["samples"]) < 6 and (r["class"] != "LIVE_200" or r["kind"] == "action"):
            a["samples"].append({"acct": r["acct"], "region": r["region"], "status": r["status"],
                                 "code": r["code"], "class": r["class"], "msg": r["msg"][:160]})
    reach = {k: v for k, v in agg.items() if v["kind"] == "action"
             and (v["classes"].get("LIVE_200", 0) + v["classes"].get("REACHABLE_VALID", 0)) > 0}
    summary = {
        "tag": TAG, "intent": INTENT, "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "accounts": [c["acct"] for c in creds], "regions": REGIONS,
        "body_sha12": BODY_SHA256[:12], "model": MODEL,
        "s0_ok": sum(1 for r in s0 if r.get("ok")), "s0_n": len(s0),
        "s05_gate_ok": gate_ok, "s05_n": len(s05),
        "calls": n_calls, "truncated": truncated,
        "probe_agg": agg, "reachable_actions": sorted(reach.keys()),
        "reachable_count": len(reach),
        "control_agg": {k: v["classes"] for k, v in agg.items() if v["kind"] == "control"},
    }
    _write(os.path.join(OUT, "summary.json"), summary)
    print("S1_DONE calls=%d reachable_actions=%d truncated=%s" % (n_calls, len(reach), truncated))
    print("reachable:", sorted(reach.keys()))
    return 0


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if cmd == "selftest":
        return selftest()
    if cmd == "fire":
        return fire()
    raise SystemExit("unknown cmd %s" % cmd)


if __name__ == "__main__":
    sys.exit(main())
