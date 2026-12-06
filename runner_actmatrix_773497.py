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

    # bootstrap-op shape checks (confirm arm)
    extra = [
        ("bedrock-agent", "create_agent", {"agentName": "actmatrix773497-123456"}),
        ("bedrock-agent", "create_agent", {"agentName": "x", "agentResourceRoleArn":
         "arn:aws:iam::123456789012:role/actmatrix-nonexistent", "foundationModel": MODEL,
         "instruction": "You are a precise assistant. Reply with exactly ACTMTX."}),
        ("bedrock-agent", "prepare_agent", {"agentId": "ACTMTXAGNT"}),
        ("bedrock-agent", "get_agent", {"agentId": "ACTMTXAGNT"}),
        ("bedrock-agent", "create_agent_alias", {"agentId": "ACTMTXAGNT", "agentAliasName": "live"}),
        ("bedrock-agent", "get_agent_alias", {"agentId": "ACTMTXAGNT", "agentAliasId": "ACTMTXALIA"}),
        ("bedrock-agent", "delete_agent_alias", {"agentId": "ACTMTXAGNT", "agentAliasId": "ACTMTXALIA"}),
        ("bedrock-agent", "delete_agent", {"agentId": "ACTMTXAGNT", "skipResourceInUseCheck": True}),
        ("bedrock-agent", "create_flow", {"name": "actmatrix", "executionRoleArn":
         "arn:aws:iam::123456789012:role/actmatrix-nonexistent"}),
        ("bedrock-agent", "delete_flow", {"flowIdentifier": "ACTMTXFLOW", "skipResourceInUseCheck": True}),
        ("bedrock-agent-runtime", "delete_session", {"sessionIdentifier": "actmatrix-none-" + "a" * 32}),
    ]
    for svc, op, kw in extra:
        try:
            api = mapping[svc][op]
            validate_parameters(kw, models[svc].operation_model(api).input_shape)
        except Exception as e:
            errs.append("client-shape %s.%s: %s" % (svc, op, str(e)[:160]))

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


# ---------------- confirm arm ----------------

def _row_append(name, f, obj):
    with open(os.path.join(OUT, name), "a", encoding="utf-8") as fh:
        fh.write(json.dumps(obj, ensure_ascii=False) + "\n")
    f.append(obj)


def _call(cl, op, kw, row, timeout_hint=None):
    t0 = time.time()
    try:
        resp = getattr(cl, op)(**kw)
        meta = resp.get("ResponseMetadata") or {}
        row.update({"status": meta.get("HTTPStatusCode", 200), "code": "", "msg": "",
                    "reqid": meta.get("RequestId"), "class": "LIVE_200"})
        row["_resp"] = resp
    except ClientError as e:
        status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        code = e.response.get("Error", {}).get("Code", "")
        msg = str(e.response.get("Error", {}).get("Message", ""))
        row.update({"status": status, "code": code, "msg": msg[:600],
                    "reqid": e.response.get("ResponseMetadata", {}).get("RequestId"),
                    "class": classify(status, code, msg)})
    except Exception as e:
        row.update({"status": 0, "code": type(e).__name__, "msg": repr(e)[:300], "class": "NET_ERR"})
    row["lat_ms"] = int((time.time() - t0) * 1000)
    row.pop("_resp", None) if isinstance(row.get("_resp"), dict) and False else None
    return row


def _callr(cl, op, kw):
    """call and return (row, resp_or_None)."""
    t0 = time.time()
    row = {}
    try:
        resp = getattr(cl, op)(**kw)
        meta = resp.get("ResponseMetadata") or {}
        row.update({"status": meta.get("HTTPStatusCode", 200), "code": "", "msg": "",
                    "reqid": meta.get("RequestId"), "class": "LIVE_200"})
        row["lat_ms"] = int((time.time() - t0) * 1000)
        return row, resp
    except ClientError as e:
        status = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        code = e.response.get("Error", {}).get("Code", "")
        msg = str(e.response.get("Error", {}).get("Message", ""))
        row.update({"status": status, "code": code, "msg": msg[:600],
                    "reqid": e.response.get("ResponseMetadata", {}).get("RequestId"),
                    "class": classify(status, code, msg),
                    "lat_ms": int((time.time() - t0) * 1000)})
        return row, None
    except Exception as e:
        row.update({"status": 0, "code": type(e).__name__, "msg": repr(e)[:300],
                    "class": "NET_ERR", "lat_ms": int((time.time() - t0) * 1000)})
        return row, None


def _rerank_kw(region, model_id):
    return {"queries": [{"type": "TEXT", "textQuery": {"text": "capital of France"}}],
            "sources": [
                {"type": "INLINE", "inlineDocumentSource": {
                    "type": "TEXT", "textDocument": {"text": "Paris is the capital of France."}}},
                {"type": "INLINE", "inlineDocumentSource": {
                    "type": "TEXT", "textDocument": {"text": "Berlin is the capital of Germany."}}}],
            "rerankingConfiguration": {
                "type": "BEDROCK_RERANKING_MODEL",
                "bedrockRerankingConfiguration": {
                    "modelConfiguration": {"modelArn": model_id.format(region=region)},
                    "numberOfResults": 2}}}


def _read_flow_stream(resp, max_events=3):
    evs = []
    stream = (resp or {}).get("responseStream")
    try:
        for ev in _iter_stream(stream):
            evs.append(ev)
            if len(evs) >= max_events:
                break
    except Exception as e:
        evs.append({"__read_err__": repr(e)[:200]})
    try:
        if hasattr(stream, "close"):
            stream.close()
    except Exception:
        pass
    return evs


def _classify_stream(ev):
    keys = []
    for e in ev:
        if isinstance(e, dict):
            keys.extend([k for k in e.keys() if k != "ResponseMetadata"])
    ks = ",".join(keys).lower()
    if not keys:
        return "STREAM_EMPTY", ks
    if "flowoutputevent" in ks or "flowcompletionevent" in ks:
        return "LIVE_STREAM_OUTPUT", ks
    if "accessdenied" in ks:
        return "GATED_ACCESS", ks
    if "exception" in ks:
        return "REACHABLE_VALID", ks
    return "STREAM_UNKNOWN", ks


def confirm():
    os.makedirs(OUT, exist_ok=True)
    creds = load_creds()
    t_start = time.time()
    deadline = t_start + 1300
    out = []
    rerank_rows, flow_rows, sess_rows, boot_rows = [], [], [], []

    # gates (recompute cheaply: STS only; OP gate from arm1 artifact if present)
    print("CONFIRM_START")

    # C1 rerank with service-disclosed exact model ids
    variants = [("amazon_bare", "amazon.rerank-v1:0"),
                ("amazon_arn", "arn:aws:bedrock:{region}::foundation-model/amazon.rerank-v1:0"),
                ("cohere_bare", "cohere.rerank-v3-5:0"),
                ("cohere_arn", "arn:aws:bedrock:{region}::foundation-model/cohere.rerank-v3-5:0")]
    for c in creds:
        for region in REGIONS:
            cl = mk_client("bedrock-agent-runtime", c, region)
            for vname, mid in variants:
                row, resp = _callr(cl, "rerank", _rerank_kw(region, mid))
                row.update({"stage": "C1", "probe": "rerank2_" + vname, "acct": c["acct"],
                            "region": region, "model_arn": mid.format(region=region)})
                if resp is not None:
                    row["results"] = json.dumps(resp.get("results"))[:400]
                _row_append("confirm_rerank.jsonl", rerank_rows, row)
                time.sleep(0.12)

    # C2 invoke_flow stream truth
    for c in creds:
        for region in REGIONS:
            cl = mk_client("bedrock-agent-runtime", c, region)
            kw = {"flowIdentifier": "ACTMTXFLOW", "flowAliasIdentifier": "ACTMTXFLA1",
                  "inputs": _flow_inputs()}
            row, resp = _callr(cl, "invoke_flow", kw)
            evs = _read_flow_stream(resp) if resp is not None else []
            cls, ks = _classify_stream(evs)
            row.update({"stage": "C2", "probe": "invoke_flow_stream", "acct": c["acct"],
                        "region": region, "stream_class": cls, "stream_keys": ks,
                        "stream_head": json.dumps(evs)[:600] if evs else ""})
            if resp is not None:
                row["execution_id_present"] = bool(resp.get("executionId"))
            _row_append("confirm_flow.jsonl", flow_rows, row)
            time.sleep(0.12)

    # C3 session chain with real session id
    for c in creds:
        for region in REGIONS:
            cl = mk_client("bedrock-agent-runtime", c, region)
            cr, res = _callr(cl, "create_session", {})
            sid = (res or {}).get("sessionId")
            row = {"stage": "C3", "acct": c["acct"], "region": region,
                   "create": {"status": cr["status"], "class": cr["class"], "msg": cr.get("msg", "")[:200]},
                   "session_id_present": bool(sid)}
            if sid:
                row["session_id_sha12"] = hashlib.sha256(sid.encode()).hexdigest()[:12]
                gs, _ = _callr(cl, "get_session", {"sessionIdentifier": sid})
                row["get"] = {"status": gs["status"], "class": gs["class"], "msg": gs.get("msg", "")[:200]}
                li, _ = _callr(cl, "list_invocation_steps", {"sessionIdentifier": sid})
                row["list_steps"] = {"status": li["status"], "class": li["class"], "msg": li.get("msg", "")[:200]}
                dl, _ = _callr(cl, "delete_session", {"sessionIdentifier": sid})
                row["delete"] = {"status": dl["status"], "class": dl["class"], "msg": dl.get("msg", "")[:200]}
            _row_append("confirm_session.jsonl", sess_rows, row)
            time.sleep(0.1)

    # C4 bootstrap: create_agent in us-east-1 (+full invoke path if creation succeeds)
    for c in creds:
        if time.time() > deadline:
            break
        ag = mk_client("bedrock-agent", c, "us-east-1")
        rt = mk_client("bedrock-agent-runtime", c, "us-east-1")
        name = "actmatrix773497-" + c["acct"][-6:]
        row = {"stage": "C4", "acct": c["acct"], "region": "us-east-1", "agent_name": name}
        aid = None
        alias = None
        sid = None
        ast = None
        try:
            cr, res = _callr(ag, "create_agent", {"agentName": name})
            row["create"] = {"status": cr["status"], "class": cr["class"], "code": cr.get("code", ""),
                             "msg": cr.get("msg", "")[:300]}
            if res is not None:
                agent = res.get("agent") or {}
                aid = agent.get("agentId")
                row["agent_status"] = agent.get("agentStatus")
                row["agent_id_present"] = bool(aid)
            elif cr.get("code") == "ValidationException" and any(
                    k in (cr.get("msg") or "").lower() for k in ("role", "foundation", "instruction", "model")):
                kw2 = {"agentName": name,
                       "agentResourceRoleArn": "arn:aws:iam::%s:role/actmatrix-nonexistent" % c["acct"],
                       "foundationModel": MODEL,
                       "instruction": "You are a precise assistant. Reply with exactly ACTMTX."}
                cr2, res2 = _callr(ag, "create_agent", kw2)
                row["create_v2"] = {"status": cr2["status"], "class": cr2["class"],
                                    "code": cr2.get("code", ""), "msg": cr2.get("msg", "")[:300]}
                if res2 is not None:
                    agent = res2.get("agent") or {}
                    aid = agent.get("agentId")
                    row["agent_status"] = agent.get("agentStatus")
                    row["agent_id_present"] = bool(aid)
            if aid:
                pr, _ = _callr(ag, "prepare_agent", {"agentId": aid})
                row["prepare"] = {"status": pr["status"], "class": pr["class"], "msg": pr.get("msg", "")[:200]}
                status = None
                for _ in range(8):
                    time.sleep(6)
                    g, rz = _callr(ag, "get_agent", {"agentId": aid})
                    status = ((rz or {}).get("agent") or {}).get("agentStatus") if rz else None
                    if status in ("PREPARED", "NOT_PREPARED", "FAILED"):
                        break
                row["prepared_status"] = status
                if status == "PREPARED":
                    ar, rz = _callr(ag, "create_agent_alias", {"agentId": aid, "agentAliasName": "live"})
                    row["alias"] = {"status": ar["status"], "class": ar["class"], "msg": ar.get("msg", "")[:200]}
                    if rz is not None:
                        alias = (rz.get("agentAlias") or {}).get("agentAliasId")
                    row["alias_id_present"] = bool(alias)
                    if alias:
                        for _ in range(6):
                            ga, rx = _callr(ag, "get_agent_alias", {"agentId": aid, "agentAliasId": alias})
                            ast = ((rx or {}).get("agentAlias") or {}).get("agentAliasStatus") if rx else None
                            if ast in ("PREPARED", "FAILED"):
                                break
                            time.sleep(5)
                        row["alias_status"] = ast
                        sr, sres = _callr(rt, "create_session", {})
                        sid = (sres or {}).get("sessionId")
                        row["session"] = {"status": sr["status"], "class": sr["class"],
                                          "session_id_present": bool(sid)}
                        if sid:
                            ir, ires = _callr(rt, "invoke_agent",
                                              {"agentId": aid, "agentAliasId": alias, "sessionId": sid,
                                               "inputText": "What is 17*23? Reply with just the number."})
                            row["invoke"] = {"status": ir["status"], "class": ir["class"],
                                             "code": ir.get("code", ""), "msg": ir.get("msg", "")[:300]}
                            text = ""
                            if ires is not None:
                                try:
                                    comp = ires.get("completion")
                                    for ev in comp if comp is not None else []:
                                        ch = (ev or {}).get("chunk") if isinstance(ev, dict) else None
                                        if isinstance(ch, dict) and ch.get("bytes"):
                                            try:
                                                text += ch["bytes"].decode("utf-8", "ignore")
                                            except Exception:
                                                pass
                                        if len(text) > 4000:
                                            break
                                    if hasattr(comp, "close"):
                                        comp.close()
                                except Exception as e:
                                    row["stream_err"] = repr(e)[:200]
                            row["text_len"] = len(text)
                            row["text_head"] = text[:200]
                            row["LIVE_GEN"] = len(text.strip()) > 0
        except Exception as e:
            row["exc"] = repr(e)[:300]
        finally:
            try:
                if alias and aid:
                    _callr(ag, "delete_agent_alias", {"agentId": aid, "agentAliasId": alias})
                if aid:
                    _callr(ag, "delete_agent", {"agentId": aid, "skipResourceInUseCheck": True})
                if sid:
                    _callr(rt, "delete_session", {"sessionIdentifier": sid})
            except Exception:
                pass
        _row_append("confirm_agent.jsonl", boot_rows, row)
        print("C4", c["acct"], row.get("create", {}).get("class"),
              row.get("agent_status"), row.get("LIVE_GEN"))
        time.sleep(0.2)

    # C5 create_flow gate probe
    for c in creds:
        ag = mk_client("bedrock-agent", c, "us-east-1")
        row = {"stage": "C5", "acct": c["acct"], "region": "us-east-1"}
        cr, res = _callr(ag, "create_flow",
                         {"name": "actmatrix773497-flow-" + c["acct"][-6:],
                          "executionRoleArn": "arn:aws:iam::%s:role/actmatrix-nonexistent" % c["acct"]})
        row["create_flow"] = {"status": cr["status"], "class": cr["class"],
                              "code": cr.get("code", ""), "msg": cr.get("msg", "")[:300]}
        if res is not None:
            fid = res.get("id") or (res.get("flow") or {}).get("id")
            row["flow_id_present"] = bool(fid)
            if fid:
                _callr(ag, "delete_flow", {"flowIdentifier": fid, "skipResourceInUseCheck": True})
        _row_append("confirm_createflow.jsonl", boot_rows, {k: v for k, v in row.items() if k != "_resp"})
        time.sleep(0.2)

    summary = {
        "tag": TAG, "intent": INTENT, "arm": "confirm",
        "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "rerank": {"n": len(rerank_rows),
                   "classes": _count_classes(rerank_rows),
                   "live": [r for r in rerank_rows if r.get("class") == "LIVE_200"][:4]},
        "invoke_flow": {"classes": _count_classes(flow_rows),
                        "stream_classes": _count_classes([{"class": r.get("stream_class")} for r in flow_rows])},
        "session": {"create": _count_classes([r.get("create", {}) for r in sess_rows]),
                    "get": _count_classes([r.get("get", {}) for r in sess_rows if r.get("get")]),
                    "list_steps": _count_classes([r.get("list_steps", {}) for r in sess_rows if r.get("list_steps")])},
        "agent_bootstrap": [{"acct": r["acct"], "create_class": r.get("create", {}).get("class"),
                             "create_code": r.get("create", {}).get("code"),
                             "agent_status": r.get("agent_status"),
                             "prepared": r.get("prepared_status"),
                             "alias_status": r.get("alias_status"),
                             "invoke_class": (r.get("invoke") or {}).get("class"),
                             "LIVE_GEN": r.get("LIVE_GEN", False),
                             "text": (r.get("text_head") or "")[:80]}
                            for r in boot_rows if r.get("stage") == "C4"],
        "create_flow": [{"acct": r["acct"], "class": r.get("create_flow", {}).get("class"),
                         "code": r.get("create_flow", {}).get("code"),
                         "msg": r.get("create_flow", {}).get("msg", "")[:160]}
                        for r in boot_rows if r.get("stage") == "C5"],
        "live_gen": any(r.get("LIVE_GEN") for r in boot_rows),
        "live_rerank": any(r.get("class") == "LIVE_200" for r in rerank_rows),
        "wall_s": round(time.time() - t_start, 1),
    }
    _write(os.path.join(OUT, "confirm_summary.json"), summary)
    print("CONFIRM_DONE live_gen=%s live_rerank=%s wall=%ss" % (
        summary["live_gen"], summary["live_rerank"], summary["wall_s"]))
    return 0


def _iso(x):
    try:
        return x.strftime("%Y-%m-%dT%H:%M:%SZ")
    except Exception:
        return str(x)


def verify():
    """Arm3: residual cleanup after fire/confirm + control-plane state evidence.
    Touches only sessions created after SINCE and flows named actmatrix773497-flow*."""
    os.makedirs(OUT, exist_ok=True)
    cr = load_creds()
    t_start = time.time()
    SINCE = "2026-12-06T11:35:00Z"
    srow, lrow = [], []
    for c in cr:
        for region in REGIONS:
            cl = mk_client("bedrock-agent-runtime", c, region)
            row = {"stage": "V1", "acct": c["acct"], "region": region}
            ls, res = _callr(cl, "list_sessions", {"maxResults": 50})
            items = (res or {}).get("sessionSummaries") or []
            row["list_sessions"] = {"status": ls["status"], "class": ls["class"], "n": len(items),
                                    "msg": (ls.get("msg") or "")[:120]}
            mine = [s for s in items if _iso(s.get("createdAt")) >= SINCE]
            row["mine"] = len(mine)
            acted = []
            for s in mine[:8]:
                sid = s.get("sessionId")
                if not sid:
                    continue
                e, _ = _callr(cl, "end_session", {"sessionIdentifier": sid})
                d, _ = _callr(cl, "delete_session", {"sessionIdentifier": sid})
                acted.append({"sid_sha12": hashlib.sha256(sid.encode()).hexdigest()[:12],
                              "before": s.get("sessionStatus"),
                              "end": "%s/%s" % (e["class"], e["status"]),
                              "delete": "%s/%s" % (d["class"], d["status"]),
                              "dmsg": (d.get("msg") or "")[:90]})
            row["cleanup"] = acted
            ls2, res2 = _callr(cl, "list_sessions", {"maxResults": 50})
            items2 = (res2 or {}).get("sessionSummaries") or []
            row["after"] = {"n": len(items2),
                            "mine": len([s for s in items2 if _iso(s.get("createdAt")) >= SINCE])}
            _row_append("verify_sessions.jsonl", srow, row)
            time.sleep(0.1)

        ag = mk_client("bedrock-agent", c, "us-east-1")
        row = {"stage": "V2", "acct": c["acct"], "region": "us-east-1"}
        lf, rf = _callr(ag, "list_flows", {"maxResults": 50})
        flows = (rf or {}).get("flowSummaries") or []
        left = [f for f in flows if str(f.get("name") or "").startswith("actmatrix773497-flow")]
        dels = []
        for f in left[:8]:
            d, _ = _callr(ag, "delete_flow", {"flowIdentifier": f.get("id"), "skipResourceInUseCheck": True})
            dels.append({"flow_sha12": hashlib.sha256(str(f.get("id") or "").encode()).hexdigest()[:12],
                         "class": d["class"], "status": d["status"], "msg": (d.get("msg") or "")[:90]})
        lf2, rf2 = _callr(ag, "list_flows", {"maxResults": 50})
        flows2 = (rf2 or {}).get("flowSummaries") or []
        row["flows"] = {"list": lf["class"], "n": len(flows), "n_actmatrix": len(left), "deleted": dels,
                        "after_n": len(flows2),
                        "after_actmatrix": len([f for f in flows2
                                                if str(f.get("name") or "").startswith("actmatrix773497-flow")])}
        la, ra = _callr(ag, "list_agents", {"maxResults": 50})
        agents = (ra or {}).get("agentSummaries") or []
        row["agents"] = {"list": la["class"], "n": len(agents),
                         "actmatrix": [a.get("agentName") for a in agents
                                       if str(a.get("agentName") or "").startswith("actmatrix773497")][:4]}
        lk, rk = _callr(ag, "list_knowledge_bases", {"maxResults": 50})
        kbs = (rk or {}).get("knowledgeBaseSummaries") or []
        row["kbs"] = {"list": lk["class"], "n": len(kbs)}
        _row_append("verify_lists.jsonl", lrow, row)
        time.sleep(0.1)

    def cc(items, key):
        d = {}
        for a in items:
            v = (a or {}).get(key) or "MISSING"
            d[v] = d.get(v, 0) + 1
        return d

    summary = {"tag": TAG, "intent": INTENT, "arm": "verify",
               "ts_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
               "since": SINCE, "wall_s": round(time.time() - t_start, 1),
               "sessions": {"n_rows": len(srow),
                            "listed": sum(r["list_sessions"]["n"] for r in srow),
                            "mine": sum(r["mine"] for r in srow),
                            "end_classes": cc([a for r in srow for a in r["cleanup"]], "end"),
                            "delete_classes": cc([a for r in srow for a in r["cleanup"]], "delete"),
                            "after_mine": sum(r["after"]["mine"] for r in srow)},
               "flows": {"n_rows": len(lrow),
                         "n": sum(r["flows"]["n"] for r in lrow),
                         "n_actmatrix_left": sum(r["flows"]["n_actmatrix"] for r in lrow),
                         "deleted": [d for r in lrow for d in r["flows"]["deleted"]],
                         "after_n": sum(r["flows"]["after_n"] for r in lrow),
                         "after_actmatrix": sum(r["flows"]["after_actmatrix"] for r in lrow)},
               "agents": {"n": sum(r["agents"]["n"] for r in lrow),
                          "actmatrix": [a for r in lrow for a in r["agents"]["actmatrix"]][:6]},
               "kbs": {"n": sum(r["kbs"]["n"] for r in lrow)}}
    _write(os.path.join(OUT, "verify_summary.json"), summary)
    print("VERIFY_DONE sessions_mine=%s delete_classes=%s flows_left=%s flows_after=%s wall=%ss" % (
        summary["sessions"]["mine"], json.dumps(summary["sessions"]["delete_classes"]),
        summary["flows"]["n_actmatrix_left"], summary["flows"]["after_actmatrix"], summary["wall_s"]))
    return 0


def _count_classes(rows):
    d = {}
    for r in rows:
        k = (r or {}).get("class") or "MISSING"
        d[k] = d.get(k, 0) + 1
    return d


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if cmd == "selftest":
        return selftest()
    if cmd == "fire":
        return fire()
    if cmd == "confirm":
        return confirm()
    if cmd == "verify":
        return verify()
    raise SystemExit("unknown cmd %s" % cmd)


if __name__ == "__main__":
    sys.exit(main())
