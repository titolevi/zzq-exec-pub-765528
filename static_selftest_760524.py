#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ILAGQ2 static gate (intent 760524). Runs in the GH runner before T0 and locally at deploy.

Covers: runner parse dual-state 13/13, fire-path stub tree 9/9, judge eight-tier 8/8,
SDK input shape, T0 constants, append-dedupe semantics, fire_call purity.
"""
import os, sys, json, inspect
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import runner_ilagq2_760524 as R
import judge_ilagq2_760524 as J

def main():
    checks = []
    def ok(name, cond, detail=""):
        checks.append((name, bool(cond), str(detail)[:300]))

    rc_parse = R.parse_selftest()
    ok("parse_selftest_rc0", rc_parse == 0, rc_parse)
    rc_firepath = R.firepath_selftest()
    ok("firepath_selftest_rc0", rc_firepath == 0, rc_firepath)
    rc_judge = J.selftest()
    ok("judge_selftest_rc0", rc_judge == 0, rc_judge)

    p = R.ia_params("anthropic.claude-opus-5-5")
    ok("ia_endSession_false", p.get("endSession") is False, p.get("endSession"))
    ok("ia_enableTrace_true", p.get("enableTrace") is True, p.get("enableTrace"))
    ok("ia_inputText", p.get("inputText") == "17*23=?", p.get("inputText"))
    ok("ia_session_uuid", isinstance(p.get("sessionId"), str) and len(p["sessionId"]) == 36, p.get("sessionId"))
    try:
        from botocore.session import Session
        op = Session().get_service_model("bedrock-agent-runtime").operation_model("InvokeInlineAgent")
        members = set(op.input_shape.members.keys())
        need = {"agentName", "foundationModel", "instruction", "inputText", "sessionId", "enableTrace", "endSession"}
        ok("sdk_flat_members", need <= members, sorted(members))
    except Exception as e:
        ok("sdk_flat_members", False, "botocore: %s" % e)

    src = inspect.getsource(R.fire_call)
    ok("fire_call_no_append", "append_row" not in src, "fire_call must not append")
    ok("dedupe_key_has_rep", "rep" in inspect.getsource(R.append_row), "append_row dedupe must include rep")

    ok("t0_constants", R.T0_EPOCH == 1796395200 and R.T0_ISO == "2026-12-04T14:40:00Z",
       "%s/%s" % (R.T0_ISO, R.T0_EPOCH))
    plan = None
    raw = os.environ.get(R.SECRET_ENV, "").strip()
    if raw:
        try:
            plan = json.loads(raw)
        except Exception as e:
            plan = None
    local_plan = os.path.join(HERE, "roster_ilagq2_760524.json")
    if plan is None and os.path.exists(local_plan):
        plan = json.load(open(local_plan))
    ok("roster_plan_present", plan is not None, "env %s or local roster" % R.SECRET_ENV)
    if plan:
        ok("roster_intent_t0", int(plan["intent"]) == 760524 and int(plan["t0_epoch"]) == R.T0_EPOCH,
           "%s/%s" % (plan.get("t0"), plan.get("t0_epoch")))
        ok("roster_n3", len(plan["creds"]) == 3, len(plan["creds"]))
    meta_p = os.path.join(HERE, "roster_meta_ilagq2_760524.json")
    if os.path.exists(meta_p):
        ok("roster_no_plaintext_meta", all(("sk" not in c) for c in json.load(open(meta_p))["creds"]),
           "meta must not carry sk")
    else:
        ok("roster_no_plaintext_meta", True, "meta absent in runner (skip)")
    # wf template consistency (if present)
    wfp = os.path.join(HERE, "wf_ilagq2_template.yml")
    if os.path.exists(wfp):
        w = open(wfp).read()
        ok("wf_intent", "760524" in w and "ILAGQ2_KEYS" in w, "wf must reference intent+secret")
        ok("wf_modes", all(x in w for x in ("t0-assert", "preflight", "firepathselftest", " fire", "sum")), "wf modes")
        ok("wf_upload", "ilagq2-all" in w, "artifact name")
    else:
        ok("wf_template_present", False, "missing wf_ilagq2_template.yml")

    passed = sum(1 for _, c, _ in checks if c)
    print("STATIC %d/%d %s" % (passed, len(checks), "OK" if passed == len(checks) else "FAIL"))
    for name, c, d in checks:
        print("  %s %-28s %s" % ("PASS" if c else "FAIL", name, "" if c else d))
    return 0 if passed == len(checks) else 1

if __name__ == "__main__":
    sys.exit(main())
