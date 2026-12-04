#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ILAGQ STATIC suite (intent 760217).

Runs before T0 inside the runner workflow (and locally at deploy time):
  1. judge eight-tier selftest                  (8/8)
  2. InvokeInlineAgent completion EventStream parse dual-state
       chunk.bytes positive -> chars>0; empty stream -> 0; stream error -> captured
  3. OptimizePrompt _iter_stream anchor regression (3629 chars / 2 events)
  4. botocore offline input-shape validation for InvokeInlineAgent + OptimizePrompt
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import runner_ilagq_760217 as R  # noqa: E402
import judge_ilagq_760217 as J  # noqa: E402


def shape_checks():
    ok = True
    try:
        from botocore.session import Session
        from botocore.validate import validate_parameters
        op = Session().get_service_model("bedrock-agent-runtime").operation_model("InvokeInlineAgent")
        validate_parameters(R.ia_params("anthropic.claude-opus-5-5"), op.input_shape)
        print("STATIC_IA_SHAPE PASS sdk=%s members=%s" %
              (R.IA_SHAPE, "inlineAgentDefinition" if R.IA_SHAPE == "nested" else "agentName/foundationModel/instruction"))
    except Exception as e:
        ok = False
        print("STATIC_IA_SHAPE FAIL %s: %s" % (type(e).__name__, str(e)[:200]))
    try:
        from botocore.session import Session
        from botocore.validate import validate_parameters
        op = Session().get_service_model("bedrock-agent-runtime").operation_model("OptimizePrompt")
        validate_parameters({"input": {"textPrompt": {"text": "x"}},
                             "targetModelId": R.OP_MODEL}, op.input_shape)
        print("STATIC_OP_SHAPE PASS")
    except Exception as e:
        ok = False
        print("STATIC_OP_SHAPE FAIL %s: %s" % (type(e).__name__, str(e)[:200]))
    return ok


def main():
    print("STATIC_START intent=%s t0=%s" % (R.INTENT, R.T0_ISO))
    ok = True
    ok = J.selftest() and ok
    ok = R.parse_selftest() and ok
    ok = shape_checks() and ok
    print("STATIC_%s" % ("OK" if ok else "FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
