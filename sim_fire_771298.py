#!/usr/bin/env python3
"""Local dry-run of the PRODFLEET fire path with mocked boto3 (zero AWS calls).
Exercises: creds load in gate, S0/S0.5 gate plumbing, duty rotation, finalize.

D5 strict mock: FakeOP mirrors real boto3 client-side validation of
bedrock-agent-runtime OptimizePrompt — legal kwargs are input + targetModelId only.
Passing the old buggy `modelId=` (or omitting targetModelId) raises
ParamValidationError exactly like botocore does, so the mock can no longer mask D5.
Usage: sim_fire_771298.py [J1|J2] [out_dir]
"""
import json, os, sys, time

HERE = os.path.dirname(os.path.abspath(__file__))
JOB = sys.argv[1] if len(sys.argv) > 1 else "J1"
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.join(HERE, "sim_out_" + JOB)
os.environ["PRODFLEET_JOB"] = JOB
os.environ["PRODFLEET_KEYS"] = open(os.path.join(HERE, "sealed_prodfleet_771298.json")).read()
os.environ["SYNC_T0"] = str(int(time.time()) - 1)
os.environ["PRODFLEET_MAIN_LEAD"] = "2"
os.environ["PRODFLEET_DURATION"] = "30"
os.environ["PRODFLEET_OUT"] = OUT

sys.argv = ["runner", "fire"]
import runner_prodfleet_771298 as M
from botocore.exceptions import ParamValidationError

ak2acct = {}
for c in json.load(open(os.path.join(HERE, "sealed_prodfleet_771298.json")))["creds"]:
    ak2acct[c["ak"]] = c["acct"]


class FakeSTS:
    def __init__(self, ak): self.ak = ak
    def get_caller_identity(self):
        return {"Account": ak2acct.get(self.ak, "000000000000"), "Arn": "arn:aws:iam::x:user/t"}


class FakeOP:
    """Strict: only (input, targetModelId) accepted — like real boto3 OptimizePrompt."""
    def optimize_prompt(self, input=None, targetModelId=None, **kw):
        if kw:
            raise ParamValidationError(report=(
                "Unknown parameter in input: %r, must be one of: input, targetModelId"
                % (sorted(kw),)))
        if targetModelId != M.MODEL_OPUS:
            raise ParamValidationError(report=(
                "Missing required parameter in input: 'targetModelId'"))
        body = (input or {}).get("textPrompt", {}).get("text", "")
        n = len(body)
        return {"ResponseMetadata": {"RequestId": "sim-req-1"},
                "optimizedPrompt": [
                    {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "A" * (n // 2)}}}},
                    {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "B" * (n - n // 2)}}}}]}


class FakeBoto:
    @staticmethod
    def client(svc, aws_access_key_id=None, **kw):
        return FakeSTS(aws_access_key_id) if svc == "sts" else FakeOP()


M.boto3 = FakeBoto

_orig_fire = M.R.fire_one


def fake_fire(acct, region, model, nonce):
    time.sleep(0.2)
    return {"ts": M.R.iso(), "t_epoch": round(M.R.now(), 3), "stage": "PROD",
            "region": region, "acct": acct, "model": model, "lane": "", "status": 200,
            "chars": 16400, "events": 2, "reqid": "sim", "err": "", "lat": 0.2,
            "head": "A" * 20, "tail": "B" * 20, "raw_head": "", "nonce": nonce,
            "body_sha12": "8119a90a5e84"}


M.R.fire_one = fake_fire

M.main()
f = os.path.join(OUT, "FINAL_%s.json" % JOB)
print("SIM_FINAL_EXISTS", os.path.exists(f))
if os.path.exists(f):
    d = json.load(open(f))
    print("SIM_GATE job=%s s0=%d/%d s05=%d/%d" % (
        JOB, len(d["gate"]["s0_ok"]), d["gate"]["expected"],
        len(d["gate"]["s05_ok"]), d["gate"]["expected"]))
    print("SIM_PROD rows=%d chars_s=%.1f" % (d["prod"]["n_rows"], d["prod"]["overall"]["chars_s"]))
    if len(d["gate"]["s05_ok"]) != d["gate"]["expected"]:
        raise SystemExit("SIM_GATE_FAIL s05")
