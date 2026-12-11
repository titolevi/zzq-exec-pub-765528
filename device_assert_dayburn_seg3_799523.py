#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""SEG3 device-assert (intent 799523): fail the job BEFORE any fire if the
deployed device is not the intended one.

Checks (env from matrix include + job env):
  1. DAYBURN3_KEYS secret present (sealed roster injected)
  2. EXPECT_TAG / EXPECT_ACCT printed (job identity)
  3. canonical body sha256 == 8119a90a... (16,000 chars)
  4. runner source on branch carries POOL_MARKER = DAYBURN3_POOL_V1
     (worker-pool engine; guards against a silent fall-back to the DAYBURN
      single-flight lane that delivered 9.55% on SEG1)
  5. DAYBURN3_DUR == 19800 and per-region rate 0.8125 -> 5.6875 nominal
"""
import hashlib
import os

INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
         "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(INSTR)
BODY = INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
BODY_SHA = hashlib.sha256(BODY.encode("utf-8")).hexdigest()

ok = True
if not os.environ.get("DAYBURN3_KEYS"):
    print("DEVICE_ASSERT FAIL DAYBURN3_KEYS missing")
    ok = False
print("DEVICE_ASSERT tag=%s acct=%s dur=%s rate_per_region=%s wall=%s" % (
    os.environ.get("EXPECT_TAG"), os.environ.get("EXPECT_ACCT"),
    os.environ.get("DAYBURN3_DUR"), os.environ.get("DAYBURN3_RATE"),
    os.environ.get("DAYBURN3_WALL")))
if BODY_SHA != "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44":
    print("DEVICE_ASSERT FAIL body sha=%s" % BODY_SHA)
    ok = False
rp = os.environ.get("DAYBURN3_RATE", "0.8125")
if abs(float(rp) * 8 - 5.6875) > 1e-9:
    print("DEVICE_ASSERT FAIL geometry rate_per_region=%s (need 0.8125)" % rp)
    ok = False
if os.environ.get("DAYBURN3_DUR", "19800") != "19800":
    print("DEVICE_ASSERT FAIL dur=%s (need 19800)" % os.environ.get("DAYBURN3_DUR"))
    ok = False
src = ""
try:
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                           "runner_dayburn_seg3_799523.py"), encoding="utf-8") as f:
        src = f.read()
except Exception as e:
    print("DEVICE_ASSERT FAIL runner source unreadable: %s" % e)
    ok = False
if 'POOL_MARKER = "DAYBURN3_POOL_V1"' not in src:
    print("DEVICE_ASSERT FAIL runner is not the worker-pool engine "
          "(POOL_MARKER missing) - refusing to burn single-flight")
    ok = False
print("DEVICE_ASSERT", "ALL_PASS" if ok else "FAILED")
raise SystemExit(0 if ok else 2)
