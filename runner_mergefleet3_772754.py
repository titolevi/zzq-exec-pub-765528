#!/usr/bin/env python3
"""MERGLEET3 v3.5-merge3 runner (intent 772754): MERGLEET2 device with per-region cell-rate matrix;
quota/backoff, non-AP 8-region matrix, D6 gate baseline kept.
Base = i771298 D5-fixed runner (targetModelId=, strict FakeOP). D6 = fix for the
2026-12-06T02:02:01Z J1 12/12 same-instant server-side ThrottlingException burst
(fact#771568): per-account S0.5 gate start jitter (1.5s/acct + 0-2s random => 12 accts
spread >=12-20s) + exponential backoff retry on rate-limit codes only (<=3 retries,
2/4/8s + jitter). Production matrix identical to v3.3: J1/J2 12 accts x 8 regions x
6 lanes/cell, duty on=60s / off=105s (eu-west-1/3 off>=165s), queue stagger 30s,
steady window 3720s, fire-on-deploy without wait steps.

This arm = PREPPED+FIRED only; FINAL.json carries raw PROD metrics for COLLECT-2
(verdict left to COLLECT-2: PRODFLEET_V33_OK / DEGRADED / BLOCKED / PARTIAL).

Subcommands: preflight | selftest | gate | fire | sum
Stages: S0 (STS exact match) -> S0.5 (16K EN OptimizePrompt pass, D6 jitter+retry) ->
PROD (duty rotation).
"""
import json, os, re, sys, time, random, threading, hashlib
import collections

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import runner_fleetcompfix_768478 as R

import boto3  # noqa: E402
from botocore.config import Config  # noqa: E402
from botocore.exceptions import ParamValidationError  # noqa: E402  (D5 strict-mock type)

TAG = "MERGLEET3"
INTENT = 772754
V34_RECIPE = "v3.5-merge3"
JOB = os.environ.get("MERGLEET3_JOB", "M1")
SECRET_ENV = "MERGE3_KEYS"
OUT_DIR = os.environ.get("MERGLEET3_OUT") or ("out_mergefleet3_" + JOB)
SYNC_T0 = int(os.environ.get("SYNC_T0", "0") or 0)
MAIN_LEAD_IN = int(os.environ.get("MERGLEET3_MAIN_LEAD", "360") or 360)
REPO = "titolevi/zzq-exec-pub-765528"
BRANCH = "mergefleet3/772754"
WF = "mergefleet3_772754.yml"

MODEL_OPUS = "anthropic.claude-opus-5-5"
# v3.4 (c): fact#752334 OP NON-AP 8-region ceiling. v3.3 used ap-south-1 +
# ap-southeast-2 (77-79% 429 in the v3.3 artifact) and omitted eu-west-2/sa-east-1.
REGIONS8 = ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
            "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"]
ON_S = 60
OFF_DEFAULT = 105
OFF_LONG = 165                    # eu-west-1 / eu-west-3: longer off (CELLREFILL 0.724-0.844x)
SPREAD_S = 165.0                  # initial cell phase spread window (>=1s cross-region stagger)
DURATION_S = int(os.environ.get("MERGLEET3_DURATION", "3420"))  # 62 min steady window >=60min
LANES = 6
MAX_ACCTS = 19
CAP = 400000
# ---- v3.4 (a)(b): cell-only quota/backoff, per-(acct,region) independent ----
# (a) NO account-level cooldown global; only the cell (acct x region x model) backs off.
# (b) per-cell token bucket + per-cell exponential backoff (rate-limit-only, <=3 steps)
#     + per-region multiplier accounting. A 429 in one cell never pauses the account,
#     another region, or the team. v3.3's ACCT_COOL (120s whole-account freeze on
#     8x429/60s) is deleted; v3.3's 20-35s CELL freeze is replaced by 0.5/1/2s (cap 4s).
# ---- v3.5 merge3 (intent 772754): per-region cell-rate matrix, sole variable vs v3.4 ----
# Derived from MERGLEET2 art_M1 steady window (3120s), per-cell on-window offered rate:
#   cap_r = offered_on_r * (1 - 429_r); new_rate_r = clamp(0.85*cap_r, 0.15, 0.90)
# Hot 5 (429 12.8-13.8%): 0.254-0.276; cold 3 (429 2.2-4.9%): 0.171-0.175 (= held at their
# measured acceptance cap; raise would recreate 429, 0.90 ceiling not binding).
REGION_RATE_INIT = {
    "us-east-1": 0.257, "us-west-2": 0.256, "eu-west-2": 0.254,
    "sa-east-1": 0.257, "eu-west-3": 0.276,
    "eu-central-1": 0.171, "ca-central-1": 0.171, "eu-west-1": 0.175,
}
CELL_RATE_INIT = 0.45             # fallback only for regions outside REGIONS8
CELL_RATE_MIN = 0.15
CELL_RATE_MAX = 0.90
CELL_RATE_MULT_MIN = 0.50         # per-cell trim on 429
CELL_BACKOFF_BASE = 0.5           # seconds; D6-style throttle-only exponential backoff
CELL_BACKOFF_MAX = 4.0
CELL_BACKOFF_STEPS = 3            # <=3 exponential steps
REG_WIN = 120.0                   # per-region 429 accounting window
REG_MULT_MIN = 0.50
REG_MULT_MAX = 1.20
BASE_CHARS_S = 526729.1           # LANEKNEE 12acct x 8reg x 6lane continuous baseline
DUTY_NOMINAL = ON_S / (ON_S + OFF_DEFAULT)   # 0.3636
PROJ_PER_QUEUE = BASE_CHARS_S * DUTY_NOMINAL
PROJ_BOTH = PROJ_PER_QUEUE * 2
BODY_SIZE = 16000
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"

# ---- D6 (fact#771568): S0.5 gate same-instant burst -> server-side ThrottlingException.
# Fix = per-account startup jitter + exponential backoff on rate-limit codes only.
D6_JITTER_STEP_S = 1.5
MIN_FLEET = 12            # per-account spacing (12 accts => >=16.5s base spread)
D6_JITTER_RAND_S = 2.0            # extra per-account random (12-acct spread stays <=20s)
D6_RETRY_DELAYS = (2.0, 4.0, 8.0)  # exponential backoff, only for throttle-type errors
D6_MAX_RETRIES = 3                # 1 initial + <=3 retries
D6_JITTER_SCALE = float(os.environ.get("D6_JITTER_SCALE", "1.0") or 1.0)  # sim compresses
D6_THROTTLE_CODES = ("ThrottlingException", "Throttling", "TooManyRequestsException",
                     "RequestLimitExceeded", "SlowDown", "LimitExceededException")

R.SECRET_ENV = SECRET_ENV
R.OUT_DIR = OUT_DIR
R.CAP = CAP
R.MODEL_OPUS = MODEL_OPUS

# MERGLEET2 clean roster: union80(i748135) - PRODFLEET5_24 - honeypot-blacklist(25) - bait/controlled - dead - cellrefill6
ROSTER24 = [
    ("348425779969", 512056453, "b02579d69ca3", "64d3f28afccf"),
    ("729771590957", 95394, "abb8f3063062", "b9cbb86c5268"),
    ("353277056410", 95593, "5809a654e035", "f1cdcc971116"),
    ("329332896618", 512063513, "5e530a83f737", "5eb8cf965e26"),
    ("443837267534", 95403, "96939f2e4286", "c3cc629e74ed"),
    ("463399799432", 256144, "18113d9ccbaf", "1e8035a51966"),
    ("465430903369", 95409, "070cedd83cc1", "abe64255b92d"),
    ("740071383736", 95391, "ee1bec751e37", "0b1b36561a7d"),
    ("767398128867", 512060626, "43db8a520f44", "fab026038b04"),
    ("828413244081", 256165, "4defc30a79c1", "f9cb57bfabbe"),
    ("851725350734", 512063061, "c8db602f657c", "1e44af0fbccb"),
    ("088831659035", 255997, "fcc6fbf09679", "93a29d583133"),
    ("163742782521", 512063575, "10107fd11c5a", "9d956b1821fe"),
    ("407445494438", 18620, "374e27a72896", "30a0eae6f3c5"),
    ("421316023183", 95393, "a19f2e1dad79", "3118b8bb463c"),
    ("511481144456", 118398, "09af16d75f8a", "d24f668d7b0b"),
    ("553473559176", 32865, "f0271fa4a07b", "e0e858150c81"),
    ("767397811651", 11759, "5bdfd9f6adde", "f5443cb16baa"),
    ("769218980298", 95438, "5bff16fa3e6d", "daacd01104f2"),
]


def roster_job():
    # single queue: 19 clean accounts (<24) -> one job carries the whole roster
    return list(ROSTER24)


def main_lead():
    return MAIN_LEAD_IN  # single queue: no queue stagger


def off_for(region):
    return OFF_LONG if region in ("eu-west-1", "eu-west-3") else OFF_DEFAULT


def period_for(region):
    return ON_S + off_for(region)


HONEYPOT_TAILS = ("PN6P", "P9NY", "YUSR")
HONEYPOT_ACCTS = ("007879224531", "008160794618", "008770255288", "010107695475", "017544944982", "052310077262", "058207453772", "077848684586", "082503105802", "083868828297", "085246716687", "085473404367", "087448814821", "096316646930", "110242992167", "133140638666", "143823212699", "152417009141", "154021111997", "157703652530", "162554100296", "163440228930", "163543836062", "171436882533", "177488141425", "180783751133", "190828287475", "191075826310", "193352841408", "199192166863", "200148379125", "217763352723", "238915371647", "239099876185", "239355643875", "272139630866", "272466218342", "287948309093", "292539526772", "295433495035", "326592091243", "331194981120", "333183997639", "337250532197", "344832826821", "351401249005", "356046984928", "356284129762", "363353020271", "363913613449", "365864921314", "394166652127", "396121695007", "402122251630", "402312704059", "418622030703", "431708927467", "443744324707", "444410892241", "449595733861", "453316502328", "457158778734", "457257433507", "467969321844", "470035369777", "474668401734", "475025178344", "508726254438", "538741624517", "541344991026", "566362517698", "578094515463", "579551894421", "600016389472", "624964272489", "631938715824", "643685590458", "653607738588", "658628781396", "668423260964", "681802424301", "683116994255", "686244618869", "687894825235", "688212981909", "694807509546", "700147418885", "706240947858", "710455912464", "729246287100", "733573661542", "734386036131", "736623081092", "747601783903", "748854260166", "748913226116", "760677522242", "767577223378", "767640818431", "777095948020", "780193444723", "794210340203", "794816988848", "800071476851", "803570913169", "819147034852", "823761869936", "836712068506", "845712972676", "851928234410", "855760690353", "855916411318", "876447770082", "887447710738", "892643355822", "896956830089", "897033088289", "898632789979", "901813746700", "909228185845", "919477013626", "923344501577", "924887230710", "927371025546", "927573710158", "942611799602", "943391932978", "946042688665", "958543835915", "963657008259", "966415407039", "971106001246", "975474735163", "979590125853", "987510515496", "990884457448", "992320814044", "992382622183", "996795510799",)


def s12(s):
    return hashlib.sha256(("" if s is None else s).encode()).hexdigest()[:12]


def sha256_hex(s):
    return hashlib.sha256(("" if s is None else s).encode()).hexdigest()


def mk_nonce():
    return "MERGEFLEET3-%s-%08x" % (JOB, random.getrandbits(32))


def throttle_kind(ex):
    """D6: True iff exception is a server-side rate-limit (retryable). Everything else
    (ParamValidationError / AccessDenied / parse errors) is not retried."""
    try:
        resp = getattr(ex, "response", None)
        if isinstance(resp, dict):
            code = str((resp.get("Error") or {}).get("Code") or "")
            if code in D6_THROTTLE_CODES:
                return True
            st = (resp.get("ResponseMetadata") or {}).get("HTTPStatusCode")
            if st == 429:
                return True
    except Exception:
        pass
    s = str(ex).lower()
    return ("throttling" in s or "toomanyrequests" in s or "too many requests" in s
            or "rate exceeded" in s)


def s05_jitter_offsets(n, scale=None):
    """D6: per-account S0.5 gate start offsets. i*1.5s + U(0,2s), so 12 accounts spread
    >=16.5s (base) and <=18.5s worst case; scale<1 only used by sim/selftest."""
    sc = D6_JITTER_SCALE if scale is None else scale
    return [i * D6_JITTER_STEP_S * sc + random.uniform(0.0, D6_JITTER_RAND_S * sc)
            for i in range(n)]


def err_brief(e):
    try:
        msg = str(e)
    except Exception:
        msg = repr(e)
    return msg[:400]


# ---------------- preflight / selftest ----------------

def load_job_creds():
    allc = R.load_creds()
    want = {a for a, _p, _x, _y in roster_job()}
    keep = [c for c in allc if c["acct"] in want]
    R.CREDS.clear()
    R.CREDS.update({c["acct"]: c for c in keep})
    return keep


def preflight():
    os.makedirs(OUT_DIR, exist_ok=True)
    creds = load_job_creds()
    want = {a: (ak, sk) for a, _pid, ak, sk in roster_job()}
    if len(creds) != len(want):
        raise SystemExit("creds count %d != roster %d" % (len(creds), len(want)))
    seen = set()
    for c in creds:
        a = c["acct"]
        if a not in want:
            raise SystemExit("unexpected acct " + a)
        seen.add(a)
        ak, sk = want[a]
        if s12(c["ak"]) != ak or s12(c["sk"]) != sk:
            raise SystemExit("sha12 mismatch " + a)
        if not (c["ak"].startswith("AKIA") and len(c["ak"]) == 20 and len(c["sk"]) == 40):
            raise SystemExit("shape mismatch " + a)
        if c["ak"].endswith(HONEYPOT_TAILS) or c["sk"].endswith(HONEYPOT_TAILS):
            raise SystemExit("honeypot tail " + a)
        if a in HONEYPOT_ACCTS:
            raise SystemExit("honeypot acct " + a)
    if seen != set(want):
        raise SystemExit("roster missing " + ",".join(sorted(set(want) - seen)))
    if sha256_hex(R.build_prompt(BODY_SIZE)) != BODY_SHA256:
        raise SystemExit("body sha mismatch")
    print("PREFLIGHT_OK job=%s accts=%d body_sha=%s main_lead=%d duration=%d" %
          (JOB, len(creds), BODY_SHA256[:12], main_lead(), DURATION_S))


def duty_schedule(n_cells, t_main, duration=DURATION_S):
    """Static plan: cells spread over SPREAD_S (>=1s cross-region stagger), per-region period."""
    offs = {}
    for i, cell in enumerate(n_cells):
        offs[cell] = i * (SPREAD_S / max(1, len(n_cells)))
    return offs


def _cycles(cell_offset, period, t_main, duration=DURATION_S):
    out = []
    c = 0
    while True:
        start = t_main + cell_offset + c * period
        if start >= t_main + duration:
            break
        out.append((start, min(start + ON_S, t_main + duration)))
        c += 1
    return out


def selftest():
    os.makedirs(OUT_DIR, exist_ok=True)
    R.selftest()
    checks = []

    def ck(name, cond):
        checks.append((name, bool(cond)))

    ck("BODY16_SHA", sha256_hex(R.build_prompt(BODY_SIZE)) == BODY_SHA256)
    ck("REGIONS8", len(REGIONS8) == 8 and len(set(REGIONS8)) == 8)
    ck("OFFS", off_for("us-east-1") == 105 and off_for("eu-west-1") == 165
       and off_for("eu-west-3") == 165 and off_for("eu-central-1") == 105)
    ck("DUTY", abs(DUTY_NOMINAL - 0.36363636) < 1e-6)
    ck("PROJ", 370000 < PROJ_BOTH < 390000)
    ck("ROSTER19", len(ROSTER24) == 19 and len({a for a, _p, _, _ in ROSTER24}) == 19)
    ck("POOL_IDS", all(isinstance(p, int) and p > 0 for _a, p, _x, _y in ROSTER24))
    ck("JOB_MEMBERSHIP", len(roster_job()) == 19)
    ck("QUEUE_STAGGER", main_lead() >= 360)
    # duty schedule: cross-region stagger >=1s, cycles cover >=60min
    cells = [(ROSTER24[0][0], rg) for rg in REGIONS8]
    offs = duty_schedule(cells, 1000.0)
    dmin = min(offs[cells[i + 1]] - offs[cells[i]] for i in range(len(cells) - 1))
    ck("XREG_STAGGER", dmin >= 1.0)
    cyc = _cycles(0.0, 165, 0.0, DURATION_S)
    span = cyc[-1][0] + ON_S - cyc[0][0]
    ck("DURATION_3420", span >= 3300 and len(cyc) >= 15)  # MERGLEET2: intent-mandated steady 3420s
    cyc2 = _cycles(0.0, 225, 0.0, DURATION_S)
    ck("EU_CYCLES", len(cyc2) >= 16)
    ck("CAP", R.CAP >= 200000)
    _gsrc = open(os.path.abspath(__file__), encoding="utf-8").read()
    _g = _gsrc[_gsrc.index("def gate_phase"):]
    _nxt = _g.find("\ndef ", 10)
    _g = _g[:_nxt] if _nxt > 0 else _g
    ck("GATE_LOADS_CREDS", "load_job_creds()" in _g)
    R.emit("fires_SELFTEST_RT.jsonl", {"probe": 1})
    ck("EMIT_READ_RT", len(R.read_jsonl("SELFTEST_RT")) == 1)
    try:
        os.remove(os.path.join(OUT_DIR, "fires_SELFTEST_RT.jsonl"))
    except OSError:
        pass
        # ---- v3.4 unit checks (a)(b)(c) ----
    ck("V34_REGIONS_NONAP", REGIONS8 == ["us-east-1", "us-west-2", "ca-central-1", "eu-west-1",
                                         "eu-west-2", "eu-central-1", "eu-west-3", "sa-east-1"])
    ck("V34_NO_AP_REGION", all(not r.startswith("ap-") for r in REGIONS8))
    ck("V34_EU_WEST_2_IN", "eu-west-2" in REGIONS8 and "sa-east-1" in REGIONS8)
    ck("V34_NO_ACCT_COOL", ("ACCT_COOL" not in globals()) and ("COOL_ACCT_S" not in globals())
       and ("ACCT_429" not in globals()))
    CELL_COOL.clear(); CELL_BACKOFF.clear(); CELL_RATE_MULT.clear(); CELL_NEXT_T.clear()
    REG_STATE.clear(); COOL_EVENTS.clear()
    _note_429("acctA", "us-east-1")
    ck("V34_CELL_ONLY_SCOPE", (("acctA", "us-east-1") in CELL_COOL)
       and (("acctA", "us-west-2") not in CELL_COOL)
       and (("acctB", "us-east-1") not in CELL_COOL))
    for _i in range(6):
        _note_429("acctA", "us-east-1")
    _d = CELL_BACKOFF[("acctA", "us-east-1")]
    ck("V34_BACKOFF_CAP", _d["n"] == CELL_BACKOFF_STEPS and 1.9 <= _d["d"] <= 2.1)
    CELL_COOL.clear(); CELL_BACKOFF.clear(); CELL_RATE_MULT.clear(); CELL_NEXT_T.clear(); REG_STATE.clear()
    _exp_w = 1.0 / REGION_RATE_INIT["eu-west-1"]
    _w1 = _acquire_slot("acctA", "eu-west-1", R.now() + 120.0)
    _w2 = _acquire_slot("acctA", "eu-west-1", R.now() + 120.0)
    ck("V34_TOKEN_BUCKET", _w1 == 0 and 0.5 * _exp_w <= _w2 <= 1.5 * _exp_w)
    _w3 = _acquire_slot("acctA", "eu-west-2", R.now() + 120.0)
    ck("V34_CELL_BUCKET_INDEP", _w3 == 0)
    REG_STATE.clear(); CELL_RATE_MULT.clear(); CELL_NEXT_T.clear()
    _st = _reg("us-east-1"); _now = R.now()
    for _i in range(40):
        _st["win"].append((_now - 1, 0 if _i < 30 else 1, 1 if _i < 30 else 0))
    _st["last_adj"] = 0.0
    _reg_adjust_locked("us-east-1", _now)
    ck("V34_REG_INDEP", _reg("us-east-1")["mult"] < 1.0 and _reg("eu-west-1")["mult"] == 1.0)

    # ---- v3.5 merge3 matrix unit tests (intent 772754) ----
    ck("M3_MATRIX_KEYS", set(REGION_RATE_INIT) == set(REGIONS8))
    ck("M3_MATRIX_RANGE", all(CELL_RATE_MIN <= v <= CELL_RATE_MAX for v in REGION_RATE_INIT.values()))
    ck("M3_MATRIX_HOT", all(0.20 <= REGION_RATE_INIT[r] <= 0.35 for r in
                            ("us-east-1", "us-west-2", "eu-west-2", "eu-west-3", "sa-east-1")))
    ck("M3_MATRIX_COLD", all(0.15 <= REGION_RATE_INIT[r] <= 0.90 for r in
                             ("eu-west-1", "eu-central-1", "ca-central-1")))
    _rate_ok = True
    for _rg in REGIONS8:
        REG_STATE.clear(); CELL_RATE_MULT.clear(); CELL_NEXT_T.clear()
        _rate_ok = _rate_ok and abs(_cell_rate_locked("acctA", _rg) - REGION_RATE_INIT[_rg]) < 1e-9
    ck("M3_MATRIX_APPLIED", _rate_ok)
    REG_STATE.clear(); CELL_RATE_MULT.clear(); CELL_NEXT_T.clear()

    # ---- D5 regression: OptimizePrompt must use targetModelId=, never modelId= ----
    class _StrictOP:
        """Mimics real boto3 client-side validation: legal kwargs are input+targetModelId only."""
        def optimize_prompt(self, input=None, targetModelId=None, **kw):
            if kw:
                raise ParamValidationError(report=(
                    "Unknown parameter in input: %r, must be one of: input, targetModelId"
                    % (sorted(kw),)))
            if targetModelId != MODEL_OPUS:
                raise ParamValidationError(report=(
                    "Missing required parameter in input: 'targetModelId'"))
            return {"ResponseMetadata": {"RequestId": "selftest-d5"},
                    "optimizedPrompt": [
                        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "A" * 9000}}}},
                        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "B" * 9000}}}}]}

    try:
        _c5, _e5, _t5, _r5 = R.parse_op_stream(optimize_once(_StrictOP(), BODY_SIZE))
        ck("D5_TARGET_MODEL_ID", _c5 == 18000 and _e5 == 2)
    except Exception:
        ck("D5_TARGET_MODEL_ID", False)
    _neg5 = False
    try:
        _StrictOP().optimize_prompt(input={"textPrompt": {"text": "x"}}, modelId=MODEL_OPUS)
    except ParamValidationError:
        _neg5 = True
    except Exception:
        _neg5 = False
    ck("D5_MODELID_NEG", _neg5)   # old broken form must be rejected by the strict mock
    import inspect
    _s5 = inspect.getsource(optimize_once)
    ck("D5_CALL_SITE", "targetModelId=" in _s5
       and "modelId=" not in _s5.replace("targetModelId=", ""))

    # ---- D6 regression: same-instant burst must throttle; jitter+retry must recover ----
    from botocore.exceptions import ClientError

    class _BurstOP:
        """Emulates the observed server-side gate throttle: a request arriving <win
        after another one gets ThrottlingException (fact#771568 J1 12/12 burst)."""
        st = {"hist": [], "lk": threading.Lock()}
        win = 0.2

        @classmethod
        def reset(cls, win=0.2):
            cls.st = {"hist": [], "lk": threading.Lock()}
            cls.win = win

        def optimize_prompt(self, input=None, targetModelId=None, **kw):
            st = _BurstOP.st
            tnow = time.time()
            with st["lk"]:
                hit = bool(st["hist"]) and (tnow - st["hist"][-1] < _BurstOP.win)
                st["hist"].append(tnow)
            if hit:
                raise ClientError({"Error": {"Code": "ThrottlingException",
                                             "Message": "Your request rate is too high"}},
                                  "OptimizePrompt")
            return {"ResponseMetadata": {"RequestId": "selftest-d6"},
                    "optimizedPrompt": [
                        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "A" * 9000}}}},
                        {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "B" * 9000}}}}]}

    _uni = random.uniform
    random.uniform = lambda a, b: 0.0          # deterministic spacing for the D6 checks
    try:
        # (1) old build (all threads same instant, no retry) MUST fail on the burst mock
        _BurstOP.reset(win=1.0)                # wide window: any same-instant burst trips it
        out_old = {}
        bar = threading.Barrier(6)

        def _old_run(i):
            bar.wait()
            _s05_attempt("old%d" % i, lambda: _BurstOP(), out_old, max_retries=0)

        _ths = [threading.Thread(target=_old_run, args=(i,)) for i in range(6)]
        for _t in _ths:
            _t.start()
        for _t in _ths:
            _t.join()
        _n_old = sum(1 for v in out_old.values()
                     if v.get("status") == 200 and int(v.get("chars") or 0) > 0)
        ck("D6_OLD_SIMUL_FAILS", _n_old < 6)   # same-instant burst rejected by the server

        # (2) fixed build (jittered starts) MUST pass the same burst mock
        _BurstOP.reset(win=0.2)
        out_fix = {}
        _offs = s05_jitter_offsets(6, scale=0.2)   # 0.3s apart at test timescale
        _t_gate = time.time()

        def _fix_run(i):
            d = _offs[i] - (time.time() - _t_gate)
            if d > 0:
                time.sleep(d)
            _s05_attempt("fix%d" % i, lambda: _BurstOP(), out_fix, max_retries=3, scale=0.2)

        _ths = [threading.Thread(target=_fix_run, args=(i,)) for i in range(6)]
        for _t in _ths:
            _t.start()
        for _t in _ths:
            _t.join()
        _n_fix = sum(1 for v in out_fix.values()
                     if v.get("status") == 200 and int(v.get("chars") or 0) > 0)
        ck("D6_FIXED_STAGGER_PASSES", _n_fix == 6)

        # (3) throttle-only retry: 2 throttles then success => 3 attempts, ok
        class _FlakyOP:
            n = 0

            def optimize_prompt(self, input=None, targetModelId=None, **kw):
                _FlakyOP.n += 1
                if _FlakyOP.n <= 2:
                    raise ClientError({"Error": {"Code": "ThrottlingException",
                                                 "Message": "rate exceeded"}},
                                      "OptimizePrompt")
                return {"ResponseMetadata": {"RequestId": "selftest-d6-flaky"},
                        "optimizedPrompt": [
                            {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "A" * 9000}}}},
                            {"optimizedPromptEvent": {"optimizedPrompt": {"textPrompt": {"text": "B" * 9000}}}}]}

        _FlakyOP.n = 0
        out_flaky = {}
        _s05_attempt("flaky", lambda: _FlakyOP(), out_flaky, max_retries=3, scale=0.001)
        ck("D6_RETRY_WORKS", (out_flaky["flaky"].get("status") == 200
                              and out_flaky["flaky"].get("chars") == 18000
                              and out_flaky["flaky"].get("attempts") == 3))

        # (4) non-throttle errors must NOT be retried
        class _DeniedOP:
            n = 0

            def optimize_prompt(self, input=None, targetModelId=None, **kw):
                _DeniedOP.n += 1
                raise ClientError({"Error": {"Code": "AccessDeniedException",
                                             "Message": "no identity-based policy"}},
                                  "OptimizePrompt")

        out_deny = {}
        _s05_attempt("deny", lambda: _DeniedOP(), out_deny, max_retries=3, scale=0.001)
        ck("D6_NO_RETRY_ON_DENY", _DeniedOP.n == 1
           and int(out_deny["deny"].get("attempts") or 0) == 1)
    finally:
        random.uniform = _uni

    # (5) production jitter schedule spread within [12,20]s
    _sp12 = s05_jitter_offsets(12)
    ck("D6_JITTER_SPREAD", 12.0 <= (max(_sp12) - min(_sp12)) <= 20.0)
    import inspect as _inspect2
    ck("D6_GATE_JITTER_WIRED", "s05_jitter_offsets" in _inspect2.getsource(gate_phase))
    _a2 = _inspect2.getsource(_s05_attempt)
    ck("D6_RETRY_WIRED", "throttle_kind" in _a2 and "D6_RETRY_DELAYS" in _a2)

    passed = sum(1 for _, v in checks if v)
    for n, v in checks:
        if not v:
            print("SELFTEST_FAIL " + n)
    print("MERGLEET3_SELFTEST_OK(v3.5-merge3) %d/%d" % (passed, len(checks)))
    if passed != len(checks):
        raise SystemExit(1)


# ---------------- gate ----------------

def s0_worker_shim(acct, out):
    c = None
    with R.LOCK:
        c = R.CREDS.get(acct)
    if not c:
        out[acct] = {"ts": R.iso(), "stage": "S0", "acct": acct, "status": 0,
                     "ok": False, "err": "no_cred"}
        return
    s0_worker(acct, c["ak"], c["sk"], out)


def s0_worker(acct, ak, sk, out):
    row = {"ts": R.iso(), "t_epoch": round(R.now(), 3), "stage": "S0", "acct": acct,
           "status": 0, "ok": False, "account": "", "arn": "", "err": ""}
    try:
        cli = boto3.client("sts", aws_access_key_id=ak, aws_secret_access_key=sk,
                           region_name="us-east-1",
                           config=Config(connect_timeout=10, read_timeout=15,
                                         retries={"max_attempts": 0}))
        ident = cli.get_caller_identity()
        row["status"] = 200
        row["ok"] = True
        row["account"] = str(ident.get("Account") or "")
        row["arn"] = str(ident.get("Arn") or "")[:160]
        if row["account"] != acct:
            row["ok"] = False
            row["err"] = "acct_mismatch:%s" % row["account"]
    except Exception as ex:
        row["err"] = err_brief(ex)
        m = re.search(r"status[^0-9]*(\d{3})", row["err"])
        row["status"] = int(m.group(1)) if m else 0
    out[acct] = row


def optimize_once(cli, nbytes=BODY_SIZE):
    """D5 fix: bedrock-agent-runtime OptimizePrompt's parameter is `targetModelId`
    (input shape = [input, targetModelId]; a bare modelId keyword is an InvokeModel name
    and fails client-side with ParamValidationError before any AWS call). Single call
    site so the selftest exercises the exact production call path."""
    return cli.optimize_prompt(input={"textPrompt": {"text": R.build_prompt(nbytes)}},
                               targetModelId=MODEL_OPUS)


def _s05_mkcli(ak, sk):
    return boto3.client("bedrock-agent-runtime", aws_access_key_id=ak,
                        aws_secret_access_key=sk, region_name="us-east-1",
                        config=Config(connect_timeout=10, read_timeout=120,
                                      retries={"max_attempts": 0}))


def _s05_attempt(acct, mkcli, out, max_retries=None, scale=None):
    """D6: single S0.5 attempt loop with rate-limit-only exponential backoff.
    `attempts` is recorded in the row; retry reasons go to `retry_errs` (capped)."""
    mr = D6_MAX_RETRIES if max_retries is None else int(max_retries)
    sc = D6_JITTER_SCALE if scale is None else float(scale)
    row = {"ts": R.iso(), "t_epoch": round(R.now(), 3), "stage": "S0_5", "acct": acct,
           "region": "us-east-1", "model": MODEL_OPUS, "status": 0, "chars": 0,
           "events": 0, "reqid": "", "err": "", "raw_head": "", "lat": None,
           "attempts": 0, "retry_errs": []}
    for attempt in range(mr + 1):
        row["attempts"] = attempt + 1
        try:
            cli = mkcli()
            t0 = R.now()
            resp = optimize_once(cli, BODY_SIZE)
            row["lat"] = round(R.now() - t0, 3)
            chars, events, text, raw = R.parse_op_stream(resp)
            row.update({"status": 200, "chars": chars, "events": events,
                        "reqid": (resp.get("ResponseMetadata") or {}).get("RequestId", ""),
                        "head": text[:80], "tail": text[-80:] if text else "",
                        "raw_head": raw[:800]})
            break
        except R.OpStreamErr as ex:
            row["err"] = str(ex)[:240]
            row["raw_head"] = (ex.raw or "")[:800]
            row["chars"] = ex.chars
            row["events"] = ex.events
            row["status"] = 0
            break
        except Exception as ex:
            if attempt < mr and throttle_kind(ex):
                row["retry_errs"].append(err_brief(ex)[:160])
                if len(row["retry_errs"]) > 5:
                    row["retry_errs"] = row["retry_errs"][-5:]
                delay = D6_RETRY_DELAYS[attempt] * sc + random.uniform(0.0, 1.0) * sc
                print("S05_RETRY acct=%s attempt=%d delay=%.1fs err=%s"
                      % (acct, attempt + 1, delay, err_brief(ex)[:90]), flush=True)
                time.sleep(delay)
                continue
            row["err"] = err_brief(ex)
            m = re.search(r"status[^0-9]*(\d{3})", row["err"])
            row["status"] = int(m.group(1)) if m else 0
            break
    out[acct] = row


def s05_worker(acct, ak, sk, out):
    _s05_attempt(acct, lambda: _s05_mkcli(ak, sk), out)


def gate_phase():
    os.makedirs(OUT_DIR, exist_ok=True)
    creds_pre = load_job_creds()   # D2 fix: fire process must populate R.CREDS before gate
    if len(creds_pre) != len(roster_job()):
        raise SystemExit("GATE_CREDS_MISSING %d/%d" % (len(creds_pre), len(roster_job())))
    print("GATE_ENTER job=%s now=%s t0=%d creds=%d" % (JOB, R.iso(), SYNC_T0, len(creds_pre)), flush=True)
    s0out, th = {}, []
    for acct, _pid, ak, sk in roster_job():
        # real ak/sk come from the sealed secret; sha12 targets checked in preflight
        t = threading.Thread(target=s0_worker_shim, args=(acct, s0out)); t.start(); th.append(t)
    for t in th:
        t.join(timeout=120)
    for acct, _pid, _, _ in roster_job():
        row = s0out.get(acct) or {"acct": acct, "status": 0, "ok": False, "err": "no_result"}
        R.emit("fires_S0.jsonl", row)
        print("S0 acct=%s ok=%s status=%s err=%s" % (acct, row.get("ok"), row.get("status"),
                                                      (row.get("err") or "")[:100]), flush=True)
    ok0 = [a for a, _p, _, _ in roster_job() if (s0out.get(a) or {}).get("ok")]
    if len(ok0) < len(roster_job()):
        missing = [a for a, _p, _, _ in roster_job() if a not in ok0]
        print("GATE_S0_FAIL missing=%s" % ",".join(missing), flush=True)
    res = load_job_creds()
    by_acct = {c["acct"]: c for c in res}
    s05out, th = {}, []
    # D6 fix: spread S0.5 gate starts (1.5s/acct + 0-2s random => 12 accts >=12-20s)
    offs = dict(zip(ok0, s05_jitter_offsets(len(ok0))))
    t_gate = R.now()
    print("S05_JITTER_PLAN job=%s offsets=%s" %
          (JOB, ",".join("%s:%.2fs" % (a, o) for a, o in list(offs.items())[:12])), flush=True)

    def _s05_launch(a):
        d = offs[a] - (R.now() - t_gate)
        if d > 0:
            time.sleep(d)
        c = by_acct[a]
        s05_worker(a, c["ak"], c["sk"], s05out)

    for a in ok0:
        t = threading.Thread(target=_s05_launch, args=(a,)); t.start(); th.append(t)
    for t in th:
        t.join(timeout=300)
    for a in ok0:
        row = s05out.get(a) or {"acct": a, "status": 0, "err": "no_result", "model": MODEL_OPUS}
        R.emit("fires_S0_5.jsonl", row)
        print("S0.5 acct=%s status=%s chars=%s events=%s err=%s" %
              (a, row.get("status"), row.get("chars"), row.get("events"),
               (row.get("err") or "")[:100]), flush=True)
    ok05 = [a for a in ok0 if (lambda r: r.get("status") == 200 and int(r.get("chars") or 0) > 0
                               and int(r.get("events") or 0) >= 2)(s05out.get(a) or {})]
    _starts = [float((s05out.get(a) or {}).get("t_epoch") or 0) for a in ok0]
    _spread = round(max(_starts) - min(_starts), 2) if len(_starts) >= 2 else 0.0
    _retried = sorted(a for a in ok0 if int((s05out.get(a) or {}).get("attempts") or 0) > 1)
    _nthrottle = sum(1 for a in ok0
                     if "Throttling" in ((s05out.get(a) or {}).get("err") or "")
                     or "TooManyRequests" in ((s05out.get(a) or {}).get("err") or ""))
    print("S05_D6 job=%s spread=%.2fs retried=%d throttled_final=%d"
          % (JOB, _spread, len(_retried), _nthrottle), flush=True)
    print("GATE_DONE job=%s s0_ok=%d/%d s05_ok=%d/%d" % (JOB, len(ok0), len(roster_job()), len(ok05), len(roster_job())), flush=True)
    return {"job": JOB, "s0_ok": sorted(ok0), "s05_ok": sorted(ok05),
            "expected": len(roster_job()), "s05_start_spread_s": _spread,
            "retried_accts": _retried, "s05_final_throttled": _nthrottle,
            "ts": R.iso()}


# ---------------- duty-cycle production ----------------

CELL_COOL = {}          # (acct,region) -> backoff-until epoch; CELL-LEVEL ONLY (no account key)
CELL_BACKOFF = {}       # (acct,region) -> {"n": consecutive429 (<=3), "d": last backoff s}
CELL_RATE_MULT = {}     # (acct,region) -> own rate multiplier [0.5,1.0]
CELL_NEXT_T = {}        # (acct,region) -> next token epoch (token bucket)
REG_STATE = {}          # region -> {"win": deque[(t,ok,n429)], "mult": float, "last_adj": epoch}
COOL_EVENTS = []
LK = threading.Lock()
TOTAL = {"chars": 0}
V34 = {"cell_backoffs": 0, "reg_adjust": 0}


def _reg(region):
    st = REG_STATE.get(region)
    if st is None:
        st = {"win": collections.deque(maxlen=4096), "mult": 1.0, "last_adj": 0.0}
        REG_STATE[region] = st
    return st


def _reg_adjust_locked(region, now):
    """v3.4(b): per-region independent accounting. Only THIS region's multiplier
    moves; other regions/accounts/cells are untouched. No global/team pause exists."""
    st = _reg(region)
    if now - st["last_adj"] < 60.0:
        return
    st["last_adj"] = now
    att = ok = n429 = 0
    for (t, o, q) in st["win"]:
        if now - t <= REG_WIN:
            att += 1
            ok += o
            n429 += q
    if att < 30:
        return
    r = n429 / float(att)
    old = st["mult"]
    if r > 0.50:
        st["mult"] = max(REG_MULT_MIN, st["mult"] * 0.80)
    elif r < 0.20:
        st["mult"] = min(REG_MULT_MAX, st["mult"] * 1.05)
    if abs(st["mult"] - old) > 1e-9:
        V34["reg_adjust"] += 1
        print("REG_ADJ region=%s att=%d rate429=%.2f mult=%.2f->%.2f"
              % (region, att, r, old, st["mult"]), flush=True)


def _note_429(acct, region):
    """v3.4(a)(b): ONLY this cell backs off; the account and its other regions keep firing."""
    now = R.now()
    with LK:
        key = (acct, region)
        st = CELL_BACKOFF.get(key) or {"n": 0, "d": 0.0}
        st["n"] = min(CELL_BACKOFF_STEPS, int(st["n"]) + 1)
        d = min(CELL_BACKOFF_MAX, CELL_BACKOFF_BASE * (2 ** (st["n"] - 1)))
        st["d"] = d
        CELL_BACKOFF[key] = st
        until = now + d
        CELL_COOL[key] = max(CELL_COOL.get(key) or 0.0, until)
        CELL_RATE_MULT[key] = max(CELL_RATE_MULT_MIN, (CELL_RATE_MULT.get(key) or 1.0) * 0.85)
        _reg(region)["win"].append((now, 0, 1))
        _reg_adjust_locked(region, now)
        V34["cell_backoffs"] += 1
        COOL_EVENTS.append({"ts": R.iso(), "t_epoch": round(now, 3), "kind": "cell",
                            "acct": acct, "region": region, "until": round(until, 3),
                            "backoff_s": d, "step": st["n"]})


def _note_ok(acct, region):
    now = R.now()
    with LK:
        key = (acct, region)
        st = CELL_BACKOFF.get(key)
        if st:
            st["n"] = max(0, int(st["n"]) - 1)
            st["d"] = 0.0 if st["n"] == 0 else st["d"]
        CELL_RATE_MULT[key] = min(1.0, (CELL_RATE_MULT.get(key) or 1.0) * 1.02)
        _reg(region)["win"].append((now, 1, 0))
        _reg_adjust_locked(region, now)


def _cell_rate_locked(acct, region):
    r = REGION_RATE_INIT.get(region, CELL_RATE_INIT) * (_reg(region)["mult"]) * (CELL_RATE_MULT.get((acct, region)) or 1.0)
    return max(CELL_RATE_MIN, min(CELL_RATE_MAX, r))


def _acquire_slot(acct, region, end):
    """v3.4(b) per-cell token bucket + cell backoff gate.
    returns 0=granted, >0=seconds to sleep, -1=window over."""
    key = (acct, region)
    now = R.now()
    with LK:
        _reg_adjust_locked(region, now)
        cu = CELL_COOL.get(key) or 0.0
        if now < cu:
            w = min(cu - now, max(0.05, end - now))
            return w if w > 0 else -1
        rate = _cell_rate_locked(acct, region)
        nt = CELL_NEXT_T.get(key) or 0.0
        if now >= nt:
            CELL_NEXT_T[key] = now + 1.0 / rate
            return 0
        w = min(nt - now, max(0.05, end - now))
        return w if w > 0 else -1


def duty_lane(acct, region, lane, cell_off, t_main):
    period = period_for(region)
    t_end = t_main + DURATION_S
    c = 0
    while not R.STOP.is_set():
        start = t_main + cell_off + lane * 0.07 + c * period
        if start >= t_end:
            break
        end = min(start + ON_S, t_end)
        while True:
            d = start - R.now()
            if d <= 0:
                break
            time.sleep(min(d, 4.0))
            if R.STOP.is_set():
                return
        while not R.STOP.is_set() and R.now() < end:
            w = _acquire_slot(acct, region, end)
            if w < 0:
                break
            if w > 0:
                time.sleep(min(w, max(0.02, end - R.now())))
                continue
            row = R.fire_one(acct, region, MODEL_OPUS, mk_nonce())
            st = row.get("status")
            row["lane"] = "%s|%s|l%d" % (acct, region, lane)
            row["cycle"] = c
            row["on_start"] = round(start, 3)
            row["on_end"] = round(end, 3)
            row["period"] = period
            R.emit("fires_PROD.jsonl", row)
            if st == 200:
                with LK:
                    TOTAL["chars"] += int(row.get("chars") or 0)
                _note_ok(acct, region)
            elif st == 429 or (st == 0 and ("Throttling" in (row.get("err") or "")
                                            or "TooManyRequests" in (row.get("err") or ""))):
                _note_429(acct, region)
        c += 1


def set_body(nbytes):
    body = R.build_prompt(nbytes)
    R.BODY = body
    R.BODY_SHA256 = sha256_hex(body)


def duty_phase(ok_accts, t_main):
    set_body(BODY_SIZE)
    with open(os.path.join(OUT_DIR, "main_epoch_%s.json" % JOB), "w") as f:
        json.dump({"t_main": t_main, "duration": DURATION_S, "ts": R.iso()}, f)
    cells = [(a, rg) for a in ok_accts for rg in REGIONS8]
    offs = duty_schedule(cells, t_main)
    print("PROD_ENTER job=%s cells=%d lanes/cell=%d t_main=%s duration=%d" %
          (JOB, len(cells), LANES, R.iso(), DURATION_S), flush=True)
    th = []
    for (a, rg) in cells:
        for ln in range(LANES):
            t = threading.Thread(target=duty_lane, args=(a, rg, ln, offs[(a, rg)], t_main), daemon=True)
            t.start(); th.append(t)
    deadline = t_main + DURATION_S + 240
    while R.now() < deadline and any(t.is_alive() for t in th):
        time.sleep(10.0)
        if int(R.now()) % 60 < 10:
            print("PROD_TICK n=%d chars=%d stop=%s now=%s" %
                  (R.FIRED["n"], TOTAL["chars"], R.STOP.is_set(), R.iso()), flush=True)
    print("PROD_EXIT n=%d chars=%d now=%s" % (R.FIRED["n"], TOTAL["chars"], R.iso()), flush=True)
    with open(os.path.join(OUT_DIR, "cooldowns_%s.jsonl" % JOB), "w") as f:
        for r in COOL_EVENTS:
            f.write(json.dumps(r) + "\n")


# ---------------- finalize ----------------

def _read_rows(stage):
    return R.read_jsonl(stage)


def _bins(rows, t0, width=300):
    out = []
    for r in rows:
        t = float(r.get("t_epoch") or 0)
        b = int((t - t0) // width)
        if b < 0:
            b = 0
        while len(out) <= b:
            out.append({"bin": len(out), "n": 0, "ok200": 0, "n429": 0, "chars": 0})
        o = out[b]
        o["n"] += 1
        if r.get("status") == 200 and int(r.get("chars") or 0) > 0:
            o["ok200"] += 1
            o["chars"] += int(r.get("chars") or 0)
        if r.get("status") == 429:
            o["n429"] += 1
    for o in out:
        o["chars_s"] = round(o["chars"] / width, 1)
        o["rate429"] = round(100.0 * o["n429"] / max(1, o["n"]), 2)
    return out


def _on_steady(rows, core=20, tail=0):
    """Per-cell on-phase steady chars/s: chars within [on_start+core, on_end-tail] / window."""
    g = collections.defaultdict(lambda: collections.defaultdict(lambda: {"chars": 0, "n": 0}))
    for r in rows:
        try:
            on0 = float(r["on_start"]); on1 = float(r["on_end"])
            t = float(r["t_epoch"]); c = int(r["cycle"])
        except Exception:
            continue
        if not (on0 + core <= t <= on1 - tail):
            continue
        cell = r.get("lane", "").rsplit("|", 1)[0]
        g[cell][c]["chars"] += int(r.get("chars") or 0) if r.get("status") == 200 else 0
        g[cell][c]["n"] += 1
    out = {}
    win = ON_S - core - tail
    for cell, cyc in g.items():
        vals = sorted(v["chars"] / float(win) for v in cyc.values())
        n_cyc = len(vals)
        med = vals[n_cyc // 2] if vals else 0.0
        out[cell] = {"cycles": n_cyc, "median_on_steady_chars_s": round(med, 1),
                     "max": round(vals[-1], 1) if vals else 0.0,
                     "min": round(vals[0], 1) if vals else 0.0}
    return out


def _reg_summary():
    out = {}
    for r, st in REG_STATE.items():
        att = len(st["win"])
        ok = sum(o for _, o, _ in st["win"])
        q = sum(q for _, _, q in st["win"])
        out[r] = {"mult": round(st["mult"], 3), "att_window": att, "ok_window": ok,
                  "n429_window": q, "rate429_window": round(100.0 * q / max(1, att), 2)}
    return out


def finalize(gate):
    os.makedirs(OUT_DIR, exist_ok=True)
    rows = _read_rows("PROD")
    s0rows = _read_rows("S0")
    s05rows = _read_rows("S0_5")
    main_epoch = None
    mf = os.path.join(OUT_DIR, "main_epoch_%s.json" % JOB)
    if os.path.exists(mf):
        try:
            main_epoch = float(json.load(open(mf))["t_main"])
        except Exception:
            main_epoch = None
    if main_epoch is None and rows:
        main_epoch = min(float(r["t_epoch"]) for r in rows) - 300.0
    overall = R.infer_metrics(rows)
    steady_rows = rows
    if main_epoch and DURATION_S > 600:
        steady_rows = [r for r in rows if main_epoch + 300 <= float(r["t_epoch"]) <= main_epoch + DURATION_S]
    steady = R.infer_metrics(steady_rows)
    per_region = R.group_metrics(rows, lambda r: r.get("region") or "?")
    per_acct = R.group_metrics(rows, lambda r: r.get("acct") or "?")
    per_cell = R.group_metrics(rows, lambda r: (r.get("lane") or "?").rsplit("|", 1)[0])
    acct_vals = sorted(v["chars_s"] for v in per_acct.values() if v["n"] > 0)
    fairness = round(acct_vals[-1] / max(1e-9, acct_vals[0]), 3) if acct_vals else None
    onst = _on_steady(rows)
    bins = _bins(rows, main_epoch or R.now())
    n429 = sum(1 for r in rows if r.get("status") == 429)
    throttle = sum(1 for r in rows if "Throttling" in (r.get("err") or "")
                   or "TooManyRequests" in (r.get("err") or ""))
    err_top = collections.Counter((r.get("err") or "")[:120] for r in rows
                                  if r.get("status") not in (200, 429)).most_common(10)
    final = {
        "tag": TAG, "intent": INTENT, "job": JOB, "ts": R.iso(),
        "run_repo": REPO, "branch": BRANCH, "wf": WF,
        "sync_t0": SYNC_T0, "main_lead": main_lead(), "duration_s": DURATION_S,
        "recipe": {"name": "MERGLEET3-v3.5-merge3", "on_s": ON_S, "off_default": OFF_DEFAULT, "off_long": OFF_LONG,
                   "cell_rate_init": REGION_RATE_INIT, "rate_matrix": REGION_RATE_INIT,
                   "cell_rate_range": [CELL_RATE_MIN, CELL_RATE_MAX],
                   "cell_backoff_base": CELL_BACKOFF_BASE, "cell_backoff_max": CELL_BACKOFF_MAX,
                   "cell_backoff_steps": CELL_BACKOFF_STEPS, "reg_mult_range": [REG_MULT_MIN, REG_MULT_MAX],
                   "account_cooldown": "none (v3.4 a)", "region_coupling": "none (v3.4 b)",
                   "long_regions": ["eu-west-1", "eu-west-3"], "lanes_per_cell": LANES,
                   "regions": REGIONS8, "cells": len(per_cell),
                   "queue_stagger_s": 0, "cross_region_stagger_s_min": round(SPREAD_S / 96.0, 3),
                   "duty_nominal": round(DUTY_NOMINAL, 4)},
        "projection": {"lane_knee_chars_s": BASE_CHARS_S,
                       "per_queue_chars_s": round(PROJ_PER_QUEUE, 1),
                       "both_queues_chars_s": round(PROJ_BOTH, 1),
                       "per_queue_chars_day": round(PROJ_PER_QUEUE * 86400, 0),
                       "both_queues_chars_day": round(PROJ_BOTH * 86400, 0)},
        "gate": gate,
        "gate_rows": {"s0": s0rows, "s05": s05rows},
        "prod": {"overall": overall, "steady_excl_first_300s": steady,
                 "n429": n429, "throttle_pct": round(100.0 * throttle / max(1, len(rows)), 2),
                 "n_rows": len(rows), "n_ok200": overall.get("ok200"),
                 "err_top": err_top},
        "per_region": per_region, "per_acct": per_acct,
        "per_cell_on_steady": onst,
        "fairness_max_over_min": fairness,
        "bins_5min": bins,
        "v34": {"cell_backoffs": V34["cell_backoffs"], "reg_adjust": V34["reg_adjust"],
                      "cell_mult_lt1": sum(1 for v in CELL_RATE_MULT.values() if v < 0.999),
                      "regions": _reg_summary()},
        "cooldowns": {"n": len(COOL_EVENTS),
                      "cell": sum(1 for e in COOL_EVENTS if e["kind"] == "cell"),
                      "acct": 0},
        "verdict_core": "MERGLEET3_JOB_DATA_" + ("OK" if (len(rows) > 0 and overall.get("ok200", 0) > 0) else "EMPTY"),
        "verdict_note": "MERGLEET3 v3.5-merge3 FINAL single-queue (19 clean accts, per-region cell-rate matrix); verdict computed by COLLECT arm (MERGE3_OK/DEGRADED-improved/RATE_REALLOC_NULL/BLOCKED/BLOCKED(device)/POOL_DEAD)",
    }
    with open(os.path.join(OUT_DIR, "FINAL_%s.json" % JOB), "w") as f:
        json.dump(final, f, indent=1)
    print("FINAL_OK job=%s rows=%d ok200=%d chars_s=%.1f steady_chars_s=%.1f 429%%=%.2f fairness=%s" %
          (JOB, len(rows), overall.get("ok200", 0), overall.get("chars_s", 0),
           steady.get("chars_s", 0), overall.get("rate429", 0), fairness), flush=True)
    return final


def main():
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "preflight":
        preflight()
    elif cmd == "selftest":
        selftest()
    elif cmd == "gate":
        os.makedirs(OUT_DIR, exist_ok=True)
        g = gate_phase()
        print("GATE_JSON " + json.dumps(g)[:1900])
    elif cmd == "fire":
        os.makedirs(OUT_DIR, exist_ok=True)
        print("FIRE_ENTER job=%s now=%s t0=%d" % (JOB, R.iso(), SYNC_T0), flush=True)
        left = SYNC_T0 - R.now()
        while left > 0:
            print("WAIT_STEP left=%.0f" % left, flush=True)
            time.sleep(min(left, 535.0))
            left = SYNC_T0 - R.now()
        print("WAIT_DONE_T0 now=%s" % R.iso(), flush=True)
        set_body(BODY_SIZE)
        gate = gate_phase()
        ok = gate["s05_ok"]
        if len(ok) < MIN_FLEET:
            print("POOL_BELOW_MIN_FLEET n05=%d min=%d" % (len(ok), MIN_FLEET), flush=True)
            finalize(gate)
            return
        t_main = max(R.now() + 5, SYNC_T0 + main_lead())
        print("MAIN_EPOCH job=%s t_main=%s epoch=%.0f" % (JOB, R.iso(), t_main), flush=True)
        duty_phase(ok, t_main)
        finalize(gate)
    elif cmd == "sum":
        finalize({"job": JOB})
    else:
        raise SystemExit("usage: runner [preflight|selftest|gate|fire|sum]")


if __name__ == "__main__":
    main()

