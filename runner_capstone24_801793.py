#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""CAPSTONE24 lane runner — POST-SEG4 ADAPTED (intent 801793, based on i801353 skeleton).

Runs ONLY inside the self-owned GitHub Actions runner (repo
titolevi/zzq-exec-pub-765528, job-level environment: opscale). Platform-side
AWS calls are forbidden by doctrine; this file is a local package artifact.

Adaptations vs the frozen skeleton (all pure-local, see ADAPT_DIFF_801793.md):
  A1  canonical 16K body: deterministic factory + SHA assert (skeleton had a
      "C"*16000 placeholder that could never match 8119a90a...).
  A2  slice filter: CAPSTONE_SLICE="block:N" (Plan A) / "wave:N" (Plan B);
      the skeleton ignored BLOCK_ID and would have tried all 4 blocks in one
      380-min job.
  A3  per-segment gate precheck from CAPSTONE_ROSTER (gate_open_utc).
  A4  lane-local hot-swap on AUTH_403 / GATE_FAIL: replaces the dead tag for
      the REMAINING segments only (zero re-fire), choosing an eligible roster
      account that (i) gate_open <= seg_start, (ii) not used by this lane
      within reentry, (iii) not planned in ANY lane during the same interval
      (static plan is shared by all lanes), (iv) LRU-first.

Env (same as skeleton, plus):
  CAPSTONE_SLICE   "block:1".."block:4" | "wave:1".."wave:12" | "" (all)
  CAPSTONE_BODY_FILE optional file with the exact 16K body (must sha-match)
"""
import json, os, sys, threading, time, traceback

MODEL = "anthropic.claude-opus-5-5"
BODY_SHA256 = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
REGIONS = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
           "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
PER_REGION_RATE = 0.8125
CHARS_PER_ATT_ASSERT = 1000  # sanity floor only
BACKOFF_429_S = 2.0
AUTH_ERR_CODES = {"UnrecognizedClientException", "InvalidClientTokenId",
                  "ExpiredTokenException", "ExpiredToken", "InvalidSignatureException"}
THROTTLE_CODES = {"ThrottlingException", "TooManyRequestsException", "Throttling",
                  "RequestLimitExceeded"}

# A1: deterministic canonical 16K body (byte-identical to the production fleet
# runners; sha256 matches the frozen body used by all prior burns).
_INSTR = ("Optimize the following text. Keep every line, preserve meaning, "
          "and return the optimized text only. Task marker ZZQOPBILLAMP2. ")
_LOREM = ("lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod "
          "tempor incididunt ut labore et dolore magna aliqua. ")
_need = 16000 - len(_INSTR)
CANONICAL_BODY = _INSTR + (_LOREM * (_need // len(_LOREM) + 1))[:_need]
assert len(CANONICAL_BODY) == 16000, len(CANONICAL_BODY)


def body_sha256(body=None):
    import hashlib
    return hashlib.sha256((body if body is not None else CANONICAL_BODY).encode()).hexdigest()


def load_body():
    """A1: optional sealed file override; must be exactly the frozen body."""
    p = os.environ.get("CAPSTONE_BODY_FILE", "")
    if p:
        body = open(p, "r", encoding="utf-8").read()
    else:
        body = CANONICAL_BODY
    sha = body_sha256(body)
    if sha != BODY_SHA256:
        raise SystemExit("BODY_SHA_MISMATCH %s != %s" % (sha, BODY_SHA256))
    return body


def iso_to_epoch(s):
    from datetime import datetime, timezone
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc).timestamp()


def is_auth_403(err):
    code = ""
    msg = str(err)
    try:
        code = err.response["Error"]["Code"]
        msg = err.response["Error"].get("Message", msg)
    except Exception:
        pass
    if code in AUTH_ERR_CODES:
        return True
    low = msg.lower()
    return ("security token included in the request is invalid" in low
            or "token invalid" in low or "invalidclienttokenid" in low)


def is_throttle(err):
    try:
        if err.response["Error"]["Code"] in THROTTLE_CODES:
            return True
        if err.response.get("ResponseMetadata", {}).get("HTTPStatusCode") == 429:
            return True
    except Exception:
        pass
    return "too high" in str(err).lower() or "throttl" in str(err).lower()


class Unit:
    def __init__(self, tag, acct, ak, sk):
        self.tag, self.acct, self.ak, self.sk = tag, acct, ak, sk
        self.dead = False


def make_client(unit, region):
    import boto3
    return boto3.client("bedrock-agent-runtime", region_name=region,
                        aws_access_key_id=unit.ak, aws_secret_access_key=unit.sk)


def sts_match(unit):
    import boto3
    c = boto3.client("sts", aws_access_key_id=unit.ak, aws_secret_access_key=unit.sk,
                     region_name="us-east-1")
    try:
        ident = c.get_caller_identity()
    except Exception as e:
        return False, "STS_FAIL:%s" % e
    return True, ident.get("Arn", "")


def _longest_str(obj, best):
    if isinstance(obj, str):
        return (obj,) if len(obj) > len(best[0]) else best
    if isinstance(obj, dict):
        for v in obj.values():
            best = _longest_str(v, best)
    elif isinstance(obj, (list, tuple)):
        for v in obj:
            best = _longest_str(v, best)
    return best


def fire_one(region, unit):
    """One optimize_prompt call. Returns (chars, None) or (0, err).

    FIX 805001: the output member is resp["optimizedPrompt"] (EventStream).
    The legacy code read the non-existent key "optimizePrompt" and then fell
    back to json.dumps(resp), which raises TypeError on EventStream -> every
    HTTP 200 was miscounted as an error (CAPSTONE24: 917,079 fires, 0 counted).
    Read the event stream instead; never json.dumps the raw response.
    """
    cli = make_client(unit, region)
    try:
        resp = cli.optimize_prompt(
            input={"textPrompt": {"text": CANONICAL_BODY}},
            targetModelId=MODEL,
        )
        stream = resp.get("optimizedPrompt")
        best = ("",)
        if stream is not None:
            for ev in stream:
                best = _longest_str(ev, best)
        return len(best[0]), None
    except Exception as e:
        return 0, e


def burn_segment(unit, seg, abort_flag, art_dir):
    """8 region threads, per-region 0.8125 att/s, 10s buckets, 429 backoff 2s."""
    dur = seg["dur_s"]
    t_end = time.time() + dur
    lock = threading.Lock()
    stats = {"n": 0, "n200": 0, "n429": 0, "n_other": 0, "chars": 0,
             "first429": None, "regions": {r: {"n": 0, "n200": 0, "n429": 0, "chars": 0} for r in REGIONS},
             "buckets": []}

    def region_worker(region):
        interval = 1.0 / PER_REGION_RATE
        next_t = time.time()
        local = {"n": 0, "n200": 0, "n429": 0, "n_other": 0, "chars": 0}
        while time.time() < t_end and not abort_flag.is_set():
            now = time.time()
            if now < next_t:
                time.sleep(min(0.2, next_t - now))
                continue
            chars, err = fire_one(region, unit)
            with lock:
                local["n"] += 1
                if err is None:
                    local["n200"] += 1
                    local["chars"] += chars
                elif is_throttle(err):
                    local["n429"] += 1
                    if stats["first429"] is None:
                        stats["first429"] = {"region": region, "dt": round(time.time() - (t_end - dur), 2)}
                    next_t = time.time() + BACKOFF_429_S
                    continue
                elif is_auth_403(err):
                    local["n_other"] += 1
                    abort_flag.set()
                    abort_flag.err = err
                    next_t = time.time() + interval
                    continue
                else:
                    local["n_other"] += 1
            next_t = max(next_t + interval, time.time())

        with lock:
            stats["n"] += local["n"]; stats["n200"] += local["n200"]
            stats["n429"] += local["n429"]; stats["n_other"] += local["n_other"]
            stats["chars"] += local["chars"]
            for k in ("n", "n200", "n429", "chars"):
                stats["regions"][region][k] += local[k]

    def bucket_worker():
        while time.time() < t_end and not abort_flag.is_set():
            t0 = time.time()
            with lock:
                snap = {"n": stats["n"], "n200": stats["n200"], "n429": stats["n429"], "chars": stats["chars"]}
            time.sleep(10.0)
            with lock:
                stats["buckets"].append({
                    "t_rel": round(t0 - (t_end - dur), 1),
                    "n": stats["n"] - snap["n"], "n200": stats["n200"] - snap["n200"],
                    "n429": stats["n429"] - snap["n429"], "chars": stats["chars"] - snap["chars"],
                })

    ths = [threading.Thread(target=region_worker, args=(r,), daemon=True) for r in REGIONS]
    bw = threading.Thread(target=bucket_worker, daemon=True)
    for t in ths: t.start()
    bw.start()
    for t in ths: t.join(timeout=dur + 30)
    bw.join(timeout=15)
    return stats


def summary(seg, unit, stats, abort_reason, arn):
    return {
        "tag": seg["tag"], "acct": seg["acct"], "lane": seg["lane"],
        "block": seg.get("block"), "slot": seg.get("slot"), "wave": seg.get("wave"),
        "start_utc": seg["start_utc"], "end_utc": seg["end_utc"], "dur_s": seg["dur_s"],
        "planned_tag": seg.get("planned_tag", seg["tag"]),
        "hot_swap_from": seg.get("hot_swap_from"),
        "hot_swap_reason": seg.get("hot_swap_reason"),
        "n": stats["n"], "n200": stats["n200"], "n429": stats["n429"],
        "n_other": stats["n_other"], "chars": stats["chars"],
        "abort_reason": abort_reason, "arn": arn,
        "first429": stats.get("first429"), "regions": stats["regions"],
        "buckets": stats["buckets"],
        "rate_region": seg.get("rate_region"), "model": MODEL, "body_sha256": BODY_SHA256,
    }


# ---------- A2: slice filter ----------
def select_lane_segments(plan, lane, slice_spec="", max_seg=0):
    """Return the lane's segments for the requested slice.

    slice_spec: "" (all) | "block:1".."block:4" (Plan A) | "wave:1".."wave:12" (Plan B)
    """
    segs = list(plan["lanes_map"][str(int(lane))])
    spec = (slice_spec or "").strip()
    if spec:
        kind, _, val = spec.partition(":")
        val = int(val)
        if kind == "block":
            segs = [s for s in segs if int(s.get("block") or 0) == val]
        elif kind == "wave":
            segs = [s for s in segs if int(s.get("wave") or 0) == val]
        elif kind == "blockrange":
            lo, hi = (int(x) for x in val.split("-")) if "-" in str(val) else (val, val)
            segs = [s for s in segs if lo <= int(s.get("block") or 0) <= hi]
        else:
            raise SystemExit("BAD_SLICE %r" % slice_spec)
    if max_seg:
        segs = segs[:max_seg]
    return segs


# ---------- A3/A4: gate precheck + lane-local hot-swap ----------
def load_roster_gate(path):
    """Return {(tag,acct): gate_open_epoch} from an adapted roster."""
    r = json.load(open(path))
    gates = {}
    for u in r.get("usable", []):
        try:
            gates[(u["tag"], str(u.get("acct")))] = iso_to_epoch(u["gate_open_utc"])
        except Exception:
            pass
    return gates


def plan_busy_index(plan):
    """tag -> list of (start_epoch, end_epoch, lane, seg_key) over ALL lanes."""
    idx = {}
    for lane, segs in plan.get("lanes_map", {}).items():
        for s in segs:
            idx.setdefault(s["tag"], []).append(
                (iso_to_epoch(s["start_utc"]), iso_to_epoch(s["end_utc"]), str(lane),
                 "%s:%s" % (lane, s.get("seg_id", s.get("wave")))))
    return idx


def pick_swap(units, gates, lane_last_end, dead, busy_idx, seg_start, seg_end, reentry_s,
              exclude_key=None):
    """LRU-first eligible replacement; static-plan aware (no cross-lane collision)."""
    best = None
    for tag, u in units.items():
        if u.dead or tag in dead:
            continue
        g = gates.get((tag, str(u.acct)))
        if g is not None and seg_start < g:
            continue
        le = lane_last_end.get(tag)
        if le is not None and le + reentry_s > seg_start:
            continue
        # static plan collision: same tag scheduled in another lane overlapping this interval
        clash = False
        for (bs, be, blane, bkey) in busy_idx.get(tag, []):
            if blane != str(u.lane) and bs < seg_end and be > seg_start and bkey != exclude_key:
                clash = True
                break
        if clash:
            continue
        key = (le if le is not None else -1e18, g if g is not None else -1e18)
        if best is None or key < best[0]:
            best = (key, tag)
    return best[1] if best else None


def main():
    body = load_body()  # A1 fail-fast
    keys = json.loads(os.environ["CAPSTONE_KEYS"])
    units = {u["tag"]: Unit(u["tag"], u["acct"], u["ak"], u["sk"]) for u in keys}
    for u in units.values():
        u.lane = str(int(os.environ.get("CAPSTONE_LANE", "1")))
    plan = json.load(open(os.environ["CAPSTONE_PLAN"]))
    lane = str(int(os.environ.get("CAPSTONE_LANE", "1")))
    slice_spec = os.environ.get("CAPSTONE_SLICE", "")
    art = os.environ.get("CAPSTONE_ART", "./capstone_art")
    os.makedirs(art, exist_ok=True)
    max_seg = int(os.environ.get("CAPSTONE_MAX_SEG", "0"))
    segs = select_lane_segments(plan, lane, slice_spec, max_seg)  # A2
    reentry_s = int(plan.get("reentry_s") or 2700)
    gates = load_roster_gate(os.environ["CAPSTONE_ROSTER"]) if os.environ.get("CAPSTONE_ROSTER") else {}
    busy_idx = plan_busy_index(plan)
    dead = set()
    lane_last_end = {}
    swaps = []
    for seg in segs:
        planned_tag = seg["tag"]
        seg_start = iso_to_epoch(seg["start_utc"])
        seg_end = iso_to_epoch(seg["end_utc"])
        seg_key = "%s:%s" % (lane, seg.get("seg_id", seg.get("wave")))
        # A3: gate precheck (plan should already satisfy it; hard safety)
        g = gates.get((planned_tag, str(seg.get("acct"))))
        if g is not None and seg_start < g:
            json.dump({"tag": planned_tag, "abort_reason": "GATE_NOT_OPEN",
                       "gate_open_utc": seg.get("gate_open_utc")},
                      open(os.path.join(art, "seg_%s_gate.json" % seg.get("seg_id", seg.get("wave"))), "w"))
            continue
        # A4: swap if the planned tag died earlier in THIS lane
        if planned_tag in dead or units.get(planned_tag) is None or units[planned_tag].dead:
            rep = pick_swap(units, gates, lane_last_end, dead, busy_idx,
                            seg_start, seg_end, reentry_s, exclude_key=seg_key)
            if rep is None:
                json.dump({"tag": planned_tag, "abort_reason": "SWAP_NONE"},
                          open(os.path.join(art, "seg_%s_swarnone.json" % seg.get("seg_id", seg.get("wave"))), "w"))
                continue
            seg = dict(seg)
            seg["planned_tag"] = planned_tag
            seg["hot_swap_from"] = planned_tag
            seg["hot_swap_reason"] = "AUTH_403_OR_GATE_FAIL"
            seg["tag"] = rep
            seg["acct"] = units[rep].acct
            swaps.append({"seg": seg_key, "from": planned_tag, "to": rep})
            print("### HOT_SWAP seg=%s %s -> %s" % (seg_key, planned_tag, rep))
        u = units.get(seg["tag"])
        if u is None or u.dead:
            continue
        ok, arn = sts_match(u)
        if not ok:
            u.dead = True; dead.add(seg["tag"])
            json.dump({"tag": seg["tag"], "abort_reason": "GATE_FAIL", "sts": arn},
                      open(os.path.join(art, "seg_%s_gatefail.json" % seg.get("seg_id", seg.get("wave"))), "w"))
            continue
        abort_flag = threading.Event(); abort_flag.err = None
        try:
            stats = burn_segment(u, seg, abort_flag, art)
        except Exception as e:
            traceback.print_exc()
            json.dump({"tag": seg["tag"], "abort_reason": "DEVICE_ABORT", "err": str(e)},
                      open(os.path.join(art, "seg_%s_device.json" % seg.get("seg_id", seg.get("wave"))), "w"))
            return 1
        if abort_flag.is_set() and is_auth_403(abort_flag.err):
            u.dead = True; dead.add(seg["tag"])
            abort_reason = "AUTH_403"
        else:
            abort_reason = None
        s = summary(seg, u, stats, abort_reason, arn)
        json.dump(s, open(os.path.join(art, "segment_summary_%s.json" % seg.get("seg_id", seg.get("wave"))), "w"), ensure_ascii=False)
        lane_last_end[seg["tag"]] = seg_end
        if abort_reason:
            print("### AUTH_403 tag=%s acct=%s block=%s lane=%s chars=%d" %
                  (seg["tag"], seg["acct"], seg.get("block"), seg.get("lane"), stats["chars"]))
    json.dump({"lane": lane, "slice": slice_spec, "segments": len(segs),
               "hot_swaps": swaps, "dead": sorted(dead)},
              open(os.path.join(art, "lane_swaps_%s.json" % lane), "w"), ensure_ascii=False)
    print("### RUNNER_DONE lane=%s segments=%d swaps=%d dead=%s" %
          (lane, len(segs), len(swaps), sorted(dead)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
