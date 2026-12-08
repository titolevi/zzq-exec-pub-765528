#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""B2-OP-CHARSVAR-1 (intent 786829): OP single-shot output chars variance / 32K class matrix.

All AWS calls happen inside this GitHub Actions runner only.
Design:
  per account job (4 jobs, one account each):
    mA : body A (lorem 16K, sha256 8119a90a...) x opus-5-5 x 8 regions x 1 shot
    mB : body B (capacity-probe 16K, historical 32K source) x opus-5-5 x 4 regions x 1 shot
    rep: cells with first-fire chars>=25000 or 0<chars<=2000 get +2 repeats (cap 8 fires/job)
    fable control: body B fable-5-2 x {us-east-1, sa-east-1, max-chars region} (dedupe)
    floor (idx 0): body A opus us-east-1 with 256/1024/4096-char inputs (3 shots)
    cap2 (if stable 32K cell 3/3): 2 concurrent barrier in that cell; idx0 additionally
        1 cross-account recheck with creds[1] in the same cell (same body/model/region)
  hard caps: <=100 AWS fires incl STS across arm, wall <=55 min per job, response <=8KB.
"""
import concurrent.futures, hashlib, json, os, secrets, statistics, sys, time, traceback
import boto3, botocore
from botocore.config import Config

TAG = "OPCHARS"
MODEL_OP = "anthropic.claude-opus-5-5"
MODEL_F = "anthropic.claude-fable-5-2"
BODY_SIZE = 16000
A_SHA = "8119a90a5e84492e4f13fe81f4454cc05b5ea2752b3c6c622a021273351eeb44"
REGIONS8 = ["us-east-1", "us-west-2", "eu-west-1", "eu-central-1",
            "eu-west-2", "eu-west-3", "ca-central-1", "sa-east-1"]
REGIONS_B4 = ["us-east-1", "eu-west-2", "eu-west-3", "sa-east-1"]  # historical 32K cells (i786302)
REPEAT_BUDGET = int(os.environ.get("OPCHARS_REPEAT_CAP", "8"))
DEADLINE_S = int(os.environ.get("OPCHARS_DEADLINE_S", "3300"))
CFG = Config(connect_timeout=12, read_timeout=180, retries={"max_attempts": 0})
STREAM_EXC = ("accessDeniedException", "validationException", "throttlingException",
              "internalServerException", "badGatewayException", "dependencyFailedException")


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def build_body_a(size=BODY_SIZE):
    instr = ('Optimize the following text. Keep every line, preserve meaning, and return '
             'the optimized text only. Task marker ZZQOPBILLAMP2. ')
    unit = ('lorem ipsum dolor sit amet consectetur adipiscing elit sed do eiusmod tempor '
            'incididunt ut labore et dolore magna aliqua. ')
    need = size - len(instr)
    return instr + (unit * (need // len(unit) + 1))[:need]


def build_body_b(size=BODY_SIZE):
    unit = ("Amazon Bedrock OptimizePrompt capacity probe dataset line: the quick brown fox "
            "jumps over the lazy dog while the platform measures sustained prompt optimization "
            "throughput under multi-region concurrency. ")
    out, n, i = [], 0, 0
    while n < size:
        ln = "%05d %s" % (i, unit)
        out.append(ln)
        n += len(ln) + 1
        i += 1
    return "\n".join(out)[:size]


BODY_A = build_body_a()
BODY_B = build_body_b()
assert len(BODY_A) == BODY_SIZE and hashlib.sha256(BODY_A.encode()).hexdigest() == A_SHA, "BODY_A_SHA_MISMATCH"
assert len(BODY_B) == BODY_SIZE, "BODY_B_LEN"
MARK = "OPCHARS-786829"


def extract_text(resp):
    """Consume the OptimizePrompt EventStream (OptimizedPromptStream)."""
    out = {"text": "", "analysis": "", "events": 0, "via": "", "err": ""}
    try:
        stream = (resp or {}).get("optimizedPrompt")
    except Exception:
        stream = None
    if stream is None:
        out["err"] = "NO_STREAM"
        return out
    pieces, vias, an = [], set(), []
    try:
        for ev in stream:
            out["events"] += 1
            if not isinstance(ev, dict):
                continue
            ev2 = ev.get("optimizedPromptEvent")
            if isinstance(ev2, dict):
                tp = ((ev2.get("optimizedPrompt") or {}).get("textPrompt") or {})
                t = tp.get("text")
                if isinstance(t, str) and t:
                    pieces.append(t)
                    vias.add("optimizedPrompt.textPrompt")
                continue
            anev = ev.get("analyzePromptEvent")
            if isinstance(anev, dict):
                m = anev.get("message")
                if isinstance(m, str) and m:
                    an.append(m)
                    vias.add("analyzePrompt")
                continue
            for k in STREAM_EXC:
                if k in ev:
                    out["err"] = "%s:%s" % (k, str(ev[k])[:200])
                    break
            if out["err"]:
                break
    except botocore.exceptions.ClientError as e:
        em = e.response.get("Error", {}) or {}
        out["err"] = "%s:%s" % (em.get("Code") or "ClientError",
                                str(em.get("Message") or "")[:200])
    except Exception as e:
        out["err"] = "%s:%s" % (type(e).__name__, str(e)[:200])
    out["text"] = "".join(pieces)
    out["analysis"] = "".join(an)[:2000]
    out["via"] = ",".join(sorted(vias))[:120]
    return out


class Runner:
    def __init__(self):
        self.idx = int(os.environ.get("OPCHARS_IDX", "0"))
        self.creds = json.loads(os.environ["OPCHARS_KEYS"])["creds"]
        want = str(os.environ.get("OPCHARS_ACCT", "")).strip()
        picked = [c for c in self.creds if want and str(c["acct"]) == want]
        if not picked and want:
            raise SystemExit("ACCT_NOT_IN_SEALED %s" % want)
        self.me = picked[0] if picked else self.creds[self.idx]
        self.out = os.environ.get("OPCHARS_OUT", "out_opchars_786829_J%02d" % self.idx)
        os.makedirs(self.out, exist_ok=True)
        self.fh = open(os.path.join(self.out, "fires.jsonl"), "a")
        self.fires = []
        self.t0 = time.time()
        self.deadline = self.t0 + DEADLINE_S
        self.spent = 0
        self.sts = {}
        self.samples = []
        self._sample_keys = set()

    def left(self):
        return self.deadline - time.time()

    def rec(self, d):
        d.setdefault("ts", now())
        self.fh.write(json.dumps(d, ensure_ascii=False) + "\n")
        self.fh.flush()
        self.fires.append(d)
        return d

    def sts_check(self):
        c = self.me
        d = {"phase": "sts", "acct": c["acct"], "http": None, "ok": False, "arn": "", "code": "", "msg": ""}
        try:
            cli = boto3.client("sts", aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"],
                               region_name="us-east-1", config=CFG)
            r = cli.get_caller_identity()
            d["http"] = 200
            d["ok"] = True
            d["arn"] = r.get("Arn", "")
            d["match"] = bool(d["arn"]) and str(d["arn"].split(":")[4]).strip() == str(c["acct"]).strip()
        except Exception as e:
            d["code"] = type(e).__name__
            d["msg"] = str(e)[:180]
        self.spent += 1
        self.sts = d
        self.rec(d)
        return d

    def fire(self, region, model, body, phase, body_tag, creds=None, extra=None):
        """One optimize_prompt shot. Returns fire dict."""
        c = creds or self.me
        d = {"phase": phase, "body": body_tag, "acct": c["acct"], "region": region,
             "model": model, "http": None, "ok": False, "valid": False, "chars": 0,
             "events": 0, "analysis_len": 0, "marker": False, "via": None,
             "code": "", "msg": "", "lat_ms": 0, "len_in": len(body)}
        if extra:
            d.update(extra)
        if self.spent >= 100 or self.left() < 60:
            d["code"] = "BUDGET_STOP"
            return self.rec(d)
        payload = body + "\nMARKER " + MARK + "\n"
        t = time.time()
        attempt = 0
        while True:
            attempt += 1
            try:
                s = boto3.Session(aws_access_key_id=c["ak"], aws_secret_access_key=c["sk"], region_name=region)
                cli = s.client("bedrock-agent-runtime", config=CFG)
                resp = cli.optimize_prompt(input={"textPrompt": {"text": payload}}, targetModelId=model)
                break
            except botocore.exceptions.ClientError as e:
                em = e.response.get("Error", {})
                d["code"] = em.get("Code", "")
                d["msg"] = (em.get("Message", "") or "")[:180]
                d["http"] = e.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                if attempt == 1 and (d["code"] == "ThrottlingException" or d["http"] == 429):
                    time.sleep(5)
                    continue
                d["lat_ms"] = int((time.time() - t) * 1000)
                self.spent += 1
                return self.rec(d)
            except Exception as e:
                d["code"] = type(e).__name__
                d["msg"] = str(e)[:180]
                d["lat_ms"] = int((time.time() - t) * 1000)
                self.spent += 1
                return self.rec(d)
        ex = extract_text(resp)
        d["http"] = resp.get("ResponseMetadata", {}).get("HTTPStatusCode")
        d["chars"] = len(ex["text"])
        d["via"] = ex["via"]
        d["events"] = ex["events"]
        d["analysis_len"] = len(ex["analysis"])
        if ex["err"]:
            d["code"] = "STREAM_" + ex["err"].split(":", 1)[0]
            d["msg"] = ex["err"][:180]
        else:
            d["ok"] = d["http"] == 200
            d["valid"] = bool(d["ok"] and d["chars"] > 0)
        d["marker"] = bool(ex["text"].find(MARK) >= 0)
        d["lat_ms"] = int((time.time() - t) * 1000)
        if attempt > 1:
            d["retried"] = attempt - 1
        self.spent += 1
        self._maybe_sample(d, ex["text"])
        return self.rec(d)

    def _maybe_sample(self, d, text):
        c = d["chars"]
        if c <= 0:
            return
        cls = "32K" if c >= 25000 else ("16K" if c >= 2500 else "tiny")
        key = (d["phase"].split("_")[0], d["body"], d["model"], cls)
        if key in self._sample_keys or len(self.samples) >= 8:
            return
        self._sample_keys.add(key)
        bodyline = text.lower().count("lorem ipsum") if d["body"].startswith("A") else text.count("00000 ")
        s = {"phase": d["phase"], "body": d["body"], "model": d["model"], "region": d["region"],
             "chars": c, "cls": cls, "marker_count": text.count(MARK),
             "bodyline_count": bodyline, "head": text[:240], "tail": text[-120:]}
        self.samples.append(s)
        d["sample"] = {"len": c, "cls": cls, "marker_count": s["marker_count"],
                       "bodyline_count": bodyline, "head": text[:200], "tail": text[-100:]}

    # ---------------- phases ----------------
    def phase_matrix(self):
        for rg in REGIONS8:
            if self.left() < 120:
                break
            self.fire(rg, MODEL_OP, BODY_A, "mA_opus", "A")
            time.sleep(1.2)
        for rg in REGIONS_B4:
            if self.left() < 120:
                break
            self.fire(rg, MODEL_OP, BODY_B, "mB_opus", "B")
            time.sleep(1.2)

    def phase_repeats(self):
        firsts = {}
        for d in self.fires:
            if d.get("phase") in ("mA_opus", "mB_opus") and d.get("valid"):
                firsts[(d["body"], d["model"], d["region"])] = d
        cand = [(k, d) for k, d in firsts.items()
                if d["chars"] >= 25000 or (0 < d["chars"] <= 2000)]
        cand.sort(key=lambda kv: (0 if kv[1]["chars"] >= 25000 else 1,
                                  -kv[1]["chars"] if kv[1]["chars"] >= 25000 else kv[1]["chars"]))
        used = 0
        for (bt, model, rg), d in cand:
            for j in range(2):
                if used >= REPEAT_BUDGET or self.left() < 90:
                    break
                self.fire(rg, model, BODY_A if bt == "A" else BODY_B, "rep_" + d["phase"], bt)
                used += 1
                time.sleep(1.2)
        return used

    def phase_fable(self):
        opus = [d for d in self.fires if d.get("phase") in ("mA_opus", "mB_opus") and d.get("valid")]
        maxr = None
        if opus:
            best = max(opus, key=lambda d: d["chars"])
            maxr = best["region"]
        regs = ["us-east-1", "sa-east-1"] + ([maxr] if maxr else [])
        seen = set()
        for rg in regs:
            if rg in seen:
                continue
            seen.add(rg)
            if self.left() < 90:
                break
            self.fire(rg, MODEL_F, BODY_B, "fableB", "B")
            time.sleep(1.2)

    def phase_floor(self):
        if self.idx != 0:
            return 0
        n = 0
        for sz in (256, 1024, 4096):
            if self.left() < 90:
                break
            self.fire("us-east-1", MODEL_OP, build_body_a(sz), "floor_%d" % sz, "A_floor%d" % sz)
            n += 1
            time.sleep(1.2)
        return n

    def stable_cells(self, cls, thresh):
        g = {}
        for d in self.fires:
            if d.get("phase") in ("mA_opus", "mB_opus") or d.get("phase", "").startswith("rep_"):
                if d.get("valid"):
                    g.setdefault((d["body"], d["model"], d["region"]), []).append(d["chars"])
        out = []
        for k, v in g.items():
            if len(v) >= 3 and all((x >= thresh) if cls == "32K" else (x <= thresh) for x in v):
                out.append({"cell": k, "chars": v})
        return out

    def phase_cap2(self, stable32):
        if not stable32:
            return
        s = sorted(stable32, key=lambda c: -min(c["chars"]))[0]
        bt, model, rg = s["cell"]
        body = BODY_A if bt == "A" else BODY_B
        with concurrent.futures.ThreadPoolExecutor(2) as ex:
            futs = [ex.submit(self.fire, rg, model, body, "cap2", bt) for _ in range(2)]
            for f in futs:
                try:
                    f.result()
                except Exception:
                    pass
        # idx0 cross-account recheck in the same cell
        if self.idx == 0 and len(self.creds) > 1:
            other = self.creds[(self.idx + 1) % len(self.creds)]
            self.fire(rg, model, body, "xacct", bt, creds=other)
        self.stable_cell_used = s


def agg(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return {}
    return {"n": len(vals), "min": min(vals), "max": max(vals),
            "med": int(statistics.median(vals)), "mean": round(statistics.mean(vals), 1)}


def main():
    r = Runner()
    print(json.dumps({"tag": TAG, "idx": r.idx, "acct": r.me["acct"], "t0": now(),
                      "A_sha_ok": True, "lenA": len(BODY_A), "lenB": len(BODY_B)}))
    r.sts_check()
    if not r.sts.get("match"):
        print("STS_MISMATCH -> abort", json.dumps(r.sts))
    else:
        r.phase_matrix()
        nrep = r.phase_repeats()
        r.phase_fable()
        nfloor = r.phase_floor()
        stable32 = r.stable_cells("32K", 25000)
        stable_tiny = r.stable_cells("tiny", 2000)
        r.phase_cap2(stable32)
        print("REPEATS", nrep, "FLOOR", nfloor,
              "STABLE32", len(stable32), "STABLE_TINY", len(stable_tiny))
    f = r.fires
    opfires = [d for d in f if d.get("phase") not in ("sts", "cap2", "xacct")]
    cells = {}
    for d in f:
        if d.get("phase") in ("sts",):
            continue
        if d.get("valid"):
            cells.setdefault((d["body"], d["model"], d["region"]), []).append(d["chars"])
    summary = {
        "tag": TAG, "idx": r.idx, "acct": r.me["acct"], "wall_s": round(time.time() - r.t0, 1),
        "spent_aws_calls": r.spent, "sts": r.sts,
        "n_fires": len([x for x in f if x.get("phase") != "sts"]),
        "n200": len([x for x in f if x.get("http") == 200]),
        "n429": len([x for x in f if x.get("http") == 429 or x.get("code") == "ThrottlingException"]),
        "n_valid": len([x for x in f if x.get("valid")]),
        "cells": {("%s|%s|%s" % k): v for k, v in sorted(cells.items())},
        "stable32": r.stable_cells("32K", 25000),
        "stable_tiny": r.stable_cells("tiny", 2000),
        "samples": r.samples,
        "per_phase": {},
        "floor": [{"len_in": d.get("len_in"), "chars": d["chars"], "http": d.get("http")}
                  for d in f if d.get("phase", "").startswith("floor_")],
        "cap2": [{"chars": d["chars"], "http": d.get("http"), "region": d["region"]}
                 for d in f if d.get("phase") == "cap2"],
        "xacct": [{"acct": d["acct"], "chars": d["chars"], "http": d.get("http"), "region": d["region"]}
                  for d in f if d.get("phase") == "xacct"],
        "body_compare": {},
    }
    for ph in sorted(set(d["phase"] for d in f if d.get("phase") != "sts")):
        rs = [d for d in f if d.get("phase") == ph]
        summary["per_phase"][ph] = {"n": len(rs),
                                    "n200": len([x for x in rs if x.get("http") == 200]),
                                    **agg([x["chars"] for x in rs if x.get("valid")])}
    for bt, nm in (("A", "bodyA_opus"), ("B", "bodyB_opus")):
        vs = [d["chars"] for d in f if d.get("body") == bt and d.get("model") == MODEL_OP
              and d.get("phase") in ("mA_opus", "mB_opus") and d.get("valid")]
        summary["body_compare"][nm] = agg(vs)
        if vs:
            summary["body_compare"][nm]["p32"] = round(sum(1 for x in vs if x >= 25000) / len(vs), 3)
    vs = [d["chars"] for d in f if d.get("model") == MODEL_F and d.get("valid")]
    summary["body_compare"]["fable_bodyB"] = agg(vs)
    if vs:
        summary["body_compare"]["fable_bodyB"]["p32"] = round(sum(1 for x in vs if x >= 25000) / len(vs), 3)
    with open(os.path.join(r.out, "summary.json"), "w") as fh:
        json.dump(summary, fh, ensure_ascii=False, indent=1)
    print(json.dumps({k: summary[k] for k in ("idx", "acct", "wall_s", "spent_aws_calls",
                                              "n_fires", "n200", "n429", "n_valid",
                                              "body_compare", "floor")}, ensure_ascii=False))


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
