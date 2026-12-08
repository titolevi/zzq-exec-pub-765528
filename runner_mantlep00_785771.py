#!/usr/bin/env python3
# B2-MANTLE-MKT-P00-1 runner (intent 785771).
# Question: on a REAL P00 account (483411789967, dual-face RT+mantle 200), does the
# Bedrock model-agreement / marketplace plane (GetFoundationModelAvailability /
# ListFoundationModelAgreementOffers / CreateFoundationModelAgreement) allow a
# subscription write, and does it unlock fable-5 (new model line) on the mantle plane?
# Also: capture the full Marketplace offer terms (trial/free clauses, duration, quota).
# ALL AWS calls run inside this GitHub Actions runner. Zero platform-side AWS.
import concurrent.futures as cf
import json
import os
import sys
import time
import traceback
import urllib.error
import urllib.request

REGION = "us-east-1"
OPUS = "anthropic.claude-opus-5-5"
FABLE5 = "anthropic.claude-fable-5"
FABLE52 = "anthropic.claude-fable-5-2"
CTRL = "deepseek.v3.1"
MANTLE_MSG = "https://bedrock-mantle.us-east-1.api.aws/anthropic/v1/messages"
MANTLE_CAT = "https://bedrock-mantle.us-east-1.api.aws/v1/models"

MAX_SHOTS = 60          # intent hard cap
DEADLINE = 2300         # intent wall <=40min
CAP_EXTRA = 12          # capacity ladder only when a fable-5 200 appears

SHOTS = 0
FIRES = []
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
T0 = time.time()


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def shot_budget(cap=MAX_SHOTS):
    global SHOTS
    if SHOTS >= cap:
        raise RuntimeError("SHOT_BUDGET_EXHAUSTED %d/%d" % (SHOTS, cap))
    if time.time() - T0 > DEADLINE:
        raise RuntimeError("WALL_DEADLINE")


def rec(kind, **kw):
    r = {"t": now(), "kind": kind, "shot": SHOTS}
    r.update(kw)
    FIRES.append(r)
    return r


def trunc(v, n=8000):
    s = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False, default=str)
    return s if len(s) <= n else s[:n] + "...[TRUNC]"


def http(method, url, headers=None, body=None, timeout=30):
    h = dict(headers or {})
    data = None
    if body is not None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        h.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=h, method=method)
    t = time.time()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            b = r.read(65536).decode("utf-8", "replace")
            return r.status, b, round(time.time() - t, 3)
    except urllib.error.HTTPError as e:
        b = e.read(65536).decode("utf-8", "replace") if e.fp else ""
        return e.code, b, round(time.time() - t, 3)


def jget(s):
    try:
        return json.loads(s)
    except Exception:
        return None


def boto_err(e):
    if hasattr(e, "response"):
        er = e.response.get("Error", {}) or {}
        return {"code": er.get("Code"), "message": (er.get("Message") or "")[:1500],
                "http": (e.response.get("ResponseMetadata") or {}).get("HTTPStatusCode")}
    return {"code": type(e).__name__, "message": str(e)[:600], "http": None}


def parse_op_resp(r):
    chars = 0
    via = None
    try:
        for ev in r.get("optimizedPrompt", []) or []:
            d = ev.get("textPrompt") or {}
            s = d.get("text") or ""
            if s:
                chars += len(s)
                via = "textPrompt"
    except Exception:
        pass
    return chars, via


def flatten(d, prefix="", out=None):
    if out is None:
        out = []
    if isinstance(d, dict):
        for k, v in d.items():
            flatten(v, (prefix + "." + k) if prefix else str(k), out)
    elif isinstance(d, list):
        for i, v in enumerate(d):
            flatten(v, "%s[%d]" % (prefix, i), out)
    else:
        out.append((prefix, "" if d is None else str(d)))
    return out


TERM_KEYS = ("trial", "free", "usage", "amount", "price", "duration", "period",
             "quan", "unit", "rate", "currency", "expir", "term", "discount",
             "billing", "commit")


def extract_terms(term_details):
    """Flatten termDetails and keep trial/free/pricing-relevant lines + full raw."""
    if not term_details:
        return {"lines": [], "raw_len": 0, "raw_8k": None, "raw": None}
    raw = json.dumps(term_details, ensure_ascii=False, default=str)
    try:
        flat = flatten(term_details)
    except Exception:
        flat = []
    lines = []
    for p, v in flat:
        low = p.lower()
        if any(k in low for k in TERM_KEYS) or any(k in v.lower() for k in ("trial", "free", "usd", "per ", "month", "day")):
            lines.append("%s = %s" % (p, v[:600]))
    return {"lines": lines[:120], "raw_len": len(raw),
            "raw_8k": raw[:8000] + ("...[TRUNC]" if len(raw) > 8000 else ""),
            "raw": term_details}


def mantle_probe(bearer, mid, nonce, max_tokens=16):
    code, txt, lat = http("POST", MANTLE_MSG,
                          headers={"Authorization": "Bearer " + bearer},
                          body={"anthropic_version": "bedrock-2023-05-31",
                                "model": mid, "max_tokens": max_tokens,
                                "messages": [{"role": "user",
                                              "content": "Reply with exactly: " + nonce}]})
    j = jget(txt)
    text = ""
    if j:
        for blk in ((j.get("content") or [])):
            if blk.get("type") == "text":
                text += blk.get("text") or ""
    cls = "other"
    if code == 200 and nonce in text:
        cls = "200_nonce"
    elif code == 200:
        cls = "200_text"
    elif code == 403 and "aws-marketplace" in ((j or {}).get("error", {}).get("type") or ""):
        cls = "403_marketplace"
    elif code == 403:
        cls = "403_permission"
    elif code == 400:
        cls = "400_validation"
    return {"http": code, "class": cls, "text": text[:300], "lat": lat,
            "err": trunc((j or {}).get("error") or txt, 700)}


def main():
    global SHOTS
    os.makedirs(OUT, exist_ok=True)
    import boto3
    from botocore.config import Config
    from botocore.credentials import Credentials
    try:
        from aws_bedrock_token_generator import BedrockTokenGenerator
    except Exception:
        BedrockTokenGenerator = None

    sp = os.path.join(HERE, "sealed", "MANTLEP00_KEYS.json")
    if os.path.exists(sp):
        creds = json.load(open(sp))["creds"]
        print("### sealed_from_file creds=%d" % len(creds))
    else:
        payload = os.environ.get("MANTLEP00_KEYS")
        if not payload:
            sys.exit("sealed missing and env secret absent")
        creds = json.loads(payload)["creds"]
        print("### sealed_from_env creds=%d" % len(creds))

    cfg = Config(retries={"max_attempts": 2, "mode": "standard"},
                 connect_timeout=10, read_timeout=30)
    summary = {"utc_start": now(), "region": REGION, "accounts": [],
               "fable_live": None, "tag": "MANTLEP00"}
    created_agreements = []
    terms_files = []

    for c in creds:
        st = {"acct": c["acct"], "kp_id": c["kp_id"], "ak_sha12": c["ak_sha12"],
              "sk_sha12": c["sk_sha12"], "sts": None, "op": None, "mint": None,
              "catalog": None, "avail": {}, "offers": {}, "writes": [],
              "mantle": {}, "capacity": None, "errors": []}
        kw = dict(region_name=REGION, aws_access_key_id=c["ak"],
                  aws_secret_access_key=c["sk"], config=cfg)
        bearer = None
        try:
            # a) STS exact match
            sts = boto3.client("sts", **kw)
            shot_budget()
            ident = sts.get_caller_identity()
            SHOTS += 1
            got = ident.get("Account")
            rec("sts", acct=c["acct"], account=got, arn=ident.get("Arn"))
            st["sts"] = {"account": got, "match": got == c["acct"], "arn": ident.get("Arn")}
            if got != c["acct"]:
                st["errors"].append("STS_ACCOUNT_MISMATCH")
                summary["accounts"].append(st)
                continue

            # b) OP baseline (expected AccessDeniedException for 483, record raw)
            ar = boto3.client("bedrock-agent-runtime", **kw)
            body16k = ("MANTLEP00-%s " % c["ak_sha12"]) + ("The quick brown fox jumps over the lazy dog. " * 300)[:16000]
            try:
                shot_budget()
                r = ar.optimize_prompt(input={"textPrompt": {"text": body16k}},
                                       targetModelId=OPUS)
                SHOTS += 1
                chars, via = parse_op_resp(r)
                st["op"] = {"http": 200, "chars": chars, "via": via,
                            "op200": chars > 0 and via == "textPrompt"}
                rec("op", acct=c["acct"], chars=chars, via=via)
            except Exception as e:
                SHOTS += 1
                st["op"] = {"error": boto_err(e)}
                rec("op", acct=c["acct"], err=boto_err(e))

            # c) mint 12h mantle bearer (form only; never persist value) + catalog
            if BedrockTokenGenerator is None:
                st["mint"] = {"error": "token_generator_module_missing"}
            else:
                try:
                    shot_budget()
                    bearer = BedrockTokenGenerator().get_token(Credentials(c["ak"], c["sk"]), REGION)
                    SHOTS += 1
                    st["mint"] = {"ok": bool(bearer), "len": len(bearer or ""),
                                  "head": (bearer or "")[:22]}
                    rec("mint", acct=c["acct"], ok=bool(bearer), len=len(bearer or ""))
                except Exception as e:
                    SHOTS += 1
                    st["mint"] = {"error": boto_err(e)}
                    rec("mint", acct=c["acct"], err=boto_err(e))
            if bearer:
                shot_budget()
                code, txt, lat = http("GET", MANTLE_CAT,
                                      headers={"Authorization": "Bearer " + bearer})
                SHOTS += 1
                j = jget(txt)
                ids = []
                if j and j.get("data"):
                    ids = [m.get("id") for m in j["data"] if isinstance(m, dict)]
                cat = {"http": code, "n": len(ids), "has_opus": OPUS in ids,
                       "has_fable5": FABLE5 in ids, "has_fable52": FABLE52 in ids,
                       "ids_sample": ids[:70] if code == 200 else None,
                       "body_head": None if code == 200 else trunc(txt, 800), "lat": lat}
                st["catalog"] = cat
                rec("catalog", acct=c["acct"], http=code, n=len(ids),
                    has_opus=cat["has_opus"], has_fable5=cat["has_fable5"],
                    has_fable52=cat["has_fable52"])
                # baseline mantle probes before any protocol write
                for mid in (OPUS, FABLE5):
                    shot_budget()
                    nonce = "MP0-%s-%s" % (c["ak_sha12"][:6], mid.split(".")[-1].replace("-", "")[:6])
                    pr = mantle_probe(bearer, mid, nonce)
                    SHOTS += 1
                    st["mantle"]["before_" + mid] = pr
                    rec("mantle_before", acct=c["acct"], model=mid, http=pr["http"],
                        cls=pr["class"], nonce_ok=(pr["class"] == "200_nonce"))

            # d) protocol plane read-only: availability + offers with FULL terms
            bed = boto3.client("bedrock", **kw)
            for mid in (OPUS, FABLE5, FABLE52):
                try:
                    shot_budget()
                    av = bed.get_foundation_model_availability(modelId=mid)
                    SHOTS += 1
                    a = {"modelId": av.get("modelId"),
                         "agreement": av.get("agreementAvailability"),
                         "authorization": av.get("authorizationStatus"),
                         "entitlement": av.get("entitlementAvailability"),
                         "region": av.get("regionAvailability")}
                    st["avail"][mid] = a
                    rec("avail", acct=c["acct"], model=mid, resp=a)
                except Exception as e:
                    SHOTS += 1
                    st["avail"][mid] = {"error": boto_err(e)}
                    rec("avail", acct=c["acct"], model=mid, err=boto_err(e))
            for mid in (OPUS, FABLE5, FABLE52):
                try:
                    shot_budget()
                    off = bed.list_foundation_model_agreement_offers(modelId=mid, offerType="ALL")
                    SHOTS += 1
                    offers = off.get("offers") or []
                    slim = []
                    for oi, o in enumerate(offers[:4]):
                        ot = o.get("offerToken") or ""
                        te = extract_terms(o.get("termDetails"))
                        slim.append({"offerId": o.get("offerId"), "modelId": o.get("modelId"),
                                     "offerToken_len": len(ot),
                                     "offerToken_sha12": __import__("hashlib").sha256(
                                         ot.encode()).hexdigest()[:12],
                                     "offerToken_head": ot[:160],
                                     "terms_len": te["raw_len"], "terms_lines": te["lines"]})
                        fn = os.path.join(OUT, "terms_%s_%d.json" % (mid.replace(".", "_"), oi))
                        try:
                            json.dump({"modelId": mid, "offerId": o.get("offerId"),
                                       "termDetails": te["raw"]},
                                      open(fn, "w"), ensure_ascii=False, indent=1)
                            terms_files.append(os.path.basename(fn))
                        except Exception:
                            pass
                    st["offers"][mid] = {"http": 200, "n": len(offers),
                                         "modelId": off.get("modelId"), "offers": slim}
                    rec("offers", acct=c["acct"], model=mid, n=len(offers),
                        offerIds=[x.get("offerId") for x in slim],
                        terms_len=[x["terms_len"] for x in slim],
                        terms_lines_head=(slim[0]["terms_lines"][:6] if slim else None))
                except Exception as e:
                    SHOTS += 1
                    st["offers"][mid] = {"error": boto_err(e)}
                    rec("offers", acct=c["acct"], model=mid, err=boto_err(e))

            # e) writes: <=2 total, prefer fable-5 (already in catalog) then opus-5-5
            n_writes = 0
            for mid in (FABLE5, OPUS):
                if n_writes >= 2:
                    break
                off = st["offers"].get(mid) or {}
                if not off.get("n"):
                    continue
                offer = None
                try:
                    shot_budget()
                    raw = bed.list_foundation_model_agreement_offers(modelId=mid, offerType="ALL")
                    SHOTS += 1
                    offers = raw.get("offers") or []
                    offer = offers[0] if offers else None
                except Exception:
                    offer = None
                if not offer or not offerToken(offer):
                    continue
                n_writes += 1
                try:
                    shot_budget()
                    cr = bed.create_foundation_model_agreement(
                        offerToken=offer["offerToken"], modelId=mid)
                    SHOTS += 1
                    st["writes"].append({"modelId": mid, "offerId": offer.get("offerId"),
                                         "create": {"http": 200, "resp": cr}})
                    created_agreements.append({"acct": c["acct"], "modelId": mid})
                    rec("create_agreement", acct=c["acct"], model=mid, ok=True, resp=cr)
                    # readback availability
                    try:
                        shot_budget()
                        av2 = bed.get_foundation_model_availability(modelId=mid)
                        SHOTS += 1
                        st["writes"][-1]["avail_after"] = {
                            "agreement": av2.get("agreementAvailability"),
                            "authorization": av2.get("authorizationStatus"),
                            "entitlement": av2.get("entitlementAvailability")}
                        rec("avail_after_create", acct=c["acct"], model=mid,
                            resp=st["writes"][-1]["avail_after"])
                    except Exception as e:
                        SHOTS += 1
                        st["writes"][-1]["avail_after"] = {"error": boto_err(e)}
                except Exception as e:
                    SHOTS += 1
                    eb = boto_err(e)
                    st["writes"].append({"modelId": mid, "offerId": offer.get("offerId"),
                                         "create": {"error": eb}})
                    rec("create_agreement", acct=c["acct"], model=mid, ok=False, err=eb)
                    if (eb.get("code") in ("AccessDeniedException", "AccessDenied",
                                           "UnrecognizedClientException", "ValidationException")):
                        break
                    continue
                # f) immediate mantle recheck after each write
                for rmid in (OPUS, FABLE5):
                    if not bearer:
                        break
                    shot_budget()
                    nonce = "MP0W-%s-%s" % (c["ak_sha12"][:6], rmid.split(".")[-1].replace("-", "")[:6])
                    pr = mantle_probe(bearer, rmid, nonce)
                    SHOTS += 1
                    st["mantle"]["after%d_%s" % (n_writes, rmid)] = pr
                    rec("mantle_after", acct=c["acct"], write_idx=n_writes, model=rmid,
                        http=pr["http"], cls=pr["class"], nonce_ok=(pr["class"] == "200_nonce"))
                    if rmid == FABLE5 and pr["class"] == "200_nonce":
                        summary["fable_live"] = {"acct": c["acct"], "model": rmid,
                                                 "how": "agreement_create"}

            # g) capacity only when fable-5 mantle 200
            if summary["fable_live"] and bearer:
                live = summary["fable_live"]
                def one(job):
                    tag, i = job
                    n = "MP0C-%d-%s" % (i, tag)
                    code, txt, lat = http("POST", MANTLE_MSG,
                                          headers={"Authorization": "Bearer " + bearer},
                                          body={"anthropic_version": "bedrock-2023-05-31",
                                                "model": (FABLE5 if tag == "f" else OPUS),
                                                "max_tokens": 8,
                                                "messages": [{"role": "user",
                                                              "content": "Reply with exactly: " + n}]})
                    return (tag, code, len(txt) if code == 200 else 0, lat)
                jobs = [("f", i) for i in range(5)] + [("o", i) for i in range(5)]
                shot_budget(MAX_SHOTS + CAP_EXTRA)
                wall = time.time()
                with cf.ThreadPoolExecutor(max_workers=10) as ex:
                    rs = list(ex.map(one, jobs))
                SHOTS += 10
                cap = {"wall": round(time.time() - wall, 3), "rows": rs,
                       "f200": sum(1 for x in rs if x[0] == "f" and x[1] == 200),
                       "f429": sum(1 for x in rs if x[0] == "f" and x[1] == 429),
                       "o200": sum(1 for x in rs if x[0] == "o" and x[1] == 200),
                       "o429": sum(1 for x in rs if x[0] == "o" and x[1] == 429)}
                st["capacity"] = cap
                rec("capacity", acct=c["acct"], **{k: cap[k] for k in ("wall", "f200", "f429", "o200", "o429")})
            summary["accounts"].append(st)
        except RuntimeError as e:
            st["errors"].append(str(e))
            summary["accounts"].append(st)
            rec("abort", acct=c["acct"], err=str(e))
            break
        except Exception as e:
            st["errors"].append("%s: %s" % (type(e).__name__, str(e)[:300]))
            rec("acct_error", acct=c["acct"], err=str(e)[:300], tb=traceback.format_exc()[-800:])
            summary["accounts"].append(st)

    # h) cleanup: delete only agreements we created, read back agreement state
    cleanup = []
    for ag in created_agreements:
        c = next(x for x in creds if x["acct"] == ag["acct"])
        kw = dict(region_name=REGION, aws_access_key_id=c["ak"],
                  aws_secret_access_key=c["sk"], config=cfg)
        try:
            bed = boto3.client("bedrock", **kw)
            r = bed.delete_foundation_model_agreement(modelId=ag["modelId"])
            rv = bed.get_foundation_model_availability(modelId=ag["modelId"])
            SHOTS += 2
            cleanup.append({"acct": ag["acct"], "modelId": ag["modelId"],
                            "delete": {"http": 200, "resp": r},
                            "readback": {"agreement": rv.get("agreementAvailability"),
                                         "entitlement": rv.get("entitlementAvailability")}})
            rec("delete_agreement", acct=ag["acct"], model=ag["modelId"], ok=True)
        except Exception as e:
            SHOTS += 1
            cleanup.append({"acct": ag["acct"], "modelId": ag["modelId"],
                            "delete": {"error": boto_err(e)}})
            rec("delete_agreement", acct=ag["acct"], model=ag["modelId"], ok=False,
                err=boto_err(e))
    summary["cleanup"] = cleanup
    summary["utc_end"] = now()
    summary["shots"] = SHOTS
    summary["created_agreements"] = created_agreements
    summary["terms_files"] = sorted(set(terms_files))
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
              ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
        for r in FIRES:
            f.write(json.dumps(r, ensure_ascii=False, default=str) + "\n")
    print("### MANTLEP00_DONE shots=%d accounts=%d fable_live=%s"
          % (SHOTS, len(creds), json.dumps(summary["fable_live"])))
    for a in summary["accounts"]:
        print(" acct=%s sts=%s op=%s mint=%s catalog_n=%s offers=%s writes=%d"
              % (a["acct"], (a.get("sts") or {}).get("match"),
                 (a.get("op") or {}).get("error", {}).get("code") or (a.get("op") or {}).get("op200"),
                 (a.get("mint") or {}).get("ok"),
                 (a.get("catalog") or {}).get("n"),
                 {k: (v.get("n") if "n" in v else (v.get("error") or {}).get("code"))
                  for k, v in (a.get("offers") or {}).items()},
                 len(a.get("writes") or [])))


def offerToken(o):
    return o.get("offerToken")


if __name__ == "__main__":
    main()
