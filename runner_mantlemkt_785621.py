#!/usr/bin/env python3
# B2-MANTLE-MKT-1 runner (intent 785621).
# Question: can the Bedrock model-agreement / marketplace plane
# (ListFoundationModelAgreementOffers / CreateFoundationModelAgreement)
# turn the mantle "not available for this account" 403 into a 200?
# ALL AWS calls run inside this GitHub Actions runner. Zero platform-side AWS.
import json
import os
import sys
import time
import traceback
import urllib.error
import urllib.request

REGION = "us-east-1"
OPUS = "anthropic.claude-opus-5-5"
FABLE_BARE = "anthropic.claude-fable-5"
FABLE_52 = "anthropic.claude-fable-5-2"
CTRL_MODEL = "deepseek.v3.1"  # control: already proven 200 on mantle with same bearer class
MANTLE_MSG = "https://bedrock-mantle.us-east-1.api.aws/anthropic/v1/messages"
MANTLE_CAT = "https://bedrock-mantle.us-east-1.api.aws/v1/models"

BASE_MAX_SHOTS = 80          # intent: full arm <=80 shots (non-capacity branch)
CAP_MAX_EXTRA = 220          # capacity ladder + coupling only if a mantle 200 appears
DEADLINE = 2600              # wall guard seconds

SHOTS = 0
FIRES = []
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "out")
T0 = time.time()


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def shot_budget(cap):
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
    # same parse rule as prior OP arms: optimizedPrompt events, chars_ok via=textPrompt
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

    sp = os.path.join(HERE, "sealed", "MANTLEMKT_KEYS.json")
    if os.path.exists(sp):
        creds = json.load(open(sp))["creds"]
        print("### sealed_from_file creds=%d" % len(creds))
    else:
        env_name = os.environ.get("SECRET_NAME", "MANTLEMKT_KEYS")
        payload = os.environ.get(env_name) or os.environ.get("MANTLEMKT_KEYS")
        if not payload:
            sys.exit("sealed missing and env secret absent")
        creds = json.loads(payload)["creds"]
        print("### sealed_from_env creds=%d" % len(creds))
    cfg = Config(retries={"max_attempts": 2, "mode": "standard"},
                 connect_timeout=10, read_timeout=30)
    summary = {"utc_start": now(), "region": REGION, "accounts": [], "mantle_live": None}
    created_agreements = []  # (acct, modelId)

    for idx, c in enumerate(creds):
        acct_state = {"acct": c["acct"], "kp_id": c["kp_id"], "ak_sha12": c["ak_sha12"],
                      "sk_sha12": c["sk_sha12"], "sts": None, "op": None, "mint": None,
                      "catalog": None, "avail": {}, "offers": {}, "writes": [],
                      "mantle": {}, "capacity": None, "coupling": None, "errors": []}
        kw = dict(region_name=REGION, aws_access_key_id=c["ak"],
                  aws_secret_access_key=c["sk"], config=cfg)
        try:
            sts = boto3.client("sts", **kw)
            ident = sts.get_caller_identity()
            got = ident.get("Account")
            shot_budget(BASE_MAX_SHOTS)
            SHOTS += 1
            rec("sts", acct=c["acct"], account=got, arn=ident.get("Arn"))
            acct_state["sts"] = {"account": got, "match": got == c["acct"],
                                 "arn": ident.get("Arn")}
            if got != c["acct"]:
                acct_state["errors"].append("STS_ACCOUNT_MISMATCH")
                summary["accounts"].append(acct_state)
                continue

            # b) OP baseline (via=textPrompt chars>0)
            ar = boto3.client("bedrock-agent-runtime", **kw)
            body16k = ("MANTLEMKT-%s " % c["ak_sha12"]) + ("The quick brown fox jumps over the lazy dog. " * 300)[:16000]
            try:
                shot_budget(BASE_MAX_SHOTS)
                r = ar.optimize_prompt(input={"textPrompt": {"text": body16k}},
                                       targetModelId=OPUS)
                SHOTS += 1
                chars, via = parse_op_resp(r)
                acct_state["op"] = {"http": 200, "chars": chars, "via": via,
                                    "op200": chars > 0 and via == "textPrompt"}
                rec("op", acct=c["acct"], chars=chars, via=via)
            except Exception as e:
                SHOTS += 1
                acct_state["op"] = {"error": boto_err(e)}
                rec("op", acct=c["acct"], err=boto_err(e))

            # c) mint us-east-1 12h mantle bearer + catalog
            bearer = None
            if BedrockTokenGenerator is None:
                acct_state["mint"] = {"error": "token_generator_module_missing"}
            else:
                try:
                    shot_budget(BASE_MAX_SHOTS)
                    bearer = BedrockTokenGenerator().get_token(Credentials(c["ak"], c["sk"]), REGION)
                    SHOTS += 1
                    acct_state["mint"] = {"ok": bool(bearer), "len": len(bearer or ""),
                                          "head": (bearer or "")[:22]}
                    rec("mint", acct=c["acct"], ok=bool(bearer), len=len(bearer or ""))
                except Exception as e:
                    SHOTS += 1
                    acct_state["mint"] = {"error": boto_err(e)}
                    rec("mint", acct=c["acct"], err=boto_err(e))
            if bearer:
                shot_budget(BASE_MAX_SHOTS)
                code, txt, lat = http("GET", MANTLE_CAT,
                                      headers={"Authorization": "Bearer " + bearer})
                SHOTS += 1
                j = jget(txt)
                ids = []
                if j and j.get("data"):
                    ids = [m.get("id") for m in j["data"] if isinstance(m, dict)]
                cat = {"http": code, "n": len(ids), "has_opus": OPUS in ids,
                       "has_fable_bare": FABLE_BARE in ids, "has_fable52": FABLE_52 in ids,
                       "ids_sample": ids[:70] if code == 200 else None,
                       "body_head": None if code == 200 else trunc(txt, 800), "lat": lat}
                acct_state["catalog"] = cat
                rec("catalog", acct=c["acct"], http=code, n=len(ids),
                    has_opus=cat["has_opus"], has_fable_bare=cat["has_fable_bare"])

                # baseline mantle probes (before any write): opus + fable bare
                for mid in (OPUS, FABLE_BARE):
                    shot_budget(BASE_MAX_SHOTS)
                    nonce = "MKT-%s-%s" % (c["ak_sha12"][:6], mid.split(".")[-1][:6])
                    code, txt, lat = http("POST", MANTLE_MSG,
                                          headers={"Authorization": "Bearer " + bearer},
                                          body={"anthropic_version": "bedrock-2023-05-31",
                                                "model": mid, "max_tokens": 16,
                                                "messages": [{"role": "user",
                                                              "content": "Reply with exactly: " + nonce}]})
                    SHOTS += 1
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
                    elif code == 403 and "aws-marketplace" in (j or {}).get("error", {}).get("type", ""):
                        cls = "403_marketplace"
                    elif code == 403:
                        cls = "403_permission"
                    acct_state["mantle"]["before_" + mid] = {
                        "http": code, "class": cls, "lat": lat,
                        "err": trunc((j or {}).get("error") or txt, 600)}
                    rec("mantle_before", acct=c["acct"], model=mid, http=code, cls=cls,
                        nonce_ok=(cls == "200_nonce"))

            # d) protocol plane read-only: availability + agreement offers
            bed = boto3.client("bedrock", **kw)
            for mid in (OPUS, FABLE_BARE, FABLE_52, CTRL_MODEL):
                try:
                    shot_budget(BASE_MAX_SHOTS)
                    av = bed.get_foundation_model_availability(modelId=mid)
                    SHOTS += 1
                    a = {"modelId": av.get("modelId"),
                         "agreement": av.get("agreementAvailability"),
                         "authorization": av.get("authorizationStatus"),
                         "entitlement": av.get("entitlementAvailability"),
                         "region": av.get("regionAvailability")}
                    acct_state["avail"][mid] = a
                    rec("avail", acct=c["acct"], model=mid, resp=a)
                except Exception as e:
                    SHOTS += 1
                    acct_state["avail"][mid] = {"error": boto_err(e)}
                    rec("avail", acct=c["acct"], model=mid, err=boto_err(e))
            for mid in (OPUS, FABLE_BARE, FABLE_52, ""):
                try:
                    shot_budget(BASE_MAX_SHOTS)
                    off = bed.list_foundation_model_agreement_offers(modelId=mid, offerType="ALL")
                    SHOTS += 1
                    offers = off.get("offers") or []
                    slim = []
                    for o in offers[:6]:
                        ot = o.get("offerToken") or ""
                        slim.append({"offerId": o.get("offerId"), "modelId": o.get("modelId"),
                                     "offerToken_len": len(ot),
                                     "offerToken_sha12": __import__("hashlib").sha256(ot.encode()).hexdigest()[:12],
                                     "offerToken_head": ot[:160],
                                     "terms_len": len(json.dumps(o.get("termDetails"), default=str)) if o.get("termDetails") else 0})
                    acct_state["offers"][mid or "(empty)"] = {"http": 200, "n": len(offers),
                                                              "modelId": off.get("modelId"),
                                                              "offers": slim}
                    rec("offers", acct=c["acct"], model=(mid or "(empty)"), n=len(offers),
                        offers=slim)
                except Exception as e:
                    SHOTS += 1
                    acct_state["offers"][mid or "(empty)"] = {"error": boto_err(e)}
                    rec("offers", acct=c["acct"], model=(mid or "(empty)"), err=boto_err(e))

            # e) writes: only on the AdministratorAccess account (idx 0), only when an offer exists.
            if idx == 0 and bearer:
                models_tried = 0
                for mid in (OPUS, FABLE_BARE, FABLE_52):
                    if models_tried >= 2:
                        break
                    off = acct_state["offers"].get(mid) or {}
                    if not off.get("n"):
                        continue
                    offer = None
                    try:
                        raw = bed.list_foundation_model_agreement_offers(modelId=mid, offerType="ALL")
                        offers = raw.get("offers") or []
                        offer = offers[0] if offers else None
                    except Exception:
                        offer = None
                    if not offer or not offer.get("offerToken"):
                        continue
                    models_tried += 1
                    try:
                        shot_budget(BASE_MAX_SHOTS)
                        cr = bed.create_foundation_model_agreement(
                            offerToken=offer["offerToken"], modelId=mid)
                        SHOTS += 1
                        w = {"modelId": mid, "create": {"http": 200, "resp": cr},
                             "offerId": offer.get("offerId")}
                        acct_state["writes"].append(w)
                        created_agreements.append({"acct": c["acct"], "modelId": mid})
                        rec("create_agreement", acct=c["acct"], model=mid, ok=True, resp=cr)
                    except Exception as e:
                        SHOTS += 1
                        eb = boto_err(e)
                        acct_state["writes"].append({"modelId": mid, "create": {"error": eb}})
                        rec("create_agreement", acct=c["acct"], model=mid, ok=False, err=eb)
                        if (eb.get("code") in ("AccessDeniedException", "AccessDenied",
                                               "UnrecognizedClientException", "ValidationException")):
                            break
                        continue
                    # f) immediate mantle recheck after each write
                    for rmid in (OPUS, FABLE_BARE):
                        shot_budget(BASE_MAX_SHOTS)
                        nonce = "MKTA-%s" % c["ak_sha12"][:8]
                        code, txt, lat = http("POST", MANTLE_MSG,
                                              headers={"Authorization": "Bearer " + bearer},
                                              body={"anthropic_version": "bedrock-2023-05-31",
                                                    "model": rmid, "max_tokens": 16,
                                                    "messages": [{"role": "user",
                                                                  "content": "Reply with exactly: " + nonce}]})
                        SHOTS += 1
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
                        elif code == 403 and "aws-marketplace" in (j or {}).get("error", {}).get("type", ""):
                            cls = "403_marketplace"
                        elif code == 403:
                            cls = "403_permission"
                        acct_state["mantle"]["after_" + rmid] = {
                            "http": code, "class": cls, "lat": lat,
                            "err": trunc((j or {}).get("error") or txt, 600)}
                        rec("mantle_after", acct=c["acct"], model=rmid, http=code, cls=cls,
                            nonce_ok=(cls == "200_nonce"))
                        if cls.startswith("200"):
                            summary["mantle_live"] = {"acct": c["acct"], "model": rmid,
                                                      "how": "agreement_create"}
                    if summary["mantle_live"]:
                        break
                if summary["mantle_live"]:
                    # g) capacity ladder on the live model
                    live = summary["mantle_live"]
                    ladder = [10, 50, 100]
                    capres = []
                    for conc in ladder:
                        if SHOTS >= BASE_MAX_SHOTS + CAP_MAX_EXTRA:
                            break
                        nonces = ["MKC-%s-%03d" % (c["ak_sha12"][:6], i) for i in range(conc)]
                        results = []
                        import concurrent.futures as cf

                        def one(ni):
                            n = nonces[ni]
                            return http("POST", MANTLE_MSG,
                                        headers={"Authorization": "Bearer " + bearer},
                                        body={"anthropic_version": "bedrock-2023-05-31",
                                              "model": live["model"], "max_tokens": 8,
                                              "messages": [{"role": "user",
                                                            "content": "Reply with exactly: " + n}]})

                        wall = time.time()
                        with cf.ThreadPoolExecutor(max_workers=min(conc, 64)) as ex:
                            rs = list(ex.map(one, range(conc)))
                        SHOTS += conc
                        n200 = sum(1 for x in rs if x[0] == 200)
                        n429 = sum(1 for x in rs if x[0] == 429)
                        chars = sum(len(x[1]) for x in rs if x[0] == 200)
                        capres.append({"conc": conc, "n200": n200, "n429": n429,
                                       "other": conc - n200 - n429, "chars": chars,
                                       "wall": round(time.time() - wall, 3)})
                        rec("capacity", acct=c["acct"], conc=conc, n200=n200, n429=n429)
                        if n429 > 0:
                            break
                    acct_state["capacity"] = capres
                    # bucket coupling: 5x OP + 5x mantle same moment
                    if SHOTS < BASE_MAX_SHOTS + CAP_MAX_EXTRA:
                        try:
                            import concurrent.futures as cf
                            def op_one(i):
                                try:
                                    ar2 = boto3.client("bedrock-agent-runtime", **kw)
                                    rr = ar2.optimize_prompt(
                                        input={"textPrompt": {"text": body16k + " OP-%d" % i}},
                                        targetModelId=OPUS)
                                    ch, v = parse_op_resp(rr)
                                    return ("op", 200 if ch > 0 else 0, ch)
                                except Exception as e:
                                    eb = boto_err(e)
                                    return ("op", eb.get("http") or 0, 0)
                            def m_one(i):
                                n = "MKB-%s-%d" % (c["ak_sha12"][:6], i)
                                code, txt, _ = http("POST", MANTLE_MSG,
                                                    headers={"Authorization": "Bearer " + bearer},
                                                    body={"anthropic_version": "bedrock-2023-05-31",
                                                          "model": live["model"], "max_tokens": 8,
                                                          "messages": [{"role": "user",
                                                                        "content": "Reply with exactly: " + n}]})
                                return ("mantle", code, len(txt) if code == 200 else 0)
                            with cf.ThreadPoolExecutor(max_workers=10) as ex:
                                fs = [ex.submit(op_one, i) for i in range(5)] + \
                                     [ex.submit(m_one, i) for i in range(5)]
                                rs = [f.result() for f in fs]
                            SHOTS += 10
                            acct_state["coupling"] = rs
                            rec("coupling", acct=c["acct"], resp=rs)
                        except Exception as e:
                            acct_state["coupling"] = {"error": str(e)[:300]}
            summary["accounts"].append(acct_state)
        except RuntimeError as e:
            acct_state["errors"].append(str(e))
            summary["accounts"].append(acct_state)
            rec("abort", acct=c["acct"], err=str(e))
            break
        except Exception as e:
            acct_state["errors"].append("%s: %s" % (type(e).__name__, str(e)[:300]))
            rec("acct_error", acct=c["acct"], err=str(e)[:300], tb=traceback.format_exc()[-800:])
            summary["accounts"].append(acct_state)

    # h) cleanup: delete only agreements we created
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
            cleanup.append({"acct": ag["acct"], "modelId": ag["modelId"], "delete": {"http": 200, "resp": r},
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
    json.dump(summary, open(os.path.join(OUT, "summary.json"), "w"),
              ensure_ascii=False, indent=1)
    with open(os.path.join(OUT, "fires.jsonl"), "w") as f:
        for r in FIRES:
            f.write(json.dumps(r, ensure_ascii=False, default=str) + "\n")
    print("### MANTLEMKT_DONE shots=%d accounts=%d mantle_live=%s"
          % (SHOTS, len(creds), json.dumps(summary["mantle_live"])))
    for a in summary["accounts"]:
        print(" acct=%s sts=%s op=%s mint=%s catalog=%s avail_msgs=%s offers=%s writes=%d"
              % (a["acct"], (a.get("sts") or {}).get("match"),
                 (a.get("op") or {}).get("op200"), (a.get("mint") or {}).get("ok"),
                 (a.get("catalog") or {}).get("n"),
                 {k: ((v.get("agreement") or {}).get("status") if isinstance(v, dict) and v.get("agreement") else
                      (v.get("error") or {}).get("code")) for k, v in (a.get("avail") or {}).items()},
                 {k: (v.get("n") if "n" in v else (v.get("error") or {}).get("code")) for k, v in (a.get("offers") or {}).items()},
                 len(a.get("writes") or [])))


if __name__ == "__main__":
    main()
