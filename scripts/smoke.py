#!/usr/bin/env python3
"""Sandbox smoke test: SigV4-signed calls against the deployed API plus a mock-feed replay.

    STAGE=sandbox scripts/smoke.py [base_url]

The caller's credentials must be one of the stage's SmokePrincipalArns. Sandbox only.
"""
import datetime
import json
import os
import sys
import urllib.parse
import urllib.request
import urllib.error

import boto3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest

sys.path.insert(0, os.path.dirname(__file__))
from invoke import invoke  # noqa: E402

STAGE = os.environ.get("STAGE", "sandbox")
if STAGE != "sandbox":
    raise SystemExit("smoke tests run against sandbox only")
REGION = os.environ.get("AWS_DEFAULT_REGION", "af-south-1")
session = boto3.Session(region_name=REGION)
creds = session.get_credentials().get_frozen_credentials()

if len(sys.argv) > 1:
    BASE = sys.argv[1].rstrip("/")
else:
    outs = boto3.client("cloudformation", region_name=REGION).describe_stacks(StackName=f"fnb-gateway-{STAGE}")["Stacks"][0]["Outputs"]
    BASE = {o["OutputKey"]: o["OutputValue"] for o in outs}["ApiEndpoint"]

results = []


def qs(d):
    # %20 for spaces, matching the SigV4 canonical query string.
    return urllib.parse.urlencode(d, quote_via=urllib.parse.quote)


def check(name, cond, detail=""):
    results.append((name, bool(cond)))
    print(("PASS " if cond else "FAIL ") + name + (f"  ({detail})" if detail and not cond else ""))


def get(path, signed=True):
    url = BASE + path
    headers = {}
    if signed:
        req = AWSRequest(method="GET", url=url)
        SigV4Auth(creds, "execute-api", REGION).add_auth(req)
        headers = dict(req.headers)
    r = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as e:
        body = e.read()
        try:
            return e.code, json.loads(body)
        except Exception:
            return e.code, body.decode(errors="replace")


poller = f"fnb-gateway-{STAGE}-poller"
dispatcher = f"fnb-gateway-{STAGE}-dispatcher"

seed = invoke(poller, {"action": "seed"}, REGION)
acc = seed["mockAccountId"]
check("seed created the labelled mock account", acc and acc.startswith("acc_"), seed)

s, b = get("/v1/health", signed=False)
check("unsigned request rejected by API Gateway IAM auth", s == 403, s)

r1 = invoke(poller, {"action": "mock_replay", "step": 1}, REGION)
r1b = invoke(poller, {"action": "mock_replay", "step": 1}, REGION)
r2 = invoke(poller, {"action": "mock_replay", "step": 2}, REGION)
print("replay step1:", json.dumps(r1["pass"]))
print("replay step1 again:", json.dumps(r1b["pass"]))
print("replay step2:", json.dumps(r2["pass"]))
check("replaying the same step inserts nothing new (dedupe)", r1b["pass"]["inserted"] == 0, r1b["pass"])
check("step 2 flags a suspected reversal", r2["pass"]["reversalsSuspected"] >= 1 or r1["pass"]["inserted"] == 0, r2["pass"])

s, b = get("/v1/health")
check("GET /v1/health", s == 200 and b["status"] == "ok", b)
s, b = get("/v1/accounts")
check("GET /v1/accounts lists only labelled synthetic accounts, including the mock account",
      s == 200 and acc in [a["accountId"] for a in b["items"]] and all(a["simulated"] and "SYNTHETIC" in a["label"] for a in b["items"]), b)
anchor = r2["mock"]["anchorDate"]
# Stay inside the API's range limits (93 days for search) relative to the scenario anchor.
start = (datetime.date.fromisoformat(anchor) - datetime.timedelta(days=60)).isoformat()
q = qs({"fromDate": start, "toDate": anchor})
s, b = get(f"/v1/accounts/{acc}/transactions?{q}")
items = b.get("items", []) if isinstance(b, dict) else []
check("list transactions", s == 200 and len(items) >= 9, (s, len(items)))
check("list carries coveredThrough and sync", isinstance(b, dict) and b.get("coveredThrough") and "sync" in b, b if s != 200 else "")
check("no dedupeKey exposed", all("dedupeKey" not in t for t in items))
check("simulated label on every mock transaction", all(t["simulated"] for t in items))
if items:
    tid = items[0]["id"]
    s, t = get(f"/v1/transactions/{tid}")
    check("GET /v1/transactions/{id}", s == 200 and t["id"] == tid, s)
s, b = get("/v1/transactions/gt_00000000000000000000000000")
check("unknown id is 404", s == 404, s)
s, b = get(f"/v1/accounts/acc_NOTYOURS/transactions?{q}")
check("out-of-scope account is 404", s == 404, s)
s, b = get("/v1/transactions?" + qs({"reference": "C3 PQ7R 15", "fromDate": start, "toDate": anchor}))
check("search exact (normalised) finds the credit", s == 200 and any(t["creditDebit"] == "CREDIT" for t in b["items"]), b)
s, b = get("/v1/transactions?" + qs({"reference": "c3-ab2k-1", "match": "contains", "amountCents": 25000, "fromDate": start, "toDate": anchor}))
check("search contains + amountCents", s == 200 and len(b["items"]) >= 1 and all(t["amount"]["cents"] == 25000 for t in b["items"]), b)
s, b = get("/v1/transactions?reference=MOCKE2E0001&fromDate=" + start + "&toDate=" + anchor)
rev = [t for t in b.get("items", []) if t["reversal"]["suspected"]] if s == 200 else []
check("reversal annotated with matchBasis, confidence, candidates", rev and all(t["reversal"]["confidence"] and t["reversal"]["matchBasis"] for t in rev), b)
s, b = get("/v1/sync-status")
check("sync-status healthy", s == 200 and b["healthy"] is True, b)
s, b = get("/v1/events?limit=500")
types = {}
for e in b.get("items", []):
    types[e["type"]] = types.get(e["type"], 0) + 1
print("event types:", types)
check("events: created, reversed_suspected, observed_changed, sync.status", all(types.get(t) for t in ["transaction.created", "transaction.reversed_suspected", "transaction.observed_changed", "sync.status"]), types)
check("events cursor returned", bool(b.get("nextCursor")))
s, b2 = get("/v1/events?after=" + b["nextCursor"])
check("events after the last cursor is empty", s == 200 and b2["items"] == [], b2)
s, b = get(f"/v1/reconciliation/daily?date={anchor}")
check("reconciliation/daily responds with a status", s == 200 and b["accounts"][0]["status"] in ("ties", "break", "cannot_verify"), b)
print("recon", anchor, b["accounts"][0]["status"] if s == 200 else s)

d = invoke(dispatcher, {}, REGION)
print("dispatcher:", json.dumps(d))
check("webhooks are dry run: signed, nothing sent", d["delivered"] == 0 and d["modes"].get("c3") == "DryRun", d)

failed = [n for n, ok in results if not ok]
print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
sys.exit(1 if failed else 0)
