"""Smoke test for the full compose stack. Use a disposable database."""

import json
import time
import urllib.request
from uuid import uuid4


def api(route, payload=None):
    body = json.dumps(payload).encode() if payload else None
    req = urllib.request.Request(
        "http://127.0.0.1:8080/api/" + route, body, {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=8) as res:
        return json.load(res)


key = uuid4().hex
charge = {"id": key, "cents": 200}
refund = {"id": "r" + key, "cents": 200, "refundOf": key}
before = api("overview")["totals"]["delivered"]
assert api("transfers", refund)["state"] == "pending"
assert api("transfers", charge)["state"] == "reversed"
assert api("transfers", refund)["replay"]
assert len(api("transfers/" + key)["entries"]) == 2
for _ in range(60):
    if api("overview")["totals"]["delivered"] >= before + 4:
        break
    time.sleep(1)
else:
    raise AssertionError("Kafka receipts did not arrive")
