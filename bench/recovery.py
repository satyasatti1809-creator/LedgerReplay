"""Exercise actual container outages on the isolated GitHub Actions stack."""

import os
import subprocess
import time
from uuid import uuid4

from full_stack import cache_stats, drain, post, sql


def service(action, name):
    subprocess.run(["docker", "compose", action, name], check=True, timeout=60)


def verify():
    if os.environ.get("GITHUB_ACTIONS") != "true":
        raise SystemExit("This test stops services. Run in the isolated CI environment.")
    key = uuid4().hex
    charge = dict(id=key, cents=345)
    refund = dict(id="r" + key, cents=345, refundOf=key)
    assert post(**charge)["state"] == "posted"
    drain()
    assert int(sql(f"SELECT delta_cents FROM merchant_activity WHERE transfer_id='{key}'")) == 345
    service("stop", "redis")
    try:
        assert post(**refund)["state"] == "posted"
        assert post(**refund)["replay"]
        assert post(**charge)["state"] == "reversed"
    finally:
        service("start", "redis")
    for _ in range(30):
        time.sleep(1)
        if post(**refund)["replay"]:
            before = cache_stats()["keyspace_hits"]
            if post(**refund)["replay"] and cache_stats()["keyspace_hits"] > before:
                break
    else:
        raise RuntimeError("No terminal replay was served from Redis after recovery")
    drain()
    assert (
        int(sql(f"SELECT sum(delta_cents) FROM merchant_activity WHERE transfer_id IN ('{key}','r{key}')"))
        == 0
    )
    print("Redis recovered. Replayed refund preserved the merchant net.")
    service("stop", "broker")
    try:
        for i in range(12):
            p = dict(id=f"hold-{key}-{i}", cents=125)
            assert post(**p)["state"] == "posted"
            assert post(**p)["replay"]
        assert (
            int(sql(f"SELECT count(*) FROM outbox WHERE transfer_id LIKE 'hold-{key}-%' AND sent_at IS NULL"))
            == 12
        )
    finally:
        service("start", "broker")
    elapsed = drain()
    assert (
        int(sql(f"SELECT sum(delta_cents) FROM merchant_activity WHERE transfer_id LIKE 'hold-{key}-%'"))
        == 1500
    )
    assert int(sql("SELECT count(*) FROM mismatches")) == 0
    print(f"Kafka recovered. All 12 transactions projected once. Drain check took {elapsed}s.")


if __name__ == "__main__":
    verify()
