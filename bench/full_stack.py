"""Run on an isolated Compose stack with disposable volumes; no external targets."""

import json
import os
import platform
from pathlib import Path
import subprocess
import time
import urllib.request

OUT = Path("results")
OUT.mkdir(exist_ok=True)
BASE = "http://127.0.0.1:8080/api/transfers"


def compose(*cmd):
    return subprocess.check_output(["docker", "compose", "exec", "-T", *cmd], text=True).strip()


def sql(query):
    return compose(
        "db", "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-d", "ledger", "-c", query
    )


def cache_stats():
    text = compose("redis", "redis-cli", "INFO", "stats")
    return {
        k: int(v) for k, v in (line.split(":") for line in text.splitlines() if line.startswith("keyspace_"))
    }


def post(**payload):
    req = urllib.request.Request(BASE, json.dumps(payload).encode(), {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as res:
        return json.load(res)


def drain():
    start = time.monotonic()
    while True:
        missing = int(
            sql(
                "SELECT count(*) FROM outbox o LEFT JOIN receipts r USING(seq) WHERE sent_at IS NULL OR r.seq IS NULL"
            )
        )
        if not missing:
            return round(time.monotonic() - start, 3)
        if time.monotonic() - start > 90:
            raise RuntimeError(f"{missing} outbox events still awaiting dispatch or receipt")
        time.sleep(0.5)


def main():
    if int(sql("SELECT count(*) FROM transfers")):
        raise RuntimeError("Use a fresh, disposable database for this benchmark")
    # Pending refunds are held in PostgreSQL. Only the settled result can be cached.
    for i in range(64):
        refund = dict(id=f"cache-refund-{i}", refundOf=f"cache-charge-{i}", cents=200)
        assert post(**refund)["state"] == "pending"
        assert post(id=refund["refundOf"], cents=200)["state"] == "reversed"
        assert post(**refund)["replay"]
        assert post(**refund)["replay"]
    subprocess.run(
        [
            "k6",
            "run",
            "--quiet",
            "--no-usage-report",
            "-e",
            "RATE=200",
            "-e",
            "VUS=80",
            "-e",
            "DURATION=10s",
            "bench/write.js",
            "--no-thresholds",
        ],
        check=True,
    )
    drain()
    before = cache_stats()
    load = subprocess.run(["k6", "run", "--quiet", "--no-usage-report", "bench/full-stack.js"])
    elapsed = drain()
    after = cache_stats()
    metrics = json.loads((OUT / "k6.json").read_text())
    counts = json.loads(
        sql("""
        SELECT json_build_object(
          'posted', (SELECT count(*) FROM transfers WHERE id LIKE 'measured-%' AND state='posted'),
          'entries', (SELECT count(*) FROM entries WHERE transfer_id LIKE 'measured-%'),
          'outbox', (SELECT count(*) FROM outbox WHERE transfer_id LIKE 'measured-%'),
          'receipts', (SELECT count(*) FROM receipts JOIN outbox USING(seq) WHERE transfer_id LIKE 'measured-%'),
          'mismatches', (SELECT count(*) FROM mismatches),
          'refund_entries', (SELECT count(*) FROM entries WHERE transfer_id LIKE 'cache-refund-%'),
          'merchant_cents', (SELECT sum(delta_cents) FROM merchant_activity WHERE transfer_id LIKE 'measured-%'),
          'projection_errors', (SELECT count(*) FROM entries e LEFT JOIN merchant_activity m USING(transfer_id)
                                 WHERE e.account='merchant' AND e.cents IS DISTINCT FROM m.delta_cents)
        )""")
    )
    hits = after["keyspace_hits"] - before["keyspace_hits"]
    misses = after["keyspace_misses"] - before["keyspace_misses"]
    n = metrics["posted"]["count"]
    repeat = metrics["replayed"]["count"]
    valid = (
        n == counts["posted"] == counts["outbox"] == counts["receipts"]
        and counts["entries"] == 2 * n
        and counts["mismatches"] == 0
        and counts["refund_entries"] == 128
        and counts["merchant_cents"] == n * 100
        and counts["projection_errors"] == 0
        and hits == repeat
        and misses == n
    )
    result = dict(
        commit=os.getenv("GITHUB_SHA"),
        run=os.getenv("GITHUB_RUN_ID"),
        cpu_count=os.cpu_count(),
        platform=platform.system(),
        seconds=120,
        cached_keys=64,
        redis_hits=hits,
        redis_misses=misses,
        drain_check_seconds=elapsed,
        sql=counts,
        k6=metrics,
        integrity_ok=valid,
        k6_exit=load.returncode,
    )
    text = json.dumps(result, indent=2)
    print("FULL_STACK_JSON=" + json.dumps(result, separators=(",", ":")))
    (OUT / "report.json").write_text(text + "\n")
    if os.getenv("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write("## Payment replay benchmark\n\n```json\n" + text + "\n```\n")
    if not valid or load.returncode:
        raise SystemExit("Benchmark thresholds or integrity checks failed. See report.json.")


if __name__ == "__main__":
    main()
