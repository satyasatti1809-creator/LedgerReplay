# LedgerReplay

A payment simulator for the awkward case where a refund arrives **before** its charge. Send events out of order, repeat a request and inspect the accounting entries that actually changed.

**Full-stack benchmark** · About 450 new charges/s alongside 25 cached retries/s, with **10.59 ms p95** for charge writes. All 13,501 measured charges reached the Kafka consumer. [GitHub Actions run](https://github.com/satyasatti1809-creator/LedgerReplay/actions/runs/51840749495) · [Raw measurements](bench/results/51840749495.json)

![LedgerReplay payment history with a pending refund](dashboard.png)

## Try the failure case

Run `docker compose up --build` and open [localhost:8080](http://localhost:8080). The stack includes Spring Boot, React, PostgreSQL, Redis and a single Kafka broker.

1. Select **Refund first**. The refund is pending and has no accounting entries.
2. Select **Deliver charge**. The ledger posts the charge and its matching reversal in the same database transaction. The merchant balance returns to its previous value.
3. Select **Replay**. The operation ID is already recorded. No extra entries appear.
4. Select either row to inspect the two sides of its posting and the transition history.

The sandbox uses synthetic USD amounts in integer cents. It supports one full refund per charge. There is no payment provider, real money, user authentication or account funding check. Keep the application on loopback.

## Three separate responsibilities

| Failure | Mechanism | Result |
| --- | --- | --- |
| A refund arrives first | PostgreSQL stores the refund as pending and serializes operations on the charge ID using transaction-scoped advisory locks. | Arrival of the charge resolves waiting refunds. A valid amount posts once. Extra or mismatched refunds fail. |
| A client retries | The operation ID is a primary key. Each transfer has at most one entry per account. The service rejects a reused ID with a different payload. | Retries return the current state. Redis caches terminal responses for five minutes to save reads. Correctness survives an empty cache. |
| Kafka is temporarily unavailable | The same transaction writes accounting entries, state and an outbox record. The relay marks messages sent only after broker acknowledgment. | Delivery is at least once. A consumer records the outbox sequence as a unique receipt, so redelivery is harmless. |

A scheduled job checks every 30 seconds for unbalanced or missing entries, amount mismatches and inconsistent reversal state. A refund whose charge never arrives remains pending. Real deployments would need an expiry policy, manual review, access control and retention rules.

## Reproduce over HTTP

Use a fresh pair of IDs for a new experiment.

```sh
curl -s http://localhost:8080/api/transfers -H 'Content-Type: application/json' -d '{"id":"ref-01","refundOf":"pay-01","cents":12000}'
curl -s http://localhost:8080/api/transfers -H 'Content-Type: application/json' -d '{"id":"pay-01","cents":12000}'
curl -s http://localhost:8080/api/transfers/ref-01
curl -s http://localhost:8080/api/overview
```

An ID is the idempotency key. A conflicting amount returns HTTP 409. Invalid amounts and self-references return HTTP 400. A pending refund makes no entries. A posted refund credits the customer and debits the merchant, preserving the original charge history.

## Verification

Run `mvn test` with Java 17 and Maven 3.9 against a disposable PostgreSQL database. Configure DB_URL, DB_USER and DB_PASSWORD. The tests insert their own rows and the stream test starts an embedded Kafka broker. No Redis instance is required. With Compose running, `python smoke.py` checks the full API and waits for Kafka delivery.

| Test | Observed locally |
| --- | --- |
| Seeded replay, 4,000 charges and 4,000 refunds plus 2,000 retries | 10,000 requests, exactly 2,000 repeats, 16,000 accounting entries, 4,000 reversed charges, zero reconciliation errors |
| 48 concurrent requests for a charge and its refund | Two original operations and four accounting entries |
| Outbox publication and redelivery through embedded Kafka | One receipt after redelivery |

### Full-stack load test on GitHub Actions

The [benchmark workflow](.github/workflows/benchmark.yml) runs k6, Spring Boot, PostgreSQL, Redis and a single Kafka broker on one Linux runner with four logical CPUs. The job uses a fresh database, primes a settled refund, warms up for 10 seconds and waits for delivery to catch up. Two independent scenarios then run concurrently for 30 seconds.

| Measurement | [Run 51840749495](https://github.com/satyasatti1809-creator/LedgerReplay/actions/runs/51840749495) |
| --- | ---: |
| Fresh charges | 13,501 at 449.97/s |
| Charge HTTP latency, median / p95 | 2.83 / 10.59 ms |
| Cached refund retries | 751 at 25.03/s |
| Retry HTTP latency, median / p95 | 0.97 / 4.46 ms |
| Redis hits / misses | 751 / 13,501 |
| Ledger entries for new charges | 27,002 |
| Outbox records / unique Kafka receipts for charges | 13,501 / 13,501 |
| Reconciliation mismatches / dropped iterations / HTTP errors | 0 / 0 / 0 |

The application commits the ledger entries and outbox record before responding. Kafka delivery happens asynchronously. The publisher now sends a batch before waiting for acknowledgments and records delivery in a JDBC batch. The post-load check confirmed complete delivery in 0.127 seconds, including the time to query the database. That check does not measure individual message latency.

Each retry targets the same settled refund. The test checks that it retains exactly two ledger entries. Redis counters are measured as deltas after warm-up. The [verification script](bench/full_stack.py) compares posted charges, ledger entries, outbox records, receipts and cache statistics. The [k6 script](bench/full-stack.js) measures write and replay latencies separately. A single run describes this workload on this runner. It does not establish sustained capacity or AWS performance.

To reproduce, choose **Actions → Full stack benchmark → Run workflow** on the main branch. Download the full-stack-results artifact for both JSON files. The workflow removes the disposable stack and its volumes after the run.

### Earlier local API-only load test

Install k6 and run `k6 run -e RATE=450 -e DURATION=30s -e VUS=100 bench/write.js`. Use `-e PORT=18081` to target another loopback port. Each iteration submits a unique 100-cent charge and checks its state. The test writes persistent rows, so use a disposable database.

Local results below used k6 2.4, a Java 17 JVM, PostgreSQL 19 and loopback HTTP on the same Windows machine. Kafka and Redis were disabled. The write path included the durable outbox. These measurements cover the API only. No AWS or end-to-end broker throughput is implied.

| 30-second run | Completed | Dropped iterations | p95 HTTP latency | HTTP errors |
| --- | ---: | ---: | ---: | ---: |
| Cold service, 20 preallocated workers | 13,227 | 274 | 4.22 ms | 0 |
| Warm service, 20 workers | 13,499 | 1 | 3.01 ms | 0 |
| Warm service, 100 workers | 13,501 | 0 | 3.06 ms | 0 |

The first two runs failed the zero-drop threshold. The final run averaged about 450 requests per second. The test does not measure sustained capacity, failover or performance with remote clients.

## Local development

- The [ledger implementation](src/main/java/dev/ledger/Ledger.java), [SQL constraints](src/main/resources/schema.sql) and [relay](src/main/java/dev/ledger/Relay.java) contain the core logic.
- For the API alone set DB_URL to a JDBC URL such as `jdbc:postgresql://localhost:5432/ledger`, then run `mvn spring-boot:run`. Set STREAM_ENABLED and CACHE_ENABLED to true only when the corresponding services are available.
- The React interface uses Node 22. Run `npm ci` and `npm run build` inside web. The Docker build packages the UI into the application JAR.
- Run `docker compose down` to stop the stack while preserving PostgreSQL data. Redis and the demo broker are ephemeral.
