# LedgerReplay

A payment simulator for the awkward case where a refund arrives **before** its charge. Send events out of order, repeat a request and inspect the accounting entries that actually changed.

**450 writes/s at 1.54 ms p95 HTTP latency** over two minutes on a four-CPU GitHub Actions runner. The Kafka consumer accounted for all 54,001 charges while Redis served 3,000 retries. [Run](https://github.com/satyasatti1809-creator/LedgerReplay/actions/runs/51869204724) · [Raw measurements](bench/results/51869204724.json) · [Recovery tests](bench/recovery.py) · [MIT](LICENSE)

![Post a charge, park an early refund, deliver its charge and retry the refund](walkthrough.gif)

[Still image](dashboard.png) · [How the ledger works](#three-separate-responsibilities) · [Verify the results](#verification)

## Try the failure case

Run `docker compose up --build` and open [localhost:8080](http://localhost:8080). The stack includes Spring Boot, React, PostgreSQL, Redis and a single Kafka broker.

1. Select **Refund first**. The refund is pending and has no accounting entries.
2. Select **Deliver charge**. The ledger posts the charge and its matching reversal in the same database transaction. The merchant balance returns to its previous value.
3. Select **Replay**. The operation ID is already recorded. No extra entries appear.
4. Select either row to inspect the two sides of its posting and the transition history.

The sandbox uses synthetic USD amounts in integer cents. It supports one full refund per charge. There is no payment provider, real money, user authentication or account funding check. Keep the application on loopback.

## Three separate responsibilities

```mermaid
flowchart LR
    UI[React] --> API[Spring Boot]
    API <-->|Terminal refund retries| Cache[(Redis)]
    API -->|Single transaction| DB[(PostgreSQL)]
    DB -->|Outbox relay| K[Kafka]
    K --> C[Settlement consumer]
    C -->|Receipt and merchant activity| DB
    DB --> R[Reconciliation]
```

The dashboard compares the balance from ledger entries with a separately calculated Kafka settlement balance. The consumer records each event ID once and applies a positive amount for a posted charge or a negative amount for a posted refund. A pending refund contributes nothing. A reversal already has an offsetting refund, so counting the reversal again would double the debit.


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
| Outbox publication and redelivery through embedded Kafka | One receipt after redelivery, +100 cents on charge and zero net after refund |

The 10,000-event test calls the service directly with Redis and Kafka disabled. The [CI recovery test](https://github.com/satyasatti1809-creator/LedgerReplay/actions/runs/51869204713) exercises a separate, disposable Compose stack. It stops Redis, verifies retries against PostgreSQL and checks cache hits after restart. It then stops Kafka, posts and retries 12 charges, verifies 12 unsent records, restarts the broker and checks for exactly 1,500 cents of merchant activity.

### Full-stack load test on GitHub Actions

The [workflow](.github/workflows/benchmark.yml) runs k6, Spring Boot, PostgreSQL, Redis and one Kafka broker on a single Linux runner with four logical CPUs. After 10 seconds of warm-up, [two concurrent scenarios](bench/full-stack.js) create $1 charges and replay 64 settled refund IDs for 120 seconds.

| Measurement | [Run 51869204724](bench/results/51869204724.json) |
| --- | ---: |
| New charges | 54,001 at 450.00/s |
| HTTP charge latency, median / p95 | 1.11 / 1.54 ms |
| Cached retries | 3,000 at 25.00/s |
| HTTP retry latency, p95 | 0.85 ms |
| Failed HTTP requests / dropped iterations | 0 / 0 |
| Redis hits / misses | 3,000 / 54,001 |
| Ledger entries for measured charges | 108,002 |
| Outbox events / unique receipts for measured charges | 54,001 / 54,001 |
| Ledger mismatches / settlement projection errors | 0 / 0 |

The API responds after the database commit. Kafka delivery is asynchronous. The [verifier](bench/full_stack.py) checked the final totals and completed its post-load drain check in 98 ms, including the database query. The HTTP percentiles exclude that work. These measurements apply to this single-host workload.

The [previous 30-second run](bench/results/51840749495.json) recorded 10.59 ms p95 with one replay key. Workload and runner conditions differed, so these runs cannot isolate a performance improvement.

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
