# Idempotent Background Transaction Processing Service

A background service, built for the FDE L2 practical assessment, that processes transaction requests
**exactly once in effect** when they arrive **duplicated, out of order, or during transient downstream failures**.
Every request ends in a clear status and the run ends with an operational report.

- **Stack:** Java 17, Maven, Jackson (JSON) and JUnit 5. Nothing else: no framework, database or broker.
- **Design note:** [docs/DESIGN.md](docs/DESIGN.md) covers architecture, idempotency, ordering, retry, observability, AI usage and production hardening.

```
backend/    Java service (Maven): processing engine, CLI batch runner, REST API, tests, sample data
frontend/   Angular test console for the REST API (optional, for manual testing)
docs/       design note
```

## What it does

| Concern | How it is handled |
|---|---|
| Idempotency | Two atomic claims: `requestId` (idempotency key) and `transactionId` + payload fingerprint (business key). The ledger is also idempotent on `transactionId`. |
| Duplicates | Same request again: `DUPLICATE`. New requestId with the same payload: `DUPLICATE`. Same transactionId with a different payload: `FAILED / IDEMPOTENCY_CONFLICT`, never applied. |
| Out-of-order | Sequence-based (option A). Future sequences wait as `PENDING`, the cursor advances only when the head reaches a terminal state, and gaps are reported. |
| Retries | Exponential backoff with jitter and a max attempt count. A retry after a lost ack hits the idempotent ledger and does not double-post. |
| Failure | `FAILED` with a reason code. Retryable failures can be replayed by an operator. Business and validation failures are isolated and never stop the batch. |
| Consistency | The ledger commit (entry + balance + reversal marker) is atomic per account. Reconciliation checks the state store against the ledger. |
| Observability | JSON-lines event log (masked accounts, no amounts), metrics, a processing report with counts by status, failure reasons, gaps and reconciliation. |

Status lifecycle: `RECEIVED → PENDING → PROCESSING → PROCESSED | RETRY_PENDING → … | FAILED`, plus `DUPLICATE`.
Illegal transitions throw.

## Build and run (backend)

Requires JDK 17+ and Maven 3.8+. All backend commands run from the `backend/` folder.

```bash
cd backend
mvn clean package                       # compiles, runs the 72 tests, builds target/txn-processor.jar

# Suggested test data from the problem statement (TXN-2005 gets one simulated lost acknowledgement)
java -jar target/txn-processor.jar --input samples/transactions.json --report out/report.json

# Edge cases: conflicts, reversals, insufficient funds, currency mismatch, garbage records, a sequence gap,
# and retry exhaustion for TXN-3007
java -jar target/txn-processor.jar --input samples/edge-cases.json --faults "TXN-3007:FAIL_AFTER_APPLY*5"

# Same run, then the outage clears and failed records are replayed (recovers TXN-3007 with no double posting)
java -jar target/txn-processor.jar --input samples/edge-cases.json --faults "TXN-3007:FAIL_AFTER_APPLY*5" --replay-failed
```

| Option | Meaning |
|---|---|
| `--input <file>` | `.json` (array) or `.jsonl` (one object per line) |
| `--report <file>` | also write the report as JSON |
| `--config <file>` | properties overriding [application.properties](backend/src/main/resources/application.properties) |
| `--faults <spec>` | fault injection: `TXN:MODE[*N],...` with `FAIL_BEFORE_APPLY` or `FAIL_AFTER_APPLY` |
| `--replay-failed` | after draining, clear the faults and replay retryable failures |
| `--quiet` | suppress the structured event log |

The event log goes to **stderr** and the report to **stdout**.
Every config key can also be set as `-Dtxn.workers=8` or as an env var (`TXN_WORKERS=8`), e.g. `TXN_ORDERING_SCOPE=ACCOUNT`.

## REST API mode

The same service can also be run behind an HTTP API. This is another replaceable input source
(L2-FR-01). It uses the JDK's built-in HTTP server, so there are no extra dependencies.

```powershell
$env:TXN_ADMIN_TOKEN="choose-a-long-random-token"     # if unset, a one-off token is generated and printed
java -jar target/txn-processor.jar --serve --port 8080  # binds to 127.0.0.1; add --input <file> to preload
```

| Method & path | Purpose | Responses |
|---|---|---|
| `POST /transactions` | Submit one request. The `Idempotency-Key` header supplies the `requestId`. | `202` accepted (`Location` = status URL) · `200` duplicate (points to the original) · `409` idempotency/sequence conflict · `422` validation errors · `400/413/415` protocol errors |
| `GET /transactions/{receipt}` | Status, attempts, error and full audit history | `200` · `404` |
| `GET /report` | Processing report as JSON | `200` |
| `GET /health` | Liveness | `200` |
| `POST /admin/replay-failed` | Replay retryable failures (needs `Authorization: Bearer <token>`) | `200 {"replayed":n}` · `401/403` |
| `POST /admin/faults` / `DELETE /admin/faults` | Inject or clear simulated transient faults: `{"spec":"TXN-1:FAIL_AFTER_APPLY*5"}` | `200` · `400` |

Try it (Git Bash / curl):
```bash
H='Content-Type: application/json'
curl -i -X POST localhost:8080/transactions -H "$H" -H 'Idempotency-Key: REQ-2' \
  -d '{"transactionId":"TXN-2002","sequenceNumber":2,"accountId":"ACC-201","transactionType":"DEBIT","amount":40,"currency":"USD"}'
# -> 202, status PENDING (sequence 1 not yet seen)
curl -i -X POST localhost:8080/transactions -H "$H" -H 'Idempotency-Key: REQ-1' \
  -d '{"transactionId":"TXN-2001","sequenceNumber":1,"accountId":"ACC-201","transactionType":"CREDIT","amount":100,"currency":"USD"}'
# -> 202; both are now processed in order. Send the same command again -> 200 DUPLICATE
curl localhost:8080/transactions/1   # PROCESSED, with history RECEIVED -> PENDING -> PROCESSING -> PROCESSED
curl localhost:8080/report           # counts, failures, reconciliation, balances (****201 = 60.00)
```

Hardening built in: a 64 KB body limit, JSON-only content type, errors that never echo input or stack
traces, masked account ids in responses, constant-time admin token comparison, a minimum token length,
and sanitised request paths in the access log.

## Frontend: browser test console (optional, Angular)

There is a small Angular app in [frontend/](frontend/) for testing the API by hand instead of with Postman.
It has a submit form, a one-click run of the suggested test data, fault injection and replay, a status
lookup with history, and an auto-refreshing report.

```powershell
cd backend;  java -jar target/txn-processor.jar --serve   # terminal 1 (API on :8080)
cd frontend; npm install; npm start                       # terminal 2 -> http://localhost:4200
```

The dev server proxies API calls to port 8080, so no CORS setup is needed. See [frontend/README.md](frontend/README.md).
It is a testing aid only: the Java service does not depend on it, and `mvn package` does not build it.

## Sample output (suggested test data)

```
-- Records (in arrival order) --
  #    requestId    txnId      seq  type     account   status         att detail
  1    REQ-2        TXN-2002   2    DEBIT    ****201   PROCESSED      1
  2    REQ-1        TXN-2001   1    CREDIT   ****201   PROCESSED      1
  3    REQ-2-DUP    TXN-2002   2    DEBIT    ****201   DUPLICATE      0   duplicate of #1
  4    REQ-3        TXN-2003   3    CREDIT   ****201   PROCESSED      1
  5    REQ-4        TXN-2004   -    -        ****202   FAILED         0   VALIDATION_FAILED: amount: must be greater than zero
  6    REQ-5        TXN-2005   5    CREDIT   ****203   PROCESSED      2

-- Reconciliation (state store vs ledger) --
  OK: every PROCESSED transaction has exactly one ledger entry, and vice versa

-- Balances (masked accounts) --
  ****201    85.00
  ****203    500.00
```

| # | Expected outcome in the problem statement | Actual |
|---|---|---|
| 1 | Pending or processed based on strategy | `PENDING` on arrival (seq 1 not yet seen), then `PROCESSED` once seq 1 completed |
| 2 | Processed | `PROCESSED` |
| 3 | Duplicate if already processed | `DUPLICATE` of #1, detected while #1 was still pending |
| 4 | Processed | `PROCESSED` |
| 5 | Failed validation | `FAILED / VALIDATION_FAILED`. Its sequence slot is released, so seq 5 is not blocked |
| 6 | Retry once, then processed or failed | Attempt 1 posted but its ack was lost. Attempt 2 got `ALREADY_APPLIED` from the ledger and ended `PROCESSED`, with one ledger entry |

Full outputs (text report, JSON report, event log) are in [backend/samples/output/](backend/samples/output/).

## Tests

`mvn test` (in `backend/`) runs 72 tests:

| Test class | Covers |
|---|---|
| `SuggestedScenarioTest` | the 9.8 table end to end; replaying the whole batch changes nothing |
| `IdempotencyTest` | requestId replay, same txn with a new requestId, a duplicate of a pending request, payload conflict, a rejected request not burning its key, 64 concurrent copies giving 1 winner |
| `OutOfOrderTest` | debit before its funding credit, a shuffled 200-txn batch applied in exact order, gap parking and reporting, invalid record releasing its slot, a garbled copy replaced by a good one, sequence conflict, per-account scope |
| `RetryAndRecoveryTest` | fail before apply, lost ack, retry holding later sequences back, exhaustion going to FAILED without blocking, operator replay, reconciliation flagging a lost ack, unexpected errors isolated without leaking messages |
| `ApiServerTest` | real HTTP on an ephemeral port: 202/200/409/422, Idempotency-Key dedupe, out-of-order via API, 400/404/405/413/415, admin auth, fault injection + replay over HTTP |
| `ConcurrencyStressTest` | 1,500 txns × 2–3 deliveries, shuffled, 4 consumer threads, 8 workers, random faults: exactly-once effect and balances equal to a reference computation |
| `ValidationTest`, `LedgerTest`, `StatusLifecycleTest`, `IngestionAndObservabilityTest` | field rules and safe error messages, posting rules and reversals, lifecycle enforcement, JSON/JSONL parsing, exact decimals, log masking, config loading |

## Project layout

```
backend/
  pom.xml
  samples/                     input files + generated sample outputs
  src/main/java/com/assessment/txn/
    domain/         business model and rules: request, validator, status lifecycle, posting rules (no I/O)
    ingestion/      TransactionSource port + JSON file / in-memory adapters
    store/          TransactionStateStore port + in-memory adapter (idempotency keys, processing state)
    ordering/       Sequencer: sequence-based out-of-order handling
    ledger/         LedgerGateway port (idempotent system of record) + in-memory ledger + fault injection
    api/            ApiServer: REST adapter (JDK HttpServer)
    processing/     IntakeService, TransactionProcessor, WorkQueue, BackgroundWorker, RetryPolicy, service facade
    observability/  structured event log, metrics, processing report + reconciliation, masking
    config/         externalised configuration
    Application.java   CLI batch runner and --serve mode
  src/test/java/...            72 JUnit tests
frontend/
  package.json, angular.json, proxy.conf.json
  src/app/          api.service.ts (REST client), app.component.* (test console UI)
docs/
  DESIGN.md
```
