# Design Note: Idempotent Background Transaction Processing Service

## 1. Problem framing

Upstream systems (APIs, files, schedulers, queues, retrying clients) deliver transaction requests
**at least once** and **in any order**. The business needs **exactly-once effect**: every valid
business transaction changes balances once, in the right order, and every request, including the
rejected ones, ends in a status someone can explain.

Assumptions (made explicit because the brief is open-ended):

| # | Assumption | Why |
|---|---|---|
| A1 | `transactionId` identifies the business transaction; `requestId` identifies one delivery attempt / client request. | Matches the brief: TXN-2002 arrives as REQ-2 and as REQ-2-DUP. |
| A2 | `sequenceNumber` is assigned by the producer and is gap-free within its scope. | Needed for option A. Gap detection only means something if gaps are abnormal. |
| A3 | Default scope is **STREAM** (one global sequence). **ACCOUNT** scope is supported and is the recommended production setting. | The sample data numbers the sequence 1–5 across three accounts. Per-account scope would park ACC-202/203 forever. |
| A4 | Balances may not go negative. An account's currency is fixed by its first posting. | A realistic rule that makes ordering matter (a debit before its credit would fail). |
| A5 | A REVERSAL compensates exactly one earlier CREDIT/DEBIT on the same account, for the full amount, once. | Shows compensating logic without distributed transactions. |
| A6 | In-memory persistence is acceptable (per the ground rules). Every store sits behind a port with a documented durable equivalent. | Keeps the focus on the processing logic. |

## 2. Architecture

```
                ┌──────────────────────── TransactionProcessingService (composition root / facade) ─────────────────────┐
 TransactionSource          IntakeService (sync, cheap)                Sequencer               WorkQueue          BackgroundWorker x N
 (JSON / JSONL /  ──raw──►  1 validate          ──invalid──► FAILED    per-partition cursor    DelayQueue +       TransactionProcessor
  in-memory /               2 claim requestId   ──dup──────► DUPLICATE  READY ──dispatch──►    outstanding  ───►  1 PROCESSING (attempt n)
  future: Kafka,            3 claim txnId+hash  ──conflict─► FAILED     PENDING (parked)       tracking           2 LedgerGateway.post (idempotent)
  SQS, HTTP, DB)            4 offer(seq)  ─────────────────────────────►                       ▲                  3 PROCESSED / FAILED / RETRY_PENDING
                                                                         ▲   complete(seq)     │ schedule(backoff)│
                                                                         └──── on terminal ────┴──────────────────┘
                 TransactionStateStore (records, idempotency keys)       LedgerGateway (balances, entries)      EventLogger + Metrics → ProcessingReport
```

**Hexagonal split.** `domain/` holds the pure business rules (validation, status lifecycle,
posting rules, fingerprint) with no I/O. `ingestion`, `store` and `ledger` are **ports with in-memory
adapters**. `processing/` orchestrates. A real queue, a database or a core-banking API replaces an
adapter without touching the rules (L2-FR-01, FR-10).

**Intake vs. processing.** Intake is synchronous and never touches the ledger, so a queue consumer
or API handler can ack quickly. Ledger work happens on background workers. This is the same shape as
"accept → 202 → async job".

## 3. Status lifecycle

```
RECEIVED ─► PENDING ─► PROCESSING ─► PROCESSED
   │                     │   ▲
   │                     ▼   │
   │               RETRY_PENDING ─► FAILED(RETRY_EXHAUSTED) ─(operator replay)─► RETRY_PENDING
   ├─► DUPLICATE
   └─► FAILED (VALIDATION_FAILED | IDEMPOTENCY_CONFLICT | SEQUENCE_CONFLICT)
PROCESSING ─► FAILED (INSUFFICIENT_FUNDS | CURRENCY_MISMATCH | REVERSAL_* | ALREADY_REVERSED | UNEXPECTED_ERROR)
```

- Transitions are enforced in `TransactionStatus` / `ProcessingRecord.transition`. An illegal move throws.
- Every record has an audit trail (`history`) of status changes with timestamps and notes.
- There is **one record per arrival**, duplicates included, so the report accounts for every message received.
- `ErrorCode.isRetryable()` separates infrastructure failures (replayable) from business and data failures (not replayable).

## 4. Idempotency design and duplicate detection

There are three layers. Each one alone would be insufficient:

1. **requestId claim** (`claimRequestId`, atomic `putIfAbsent`). The same delivery again
   (broker redelivery, client retry with the same key) becomes `DUPLICATE`, linked to the original receipt.
2. **transactionId claim with payload fingerprint** (`claimTransactionId`). A new requestId for a known
   business transaction:
   - same SHA-256 fingerprint of the business fields (`transactionId, accountId, type, amount (scale-normalised), currency, sequence, originalTransactionId`): `DUPLICATE`.
   - different fingerprint: `FAILED / IDEMPOTENCY_CONFLICT`. It is **never applied**, so a tampered or buggy
     resend cannot change the amount of a transaction that was already accepted.
   - `requestId` and `eventTime` are left out of the fingerprint on purpose: they legitimately differ between retries.
3. **Idempotent ledger** (`LedgerGateway.post` is keyed by `transactionId`). This is the last line of defence
   for the hardest case: **the ledger applied the posting but the acknowledgement was lost**. The retry gets
   `ALREADY_APPLIED` with the original entry and the record ends `PROCESSED`. No double posting. Real payment
   rails and core-banking APIs expose exactly this contract through idempotency keys.

Details that matter:
- Duplicates are detected **even while the original is still PENDING or retrying**, not only after it is processed.
- **Rejected (invalid) requests do not claim keys.** A corrected resubmission with the same ids is processed normally.
- Both claims are atomic, so concurrent copies cannot both win. `IdempotencyTest.concurrentCopies…` fires
  64 copies from 16 threads, and `ConcurrencyStressTest` covers 1,500 txns with 2–3 deliveries each.

## 5. Out-of-order handling: sequence-based (option A)

**Why option A.** Balances are order-sensitive: debit-before-credit gives a different (wrong) outcome.
Option C (latest state wins) suits state snapshots, not financial deltas, because every event must be
applied. Option B (state transitions) fits per-entity workflows, but these events are independent
postings. Strict sequencing is the only one that gives a deterministic balance history.

**Mechanics (`Sequencer`):**
- Each partition (STREAM, or one per account) has a cursor, `nextExpected`.
- `seq == nextExpected`: dispatched to the workers. `seq > nextExpected`: parked as **PENDING**.
- The cursor advances **only when the in-flight head reaches a terminal state**, so at most one request
  per partition is in flight. A request being retried keeps everything after it waiting (a debit cannot
  overtake the credit it depends on, see `retriedRecordKeepsLaterSequencesBehindIt`).
- **Invalid records release their slot** (SKIP marker), so one malformed message never stalls the stream.
  A valid record may still take over a *future* SKIP slot, which covers a garbled copy arriving before the good copy.
- **Gaps are not skipped automatically.** They are reported (`partition, nextExpected, missing, parked`).
  For money, silently skipping a missing event is worse than waiting. A gap timeout policy is a production next step (§11).
- A sequence number that was already used or already passed: `FAILED / SEQUENCE_CONFLICT`.
- **FAILED advances the cursor.** Terminal failures (business rejection, retry exhaustion) do not halt the
  partition. Later postings are judged against the real balance, and the failure goes to the dead-letter
  view for replay. A `HALT_ON_FAILURE` policy per partition is a reasonable alternative for stricter domains (§11).

**Scope trade-off.** STREAM gives total order but no parallelism. ACCOUNT gives per-account order with
parallel processing across accounts, which is what you want in production. The stress test runs in
ACCOUNT scope with 8 workers.

## 6. Retry and failure handling

| Failure | Classification | Behaviour |
|---|---|---|
| Malformed input | `VALIDATION_FAILED` | Rejected at intake with every field error listed. Batch continues. |
| Payload conflict / sequence conflict | non-retryable | Rejected at intake. Original unaffected. |
| Business rule (funds, currency, reversal) | non-retryable | `FAILED` after the ledger evaluation. Nothing applied. |
| `TransientFailureException` (timeout, 5xx) | retryable | `RETRY_PENDING`, then a re-attempt after `backoff(n)`, up to `max-attempts`. |
| Retries exhausted | `RETRY_EXHAUSTED` (replayable) | `FAILED`, cursor advances, visible in `deadLetters()`. |
| Unexpected exception | `UNEXPECTED_ERROR` (replayable) | `FAILED`, worker survives, only the exception class name is recorded. |

- **Backoff:** exponential with equal jitter, capped (`base-backoff-ms`, `max-backoff-ms`), so retry storms don't synchronise.
- **Retry is always safe** because of the idempotent ledger. Both fault modes are simulated:
  `FAIL_BEFORE_APPLY` (connect timeout, nothing applied) and `FAIL_AFTER_APPLY` (applied, ack lost).
- **Recoverable:** `replay(receipt)` / `replayAllRetryable()` (CLI: `--replay-failed`) re-drives retryable
  failures with a fresh attempt budget and the same idempotency keys.
- **Reconciliation:** the report cross-checks the state store against the ledger. If retries ran out after
  a *lost ack*, the money moved but the state says FAILED. The report flags
  `LEDGER_ENTRY_WITHOUT_PROCESSED_STATE`, and a replay heals it (`reconciliationFlagsLostAckExhaustionAndReplayHealsIt`).

## 7. Data consistency

- The **ledger commit is atomic per account**. Under the account lock: idempotency check, then rule
  evaluation on a consistent snapshot, then write entry + balance + reversal marker. Nothing after the
  decision can fail for a business reason, so the state is never half-applied.
  Production version: one DB transaction, `SELECT … FOR UPDATE` on the account row, and
  `UNIQUE(ledger_entry.transaction_id)`.
- **Reversals are compensating entries**, not deletes. The ledger is append-only.
- **Processing state vs. ledger** are two stores (as with a remote core-banking system), so there is no
  distributed transaction. Correctness rests on *idempotent ledger + retry + reconciliation*: after a crash
  between "ledger committed" and "state marked PROCESSED", re-running the record converges to PROCESSED.
  If state and ledger shared one database, both writes would go in one local transaction (or use a
  transactional outbox for downstream events).
- Money is `BigDecimal` with scale 2 end to end. JSON floats are parsed as `BigDecimal`, never `double`.

## 8. Observability

- **Structured JSON-lines events** on stderr: `RECEIVED, VALIDATION_FAILED, DUPLICATE_DETECTED,
  IDEMPOTENCY_CONFLICT, SEQUENCE_PENDING, SEQUENCE_CONFLICT, DISPATCHED, PROCESSING_STARTED,
  RETRY_SCHEDULED, RETRY_EXHAUSTED, BUSINESS_RULE_FAILED, PROCESSED (idempotentReplay=true|false),
  REPLAY_REQUESTED`, plus service lifecycle events. Each line has `receipt, transactionId, requestId,
  masked account, status` and event-specific fields (attempt, delayMs, reason).
- **Metrics:** a counter per event type and end-to-end latency (avg/max). Names are ready for Micrometer/Prometheus.
- **Processing report** (text + JSON): counts for every status, failures by reason, retries,
  idempotent-ledger hits, per-record table, sequence gaps, reconciliation result and masked balances.
- **Suggested alerts:** `FAILED{reason=RETRY_EXHAUSTED}` > 0, any reconciliation issue, gap age > N minutes,
  `PENDING` count growing, retry rate spike.

## 9. Security and data handling

- Validation happens before anything else. IDs are restricted to `[A-Za-z0-9._:-]{1,64}` (no log or
  injection payloads), amounts must be > 0 with ≤ 2 decimals and below a cap, currency must be a real
  ISO-4217 code, and enums must be known values.
- **Error messages name the field, never the value.** A test asserts this.
- **Logs never contain amounts or raw payloads.** Account ids are masked (`****201`). Unexpected exceptions
  are recorded by class name only (a test asserts that an internal message is not leaked).
- There are no secrets in code or config. Config is externalised (classpath, then file, then `-D`, then env).

## 10. AI-assisted development

> *Candidate: personalise this section with your own experience before submitting.*

**How AI was used.** An AI coding assistant (Claude Code) was used to:
read the problem statement and turn it into a requirement matrix (FR-01…FR-12 mapped to components and tests),
propose and compare the three ordering options, scaffold the hexagonal package structure, write the
first drafts of the classes and tests, and draft this document.

**How the output was validated rather than accepted:**
- **Tests as the acceptance gate.** Each requirement has at least one test (72 in total, including black-box HTTP tests), including a
  concurrency stress test that compares balances against an independently computed reference. The suite
  was run repeatedly to check for flakiness.
- **Running the real CLI** on the suggested data and checking every row against the expected outcome
  table (README, "Sample output").
- **Problems found and corrected during review:**
  - *Race on the PENDING status*: setting PENDING after `offer()` returned could race with a worker that had
    already started the record. Fixed by changing status **inside** the sequencer lock.
  - *Invalid records blocking the stream*: the first design left the slot of a rejected record empty, so the
    partition stalled forever. Added SKIP slots, and later allowed a valid record to take over a future SKIP
    (garbled copy arriving first).
  - *Lost ack + exhaustion*: noticed that FAILED state with a posted ledger entry is a real inconsistency.
    Added reconciliation to the report, plus replay.
  - *Decimal handling*: a test assumption about trailing zeros was wrong (Jackson normalises `0.10` to `0.1`).
    The test now checks the property that matters: no binary-floating-point rounding.
  - The toolchain-specific build issues (offline plugin resolution) were fixed by pinning plugin versions.

**Where AI helped most:** speed of scaffolding and test breadth (edge cases like the garbled-copy race
or the concurrent copy storm). **Where human judgement was needed:** ordering semantics for money
(waiting on gaps instead of skipping them), what counts as retryable, and keeping secrets and amounts out of logs.

## 11. Production hardening and next steps

| Area | Recommendation |
|---|---|
| Persistence | Postgres: `processing_record`, `idempotency_key UNIQUE(request_id)`, `transaction_claim UNIQUE(transaction_id)`, `partition_cursor`, `ledger_entry UNIQUE(transaction_id)`. Claims as `INSERT … ON CONFLICT DO NOTHING RETURNING`. Recover on startup: re-enqueue `PROCESSING`/`RETRY_PENDING` rows. |
| Queue semantics | Kafka partitioned by `accountId` (gives per-partition order for free, matching ACCOUNT scope). Commit offsets after the state write, and dedupe on reprocessing. Or SQS FIFO with `MessageGroupId=accountId` and a visibility timeout. Retries via delay/retry topics and a DLQ. |
| Concurrency at scale | Several instances: partition ownership via consumer-group assignment, or a DB lease / `SELECT … FOR UPDATE SKIP LOCKED` on the job table. Optimistic version column on `processing_record`. |
| Gap policy | Configurable gap timeout: alert, then operator-approved skip, or fetch the missing sequence from the source of record. Optional `HALT_ON_FAILURE` per partition. |
| Key retention | TTL for idempotency keys aligned with the upstream retry window. Archive instead of delete for audit. |
| Downstream effects | Transactional outbox for events/notifications emitted after posting, so they are exactly-once from the consumer's view. |
| Resilience | Circuit breaker and bulkhead around the ledger client, timeouts, and a classifier mapping HTTP/SQL errors to transient vs. permanent. |
| Observability | OpenTelemetry traces (trace id propagated from the message headers), Micrometer metrics, dashboards and the alerts in §8. |
| Security | Authn/z at the ingestion edge, message signing / schema registry, encryption at rest, PII classification, secrets from a vault. |
| API | *Implemented* (`ApiServer`): `POST /transactions` with `Idempotency-Key`, `202` + status URL, `GET /transactions/{receipt}`, report, health, token-protected replay and fault injection. Next: a framework (Spring Boot / Quarkus) for OpenAPI docs, rate limiting, TLS, OAuth2/mTLS instead of a static admin token, and an admin endpoint for gap resolution with audit. |
