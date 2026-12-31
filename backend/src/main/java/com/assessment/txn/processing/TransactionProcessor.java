package com.assessment.txn.processing;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.TransactionRequest;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ledger.LedgerGateway;
import com.assessment.txn.ledger.PostingResult;
import com.assessment.txn.ledger.TransientFailureException;
import com.assessment.txn.observability.EventLogger;
import com.assessment.txn.ordering.Sequencer;

import java.time.Clock;
import java.time.Duration;

/**
 * Runs one processing attempt for a dispatched record: post to the ledger, then classify the outcome.
 *
 * <ul>
 *   <li>APPLIED / ALREADY_APPLIED: PROCESSED. ALREADY_APPLIED is how a retry after a lost ack
 *       ends safely: the idempotent ledger returns the original entry instead of posting twice.</li>
 *   <li>REJECTED (business rule): FAILED, not retryable.</li>
 *   <li>Transient failure: RETRY_PENDING with backoff, or FAILED(RETRY_EXHAUSTED) once the budget is used up.</li>
 *   <li>Anything unexpected: FAILED(UNEXPECTED_ERROR). The worker survives and the error is logged by
 *       class name only.</li>
 * </ul>
 * On a terminal outcome the ordering slot is released exactly once, which dispatches the next sequence.
 */
public final class TransactionProcessor {

    private final LedgerGateway ledger;
    private final RetryPolicy retryPolicy;
    private final WorkQueue queue;
    private final Sequencer sequencer;
    private final EventLogger events;
    private final Clock clock;

    public TransactionProcessor(LedgerGateway ledger, RetryPolicy retryPolicy, WorkQueue queue,
                                Sequencer sequencer, EventLogger events, Clock clock) {
        this.ledger = ledger;
        this.retryPolicy = retryPolicy;
        this.queue = queue;
        this.sequencer = sequencer;
        this.events = events;
        this.clock = clock;
    }

    public void process(ProcessingRecord record) {
        TransactionRequest txn = record.request().orElseThrow(
                () -> new IllegalStateException("dispatched record without a validated request"));
        int attempt = record.beginAttempt();
        events.record("PROCESSING_STARTED", record, "attempt", attempt);

        try {
            PostingResult result = ledger.post(txn);
            switch (result.outcome()) {
                case APPLIED -> {
                    record.transition(TransactionStatus.PROCESSED, "ledger entry #" + result.entry().entryNo());
                    events.record("PROCESSED", record, "attempt", attempt, "ledgerEntry", result.entry().entryNo());
                }
                case ALREADY_APPLIED -> {
                    record.transition(TransactionStatus.PROCESSED,
                            "ledger already had entry #" + result.entry().entryNo() + " (idempotent replay)");
                    events.record("PROCESSED", record, "attempt", attempt, "ledgerEntry", result.entry().entryNo(),
                            "idempotentReplay", true);
                }
                case REJECTED -> {
                    record.fail(result.error(), result.detail());
                    events.record("BUSINESS_RULE_FAILED", record, "reason", result.error().name());
                }
            }
        } catch (TransientFailureException e) {
            if (retryPolicy.canRetry(attempt)) {
                Duration delay = retryPolicy.backoff(attempt);
                record.transition(TransactionStatus.RETRY_PENDING, "transient failure; retry in " + delay.toMillis() + "ms");
                events.record("RETRY_SCHEDULED", record, "attempt", attempt, "delayMs", delay.toMillis(),
                        "cause", e.getMessage());
                queue.schedule(record, delay);
                return; // not terminal: keep the ordering slot so later sequences stay behind this one
            }
            record.fail(ErrorCode.RETRY_EXHAUSTED, "transient failure persisted after " + attempt + " attempts");
            events.record("RETRY_EXHAUSTED", record, "attempt", attempt);
        } catch (RuntimeException e) {
            record.fail(ErrorCode.UNEXPECTED_ERROR, e.getClass().getSimpleName());
            events.record("UNEXPECTED_FAILED", record, "attempt", attempt, "errorType", e.getClass().getSimpleName());
        }
        onTerminal(record, txn);
    }

    private void onTerminal(ProcessingRecord record, TransactionRequest txn) {
        if (record.status() == TransactionStatus.PROCESSED) {
            events.metrics().recordLatencyMs(Duration.between(record.receivedAt(), clock.instant()).toMillis());
        }
        if (record.claimSequenceRelease()) {
            sequencer.complete(sequencer.partitionKey(txn.accountId()), txn.sequenceNumber());
        }
    }
}
