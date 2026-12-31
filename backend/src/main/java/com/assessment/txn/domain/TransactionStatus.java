package com.assessment.txn.domain;

import java.util.EnumSet;
import java.util.Set;

/**
 * Processing lifecycle of a single received request.
 *
 * <pre>
 *   RECEIVED --> PENDING --> PROCESSING --> PROCESSED
 *      |            |            |  ^
 *      |            |            v  |
 *      |            |       RETRY_PENDING --> FAILED --(operator replay)--> RETRY_PENDING
 *      |--> DUPLICATE (terminal)
 *      '--> FAILED    (validation / idempotency conflict / sequence conflict)
 * </pre>
 *
 * Transitions are enforced: an illegal transition is a programming error and throws.
 */
public enum TransactionStatus {
    RECEIVED,
    /** Accepted, but waiting for an earlier sequence number before it may be processed. */
    PENDING,
    PROCESSING,
    PROCESSED,
    DUPLICATE,
    RETRY_PENDING,
    FAILED;

    private Set<TransactionStatus> next;

    static {
        RECEIVED.next = EnumSet.of(PENDING, PROCESSING, DUPLICATE, FAILED);
        PENDING.next = EnumSet.of(PROCESSING, FAILED);
        PROCESSING.next = EnumSet.of(PROCESSED, RETRY_PENDING, FAILED);
        RETRY_PENDING.next = EnumSet.of(PROCESSING, FAILED);
        // FAILED -> RETRY_PENDING only via explicit operator replay of a retryable failure.
        FAILED.next = EnumSet.of(RETRY_PENDING);
        PROCESSED.next = EnumSet.noneOf(TransactionStatus.class);
        DUPLICATE.next = EnumSet.noneOf(TransactionStatus.class);
    }

    public boolean canTransitionTo(TransactionStatus target) {
        return next.contains(target);
    }

    /** Terminal for the automated pipeline (FAILED can still be replayed manually). */
    public boolean isTerminal() {
        return this == PROCESSED || this == DUPLICATE || this == FAILED;
    }
}
