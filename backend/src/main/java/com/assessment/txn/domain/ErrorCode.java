package com.assessment.txn.domain;

/** Machine-readable failure reasons. {@code retryable} decides whether operator replay is allowed. */
public enum ErrorCode {
    VALIDATION_FAILED(false),
    IDEMPOTENCY_CONFLICT(false),
    SEQUENCE_CONFLICT(false),
    INSUFFICIENT_FUNDS(false),
    CURRENCY_MISMATCH(false),
    REVERSAL_TARGET_NOT_FOUND(false),
    ALREADY_REVERSED(false),
    REVERSAL_AMOUNT_MISMATCH(false),
    RETRY_EXHAUSTED(true),
    UNEXPECTED_ERROR(true);

    private final boolean retryable;

    ErrorCode(boolean retryable) {
        this.retryable = retryable;
    }

    public boolean isRetryable() {
        return retryable;
    }
}
