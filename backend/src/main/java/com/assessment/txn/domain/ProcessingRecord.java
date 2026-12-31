package com.assessment.txn.domain;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Processing state of one received request. There is one record per arrival, duplicates included.
 * All status changes go through {@link #transition}, which enforces the lifecycle and appends to the
 * audit trail. Methods are synchronized so worker threads and the intake path see a consistent view.
 */
public final class ProcessingRecord {

    private final long receiptNo;
    private final RawTransactionRequest raw;
    private final Clock clock;
    private final Instant receivedAt;
    private final List<StatusChange> history = new ArrayList<>();

    private TransactionRequest request;      // null when validation failed
    private TransactionStatus status;
    private ErrorCode errorCode;
    private String errorDetail;
    private Long duplicateOfReceipt;
    private int attempts;
    private boolean sequenceReleased;        // ordering slot already released (prevents a double advance)

    public ProcessingRecord(long receiptNo, RawTransactionRequest raw, Clock clock) {
        this.receiptNo = receiptNo;
        this.raw = raw;
        this.clock = clock;
        this.receivedAt = clock.instant();
        this.status = TransactionStatus.RECEIVED;
        history.add(new StatusChange(receivedAt, null, TransactionStatus.RECEIVED, "received"));
    }

    public synchronized void transition(TransactionStatus target, String note) {
        if (!status.canTransitionTo(target)) {
            throw new IllegalStateException("Illegal transition " + status + " -> " + target
                    + " for receipt #" + receiptNo);
        }
        history.add(new StatusChange(clock.instant(), status, target, note));
        status = target;
        if (target != TransactionStatus.FAILED) {
            errorCode = null;
            errorDetail = null;
        }
    }

    public synchronized void fail(ErrorCode code, String detail) {
        transition(TransactionStatus.FAILED, code.name());
        this.errorCode = code;
        this.errorDetail = detail;
    }

    public synchronized void markDuplicateOf(ProcessingRecord original, String note) {
        transition(TransactionStatus.DUPLICATE, note);
        this.duplicateOfReceipt = original.receiptNo();
    }

    public synchronized int beginAttempt() {
        transition(TransactionStatus.PROCESSING, "attempt " + (attempts + 1));
        return ++attempts;
    }

    /** Operator replay of a retryable failure: fresh retry budget, same idempotency keys. */
    public synchronized void resetForReplay() {
        if (status != TransactionStatus.FAILED || errorCode == null || !errorCode.isRetryable()) {
            throw new IllegalStateException("Only retryable FAILED records can be replayed (receipt #"
                    + receiptNo + " is " + status + "/" + errorCode + ")");
        }
        transition(TransactionStatus.RETRY_PENDING, "operator replay");
        attempts = 0;
    }

    /** @return true exactly once; the first caller owns releasing the ordering slot. */
    public synchronized boolean claimSequenceRelease() {
        if (sequenceReleased) {
            return false;
        }
        sequenceReleased = true;
        return true;
    }

    public synchronized void attachRequest(TransactionRequest request) {
        this.request = request;
    }

    public long receiptNo() { return receiptNo; }
    public RawTransactionRequest raw() { return raw; }
    public Instant receivedAt() { return receivedAt; }
    public synchronized Optional<TransactionRequest> request() { return Optional.ofNullable(request); }
    public synchronized TransactionStatus status() { return status; }
    public synchronized ErrorCode errorCode() { return errorCode; }
    public synchronized String errorDetail() { return errorDetail; }
    public synchronized Long duplicateOfReceipt() { return duplicateOfReceipt; }
    public synchronized int attempts() { return attempts; }
    public synchronized List<StatusChange> history() { return List.copyOf(history); }

    /** Identifiers that are safe to log even for invalid input: sanitised and truncated, never the payload. */
    public synchronized String safeRequestId() {
        return request != null ? request.requestId() : sanitize(raw == null ? null : raw.requestId());
    }

    public synchronized String safeTransactionId() {
        return request != null ? request.transactionId() : sanitize(raw == null ? null : raw.transactionId());
    }

    public synchronized String safeAccountId() {
        return request != null ? request.accountId() : sanitize(raw == null ? null : raw.accountId());
    }

    private static String sanitize(String s) {
        if (s == null) {
            return null;
        }
        String cleaned = s.replaceAll("[^A-Za-z0-9._:-]", "?");
        return cleaned.length() > 64 ? cleaned.substring(0, 64) + "..." : cleaned;
    }
}
