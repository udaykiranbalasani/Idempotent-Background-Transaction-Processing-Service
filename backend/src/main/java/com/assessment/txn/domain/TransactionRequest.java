package com.assessment.txn.domain;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;

/** A validated, immutable transaction request. */
public record TransactionRequest(
        String transactionId,
        String requestId,
        long sequenceNumber,
        String accountId,
        TransactionType type,
        BigDecimal amount,
        String currency,
        Instant eventTime,
        String originalTransactionId) {

    /**
     * Stable hash of the business payload. It leaves out requestId and eventTime, which can legitimately
     * differ between retries of the same business transaction. Two requests with the same transactionId
     * but different fingerprints are an idempotency conflict, not a duplicate.
     */
    public String fingerprint() {
        String canonical = String.join("|",
                transactionId,
                accountId,
                type.name(),
                amount.stripTrailingZeros().toPlainString(),
                currency,
                Long.toString(sequenceNumber),
                originalTransactionId == null ? "" : originalTransactionId);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
