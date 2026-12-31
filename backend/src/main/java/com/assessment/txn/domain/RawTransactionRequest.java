package com.assessment.txn.domain;

/**
 * Untrusted, untyped request exactly as it arrived from an input source.
 * Every field may be null or malformed; {@link RequestValidator} turns it into a {@link TransactionRequest}.
 */
public record RawTransactionRequest(
        String transactionId,
        String requestId,
        String sequenceNumber,
        String accountId,
        String transactionType,
        String amount,
        String currency,
        String eventTime,
        String originalTransactionId) {

    /** Copy with a different requestId (e.g. taken from an HTTP {@code Idempotency-Key} header). */
    public RawTransactionRequest withRequestId(String newRequestId) {
        return new RawTransactionRequest(transactionId, newRequestId, sequenceNumber, accountId, transactionType,
                amount, currency, eventTime, originalTransactionId);
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Fluent builder, mostly for tests and in-memory sources. */
    public static final class Builder {
        private String transactionId;
        private String requestId;
        private String sequenceNumber;
        private String accountId;
        private String transactionType;
        private String amount;
        private String currency = "USD";
        private String eventTime;
        private String originalTransactionId;

        public Builder transactionId(String v) { transactionId = v; return this; }
        public Builder requestId(String v) { requestId = v; return this; }
        public Builder sequence(long v) { sequenceNumber = Long.toString(v); return this; }
        public Builder sequenceNumber(String v) { sequenceNumber = v; return this; }
        public Builder accountId(String v) { accountId = v; return this; }
        public Builder type(String v) { transactionType = v; return this; }
        public Builder amount(String v) { amount = v; return this; }
        public Builder currency(String v) { currency = v; return this; }
        public Builder eventTime(String v) { eventTime = v; return this; }
        public Builder originalTransactionId(String v) { originalTransactionId = v; return this; }

        public RawTransactionRequest build() {
            return new RawTransactionRequest(transactionId, requestId, sequenceNumber, accountId,
                    transactionType, amount, currency, eventTime, originalTransactionId);
        }
    }
}
