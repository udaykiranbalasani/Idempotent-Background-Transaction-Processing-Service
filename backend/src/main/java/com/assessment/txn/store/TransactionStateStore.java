package com.assessment.txn.store;

import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.RawTransactionRequest;

import java.util.List;
import java.util.Optional;

/**
 * Port for processing state and idempotency keys.
 * <p>
 * The two {@code claim*} methods must be atomic "insert if absent" operations. That atomicity is what
 * makes duplicate detection race-free under concurrent intake. In a relational store they map to
 * {@code INSERT ... ON CONFLICT DO NOTHING RETURNING} against UNIQUE(request_id) and UNIQUE(transaction_id).
 */
public interface TransactionStateStore {

    /** Creates and stores a record for a newly received request, assigning a monotonic receipt number. */
    ProcessingRecord create(RawTransactionRequest raw);

    /** Claims an idempotency key. @return the record that already owns it, if any. */
    Optional<ProcessingRecord> claimRequestId(String requestId, ProcessingRecord claimant);

    /** Claims a business transaction id. @return the existing claim, if any. */
    Optional<TransactionClaim> claimTransactionId(String transactionId, String fingerprint, ProcessingRecord claimant);

    Optional<ProcessingRecord> findByReceipt(long receiptNo);

    /** @return the record that owns (is processing or has processed) the business transaction. */
    Optional<ProcessingRecord> findOwner(String transactionId);

    List<ProcessingRecord> all();

    record TransactionClaim(String fingerprint, ProcessingRecord owner) {
    }
}
