package com.assessment.txn.processing;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.RequestValidator;
import com.assessment.txn.domain.TransactionRequest;
import com.assessment.txn.domain.ValidationResult;
import com.assessment.txn.observability.EventLogger;
import com.assessment.txn.ordering.Sequencer;
import com.assessment.txn.store.TransactionStateStore;
import com.assessment.txn.store.TransactionStateStore.TransactionClaim;

import java.util.Optional;

/**
 * Synchronous intake path. It is what a queue consumer or API handler would call for each message.
 * It is cheap, never touches the ledger, and either rejects the request right away
 * (invalid / duplicate / conflict) or hands it to the {@link Sequencer}, which dispatches it to the
 * background workers when its turn comes.
 *
 * <h2>Duplicate detection, two layers</h2>
 * <ol>
 *   <li><b>requestId</b> (idempotency key): the exact same request delivered again (client retry,
 *       at-least-once redelivery) is a DUPLICATE.</li>
 *   <li><b>transactionId</b> (business key): a new requestId for a transactionId we already own is a
 *       DUPLICATE if the payload fingerprint matches, and an IDEMPOTENCY_CONFLICT if it differs.
 *       A conflicting payload is never applied.</li>
 * </ol>
 * Both claims are atomic insert-if-absent, so two concurrent copies cannot both win.
 */
public final class IntakeService {

    private final TransactionStateStore store;
    private final RequestValidator validator;
    private final Sequencer sequencer;
    private final EventLogger events;

    public IntakeService(TransactionStateStore store, RequestValidator validator, Sequencer sequencer,
                         EventLogger events) {
        this.store = store;
        this.validator = validator;
        this.sequencer = sequencer;
        this.events = events;
    }

    public ProcessingRecord accept(RawTransactionRequest raw) {
        ProcessingRecord record = store.create(raw);
        events.record("RECEIVED", record);

        ValidationResult validation = validator.validate(raw);
        if (!validation.isValid()) {
            record.fail(ErrorCode.VALIDATION_FAILED, String.join("; ", validation.errors()));
            events.record("VALIDATION_FAILED", record, "errors", validation.errors());
            releaseSlotOfInvalid(raw);
            return record;
        }
        TransactionRequest txn = validation.request();
        record.attachRequest(txn);

        Optional<ProcessingRecord> sameRequest = store.claimRequestId(txn.requestId(), record);
        if (sameRequest.isPresent()) {
            ProcessingRecord original = canonical(sameRequest.get());
            record.markDuplicateOf(original, "requestId already received");
            events.record("DUPLICATE_DETECTED", record, "reason", "REQUEST_ID_REPLAY",
                    "duplicateOf", original.receiptNo(), "originalStatus", original.status().name());
            return record;
        }

        Optional<TransactionClaim> sameTxn = store.claimTransactionId(txn.transactionId(), txn.fingerprint(), record);
        if (sameTxn.isPresent()) {
            ProcessingRecord owner = sameTxn.get().owner();
            if (sameTxn.get().fingerprint().equals(txn.fingerprint())) {
                record.markDuplicateOf(owner, "transactionId already received with identical payload");
                events.record("DUPLICATE_DETECTED", record, "reason", "SAME_TRANSACTION_NEW_REQUEST_ID",
                        "duplicateOf", owner.receiptNo(), "originalStatus", owner.status().name());
            } else {
                record.fail(ErrorCode.IDEMPOTENCY_CONFLICT,
                        "transactionId already received with a different payload (receipt #" + owner.receiptNo() + ")");
                events.record("IDEMPOTENCY_CONFLICT", record, "conflictsWith", owner.receiptNo());
            }
            return record;
        }

        String partition = sequencer.partitionKey(txn.accountId());
        switch (sequencer.offer(partition, txn.sequenceNumber(), record)) {
            case READY -> events.record("DISPATCHED", record, "sequence", txn.sequenceNumber());
            case PENDING -> events.record("SEQUENCE_PENDING", record, "sequence", txn.sequenceNumber());
            case CONFLICT -> {
                record.claimSequenceRelease(); // never occupied a slot
                record.fail(ErrorCode.SEQUENCE_CONFLICT,
                        "sequence number already used or already passed in partition " + partition);
                events.record("SEQUENCE_CONFLICT", record, "sequence", txn.sequenceNumber());
            }
        }
        return record;
    }

    /** An invalid record still "uses up" its sequence number, so it must not block the records after it. */
    private void releaseSlotOfInvalid(RawTransactionRequest raw) {
        Long seq = RequestValidator.sequenceOf(raw);
        if (seq == null) {
            return;
        }
        String account = RequestValidator.accountOf(raw);
        if (sequencer.scope() == Sequencer.Scope.ACCOUNT && account == null) {
            return; // cannot tell which partition it belonged to
        }
        sequencer.skip(sequencer.partitionKey(account), seq);
    }

    /** Points duplicate-of-duplicate chains at the record that owns the business transaction. */
    private ProcessingRecord canonical(ProcessingRecord r) {
        Long parent = r.duplicateOfReceipt();
        return parent == null ? r : store.findByReceipt(parent).orElse(r);
    }
}
