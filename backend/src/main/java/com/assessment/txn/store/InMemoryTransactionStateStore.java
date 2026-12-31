package com.assessment.txn.store;

import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.RawTransactionRequest;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/** Thread-safe in-memory implementation. State is lost on restart (see design notes for the durable version). */
public final class InMemoryTransactionStateStore implements TransactionStateStore {

    private final Clock clock;
    private final AtomicLong receiptSeq = new AtomicLong();
    private final Map<Long, ProcessingRecord> byReceipt = new ConcurrentSkipListMap<>();
    private final Map<String, ProcessingRecord> byRequestId = new ConcurrentHashMap<>();
    private final Map<String, TransactionClaim> byTransactionId = new ConcurrentHashMap<>();

    public InMemoryTransactionStateStore(Clock clock) {
        this.clock = clock;
    }

    @Override
    public ProcessingRecord create(RawTransactionRequest raw) {
        ProcessingRecord record = new ProcessingRecord(receiptSeq.incrementAndGet(), raw, clock);
        byReceipt.put(record.receiptNo(), record);
        return record;
    }

    @Override
    public Optional<ProcessingRecord> claimRequestId(String requestId, ProcessingRecord claimant) {
        return Optional.ofNullable(byRequestId.putIfAbsent(requestId, claimant));
    }

    @Override
    public Optional<TransactionClaim> claimTransactionId(String transactionId, String fingerprint,
                                                         ProcessingRecord claimant) {
        return Optional.ofNullable(byTransactionId.putIfAbsent(transactionId, new TransactionClaim(fingerprint, claimant)));
    }

    @Override
    public Optional<ProcessingRecord> findByReceipt(long receiptNo) {
        return Optional.ofNullable(byReceipt.get(receiptNo));
    }

    @Override
    public Optional<ProcessingRecord> findOwner(String transactionId) {
        return Optional.ofNullable(byTransactionId.get(transactionId)).map(TransactionClaim::owner);
    }

    @Override
    public List<ProcessingRecord> all() {
        return new ArrayList<>(byReceipt.values());
    }
}
