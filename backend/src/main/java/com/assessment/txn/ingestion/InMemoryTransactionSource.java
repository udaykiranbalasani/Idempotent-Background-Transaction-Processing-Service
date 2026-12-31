package com.assessment.txn.ingestion;

import com.assessment.txn.domain.RawTransactionRequest;

import java.util.List;
import java.util.function.Consumer;

/** Source backed by a list: used in tests and as a stand-in for a mocked queue. */
public final class InMemoryTransactionSource implements TransactionSource {

    private final List<RawTransactionRequest> records;

    public InMemoryTransactionSource(List<RawTransactionRequest> records) {
        this.records = List.copyOf(records);
    }

    @Override
    public String name() {
        return "in-memory(" + records.size() + ")";
    }

    @Override
    public void forEach(Consumer<RawTransactionRequest> consumer) {
        records.forEach(consumer);
    }
}
