package com.assessment.txn.ledger;

import com.assessment.txn.domain.TransactionRequest;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Decorator that injects scripted transient failures around a real ledger (chaos-testing seam). */
public final class FaultInjectingLedger implements LedgerGateway {

    private final LedgerGateway delegate;
    private final FaultPlan plan;

    public FaultInjectingLedger(LedgerGateway delegate, FaultPlan plan) {
        this.delegate = delegate;
        this.plan = plan;
    }

    @Override
    public PostingResult post(TransactionRequest transaction) {
        FaultPlan.FaultMode fault = plan.next(transaction.transactionId());
        if (fault == FaultPlan.FaultMode.FAIL_BEFORE_APPLY) {
            throw new TransientFailureException("simulated connect timeout before ledger call");
        }
        PostingResult result = delegate.post(transaction);
        if (fault == FaultPlan.FaultMode.FAIL_AFTER_APPLY) {
            throw new TransientFailureException("simulated lost acknowledgement after ledger call");
        }
        return result;
    }

    @Override
    public Optional<LedgerEntry> findByTransactionId(String transactionId) {
        return delegate.findByTransactionId(transactionId);
    }

    @Override
    public List<LedgerEntry> entries() {
        return delegate.entries();
    }

    @Override
    public Map<String, BigDecimal> balances() {
        return delegate.balances();
    }
}
