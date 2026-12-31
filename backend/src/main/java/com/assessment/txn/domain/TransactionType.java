package com.assessment.txn.domain;

/** Business transaction types supported by the posting rules. */
public enum TransactionType {
    CREDIT,
    DEBIT,
    /** Reverses a previously processed CREDIT or DEBIT on the same account (compensating entry). */
    REVERSAL
}
