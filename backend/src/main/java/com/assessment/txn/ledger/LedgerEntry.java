package com.assessment.txn.ledger;

import com.assessment.txn.domain.TransactionType;

import java.math.BigDecimal;
import java.time.Instant;

/** An immutable, append-only ledger line. {@code transactionId} is unique across the ledger. */
public record LedgerEntry(
        long entryNo,
        String transactionId,
        String accountId,
        TransactionType type,
        BigDecimal delta,
        BigDecimal balanceAfter,
        String currency,
        String reversesTransactionId,
        Instant postedAt) {
}
