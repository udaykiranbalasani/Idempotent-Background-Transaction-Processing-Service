package com.assessment.txn.ledger;

import com.assessment.txn.domain.TransactionRequest;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Port to the system of record that holds balances (core banking, a database, a downstream API).
 * <p>
 * Contract: {@link #post} is idempotent on {@code transactionId}. Posting the same transaction twice
 * returns {@code ALREADY_APPLIED} with the original entry and changes nothing. This is the last line of
 * defence that makes retries safe even when an acknowledgement is lost.
 * Implementations may throw {@link TransientFailureException} for retryable infrastructure errors.
 */
public interface LedgerGateway {

    PostingResult post(TransactionRequest transaction);

    Optional<LedgerEntry> findByTransactionId(String transactionId);

    List<LedgerEntry> entries();

    Map<String, BigDecimal> balances();
}
