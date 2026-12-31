package com.assessment.txn.domain;

import java.math.BigDecimal;

/**
 * Pure business rules for applying a transaction to an account. No locking, no storage:
 * the ledger supplies a consistent snapshot and commits the decision atomically.
 */
public final class PostingRules {

    private PostingRules() {
    }

    /** Snapshot of an account; {@code null} currency means the account has never been posted to. */
    public record AccountSnapshot(String currency, BigDecimal balance) {
        public static AccountSnapshot empty() {
            return new AccountSnapshot(null, BigDecimal.ZERO.setScale(2));
        }
    }

    /** The entry being reversed, as seen by the rules. */
    public record ReversalTarget(String accountId, TransactionType type, BigDecimal amount, boolean alreadyReversed) {
    }

    public record Decision(boolean accepted, BigDecimal delta, BigDecimal newBalance, ErrorCode error, String detail) {
        static Decision accept(BigDecimal delta, BigDecimal newBalance) {
            return new Decision(true, delta, newBalance, null, null);
        }

        static Decision reject(ErrorCode error, String detail) {
            return new Decision(false, null, null, error, detail);
        }
    }

    public static Decision evaluate(AccountSnapshot account, TransactionRequest txn, ReversalTarget target) {
        if (account.currency() != null && !account.currency().equals(txn.currency())) {
            return Decision.reject(ErrorCode.CURRENCY_MISMATCH, "transaction currency differs from account currency");
        }

        BigDecimal delta = switch (txn.type()) {
            case CREDIT -> txn.amount();
            case DEBIT -> txn.amount().negate();
            case REVERSAL -> null;
        };

        if (txn.type() == TransactionType.REVERSAL) {
            if (target == null || !target.accountId().equals(txn.accountId())
                    || target.type() == TransactionType.REVERSAL) {
                return Decision.reject(ErrorCode.REVERSAL_TARGET_NOT_FOUND,
                        "no reversible processed transaction with that id on this account");
            }
            if (target.alreadyReversed()) {
                return Decision.reject(ErrorCode.ALREADY_REVERSED, "target transaction was already reversed");
            }
            if (target.amount().compareTo(txn.amount()) != 0) {
                return Decision.reject(ErrorCode.REVERSAL_AMOUNT_MISMATCH, "reversal amount must equal original amount");
            }
            // Compensating entry: undo the original effect.
            delta = target.type() == TransactionType.CREDIT ? txn.amount().negate() : txn.amount();
        }

        BigDecimal newBalance = account.balance().add(delta);
        if (newBalance.signum() < 0) {
            return Decision.reject(ErrorCode.INSUFFICIENT_FUNDS, "posting would make the balance negative");
        }
        return Decision.accept(delta, newBalance);
    }
}
