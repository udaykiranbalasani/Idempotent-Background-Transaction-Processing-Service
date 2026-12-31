package com.assessment.txn.ledger;

import com.assessment.txn.domain.PostingRules;
import com.assessment.txn.domain.PostingRules.AccountSnapshot;
import com.assessment.txn.domain.PostingRules.Decision;
import com.assessment.txn.domain.PostingRules.ReversalTarget;
import com.assessment.txn.domain.TransactionRequest;
import com.assessment.txn.domain.TransactionType;

import java.math.BigDecimal;
import java.time.Clock;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-memory ledger. Each account has its own lock. Inside that lock the idempotency check, the rule
 * evaluation and the commit (entry + balance + reversal marker) run as one atomic unit, so a reader
 * never sees a balance without its entry or the reverse.
 * <p>
 * Production equivalent: one DB transaction with a UNIQUE constraint on ledger_entry.transaction_id
 * and {@code SELECT ... FOR UPDATE} on the account row.
 */
public final class InMemoryLedger implements LedgerGateway {

    private final Clock clock;
    private final AtomicLong entrySeq = new AtomicLong();
    private final Map<String, Object> accountLocks = new ConcurrentHashMap<>();
    private final Map<String, AccountSnapshot> accounts = new ConcurrentHashMap<>();
    private final Map<String, LedgerEntry> entriesByTxn = new ConcurrentHashMap<>();
    private final Set<String> reversedTxns = ConcurrentHashMap.newKeySet();

    public InMemoryLedger(Clock clock) {
        this.clock = clock;
    }

    @Override
    public PostingResult post(TransactionRequest txn) {
        synchronized (accountLocks.computeIfAbsent(txn.accountId(), k -> new Object())) {
            LedgerEntry existing = entriesByTxn.get(txn.transactionId());
            if (existing != null) {
                return PostingResult.alreadyApplied(existing);
            }

            AccountSnapshot account = accounts.getOrDefault(txn.accountId(), AccountSnapshot.empty());
            ReversalTarget target = null;
            if (txn.type() == TransactionType.REVERSAL) {
                LedgerEntry original = entriesByTxn.get(txn.originalTransactionId());
                if (original != null) {
                    target = new ReversalTarget(original.accountId(), original.type(), original.delta().abs(),
                            reversedTxns.contains(original.transactionId()));
                }
            }

            Decision decision = PostingRules.evaluate(account, txn, target);
            if (!decision.accepted()) {
                return PostingResult.rejected(decision.error(), decision.detail());
            }

            // Commit: nothing below can fail for a business reason, so the state never ends up half-applied.
            LedgerEntry entry = new LedgerEntry(entrySeq.incrementAndGet(), txn.transactionId(), txn.accountId(),
                    txn.type(), decision.delta(), decision.newBalance(), txn.currency(),
                    txn.originalTransactionId(), clock.instant());
            entriesByTxn.put(txn.transactionId(), entry);
            accounts.put(txn.accountId(), new AccountSnapshot(txn.currency(), decision.newBalance()));
            if (txn.type() == TransactionType.REVERSAL) {
                reversedTxns.add(txn.originalTransactionId());
            }
            return PostingResult.applied(entry);
        }
    }

    @Override
    public Optional<LedgerEntry> findByTransactionId(String transactionId) {
        return Optional.ofNullable(entriesByTxn.get(transactionId));
    }

    @Override
    public List<LedgerEntry> entries() {
        List<LedgerEntry> list = new ArrayList<>(entriesByTxn.values());
        list.sort(Comparator.comparingLong(LedgerEntry::entryNo));
        return list;
    }

    @Override
    public Map<String, BigDecimal> balances() {
        Map<String, BigDecimal> result = new TreeMap<>();
        accounts.forEach((id, snap) -> result.put(id, snap.balance()));
        return result;
    }
}
