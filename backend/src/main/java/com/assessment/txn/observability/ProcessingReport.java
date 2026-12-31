package com.assessment.txn.observability;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ledger.LedgerEntry;
import com.assessment.txn.ledger.LedgerGateway;
import com.assessment.txn.ordering.Sequencer;
import com.assessment.txn.store.TransactionStateStore;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

/** Point-in-time processing report (L2-FR-11) with a reconciliation check between state and ledger. */
public record ProcessingReport(
        Instant generatedAt,
        int totalReceived,
        Map<TransactionStatus, Long> countsByStatus,
        Map<ErrorCode, Long> failuresByReason,
        long uniqueTransactionsProcessed,
        long ledgerEntries,
        long retriesScheduled,
        long idempotentLedgerReplays,
        List<Sequencer.Gap> sequenceGaps,
        List<String> reconciliationIssues,
        Map<String, BigDecimal> balancesByMaskedAccount,
        Map<String, Long> metrics,
        List<RecordLine> records) {

    public record RecordLine(long receipt, String requestId, String transactionId, Long sequence, String type,
                             String account, TransactionStatus status, int attempts, String reason,
                             Long duplicateOf) {
    }

    public static ProcessingReport build(Instant now, TransactionStateStore store, LedgerGateway ledger,
                                         Sequencer sequencer, Metrics metrics) {
        List<ProcessingRecord> all = store.all();
        Map<TransactionStatus, Long> byStatus = new EnumMap<>(TransactionStatus.class);
        for (TransactionStatus s : TransactionStatus.values()) {
            byStatus.put(s, 0L);
        }
        Map<ErrorCode, Long> byReason = new EnumMap<>(ErrorCode.class);
        List<RecordLine> lines = new ArrayList<>();
        Map<String, Long> processedPerTxn = new TreeMap<>();

        for (ProcessingRecord r : all) {
            TransactionStatus status = r.status();
            byStatus.merge(status, 1L, Long::sum);
            if (status == TransactionStatus.FAILED && r.errorCode() != null) {
                byReason.merge(r.errorCode(), 1L, Long::sum);
            }
            if (status == TransactionStatus.PROCESSED) {
                processedPerTxn.merge(r.safeTransactionId(), 1L, Long::sum);
            }
            lines.add(new RecordLine(
                    r.receiptNo(), r.safeRequestId(), r.safeTransactionId(),
                    r.request().map(t -> t.sequenceNumber()).orElse(null),
                    r.request().map(t -> t.type().name()).orElse(null),
                    Masking.account(r.safeAccountId()),
                    status, r.attempts(),
                    status == TransactionStatus.FAILED ? r.errorCode() + ": " + r.errorDetail()
                            : status == TransactionStatus.DUPLICATE ? "duplicate" : null,
                    r.duplicateOfReceipt()));
        }

        List<LedgerEntry> entries = ledger.entries();
        List<String> issues = new ArrayList<>();
        processedPerTxn.forEach((txn, n) -> {
            if (n > 1) {
                issues.add("DOUBLE_PROCESSING: " + txn + " marked PROCESSED " + n + " times");
            }
            if (ledger.findByTransactionId(txn).isEmpty()) {
                issues.add("PROCESSED_WITHOUT_LEDGER_ENTRY: " + txn);
            }
        });
        for (LedgerEntry e : entries) {
            Optional<ProcessingRecord> owner = store.findOwner(e.transactionId());
            if (owner.isEmpty() || owner.get().status() != TransactionStatus.PROCESSED) {
                issues.add("LEDGER_ENTRY_WITHOUT_PROCESSED_STATE: " + e.transactionId() + " (state "
                        + owner.map(o -> o.status() + "/" + o.errorCode()).orElse("unknown")
                        + ") - likely a lost acknowledgement; replay the record to reconcile");
            }
        }

        Map<String, BigDecimal> balances = new LinkedHashMap<>();
        ledger.balances().forEach((acc, bal) -> balances.put(Masking.account(acc), bal));

        return new ProcessingReport(now, all.size(), byStatus, byReason, processedPerTxn.size(), entries.size(),
                metrics.count("events.RETRY_SCHEDULED"), countIdempotentReplays(all), sequencer.gaps(), issues,
                balances, metrics.snapshot(), lines);
    }

    private static long countIdempotentReplays(List<ProcessingRecord> all) {
        return all.stream()
                .flatMap(r -> r.history().stream())
                .filter(h -> h.note() != null && h.note().contains("idempotent replay"))
                .count();
    }

    /** Human-readable rendering for the console. */
    public String render() {
        StringBuilder sb = new StringBuilder();
        sb.append("\n================ TRANSACTION PROCESSING REPORT ================\n");
        sb.append(String.format("Generated at          : %s%n", generatedAt));
        sb.append(String.format("Requests received     : %d%n", totalReceived));
        sb.append(String.format("Unique txns processed : %d%n", uniqueTransactionsProcessed));
        sb.append(String.format("Ledger entries        : %d%n", ledgerEntries));
        sb.append(String.format("Retries scheduled     : %d%n", retriesScheduled));
        sb.append(String.format("Idempotent ledger hits: %d  (retry after lost ack, no double posting)%n",
                idempotentLedgerReplays));

        sb.append("\n-- Final status counts --\n");
        countsByStatus.forEach((s, n) -> sb.append(String.format("  %-14s %d%n", s, n)));

        if (!failuresByReason.isEmpty()) {
            sb.append("\n-- Failures by reason --\n");
            failuresByReason.forEach((c, n) -> sb.append(String.format("  %-26s %d%n", c, n)));
        }

        sb.append("\n-- Records (in arrival order) --\n");
        sb.append(String.format("  %-4s %-12s %-10s %-4s %-8s %-9s %-14s %-3s %s%n",
                "#", "requestId", "txnId", "seq", "type", "account", "status", "att", "detail"));
        for (RecordLine l : records) {
            String detail = l.reason() == null ? "" : l.reason();
            if (l.duplicateOf() != null) {
                detail = "duplicate of #" + l.duplicateOf();
            }
            sb.append(String.format("  %-4d %-12s %-10s %-4s %-8s %-9s %-14s %-3d %s%n",
                    l.receipt(), nz(l.requestId()), nz(l.transactionId()), l.sequence() == null ? "-" : l.sequence(),
                    nz(l.type()), nz(l.account()), l.status(), l.attempts(), detail));
        }

        sb.append("\n-- Sequence gaps (parked PENDING records) --\n");
        if (sequenceGaps.isEmpty()) {
            sb.append("  none\n");
        } else {
            sequenceGaps.forEach(g -> sb.append(String.format("  partition=%s nextExpected=%d missing=%s parked=%d%n",
                    g.partition(), g.nextExpected(), g.missing(), g.parkedCount())));
        }

        sb.append("\n-- Reconciliation (state store vs ledger) --\n");
        if (reconciliationIssues.isEmpty()) {
            sb.append("  OK: every PROCESSED transaction has exactly one ledger entry, and vice versa\n");
        } else {
            reconciliationIssues.forEach(i -> sb.append("  ! ").append(i).append('\n'));
        }

        sb.append("\n-- Balances (masked accounts) --\n");
        balancesByMaskedAccount.forEach((a, b) -> sb.append(String.format("  %-10s %s%n", a, b.toPlainString())));
        sb.append("===============================================================\n");
        return sb.toString();
    }

    private static String nz(String s) {
        return s == null ? "-" : s;
    }
}
