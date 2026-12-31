package com.assessment.txn;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ledger.LedgerEntry;
import com.assessment.txn.observability.ProcessingReport;
import com.assessment.txn.processing.TransactionProcessingService;
import org.junit.jupiter.api.Test;

import java.util.List;

import static com.assessment.txn.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/** The L2 "suggested test data" table (section 9.8), end to end, with the expected outcome of each row. */
class SuggestedScenarioTest {

    @Test
    void suggestedDataProducesExpectedOutcomes() throws Exception {
        try (TransactionProcessingService s = service(fastConfig().withFaults("TXN-2005:FAIL_AFTER_APPLY*1"))) {
            suggestedData().forEach(s::submit);
            drain(s);

            // Row 1: arrived before seq 1 -> PENDING, then processed once seq 1 completed.
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-2"));
            assertTrue(byRequest(s, "REQ-2").history().stream().anyMatch(h -> h.to() == TransactionStatus.PENDING));
            // Row 2
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-1"));
            // Row 3: duplicate of the business transaction TXN-2002
            assertEquals(TransactionStatus.DUPLICATE, status(s, "REQ-2-DUP"));
            assertEquals(byRequest(s, "REQ-2").receiptNo(), byRequest(s, "REQ-2-DUP").duplicateOfReceipt());
            // Row 4
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-3"));
            // Row 5: negative amount
            assertEquals(TransactionStatus.FAILED, status(s, "REQ-4"));
            assertEquals(ErrorCode.VALIDATION_FAILED, byRequest(s, "REQ-4").errorCode());
            // Row 6: transient failure once, then processed on attempt 2 without double posting
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-5"));
            assertEquals(2, byRequest(s, "REQ-5").attempts());

            // Ledger effects: exactly one entry per unique valid transaction, applied in sequence order.
            List<String> ledgerOrder = s.ledger().entries().stream().map(LedgerEntry::transactionId).toList();
            assertEquals(List.of("TXN-2001", "TXN-2002", "TXN-2003", "TXN-2005"), ledgerOrder);
            assertEquals(money("85"), balance(s, "ACC-201"));
            assertEquals(money("500"), balance(s, "ACC-203"));
            assertFalse(s.ledger().balances().containsKey("ACC-202"));

            ProcessingReport report = s.report();
            assertEquals(4L, report.countsByStatus().get(TransactionStatus.PROCESSED));
            assertEquals(1L, report.countsByStatus().get(TransactionStatus.DUPLICATE));
            assertEquals(1L, report.countsByStatus().get(TransactionStatus.FAILED));
            assertEquals(1L, report.retriesScheduled());
            assertEquals(1L, report.idempotentLedgerReplays());
            assertTrue(report.reconciliationIssues().isEmpty(), report.reconciliationIssues().toString());
            assertTrue(report.sequenceGaps().isEmpty());
        }
    }

    @Test
    void reprocessingTheWholeBatchAgainChangesNothing() throws Exception {
        try (TransactionProcessingService s = service()) {
            suggestedData().forEach(s::submit);
            drain(s);
            var balancesBefore = s.ledger().balances();
            int entriesBefore = s.ledger().entries().size();

            suggestedData().forEach(s::submit); // full upstream replay of the batch
            drain(s);

            assertEquals(balancesBefore, s.ledger().balances());
            assertEquals(entriesBefore, s.ledger().entries().size());
            // Every valid request of the replayed batch is a DUPLICATE; the invalid one is rejected again.
            long dupes = s.store().all().stream().filter(r -> r.status() == TransactionStatus.DUPLICATE).count();
            assertEquals(1 + 5, dupes);
        }
    }
}
