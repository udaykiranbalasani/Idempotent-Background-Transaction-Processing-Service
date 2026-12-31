package com.assessment.txn;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.TransactionRequest;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ledger.FaultPlan;
import com.assessment.txn.ledger.FaultPlan.FaultMode;
import com.assessment.txn.ledger.InMemoryLedger;
import com.assessment.txn.ledger.LedgerEntry;
import com.assessment.txn.ledger.LedgerGateway;
import com.assessment.txn.ledger.PostingResult;
import com.assessment.txn.observability.ProcessingReport;
import com.assessment.txn.processing.TransactionProcessingService;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.assessment.txn.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

class RetryAndRecoveryTest {

    @Test
    void transientFailureBeforeApplyIsRetriedAndProcessedOnce() throws Exception {
        try (TransactionProcessingService s = service(fastConfig().withFaults("TXN-1:FAIL_BEFORE_APPLY*2"))) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            drain(s);

            ProcessingRecord r = byRequest(s, "REQ-1");
            assertEquals(TransactionStatus.PROCESSED, r.status());
            assertEquals(3, r.attempts());
            assertEquals(2, r.history().stream().filter(h -> h.to() == TransactionStatus.RETRY_PENDING).count());
            assertEquals(1, s.ledger().entries().size());
            assertEquals(money("100"), balance(s, "ACC-1"));
        }
    }

    @Test
    void lostAcknowledgementIsRetriedWithoutDoublePosting() throws Exception {
        try (TransactionProcessingService s = service(fastConfig().withFaults("TXN-1:FAIL_AFTER_APPLY*2"))) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            drain(s);

            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-1"));
            assertEquals(3, byRequest(s, "REQ-1").attempts());
            // The ledger was hit 3 times and applied once.
            assertEquals(1, s.ledger().entries().size());
            assertEquals(money("100"), balance(s, "ACC-1"));
            assertEquals(1, s.report().idempotentLedgerReplays());
        }
    }

    @Test
    void retriedRecordKeepsLaterSequencesBehindIt() throws Exception {
        try (TransactionProcessingService s = service(fastConfig().withFaults("TXN-1:FAIL_BEFORE_APPLY*2"))) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-1", "DEBIT", "100")); // needs the credit to be applied first
            drain(s);
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-2"));
            assertEquals(money("0"), balance(s, "ACC-1"));
        }
    }

    @Test
    void retryExhaustionMarksFailedAndDoesNotBlockTheStream() throws Exception {
        try (TransactionProcessingService s = service(fastConfig().withFaults("TXN-1:FAIL_BEFORE_APPLY*10"))) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-2", "CREDIT", "5"));
            drain(s);

            ProcessingRecord failed = byRequest(s, "REQ-1");
            assertEquals(TransactionStatus.FAILED, failed.status());
            assertEquals(ErrorCode.RETRY_EXHAUSTED, failed.errorCode());
            assertEquals(3, failed.attempts());
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-2"));
            assertEquals(List.of(failed), s.deadLetters());
            assertTrue(s.ledger().findByTransactionId("TXN-1").isEmpty());
        }
    }

    @Test
    void replayAfterOutageRecoversFailedRecordExactlyOnce() throws Exception {
        try (TransactionProcessingService s = service(fastConfig().withFaults("TXN-1:FAIL_BEFORE_APPLY*10"))) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            drain(s);
            assertEquals(TransactionStatus.FAILED, status(s, "REQ-1"));

            s.faultPlan().clear();
            assertEquals(1, s.replayAllRetryable());
            drain(s);

            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-1"));
            assertEquals(1, s.ledger().entries().size());
            assertTrue(s.deadLetters().isEmpty());
        }
    }

    @Test
    void reconciliationFlagsLostAckExhaustionAndReplayHealsIt() throws Exception {
        // Ledger applied the posting, but every ack was lost: state says FAILED while the money moved.
        try (TransactionProcessingService s = service(fastConfig().withFaults("TXN-1:FAIL_AFTER_APPLY*10"))) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            drain(s);

            ProcessingReport before = s.report();
            assertEquals(1, before.reconciliationIssues().size());
            assertTrue(before.reconciliationIssues().get(0).startsWith("LEDGER_ENTRY_WITHOUT_PROCESSED_STATE"));

            s.faultPlan().clear();
            s.replay(byRequest(s, "REQ-1").receiptNo());
            drain(s);

            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-1"));
            assertTrue(s.report().reconciliationIssues().isEmpty());
            assertEquals(1, s.ledger().entries().size());
            assertEquals(money("100"), balance(s, "ACC-1"));
        }
    }

    @Test
    void nonRetryableFailuresCannotBeReplayed() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "DEBIT", "100")); // insufficient funds
            drain(s);
            ProcessingRecord r = byRequest(s, "REQ-1");
            assertEquals(ErrorCode.INSUFFICIENT_FUNDS, r.errorCode());
            assertEquals(0, s.replayAllRetryable());
            assertThrows(IllegalStateException.class, () -> s.replay(r.receiptNo()));
        }
    }

    @Test
    void unexpectedLedgerErrorIsIsolatedAndWorkerKeepsRunning() throws Exception {
        LedgerGateway real = new InMemoryLedger(Clock.systemUTC());
        LedgerGateway exploding = new LedgerGateway() {
            @Override
            public PostingResult post(TransactionRequest t) {
                if (t.transactionId().equals("TXN-1")) {
                    throw new IllegalStateException("boom: secret internal detail");
                }
                return real.post(t);
            }

            @Override
            public Optional<LedgerEntry> findByTransactionId(String id) {
                return real.findByTransactionId(id);
            }

            @Override
            public List<LedgerEntry> entries() {
                return real.entries();
            }

            @Override
            public Map<String, BigDecimal> balances() {
                return real.balances();
            }
        };
        try (TransactionProcessingService s = new TransactionProcessingService(fastConfig(), Clock.systemUTC(), null, exploding)) {
            s.start();
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "10"));
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-1", "CREDIT", "10"));
            drain(s);
            ProcessingRecord r = byRequest(s, "REQ-1");
            assertEquals(ErrorCode.UNEXPECTED_ERROR, r.errorCode());
            assertEquals("IllegalStateException", r.errorDetail()); // no internal message leaked
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-2"));
        }
    }

    @Test
    void faultPlanSpecIsParsedAndBadSpecRejected() throws Exception {
        try (TransactionProcessingService s = service(fastConfig()
                .withFaults("TXN-1:FAIL_BEFORE_APPLY*2, TXN-2:fail_after_apply"))) {
            s.faultPlan().add("TXN-3", FaultMode.FAIL_BEFORE_APPLY, 1);
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "1"));
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-1", "CREDIT", "1"));
            s.submit(txn("TXN-3", "REQ-3", 3, "ACC-1", "CREDIT", "1"));
            drain(s);
            assertEquals(3, byRequest(s, "REQ-1").attempts());
            assertEquals(2, byRequest(s, "REQ-2").attempts());
            assertEquals(2, byRequest(s, "REQ-3").attempts());
            assertEquals(3, s.ledger().entries().size());
        }
        assertThrows(IllegalArgumentException.class, () -> FaultPlan.parse("nonsense"));
        assertThrows(IllegalArgumentException.class, () -> FaultPlan.parse("TXN-1:EXPLODE"));
    }
}
