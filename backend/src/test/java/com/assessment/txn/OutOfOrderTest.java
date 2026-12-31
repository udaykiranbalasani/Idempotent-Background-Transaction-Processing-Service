package com.assessment.txn;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ledger.LedgerEntry;
import com.assessment.txn.ordering.Sequencer;
import com.assessment.txn.processing.TransactionProcessingService;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.LongStream;

import static com.assessment.txn.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

class OutOfOrderTest {

    @Test
    void debitArrivingBeforeItsFundingCreditStillSucceeds() throws Exception {
        // Without ordering this debit would fail with INSUFFICIENT_FUNDS.
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-1", "DEBIT", "60"));
            assertEquals(TransactionStatus.PENDING, status(s, "REQ-2"));
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            drain(s);

            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-2"));
            assertEquals(money("40"), balance(s, "ACC-1"));
        }
    }

    @Test
    void shuffledBatchIsAppliedStrictlyInSequenceOrder() throws Exception {
        List<RawTransactionRequest> batch = new ArrayList<>();
        for (long seq = 1; seq <= 200; seq++) {
            batch.add(txn("TXN-" + seq, "REQ-" + seq, seq, "ACC-" + (seq % 3), seq % 4 == 0 ? "DEBIT" : "CREDIT",
                    seq % 4 == 0 ? "1" : "2"));
        }
        Collections.shuffle(batch, new Random(42));

        try (TransactionProcessingService s = service(fastConfig().withWorkers(8))) {
            batch.forEach(s::submit);
            drain(s);

            List<String> applied = s.ledger().entries().stream().map(LedgerEntry::transactionId).toList();
            List<String> expected = LongStream.rangeClosed(1, 200).mapToObj(i -> "TXN-" + i).toList();
            assertEquals(expected, applied);
        }
    }

    @Test
    void missingSequenceParksLaterRequestsAndIsReportedAsGap() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "10"));
            s.submit(txn("TXN-3", "REQ-3", 3, "ACC-1", "CREDIT", "10"));
            s.submit(txn("TXN-4", "REQ-4", 4, "ACC-1", "CREDIT", "10"));
            drain(s);

            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-1"));
            assertEquals(TransactionStatus.PENDING, status(s, "REQ-3"));
            assertEquals(TransactionStatus.PENDING, status(s, "REQ-4"));
            List<Sequencer.Gap> gaps = s.report().sequenceGaps();
            assertEquals(1, gaps.size());
            assertEquals(List.of(2L), gaps.get(0).missing());
            assertEquals(2, gaps.get(0).parkedCount());

            // The late message arrives: everything parked behind it drains.
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-1", "CREDIT", "10"));
            drain(s);
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-4"));
            assertTrue(s.report().sequenceGaps().isEmpty());
            assertEquals(money("40"), balance(s, "ACC-1"));
        }
    }

    @Test
    void invalidRecordReleasesItsSequenceSlotSoTheBatchContinues() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-3", "REQ-3", 3, "ACC-1", "CREDIT", "10"));
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "10"));
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-1", "CREDIT", "-5")); // invalid
            drain(s);

            assertEquals(ErrorCode.VALIDATION_FAILED, byRequest(s, "REQ-2").errorCode());
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-3"));
            assertEquals(money("20"), balance(s, "ACC-1"));
        }
    }

    @Test
    void validRecordCanTakeOverAFutureSlotMarkedByAGarbledCopy() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-3", "REQ-3", 3, "ACC-1", "CRDIT", "10"));  // garbled copy of seq 3
            s.submit(txn("TXN-3", "REQ-3", 3, "ACC-1", "CREDIT", "10")); // good copy
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "10"));
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-1", "CREDIT", "10"));
            drain(s);
            assertEquals(TransactionStatus.PROCESSED, byRequest(s, "REQ-3", 1).status());
            assertEquals(money("30"), balance(s, "ACC-1"));
        }
    }

    @Test
    void reusedOrStaleSequenceNumberIsRejectedAsConflict() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "10"));
            drain(s);
            s.submit(txn("TXN-9", "REQ-9", 1, "ACC-1", "CREDIT", "10")); // seq 1 already consumed
            s.submit(txn("TXN-5", "REQ-5", 5, "ACC-1", "CREDIT", "10"));
            s.submit(txn("TXN-6", "REQ-6", 5, "ACC-1", "CREDIT", "10")); // seq 5 already taken (parked)
            drain(s);
            assertEquals(ErrorCode.SEQUENCE_CONFLICT, byRequest(s, "REQ-9").errorCode());
            assertEquals(ErrorCode.SEQUENCE_CONFLICT, byRequest(s, "REQ-6").errorCode());
            assertEquals(TransactionStatus.PENDING, status(s, "REQ-5"));
            assertEquals(money("10"), balance(s, "ACC-1"));
        }
    }

    @Test
    void accountScopeOrdersPerAccountAndDoesNotBlockOtherAccounts() throws Exception {
        try (TransactionProcessingService s = accountScoped()) {
            s.submit(txn("A-2", "RA-2", 2, "ACC-A", "DEBIT", "5"));   // waits for ACC-A seq 1
            s.submit(txn("B-1", "RB-1", 1, "ACC-B", "CREDIT", "7"));  // independent sequence
            s.submit(txn("B-2", "RB-2", 2, "ACC-B", "DEBIT", "2"));
            drain(s);
            assertEquals(TransactionStatus.PENDING, status(s, "RA-2"));
            assertEquals(money("5"), balance(s, "ACC-B"));

            s.submit(txn("A-1", "RA-1", 1, "ACC-A", "CREDIT", "10"));
            drain(s);
            assertEquals(TransactionStatus.PROCESSED, status(s, "RA-2"));
            assertEquals(money("5"), balance(s, "ACC-A"));
        }
    }
}
