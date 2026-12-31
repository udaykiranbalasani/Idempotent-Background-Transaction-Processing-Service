package com.assessment.txn;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.processing.TransactionProcessingService;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static com.assessment.txn.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

class IdempotencyTest {

    @Test
    void sameRequestIdReplayedIsDuplicateAndPostsOnce() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            drain(s);
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            drain(s);

            assertEquals(TransactionStatus.PROCESSED, byRequest(s, "REQ-1", 0).status());
            assertEquals(TransactionStatus.DUPLICATE, byRequest(s, "REQ-1", 1).status());
            assertEquals(TransactionStatus.DUPLICATE, byRequest(s, "REQ-1", 2).status());
            assertEquals(1, s.ledger().entries().size());
            assertEquals(money("100"), balance(s, "ACC-1"));
        }
    }

    @Test
    void newRequestIdForSameTransactionIsDuplicateEvenWhenItArrivesMuchLater() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            for (int i = 2; i <= 20; i++) {
                s.submit(txn("TXN-" + i, "REQ-" + i, i, "ACC-1", "CREDIT", "1"));
            }
            s.submit(txn("TXN-1", "REQ-1-RETRY", 1, "ACC-1", "CREDIT", "100.00")); // same amount, other scale
            drain(s);

            ProcessingRecord dup = byRequest(s, "REQ-1-RETRY");
            assertEquals(TransactionStatus.DUPLICATE, dup.status());
            assertEquals(byRequest(s, "REQ-1").receiptNo(), dup.duplicateOfReceipt());
            assertEquals(20, s.ledger().entries().size());
            assertEquals(money("119"), balance(s, "ACC-1"));
        }
    }

    @Test
    void duplicateOfAStillPendingRequestIsDetected() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-2", "REQ-2", 2, "ACC-1", "CREDIT", "10"));      // parked: waiting for seq 1
            s.submit(txn("TXN-2", "REQ-2-DUP", 2, "ACC-1", "CREDIT", "10"));  // dup while original is PENDING
            assertEquals(TransactionStatus.PENDING, status(s, "REQ-2"));
            assertEquals(TransactionStatus.DUPLICATE, status(s, "REQ-2-DUP"));

            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "5"));
            drain(s);
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-2"));
            assertEquals(2, s.ledger().entries().size());
        }
    }

    @Test
    void sameTransactionIdWithDifferentPayloadIsConflictAndNeverApplied() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "100"));
            s.submit(txn("TXN-1", "REQ-1-TAMPERED", 1, "ACC-1", "CREDIT", "1000"));
            drain(s);

            ProcessingRecord conflict = byRequest(s, "REQ-1-TAMPERED");
            assertEquals(TransactionStatus.FAILED, conflict.status());
            assertEquals(ErrorCode.IDEMPOTENCY_CONFLICT, conflict.errorCode());
            assertEquals(TransactionStatus.PROCESSED, status(s, "REQ-1"));
            assertEquals(money("100"), balance(s, "ACC-1"));
        }
    }

    @Test
    void rejectedRequestDoesNotBurnItsIdempotencyKey() throws Exception {
        try (TransactionProcessingService s = service()) {
            s.submit(txn("TXN-1", "REQ-1", 1, "ACC-1", "CREDIT", "abc"));  // invalid, releases seq 1
            s.submit(txn("TXN-1", "REQ-1", 2, "ACC-1", "CREDIT", "100"));  // corrected resubmission, new seq
            drain(s);
            assertEquals(TransactionStatus.FAILED, byRequest(s, "REQ-1", 0).status());
            assertEquals(TransactionStatus.PROCESSED, byRequest(s, "REQ-1", 1).status());
            assertEquals(money("100"), balance(s, "ACC-1"));
        }
    }

    @Test
    void concurrentCopiesOfTheSameRequestProduceExactlyOneWinner() throws Exception {
        try (TransactionProcessingService s = service(fastConfig().withWorkers(8))) {
            int copies = 64;
            ExecutorService pool = Executors.newFixedThreadPool(16);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < copies; i++) {
                String reqId = i % 2 == 0 ? "REQ-1" : "REQ-1-" + i;
                futures.add(pool.submit(() -> {
                    start.await();
                    return s.submit(txn("TXN-1", reqId, 1, "ACC-1", "CREDIT", "100"));
                }));
            }
            start.countDown();
            for (Future<?> f : futures) {
                f.get();
            }
            pool.shutdown();
            drain(s);

            long processed = s.store().all().stream().filter(r -> r.status() == TransactionStatus.PROCESSED).count();
            long duplicates = s.store().all().stream().filter(r -> r.status() == TransactionStatus.DUPLICATE).count();
            assertEquals(1, processed);
            assertEquals(copies - 1, duplicates);
            assertEquals(1, s.ledger().entries().size());
            assertEquals(money("100"), balance(s, "ACC-1"));
        }
    }
}
