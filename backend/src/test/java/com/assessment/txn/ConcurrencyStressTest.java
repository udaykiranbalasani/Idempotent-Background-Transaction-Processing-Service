package com.assessment.txn;

import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.observability.ProcessingReport;
import com.assessment.txn.ordering.Sequencer;
import com.assessment.txn.processing.TransactionProcessingService;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static com.assessment.txn.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/**
 * At-least-once delivery under concurrency: every message is delivered 2-3 times, in random order,
 * from several consumer threads, with random transient faults. Each business transaction must be
 * applied exactly once and the final balances must equal a sequential reference computation.
 */
class ConcurrencyStressTest {

    @Test
    void exactlyOnceEffectUnderConcurrentAtLeastOnceDelivery() throws Exception {
        int accounts = 25;
        int perAccount = 60;
        Random rnd = new Random(7);

        List<RawTransactionRequest> unique = new ArrayList<>();
        Map<String, BigDecimal> expected = new HashMap<>();
        StringBuilder faults = new StringBuilder();
        for (int a = 0; a < accounts; a++) {
            String acc = "ACC-" + a;
            BigDecimal bal = BigDecimal.ZERO.setScale(2);
            for (int seq = 1; seq <= perAccount; seq++) {
                String id = acc + "-T" + seq;
                // Credits first then alternating debits: always solvent when applied in order.
                boolean debit = seq > 1 && seq % 3 == 0;
                String amount = debit ? "3" : "5";
                bal = debit ? bal.subtract(new BigDecimal(amount)) : bal.add(new BigDecimal(amount));
                unique.add(txn(id, "REQ-" + id, seq, acc, debit ? "DEBIT" : "CREDIT", amount));
                if (rnd.nextInt(10) == 0) {
                    faults.append(id).append(rnd.nextBoolean() ? ":FAIL_BEFORE_APPLY*1," : ":FAIL_AFTER_APPLY*1,");
                }
            }
            expected.put(acc, bal);
        }

        List<RawTransactionRequest> deliveries = new ArrayList<>();
        for (RawTransactionRequest r : unique) {
            deliveries.add(r);
            deliveries.add(r); // broker redelivery, same requestId
            if (rnd.nextInt(4) == 0) {
                deliveries.add(txn(r.transactionId(), r.requestId() + "-CLIENT-RETRY", Long.parseLong(r.sequenceNumber()),
                        r.accountId(), r.transactionType(), r.amount()));
            }
        }
        Collections.shuffle(deliveries, rnd);

        try (TransactionProcessingService s = service(fastConfig()
                .withScope(Sequencer.Scope.ACCOUNT).withWorkers(8).withFaults(faults.toString()))) {
            ExecutorService consumers = Executors.newFixedThreadPool(4);
            List<Future<?>> futures = new ArrayList<>();
            int chunk = deliveries.size() / 4 + 1;
            for (int i = 0; i < deliveries.size(); i += chunk) {
                List<RawTransactionRequest> slice = deliveries.subList(i, Math.min(deliveries.size(), i + chunk));
                futures.add(consumers.submit(() -> slice.forEach(s::submit)));
            }
            for (Future<?> f : futures) {
                f.get();
            }
            consumers.shutdown();
            drain(s);

            ProcessingReport report = s.report();
            assertEquals(unique.size(), report.countsByStatus().get(TransactionStatus.PROCESSED));
            assertEquals(deliveries.size() - unique.size(), report.countsByStatus().get(TransactionStatus.DUPLICATE));
            assertEquals(0L, report.countsByStatus().get(TransactionStatus.FAILED));
            assertEquals(unique.size(), s.ledger().entries().size());
            assertTrue(report.reconciliationIssues().isEmpty(), report.reconciliationIssues().toString());
            assertTrue(report.sequenceGaps().isEmpty());
            expected.forEach((acc, bal) -> assertEquals(bal, balance(s, acc), acc));
        }
    }
}
