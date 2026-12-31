package com.assessment.txn;

import com.assessment.txn.config.ServiceConfig;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ordering.Sequencer;
import com.assessment.txn.processing.TransactionProcessingService;

import java.io.PrintStream;
import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertTrue;

public final class TestSupport {

    private TestSupport() {
    }

    public static ServiceConfig fastConfig() {
        return ServiceConfig.defaults().withRetry(3, Duration.ofMillis(1));
    }

    public static TransactionProcessingService service(ServiceConfig config) {
        return service(config, null);
    }

    public static TransactionProcessingService service(ServiceConfig config, PrintStream log) {
        TransactionProcessingService s = new TransactionProcessingService(config, Clock.systemUTC(), log);
        s.start();
        return s;
    }

    public static TransactionProcessingService service() {
        return service(fastConfig());
    }

    public static TransactionProcessingService accountScoped() {
        return service(fastConfig().withScope(Sequencer.Scope.ACCOUNT));
    }

    public static RawTransactionRequest txn(String txnId, String reqId, long seq, String account, String type, String amount) {
        return RawTransactionRequest.builder()
                .transactionId(txnId).requestId(reqId).sequence(seq)
                .accountId(account).type(type).amount(amount).currency("USD")
                .build();
    }

    /** The L2 suggested test data, in its documented arrival order. */
    public static List<RawTransactionRequest> suggestedData() {
        return List.of(
                txn("TXN-2002", "REQ-2", 2, "ACC-201", "DEBIT", "40"),
                txn("TXN-2001", "REQ-1", 1, "ACC-201", "CREDIT", "100"),
                txn("TXN-2002", "REQ-2-DUP", 2, "ACC-201", "DEBIT", "40"),
                txn("TXN-2003", "REQ-3", 3, "ACC-201", "CREDIT", "25"),
                txn("TXN-2004", "REQ-4", 4, "ACC-202", "DEBIT", "-10"),
                txn("TXN-2005", "REQ-5", 5, "ACC-203", "CREDIT", "500"));
    }

    public static void drain(TransactionProcessingService s) throws InterruptedException {
        assertTrue(s.awaitIdle(Duration.ofSeconds(20)), "pipeline did not drain");
    }

    public static ProcessingRecord byRequest(TransactionProcessingService s, String requestId, int occurrence) {
        return s.store().all().stream()
                .filter(r -> requestId.equals(r.safeRequestId()))
                .skip(occurrence)
                .findFirst()
                .orElseThrow(() -> new AssertionError("no record for " + requestId));
    }

    public static ProcessingRecord byRequest(TransactionProcessingService s, String requestId) {
        return byRequest(s, requestId, 0);
    }

    public static TransactionStatus status(TransactionProcessingService s, String requestId) {
        return byRequest(s, requestId).status();
    }

    public static BigDecimal balance(TransactionProcessingService s, String account) {
        return s.ledger().balances().getOrDefault(account, BigDecimal.ZERO.setScale(2));
    }

    public static BigDecimal money(String v) {
        return new BigDecimal(v).setScale(2);
    }
}
