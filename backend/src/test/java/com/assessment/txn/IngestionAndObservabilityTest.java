package com.assessment.txn;

import com.assessment.txn.config.ServiceConfig;
import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ingestion.JsonFileTransactionSource;
import com.assessment.txn.observability.Masking;
import com.assessment.txn.ordering.Sequencer;
import com.assessment.txn.processing.TransactionProcessingService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static com.assessment.txn.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

class IngestionAndObservabilityTest {

    @TempDir
    Path tmp;

    @Test
    void sampleFileIsReadWithExactDecimals() throws IOException {
        List<RawTransactionRequest> read = new ArrayList<>();
        new JsonFileTransactionSource(Path.of("samples", "transactions.json")).forEach(read::add);
        assertEquals(6, read.size());
        assertEquals("TXN-2002", read.get(0).transactionId());
        assertEquals("-10", read.get(4).amount());
    }

    @Test
    void jsonFloatsAreNotRoundedAndAliasesAreAccepted() throws IOException {
        Path f = tmp.resolve("in.json");
        Files.writeString(f, "[{\"transactionId\":\"T\",\"idempotencyKey\":\"K\",\"sequence\":3,"
                + "\"type\":\"DEBIT\",\"amount\":9007199254740993.01,\"accountId\":\"A\",\"currency\":\"USD\"}]");
        List<RawTransactionRequest> read = new ArrayList<>();
        new JsonFileTransactionSource(f).forEach(read::add);
        RawTransactionRequest r = read.get(0);
        assertEquals("K", r.requestId());
        assertEquals("3", r.sequenceNumber());
        assertEquals("DEBIT", r.transactionType());
        // A double would round this to 9007199254740992; BigDecimal parsing keeps it exact.
        assertEquals(0, new java.math.BigDecimal(r.amount()).compareTo(new java.math.BigDecimal("9007199254740993.01")));
    }

    @Test
    void corruptJsonlLineIsIsolatedAndTheRestIsProcessed() throws Exception {
        Path f = tmp.resolve("in.jsonl");
        Files.writeString(f, String.join("\n",
                "{\"transactionId\":\"T1\",\"requestId\":\"R1\",\"sequenceNumber\":1,\"accountId\":\"A\",\"transactionType\":\"CREDIT\",\"amount\":5,\"currency\":\"USD\"}",
                "{this is not json",
                "{\"transactionId\":\"T2\",\"requestId\":\"R2\",\"sequenceNumber\":2,\"accountId\":\"A\",\"transactionType\":\"CREDIT\",\"amount\":5,\"currency\":\"USD\"}"));
        try (TransactionProcessingService s = service()) {
            assertEquals(3, s.ingest(new JsonFileTransactionSource(f)));
            drain(s);
            var report = s.report();
            assertEquals(2L, report.countsByStatus().get(TransactionStatus.PROCESSED));
            assertEquals(1L, report.countsByStatus().get(TransactionStatus.FAILED));
            assertEquals(money("10"), balance(s, "A"));
        }
    }

    @Test
    void nonArrayJsonFileFailsFast() throws IOException {
        Path f = tmp.resolve("bad.json");
        Files.writeString(f, "{\"oops\":true}");
        assertThrows(IOException.class, () -> new JsonFileTransactionSource(f).forEach(r -> { }));
    }

    @Test
    void logsAreStructuredAndContainNoAmountsOrRawAccountIds() throws Exception {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        try (PrintStream ps = new PrintStream(buf, true, StandardCharsets.UTF_8);
             TransactionProcessingService s = service(fastConfig().withFaults("TXN-2005:FAIL_BEFORE_APPLY*1"), ps)) {
            suggestedData().forEach(s::submit);
            drain(s);
        }
        String log = buf.toString(StandardCharsets.UTF_8);
        for (String line : log.split("\\R")) {
            assertTrue(line.startsWith("{\"ts\":"), "not a JSON line: " + line);
        }
        assertFalse(log.contains("ACC-201"), "raw account id leaked");
        assertTrue(log.contains("****201"));
        assertFalse(log.contains("\"amount\""), "amount leaked");
        for (String event : List.of("RECEIVED", "SEQUENCE_PENDING", "DUPLICATE_DETECTED", "VALIDATION_FAILED",
                "RETRY_SCHEDULED", "PROCESSED")) {
            assertTrue(log.contains("\"event\":\"" + event + "\""), "missing event " + event);
        }
    }

    @Test
    void reportRendersAllSections() throws Exception {
        try (TransactionProcessingService s = service()) {
            suggestedData().forEach(s::submit);
            drain(s);
            String text = s.report().render();
            for (String section : List.of("Final status counts", "Failures by reason", "Records", "Sequence gaps",
                    "Reconciliation", "Balances")) {
                assertTrue(text.contains(section), "missing section " + section);
            }
            assertTrue(s.metrics().snapshot().get("events.PROCESSED") >= 4);
        }
    }

    @Test
    void maskingKeepsOnlyASuffix() {
        assertEquals("****201", Masking.account("ACC-201"));
        assertEquals("****B", Masking.account("AB"));
        assertNull(Masking.account(null));
    }

    @Test
    void configIsLoadedFromClasspathAndValidated() throws IOException {
        ServiceConfig c = ServiceConfig.load(null);
        assertEquals(Sequencer.Scope.STREAM, c.orderingScope());
        assertEquals(3, c.maxAttempts());
        assertEquals("TXN-2005:FAIL_AFTER_APPLY*1", c.faultSpec());

        Path override = tmp.resolve("o.properties");
        Files.writeString(override, "txn.ordering.scope=account\ntxn.workers=2\n");
        ServiceConfig o = ServiceConfig.load(override);
        assertEquals(Sequencer.Scope.ACCOUNT, o.orderingScope());
        assertEquals(2, o.workerThreads());

        assertThrows(IllegalArgumentException.class, () -> c.withWorkers(0));
    }
}
