package com.assessment.txn.observability;

import com.assessment.txn.domain.ProcessingRecord;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.PrintStream;
import java.time.Clock;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Structured (JSON-lines) event log and metric counters in one place, so every logged event is also counted.
 * <p>
 * Data handling: logs carry identifiers (transactionId, requestId), the <em>masked</em> account and
 * status/reason codes. They never carry amounts, raw payloads or exception messages from untrusted input.
 */
public final class EventLogger {

    private static final ObjectMapper JSON = new ObjectMapper();

    private final PrintStream sink;   // null = metrics only (tests)
    private final Clock clock;
    private final Metrics metrics;

    public EventLogger(PrintStream sink, Clock clock, Metrics metrics) {
        this.sink = sink;
        this.clock = clock;
        this.metrics = metrics;
    }

    public Metrics metrics() {
        return metrics;
    }

    /** Logs an event about a record and increments {@code events.<event>}. */
    public void record(String event, ProcessingRecord r, Object... keyValues) {
        metrics.increment("events." + event);
        if (sink == null) {
            return;
        }
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("ts", clock.instant().toString());
        line.put("level", event.endsWith("FAILED") || event.endsWith("CONFLICT") || event.equals("RETRY_EXHAUSTED")
                ? "WARN" : "INFO");
        line.put("event", event);
        line.put("receipt", r.receiptNo());
        line.put("transactionId", r.safeTransactionId());
        line.put("requestId", r.safeRequestId());
        line.put("account", Masking.account(r.safeAccountId()));
        line.put("status", r.status().name());
        for (int i = 0; i + 1 < keyValues.length; i += 2) {
            line.put(String.valueOf(keyValues[i]), keyValues[i + 1]);
        }
        write(line);
    }

    /** Service-level event (startup, shutdown, ingestion errors). */
    public void system(String event, Object... keyValues) {
        metrics.increment("events." + event);
        if (sink == null) {
            return;
        }
        Map<String, Object> line = new LinkedHashMap<>();
        line.put("ts", clock.instant().toString());
        line.put("level", "INFO");
        line.put("event", event);
        for (int i = 0; i + 1 < keyValues.length; i += 2) {
            line.put(String.valueOf(keyValues[i]), keyValues[i + 1]);
        }
        write(line);
    }

    private void write(Map<String, Object> line) {
        try {
            String s = JSON.writeValueAsString(line);
            synchronized (sink) {
                sink.println(s);
            }
        } catch (JsonProcessingException e) {
            // A logging failure must never break processing.
        }
    }
}
