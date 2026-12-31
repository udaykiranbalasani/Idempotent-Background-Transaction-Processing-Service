package com.assessment.txn.observability;

import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Minimal in-process metrics registry: counters plus one latency timer.
 * In production this would be Micrometer/OpenTelemetry exported to Prometheus, with the same names.
 */
public final class Metrics {

    private final Map<String, LongAdder> counters = new ConcurrentHashMap<>();
    private final LongAdder latencyCount = new LongAdder();
    private final LongAdder latencyTotalMs = new LongAdder();
    private final AtomicLong latencyMaxMs = new AtomicLong();

    public void increment(String name) {
        counters.computeIfAbsent(name, k -> new LongAdder()).increment();
    }

    public long count(String name) {
        LongAdder a = counters.get(name);
        return a == null ? 0 : a.sum();
    }

    public void recordLatencyMs(long ms) {
        latencyCount.increment();
        latencyTotalMs.add(ms);
        latencyMaxMs.accumulateAndGet(ms, Math::max);
    }

    public Map<String, Long> snapshot() {
        Map<String, Long> m = new TreeMap<>();
        counters.forEach((k, v) -> m.put(k, v.sum()));
        long n = latencyCount.sum();
        m.put("latency.end_to_end.count", n);
        m.put("latency.end_to_end.avg_ms", n == 0 ? 0 : latencyTotalMs.sum() / n);
        m.put("latency.end_to_end.max_ms", latencyMaxMs.get());
        return m;
    }
}
