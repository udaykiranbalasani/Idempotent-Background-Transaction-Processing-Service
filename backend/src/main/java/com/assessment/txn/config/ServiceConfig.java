package com.assessment.txn.config;

import com.assessment.txn.ordering.Sequencer;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Properties;

/**
 * Externalised configuration, resolved in this order (later wins):
 * classpath {@code application.properties}, then an optional {@code --config} file, then system
 * properties ({@code -Dtxn.workers=8}), then environment variables ({@code TXN_WORKERS=8}).
 * There are no secrets here. A real downstream credential would come from a secret manager or an
 * env var injected by the platform, never from this file.
 */
public record ServiceConfig(
        Sequencer.Scope orderingScope,
        long initialSequence,
        int maxAttempts,
        Duration baseBackoff,
        Duration maxBackoff,
        int workerThreads,
        String faultSpec,
        Duration awaitTimeout) {

    public ServiceConfig {
        if (maxAttempts < 1) throw new IllegalArgumentException("txn.retry.max-attempts must be >= 1");
        if (workerThreads < 1) throw new IllegalArgumentException("txn.workers must be >= 1");
        if (initialSequence < 1) throw new IllegalArgumentException("txn.ordering.initial-sequence must be >= 1");
        if (baseBackoff.isNegative() || maxBackoff.compareTo(baseBackoff) < 0) {
            throw new IllegalArgumentException("backoff must satisfy 0 <= base <= max");
        }
    }

    public static ServiceConfig defaults() {
        return new ServiceConfig(Sequencer.Scope.STREAM, 1, 3, Duration.ofMillis(50), Duration.ofSeconds(2),
                4, "", Duration.ofSeconds(30));
    }

    public ServiceConfig withFaults(String spec) {
        return new ServiceConfig(orderingScope, initialSequence, maxAttempts, baseBackoff, maxBackoff,
                workerThreads, spec, awaitTimeout);
    }

    public ServiceConfig withScope(Sequencer.Scope scope) {
        return new ServiceConfig(scope, initialSequence, maxAttempts, baseBackoff, maxBackoff,
                workerThreads, faultSpec, awaitTimeout);
    }

    public ServiceConfig withRetry(int attempts, Duration base) {
        return new ServiceConfig(orderingScope, initialSequence, attempts, base,
                maxBackoff.compareTo(base) < 0 ? base : maxBackoff, workerThreads, faultSpec, awaitTimeout);
    }

    public ServiceConfig withWorkers(int workers) {
        return new ServiceConfig(orderingScope, initialSequence, maxAttempts, baseBackoff, maxBackoff,
                workers, faultSpec, awaitTimeout);
    }

    public static ServiceConfig load(Path overrideFile) throws IOException {
        Properties props = new Properties();
        try (InputStream in = ServiceConfig.class.getResourceAsStream("/application.properties")) {
            if (in != null) {
                props.load(in);
            }
        }
        if (overrideFile != null) {
            try (Reader r = Files.newBufferedReader(overrideFile, StandardCharsets.UTF_8)) {
                props.load(r);
            }
        }
        for (String key : KEYS) {
            String sys = System.getProperty(key);
            if (sys != null) {
                props.setProperty(key, sys);
            }
            // txn.retry.max-attempts -> TXN_RETRY_MAX_ATTEMPTS
            String env = System.getenv(key.toUpperCase(Locale.ROOT).replace('.', '_').replace('-', '_'));
            if (env != null) {
                props.setProperty(key, env);
            }
        }
        return fromProperties(props);
    }

    private static final List<String> KEYS = List.of(
            "txn.ordering.scope", "txn.ordering.initial-sequence", "txn.retry.max-attempts",
            "txn.retry.base-backoff-ms", "txn.retry.max-backoff-ms", "txn.workers", "txn.faults",
            "txn.await-timeout-ms");

    static ServiceConfig fromProperties(Properties p) {
        ServiceConfig d = defaults();
        return new ServiceConfig(
                Sequencer.Scope.valueOf(p.getProperty("txn.ordering.scope", d.orderingScope().name())
                        .trim().toUpperCase(Locale.ROOT)),
                Long.parseLong(p.getProperty("txn.ordering.initial-sequence", "" + d.initialSequence()).trim()),
                Integer.parseInt(p.getProperty("txn.retry.max-attempts", "" + d.maxAttempts()).trim()),
                Duration.ofMillis(Long.parseLong(p.getProperty("txn.retry.base-backoff-ms",
                        "" + d.baseBackoff().toMillis()).trim())),
                Duration.ofMillis(Long.parseLong(p.getProperty("txn.retry.max-backoff-ms",
                        "" + d.maxBackoff().toMillis()).trim())),
                Integer.parseInt(p.getProperty("txn.workers", "" + d.workerThreads()).trim()),
                p.getProperty("txn.faults", d.faultSpec()).trim(),
                Duration.ofMillis(Long.parseLong(p.getProperty("txn.await-timeout-ms",
                        "" + d.awaitTimeout().toMillis()).trim())));
    }
}
