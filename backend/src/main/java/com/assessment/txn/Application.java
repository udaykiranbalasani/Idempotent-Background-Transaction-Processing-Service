package com.assessment.txn;

import com.assessment.txn.api.ApiServer;
import com.assessment.txn.config.ServiceConfig;
import com.assessment.txn.ingestion.JsonFileTransactionSource;
import com.assessment.txn.observability.ProcessingReport;
import com.assessment.txn.processing.TransactionProcessingService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.time.Clock;
import java.util.HexFormat;
import java.util.concurrent.CountDownLatch;

/**
 * Batch runner: ingest a file, let the background workers drain it, print the report.
 *
 * <pre>
 * java -jar target/txn-processor.jar --input samples/transactions.json [--report out/report.json]
 *      [--config my.properties] [--faults "TXN-2005:FAIL_BEFORE_APPLY*5"] [--replay-failed] [--quiet]
 * </pre>
 * Structured event logs go to stderr and the report goes to stdout, so each can be redirected on its own.
 */
public final class Application {

    public static void main(String[] args) throws Exception {
        Path input = null;
        Path reportFile = null;
        Path configFile = null;
        String faults = null;
        boolean replayFailed = false;
        boolean quiet = false;
        boolean serve = false;
        String host = "127.0.0.1";
        int port = 8080;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--serve" -> serve = true;
                case "--host" -> host = next(args, ++i);
                case "--port" -> port = Integer.parseInt(next(args, ++i));
                case "--input" -> input = Path.of(next(args, ++i));
                case "--report" -> reportFile = Path.of(next(args, ++i));
                case "--config" -> configFile = Path.of(next(args, ++i));
                case "--faults" -> faults = next(args, ++i);
                case "--replay-failed" -> replayFailed = true;
                case "--quiet" -> quiet = true;
                case "-h", "--help" -> {
                    usage();
                    return;
                }
                default -> {
                    System.err.println("Unknown argument: " + args[i]);
                    usage();
                    System.exit(64);
                }
            }
        }
        if (input == null && !serve) {
            usage();
            System.exit(64);
        }

        ServiceConfig config = ServiceConfig.load(configFile);
        if (faults != null) {
            config = config.withFaults(faults);
        }

        if (serve) {
            serve(config, host, port, input, quiet);
            return;
        }

        ProcessingReport report;
        try (TransactionProcessingService service =
                     new TransactionProcessingService(config, Clock.systemUTC(), quiet ? null : System.err)) {
            service.start();
            service.ingest(new JsonFileTransactionSource(input));
            boolean drained = service.awaitIdle(config.awaitTimeout());
            if (replayFailed) {
                service.faultPlan().clear(); // simulate: the downstream outage is over
                int n = service.replayAllRetryable();
                System.err.println("Replaying " + n + " retryable failure(s) after the outage cleared");
                drained = service.awaitIdle(config.awaitTimeout());
            }
            if (!drained) {
                System.err.println("WARNING: pipeline did not drain within " + config.awaitTimeout());
            }
            report = service.report();
        }

        System.out.print(report.render());
        if (reportFile != null) {
            if (reportFile.getParent() != null) {
                Files.createDirectories(reportFile.getParent());
            }
            new ObjectMapper().registerModule(new JavaTimeModule())
                    .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                    .enable(SerializationFeature.INDENT_OUTPUT)
                    .writeValue(reportFile.toFile(), report);
            System.out.println("JSON report written to " + reportFile);
        }
    }

    /** Long-running mode: HTTP API in front of the same background service. Stops on Ctrl+C. */
    private static void serve(ServiceConfig config, String host, int port, Path input, boolean quiet) throws Exception {
        String token = System.getenv("TXN_ADMIN_TOKEN");
        if (token == null || token.isBlank()) {
            byte[] random = new byte[24];
            new SecureRandom().nextBytes(random);
            token = HexFormat.of().formatHex(random);
            System.err.println("TXN_ADMIN_TOKEN not set; generated a one-off admin token for this run (dev mode):");
            System.err.println("  " + token);
        }
        TransactionProcessingService service =
                new TransactionProcessingService(config, Clock.systemUTC(), quiet ? null : System.err);
        ApiServer api = new ApiServer(service, host, port, token);
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            api.close();
            try {
                service.close();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            stopped.countDown();
        }));
        service.start();
        if (input != null) {
            service.ingest(new JsonFileTransactionSource(input));
        }
        api.start();
        System.err.println("API listening on http://" + host + ":" + api.port() + "  (Ctrl+C to stop)");
        stopped.await();
    }

    private static String next(String[] args, int i) {
        if (i >= args.length) {
            throw new IllegalArgumentException("Missing value for " + args[i - 1]);
        }
        return args[i];
    }

    private static void usage() {
        System.err.println("""
                Usage: java -jar target/txn-processor.jar --input <file.json|file.jsonl> [options]
                       java -jar target/txn-processor.jar --serve [--port 8080] [--host 127.0.0.1] [--input <file>]
                  --serve              run the HTTP API (admin token from env TXN_ADMIN_TOKEN, else generated)
                  --report <path>      also write the report as JSON
                  --config <path>      properties file overriding application.properties
                  --faults <spec>      fault injection, e.g. "TXN-2005:FAIL_AFTER_APPLY*1,TXN-9:FAIL_BEFORE_APPLY*5"
                  --replay-failed      after draining, clear faults and replay retryable failures
                  --quiet              suppress structured event logs on stderr
                """);
    }
}
