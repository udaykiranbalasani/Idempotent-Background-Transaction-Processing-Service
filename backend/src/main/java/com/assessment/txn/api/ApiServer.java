package com.assessment.txn.api;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.StatusChange;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ingestion.JsonFileTransactionSource;
import com.assessment.txn.observability.Masking;
import com.assessment.txn.processing.TransactionProcessingService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * HTTP ingestion adapter: one more {@code TransactionSource}-style entry point in front of the same
 * {@link TransactionProcessingService}. It uses the JDK's built-in server, so there are no new dependencies.
 *
 * <pre>
 * POST   /transactions             submit one request (Idempotency-Key header supported) -> 202 / 200 / 409 / 422
 * GET    /transactions/{receipt}   status + audit history of one received request
 * GET    /report                   processing report (JSON)
 * GET    /health                   liveness
 * POST   /admin/replay-failed      replay retryable failures          (Bearer token)
 * POST   /admin/faults             inject transient faults {"spec":…} (Bearer token, demo/chaos testing)
 * DELETE /admin/faults             clear injected faults              (Bearer token)
 * </pre>
 *
 * Safety: bodies are capped at 64 KB, only {@code application/json} is accepted, error responses never
 * echo input or stack traces, and admin calls need a token compared in constant time. The server binds to
 * localhost unless told otherwise.
 */
public final class ApiServer implements AutoCloseable {

    static final int MAX_BODY_BYTES = 64 * 1024;

    private static final ObjectMapper JSON = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    private final TransactionProcessingService service;
    private final byte[] adminToken;
    private final HttpServer server;
    private final ExecutorService executor;

    public ApiServer(TransactionProcessingService service, String host, int port, String adminToken) throws IOException {
        if (adminToken == null || adminToken.length() < 16) {
            throw new IllegalArgumentException("admin token must be at least 16 characters");
        }
        this.service = service;
        this.adminToken = adminToken.getBytes(StandardCharsets.UTF_8);
        this.server = HttpServer.create(new InetSocketAddress(host, port), 0);
        AtomicInteger n = new AtomicInteger();
        this.executor = Executors.newFixedThreadPool(8, r -> {
            Thread t = new Thread(r, "http-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        server.setExecutor(executor);
        server.createContext("/transactions", ex -> handle(ex, this::transactions));
        server.createContext("/report", ex -> handle(ex, this::report));
        server.createContext("/health", ex -> handle(ex, this::health));
        server.createContext("/admin/", ex -> handle(ex, this::admin));
        server.createContext("/", ex -> handle(ex, e -> {
            throw new ApiException(404, "not found");
        }));
    }

    public void start() {
        server.start();
        service.events().system("HTTP_STARTED", "port", port());
    }

    public int port() {
        return server.getAddress().getPort();
    }

    @Override
    public void close() {
        server.stop(1);
        executor.shutdown();
        try {
            executor.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        service.events().system("HTTP_STOPPED");
    }

    // ---------------------------------------------------------------- routes

    private Response transactions(HttpExchange ex) throws IOException {
        String path = ex.getRequestURI().getPath();
        if (path.equals("/transactions") || path.equals("/transactions/")) {
            requireMethod(ex, "POST");
            return submit(ex);
        }
        String id = path.substring("/transactions/".length());
        requireMethod(ex, "GET");
        long receipt;
        try {
            receipt = Long.parseLong(id);
        } catch (NumberFormatException e) {
            throw new ApiException(404, "not found");
        }
        ProcessingRecord r = service.store().findByReceipt(receipt)
                .orElseThrow(() -> new ApiException(404, "not found"));
        return new Response(200, detail(r), Map.of());
    }

    private Response submit(HttpExchange ex) throws IOException {
        String contentType = ex.getRequestHeaders().getFirst("Content-Type");
        if (contentType == null || !contentType.toLowerCase(Locale.ROOT).startsWith("application/json")) {
            throw new ApiException(415, "Content-Type must be application/json");
        }
        JsonNode body = readJson(ex);
        if (!body.isObject()) {
            throw new ApiException(400, "body must be a single JSON object");
        }
        RawTransactionRequest raw = JsonFileTransactionSource.toRaw(body);

        String key = ex.getRequestHeaders().getFirst("Idempotency-Key");
        if (key != null && !key.isBlank()) {
            if (raw.requestId() != null && !raw.requestId().equals(key.trim())) {
                throw new ApiException(400, "Idempotency-Key header and body requestId differ");
            }
            raw = raw.withRequestId(key.trim());
        }

        ProcessingRecord r = service.submit(raw);
        TransactionStatus status = r.status();
        ErrorCode code = r.errorCode();

        if (status == TransactionStatus.DUPLICATE) {
            ProcessingRecord original = service.store().findByReceipt(r.duplicateOfReceipt()).orElse(r);
            Map<String, Object> b = summary(r);
            b.put("duplicateOf", original.receiptNo());
            b.put("originalStatus", original.status());
            b.put("originalStatusUrl", "/transactions/" + original.receiptNo());
            return new Response(200, b, Map.of("Location", "/transactions/" + original.receiptNo()));
        }
        if (status == TransactionStatus.FAILED && code == ErrorCode.VALIDATION_FAILED) {
            Map<String, Object> b = summary(r);
            b.put("errors", List.of(r.errorDetail().split("; ")));
            return new Response(422, b, Map.of());
        }
        if (status == TransactionStatus.FAILED
                && (code == ErrorCode.IDEMPOTENCY_CONFLICT || code == ErrorCode.SEQUENCE_CONFLICT)) {
            Map<String, Object> b = summary(r);
            b.put("errorCode", code);
            b.put("error", r.errorDetail());
            return new Response(409, b, Map.of());
        }
        Map<String, Object> b = summary(r);
        b.put("statusUrl", "/transactions/" + r.receiptNo());
        return new Response(202, b, Map.of("Location", "/transactions/" + r.receiptNo()));
    }

    private Response report(HttpExchange ex) {
        requireMethod(ex, "GET");
        return new Response(200, service.report(), Map.of());
    }

    private Response health(HttpExchange ex) {
        requireMethod(ex, "GET");
        Map<String, Object> b = new LinkedHashMap<>();
        b.put("status", "UP");
        b.put("queuedItems", service.queuedItems());
        return new Response(200, b, Map.of());
    }

    private Response admin(HttpExchange ex) throws IOException {
        requireAdmin(ex);
        String path = ex.getRequestURI().getPath();
        switch (path) {
            case "/admin/replay-failed" -> {
                requireMethod(ex, "POST");
                return new Response(200, Map.of("replayed", service.replayAllRetryable()), Map.of());
            }
            case "/admin/faults" -> {
                if (ex.getRequestMethod().equals("DELETE")) {
                    service.faultPlan().clear();
                    return new Response(200, Map.of("cleared", true), Map.of());
                }
                requireMethod(ex, "POST");
                JsonNode body = readJson(ex);
                JsonNode spec = body.get("spec");
                if (spec == null || !spec.isTextual()) {
                    throw new ApiException(400, "body must be {\"spec\": \"TXN:MODE[*N],...\"}");
                }
                try {
                    return new Response(200, Map.of("faultsAdded", service.faultPlan().addSpec(spec.asText())), Map.of());
                } catch (IllegalArgumentException e) {
                    throw new ApiException(400, e.getMessage()); // messages are fixed strings, no input echoed
                }
            }
            default -> throw new ApiException(404, "not found");
        }
    }

    // ---------------------------------------------------------------- helpers

    private static Map<String, Object> summary(ProcessingRecord r) {
        Map<String, Object> b = new LinkedHashMap<>();
        b.put("receipt", r.receiptNo());
        b.put("transactionId", r.safeTransactionId());
        b.put("requestId", r.safeRequestId());
        b.put("status", r.status());
        return b;
    }

    private static Map<String, Object> detail(ProcessingRecord r) {
        Map<String, Object> b = summary(r);
        b.put("account", Masking.account(r.safeAccountId()));
        r.request().ifPresent(t -> {
            b.put("type", t.type());
            b.put("sequenceNumber", t.sequenceNumber());
        });
        b.put("attempts", r.attempts());
        if (r.errorCode() != null) {
            b.put("errorCode", r.errorCode());
            b.put("error", r.errorDetail());
        }
        if (r.duplicateOfReceipt() != null) {
            b.put("duplicateOf", r.duplicateOfReceipt());
        }
        List<Map<String, Object>> history = r.history().stream().map(ApiServer::historyLine).toList();
        b.put("history", history);
        return b;
    }

    private static Map<String, Object> historyLine(StatusChange h) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("at", h.at().toString());
        m.put("from", h.from());
        m.put("to", h.to());
        m.put("note", h.note());
        return m;
    }

    private void requireAdmin(HttpExchange ex) {
        String auth = ex.getRequestHeaders().getFirst("Authorization");
        if (auth == null || !auth.startsWith("Bearer ")) {
            throw new ApiException(401, "missing bearer token");
        }
        byte[] presented = auth.substring("Bearer ".length()).trim().getBytes(StandardCharsets.UTF_8);
        if (!MessageDigest.isEqual(presented, adminToken)) {
            throw new ApiException(403, "invalid token");
        }
    }

    private static void requireMethod(HttpExchange ex, String method) {
        if (!ex.getRequestMethod().equals(method)) {
            throw new ApiException(405, "method not allowed");
        }
    }

    private static JsonNode readJson(HttpExchange ex) throws IOException {
        byte[] bytes = readLimited(ex.getRequestBody());
        try {
            JsonNode node = JSON.readTree(bytes);
            if (node == null || node.isMissingNode()) {
                throw new ApiException(400, "empty body");
            }
            return node;
        } catch (JsonProcessingException e) {
            throw new ApiException(400, "malformed JSON");
        }
    }

    private static byte[] readLimited(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[8192];
        int total = 0;
        int read;
        while ((read = in.read(buf)) != -1) {
            total += read;
            if (total > MAX_BODY_BYTES) {
                throw new ApiException(413, "body exceeds " + MAX_BODY_BYTES + " bytes");
            }
            out.write(buf, 0, read);
        }
        return out.toByteArray();
    }

    private void handle(HttpExchange ex, Route route) {
        long start = System.nanoTime();
        int status = 500;
        try {
            Response resp;
            try {
                resp = route.apply(ex);
            } catch (ApiException e) {
                resp = new Response(e.status, Map.of("error", e.getMessage()), Map.of());
            } catch (Exception e) {
                // Never leak internals; the type is logged for operators.
                service.events().system("HTTP_ERROR", "errorType", e.getClass().getSimpleName());
                resp = new Response(500, Map.of("error", "internal error"), Map.of());
            }
            status = resp.status;
            byte[] bytes = JSON.writeValueAsBytes(resp.body);
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
            resp.headers.forEach((k, v) -> ex.getResponseHeaders().set(k, v));
            ex.sendResponseHeaders(status, bytes.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(bytes);
            }
        } catch (IOException e) {
            // client went away; nothing useful to do
        } finally {
            service.events().system("HTTP_REQUEST", "method", ex.getRequestMethod(),
                    "path", safePath(ex.getRequestURI().getPath()), "status", status,
                    "durationMs", (System.nanoTime() - start) / 1_000_000);
            ex.close();
        }
    }

    /** The path is client-controlled: sanitise and truncate before it reaches the log. */
    private static String safePath(String path) {
        String p = path == null ? "" : path.replaceAll("[^A-Za-z0-9/_.-]", "?");
        return p.length() > 100 ? p.substring(0, 100) + "..." : p;
    }

    @FunctionalInterface
    private interface Route {
        Response apply(HttpExchange ex) throws IOException;
    }

    private record Response(int status, Object body, Map<String, String> headers) {
    }

    static final class ApiException extends RuntimeException {
        final int status;

        ApiException(int status, String message) {
            super(message);
            this.status = status;
        }
    }
}
