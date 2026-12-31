package com.assessment.txn;

import com.assessment.txn.api.ApiServer;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.processing.TransactionProcessingService;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static com.assessment.txn.TestSupport.*;
import static org.junit.jupiter.api.Assertions.*;

/** Black-box tests over real HTTP against an ephemeral port. */
class ApiServerTest {

    private static final String TOKEN = "test-admin-token-0123456789";
    private static final ObjectMapper JSON = new ObjectMapper();

    private TransactionProcessingService service;
    private ApiServer api;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @BeforeEach
    void start() throws Exception {
        service = service();
        api = new ApiServer(service, "127.0.0.1", 0, TOKEN);
        api.start();
    }

    @AfterEach
    void stop() throws Exception {
        api.close();
        service.close();
    }

    private static String body(String txnId, Long seq, String type, String amount) {
        return "{\"transactionId\":\"" + txnId + "\",\"sequenceNumber\":" + seq + ",\"accountId\":\"ACC-1\","
                + "\"transactionType\":\"" + type + "\",\"amount\":" + amount + ",\"currency\":\"USD\"}";
    }

    private HttpResponse<String> post(String path, String key, String json) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(json));
        if (key != null) {
            b.header("Idempotency-Key", key);
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> send(String method, String path, String token, String json) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + api.port() + path))
                .header("Content-Type", "application/json")
                .method(method, json == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(json));
        if (token != null) {
            b.header("Authorization", "Bearer " + token);
        }
        return http.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return send("GET", path, null, null);
    }

    private static JsonNode json(HttpResponse<String> r) throws Exception {
        return JSON.readTree(r.body());
    }

    @Test
    void submitReturns202ThenStatusBecomesProcessed() throws Exception {
        HttpResponse<String> r = post("/transactions", "KEY-1", body("TXN-1", 1L, "CREDIT", "100"));
        assertEquals(202, r.statusCode());
        JsonNode b = json(r);
        String statusUrl = b.get("statusUrl").asText();
        assertEquals(statusUrl, r.headers().firstValue("Location").orElseThrow());
        assertEquals("KEY-1", b.get("requestId").asText());

        drain(service);
        JsonNode detail = json(get(statusUrl));
        assertEquals("PROCESSED", detail.get("status").asText());
        assertEquals("****-1", detail.get("account").asText(), "account must be masked");
        assertTrue(detail.get("history").size() >= 3);
        assertNull(detail.get("amount"), "amount must not be exposed");
    }

    @Test
    void sameIdempotencyKeyTwiceIsDuplicateAndPostsOnce() throws Exception {
        assertEquals(202, post("/transactions", "KEY-1", body("TXN-1", 1L, "CREDIT", "100")).statusCode());
        HttpResponse<String> second = post("/transactions", "KEY-1", body("TXN-1", 1L, "CREDIT", "100"));
        assertEquals(200, second.statusCode());
        JsonNode b = json(second);
        assertEquals("DUPLICATE", b.get("status").asText());
        assertEquals(1, b.get("duplicateOf").asLong());
        assertEquals("/transactions/1", second.headers().firstValue("Location").orElseThrow());

        drain(service);
        assertEquals(1, service.ledger().entries().size());
        assertEquals(money("100"), balance(service, "ACC-1"));
    }

    @Test
    void conflictingPayloadReturns409AndIsNotApplied() throws Exception {
        post("/transactions", "KEY-1", body("TXN-1", 1L, "CREDIT", "100"));
        HttpResponse<String> r = post("/transactions", "KEY-2", body("TXN-1", 1L, "CREDIT", "9999"));
        assertEquals(409, r.statusCode());
        assertEquals("IDEMPOTENCY_CONFLICT", json(r).get("errorCode").asText());
        drain(service);
        assertEquals(money("100"), balance(service, "ACC-1"));
    }

    @Test
    void invalidRequestReturns422WithFieldErrorsOnly() throws Exception {
        HttpResponse<String> r = post("/transactions", "KEY-1", body("TXN-1", 1L, "CREDIT", "-10"));
        assertEquals(422, r.statusCode());
        JsonNode errors = json(r).get("errors");
        assertEquals("amount: must be greater than zero", errors.get(0).asText());
        assertFalse(r.body().contains("-10"), "input value echoed back");
    }

    @Test
    void outOfOrderRequestIsAcceptedAsPending() throws Exception {
        HttpResponse<String> r = post("/transactions", "KEY-2", body("TXN-2", 2L, "DEBIT", "40"));
        assertEquals(202, r.statusCode());
        assertEquals("PENDING", json(r).get("status").asText());
        post("/transactions", "KEY-1", body("TXN-1", 1L, "CREDIT", "100"));
        drain(service);
        assertEquals(TransactionStatus.PROCESSED, status(service, "KEY-2"));
        assertEquals(money("60"), balance(service, "ACC-1"));
    }

    @Test
    void protocolErrorsAreRejectedSafely() throws Exception {
        assertEquals(400, post("/transactions", null, "{not json").statusCode());
        assertEquals(400, post("/transactions", null, "[1,2]").statusCode());
        // header and body disagree on the idempotency key
        assertEquals(400, post("/transactions", "KEY-A",
                "{\"requestId\":\"KEY-B\",\"transactionId\":\"T\"}").statusCode());
        assertEquals(413, post("/transactions", null, "{\"x\":\"" + "a".repeat(70_000) + "\"}").statusCode());
        assertEquals(405, get("/transactions").statusCode());
        assertEquals(404, get("/transactions/999").statusCode());
        assertEquals(404, get("/transactions/abc").statusCode());
        assertEquals(404, get("/nope").statusCode());

        HttpResponse<String> wrongType = http.send(HttpRequest.newBuilder(
                        URI.create("http://127.0.0.1:" + api.port() + "/transactions"))
                .header("Content-Type", "text/plain")
                .POST(HttpRequest.BodyPublishers.ofString("hello")).build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(415, wrongType.statusCode());
        assertEquals(0, service.store().all().size(), "rejected protocol errors must not create records");
    }

    @Test
    void adminEndpointsRequireTheToken() throws Exception {
        assertEquals(401, send("POST", "/admin/replay-failed", null, null).statusCode());
        assertEquals(403, send("POST", "/admin/replay-failed", "wrong-token-wrong-token", null).statusCode());
        assertEquals(200, send("POST", "/admin/replay-failed", TOKEN, null).statusCode());
    }

    @Test
    void faultInjectionAndReplayOverHttp() throws Exception {
        HttpResponse<String> f = send("POST", "/admin/faults", TOKEN, "{\"spec\":\"TXN-1:FAIL_AFTER_APPLY*5\"}");
        assertEquals(200, f.statusCode());
        assertEquals(5, json(f).get("faultsAdded").asInt());
        assertEquals(400, send("POST", "/admin/faults", TOKEN, "{\"spec\":\"TXN-1:EXPLODE\"}").statusCode());

        post("/transactions", "KEY-1", body("TXN-1", 1L, "CREDIT", "100"));
        drain(service);
        JsonNode failed = json(get("/transactions/1"));
        assertEquals("FAILED", failed.get("status").asText());
        assertEquals("RETRY_EXHAUSTED", failed.get("errorCode").asText());
        assertEquals(1, json(get("/report")).get("reconciliationIssues").size());

        assertEquals(200, send("DELETE", "/admin/faults", TOKEN, null).statusCode());
        assertEquals(1, json(send("POST", "/admin/replay-failed", TOKEN, null)).get("replayed").asInt());
        drain(service);

        assertEquals("PROCESSED", json(get("/transactions/1")).get("status").asText());
        JsonNode report = json(get("/report"));
        assertEquals(0, report.get("reconciliationIssues").size());
        assertEquals(1, report.get("ledgerEntries").asInt());
    }

    @Test
    void healthAndReport() throws Exception {
        assertEquals("UP", json(get("/health")).get("status").asText());
        post("/transactions", "KEY-1", body("TXN-1", 1L, "CREDIT", "100"));
        drain(service);
        JsonNode report = json(get("/report"));
        assertEquals(1, report.get("countsByStatus").get("PROCESSED").asInt());
        assertEquals(0, report.get("balancesByMaskedAccount").get("****-1").decimalValue().compareTo(money("100")));
        assertFalse(report.toString().contains("ACC-1"), "raw account id exposed in report");
    }

    @Test
    void weakAdminTokenIsRefusedAtStartup() {
        assertThrows(IllegalArgumentException.class, () -> new ApiServer(service, "127.0.0.1", 0, "short"));
    }
}
