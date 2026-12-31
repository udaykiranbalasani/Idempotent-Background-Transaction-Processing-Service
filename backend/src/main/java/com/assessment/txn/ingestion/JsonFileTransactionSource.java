package com.assessment.txn.ingestion;

import com.assessment.txn.domain.RawTransactionRequest;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.function.Consumer;

/**
 * Reads a JSON array file ({@code *.json}) or a JSON Lines file ({@code *.jsonl}).
 * <ul>
 *   <li>Amounts are read as exact decimals (no double rounding).</li>
 *   <li>Field aliases: {@code idempotencyKey} for requestId, {@code sequence} for sequenceNumber,
 *       {@code type} for transactionType.</li>
 *   <li>In JSONL, a line that is not valid JSON becomes an empty raw record, so it fails validation
 *       on its own and the rest of the file is still processed.</li>
 * </ul>
 */
public final class JsonFileTransactionSource implements TransactionSource {

    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    private final Path file;

    public JsonFileTransactionSource(Path file) {
        this.file = file;
    }

    @Override
    public String name() {
        return file.getFileName().toString();
    }

    @Override
    public void forEach(Consumer<RawTransactionRequest> consumer) throws IOException {
        if (file.getFileName().toString().endsWith(".jsonl")) {
            try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    if (line.isBlank()) {
                        continue;
                    }
                    JsonNode node;
                    try {
                        node = JSON.readTree(line);
                    } catch (JsonProcessingException e) {
                        node = null;
                    }
                    consumer.accept(toRaw(node));
                }
            }
            return;
        }
        JsonNode root = JSON.readTree(file.toFile());
        if (root == null || !root.isArray()) {
            throw new IOException("Expected a JSON array of transaction requests in " + file.getFileName());
        }
        for (JsonNode node : root) {
            consumer.accept(toRaw(node));
        }
    }

    /** Maps one JSON object to a raw request (shared with the HTTP adapter). Non-objects map to an empty record. */
    public static RawTransactionRequest toRaw(JsonNode node) {
        if (node == null || !node.isObject()) {
            return RawTransactionRequest.builder().currency(null).build();
        }
        return new RawTransactionRequest(
                text(node, "transactionId"),
                firstNonNull(text(node, "requestId"), text(node, "idempotencyKey")),
                firstNonNull(text(node, "sequenceNumber"), text(node, "sequence")),
                text(node, "accountId"),
                firstNonNull(text(node, "transactionType"), text(node, "type")),
                text(node, "amount"),
                text(node, "currency"),
                text(node, "eventTime"),
                text(node, "originalTransactionId"));
    }

    private static String text(JsonNode node, String field) {
        JsonNode v = node.get(field);
        if (v == null || v.isNull() || v.isContainerNode()) {
            return null;
        }
        return v.isBigDecimal() ? v.decimalValue().toPlainString() : v.asText();
    }

    private static String firstNonNull(String a, String b) {
        return a != null ? a : b;
    }
}
