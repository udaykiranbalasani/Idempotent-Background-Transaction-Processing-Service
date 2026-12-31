package com.assessment.txn;

import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.RequestValidator;
import com.assessment.txn.domain.TransactionType;
import com.assessment.txn.domain.ValidationResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.junit.jupiter.api.Assertions.*;

class ValidationTest {

    private final RequestValidator validator = new RequestValidator();

    private static RawTransactionRequest.Builder valid() {
        return RawTransactionRequest.builder()
                .transactionId("TXN-1").requestId("REQ-1").sequence(1)
                .accountId("ACC-1").type("credit").amount("10.5").currency("usd");
    }

    @Test
    void validRequestIsNormalised() {
        ValidationResult r = validator.validate(valid().eventTime("2026-11-19T09:00:00Z").build());
        assertTrue(r.isValid(), r.errors().toString());
        assertEquals(TransactionType.CREDIT, r.request().type());
        assertEquals("USD", r.request().currency());
        assertEquals("10.50", r.request().amount().toPlainString());
    }

    @ParameterizedTest(name = "{0}={1} -> {2}")
    @CsvSource(delimiter = '|', nullValues = "NULL", value = {
            "amount|-10|amount: must be greater than zero",
            "amount|0|amount: must be greater than zero",
            "amount|abc|amount: must be a decimal number",
            "amount|1.234|amount: at most 2 decimal places",
            "amount|NULL|amount: is required",
            "amount|99999999999|amount: exceeds maximum allowed",
            "currency|XYZ|currency: must be an ISO-4217 code",
            "currency|US|currency: must be an ISO-4217 code",
            "type|TRANSFER|transactionType: must be one of CREDIT, DEBIT, REVERSAL",
            "sequence|0|sequenceNumber: must be >= 1",
            "sequence|two|sequenceNumber: must be an integer",
            "transactionId|NULL|transactionId: is required",
            "transactionId|'TXN 1; DROP TABLE'|transactionId: must be 1-64 chars of [A-Za-z0-9._:-]",
            "requestId|'  '|requestId: is required",
            "accountId|NULL|accountId: is required",
            "eventTime|yesterday|eventTime: must be an ISO-8601 instant",
    })
    void invalidFieldIsRejectedWithSafeMessage(String field, String value, String expectedError) {
        RawTransactionRequest.Builder b = valid();
        switch (field) {
            case "amount" -> b.amount(value);
            case "currency" -> b.currency(value);
            case "type" -> b.type(value);
            case "sequence" -> b.sequenceNumber(value);
            case "transactionId" -> b.transactionId(value);
            case "requestId" -> b.requestId(value);
            case "accountId" -> b.accountId(value);
            case "eventTime" -> b.eventTime(value);
            default -> fail("unknown field " + field);
        }
        ValidationResult r = validator.validate(b.build());
        assertFalse(r.isValid());
        assertTrue(r.errors().contains(expectedError), r.errors().toString());
        if (value != null && !value.isBlank()) {
            assertTrue(r.errors().stream().noneMatch(e -> e.contains(value)), "error leaks the input value");
        }
    }

    @Test
    void reversalRequiresOriginalAndOnlyReversalMayCarryOne() {
        assertTrue(validator.validate(valid().type("REVERSAL").build()).errors()
                .contains("originalTransactionId: required for REVERSAL"));
        assertTrue(validator.validate(valid().type("REVERSAL").originalTransactionId("TXN-1").build()).errors()
                .contains("originalTransactionId: must differ from transactionId"));
        assertTrue(validator.validate(valid().originalTransactionId("TXN-0").build()).errors()
                .contains("originalTransactionId: only allowed for REVERSAL"));
        assertTrue(validator.validate(valid().type("REVERSAL").originalTransactionId("TXN-0").build()).isValid());
    }

    @Test
    void allErrorsAreReportedTogether() {
        ValidationResult r = validator.validate(RawTransactionRequest.builder().currency(null).build());
        assertEquals(7, r.errors().size(), r.errors().toString());
    }

    @Test
    void fingerprintIgnoresRequestIdAndAmountScale() {
        var a = validator.validate(valid().amount("10.5").build()).request();
        var b = validator.validate(valid().requestId("REQ-OTHER").amount("10.50").build()).request();
        var c = validator.validate(valid().amount("10.51").build()).request();
        assertEquals(a.fingerprint(), b.fingerprint());
        assertNotEquals(a.fingerprint(), c.fingerprint());
    }
}
