package com.assessment.txn.domain;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Currency;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * Validates mandatory fields and formats. Pure business rule: no I/O, no logging.
 * Error messages contain field names and rule descriptions but never the offending value,
 * so they are safe to log and to return to callers.
 */
public final class RequestValidator {

    private static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:-]{0,63}");
    private static final BigDecimal MAX_AMOUNT = new BigDecimal("1000000000");

    public ValidationResult validate(RawTransactionRequest raw) {
        if (raw == null) {
            return ValidationResult.invalid(List.of("record: must not be null"));
        }
        List<String> errors = new ArrayList<>();

        String transactionId = requireId(raw.transactionId(), "transactionId", errors);
        String requestId = requireId(raw.requestId(), "requestId", errors);
        String accountId = requireId(raw.accountId(), "accountId", errors);
        Long sequence = parseSequence(raw.sequenceNumber(), errors);
        TransactionType type = parseType(raw.transactionType(), errors);
        BigDecimal amount = parseAmount(raw.amount(), errors);
        String currency = parseCurrency(raw.currency(), errors);
        Instant eventTime = parseEventTime(raw.eventTime(), errors);

        String original = blankToNull(raw.originalTransactionId());
        if (type == TransactionType.REVERSAL) {
            if (original == null) {
                errors.add("originalTransactionId: required for REVERSAL");
            } else if (!ID.matcher(original).matches()) {
                errors.add("originalTransactionId: invalid format");
            } else if (original.equals(transactionId)) {
                errors.add("originalTransactionId: must differ from transactionId");
            }
        } else if (original != null) {
            errors.add("originalTransactionId: only allowed for REVERSAL");
        }

        if (!errors.isEmpty()) {
            return ValidationResult.invalid(errors);
        }
        return ValidationResult.valid(new TransactionRequest(
                transactionId, requestId, sequence, accountId, type, amount, currency, eventTime, original));
    }

    /** Best-effort sequence extraction from an invalid record so its ordering slot can be released. */
    public static Long sequenceOf(RawTransactionRequest raw) {
        if (raw == null || blankToNull(raw.sequenceNumber()) == null) {
            return null;
        }
        try {
            long seq = Long.parseLong(raw.sequenceNumber().trim());
            return seq >= 1 ? seq : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** Best-effort account extraction from an invalid record (only if it is well-formed). */
    public static String accountOf(RawTransactionRequest raw) {
        String v = raw == null ? null : blankToNull(raw.accountId());
        return v != null && ID.matcher(v).matches() ? v : null;
    }

    private static String requireId(String value, String field, List<String> errors) {
        String v = blankToNull(value);
        if (v == null) {
            errors.add(field + ": is required");
            return null;
        }
        if (!ID.matcher(v).matches()) {
            errors.add(field + ": must be 1-64 chars of [A-Za-z0-9._:-]");
            return null;
        }
        return v;
    }

    private static Long parseSequence(String value, List<String> errors) {
        String v = blankToNull(value);
        if (v == null) {
            errors.add("sequenceNumber: is required");
            return null;
        }
        try {
            long seq = Long.parseLong(v);
            if (seq < 1) {
                errors.add("sequenceNumber: must be >= 1");
                return null;
            }
            return seq;
        } catch (NumberFormatException e) {
            errors.add("sequenceNumber: must be an integer");
            return null;
        }
    }

    private static TransactionType parseType(String value, List<String> errors) {
        String v = blankToNull(value);
        if (v == null) {
            errors.add("transactionType: is required");
            return null;
        }
        try {
            return TransactionType.valueOf(v.toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            errors.add("transactionType: must be one of CREDIT, DEBIT, REVERSAL");
            return null;
        }
    }

    private static BigDecimal parseAmount(String value, List<String> errors) {
        String v = blankToNull(value);
        if (v == null) {
            errors.add("amount: is required");
            return null;
        }
        BigDecimal amount;
        try {
            amount = new BigDecimal(v);
        } catch (NumberFormatException e) {
            errors.add("amount: must be a decimal number");
            return null;
        }
        if (amount.signum() <= 0) {
            errors.add("amount: must be greater than zero");
            return null;
        }
        if (amount.stripTrailingZeros().scale() > 2) {
            errors.add("amount: at most 2 decimal places");
            return null;
        }
        if (amount.compareTo(MAX_AMOUNT) > 0) {
            errors.add("amount: exceeds maximum allowed");
            return null;
        }
        return amount.setScale(2);
    }

    private static String parseCurrency(String value, List<String> errors) {
        String v = blankToNull(value);
        if (v == null) {
            errors.add("currency: is required");
            return null;
        }
        String upper = v.toUpperCase(Locale.ROOT);
        try {
            if (upper.length() != 3) {
                throw new IllegalArgumentException("length");
            }
            return Currency.getInstance(upper).getCurrencyCode();
        } catch (IllegalArgumentException e) {
            errors.add("currency: must be an ISO-4217 code");
            return null;
        }
    }

    private static Instant parseEventTime(String value, List<String> errors) {
        String v = blankToNull(value);
        if (v == null) {
            return null; // optional: ordering is driven by sequenceNumber
        }
        try {
            return Instant.parse(v);
        } catch (DateTimeParseException e) {
            errors.add("eventTime: must be an ISO-8601 instant");
            return null;
        }
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s.trim();
    }
}
