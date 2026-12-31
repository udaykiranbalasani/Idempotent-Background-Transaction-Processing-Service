package com.assessment.txn.domain;

import java.util.List;

/** Outcome of validating a {@link RawTransactionRequest}. Error messages name fields only, never values. */
public record ValidationResult(TransactionRequest request, List<String> errors) {

    public static ValidationResult valid(TransactionRequest request) {
        return new ValidationResult(request, List.of());
    }

    public static ValidationResult invalid(List<String> errors) {
        return new ValidationResult(null, List.copyOf(errors));
    }

    public boolean isValid() {
        return errors.isEmpty();
    }
}
