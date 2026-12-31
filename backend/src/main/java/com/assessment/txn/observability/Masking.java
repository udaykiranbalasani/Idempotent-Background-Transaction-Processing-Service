package com.assessment.txn.observability;

/** Masks customer identifiers before they reach logs or reports. */
public final class Masking {

    private Masking() {
    }

    /** {@code ACC-201 -> ****201}: enough to correlate, not enough to identify the customer. */
    public static String account(String accountId) {
        if (accountId == null || accountId.isEmpty()) {
            return null;
        }
        int visible = Math.min(3, accountId.length() / 2);
        return "*".repeat(Math.max(4, accountId.length() - visible)) + accountId.substring(accountId.length() - visible);
    }
}
