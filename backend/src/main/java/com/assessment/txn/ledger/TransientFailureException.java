package com.assessment.txn.ledger;

/** A retryable infrastructure failure (timeout, connection reset, 503...). */
public class TransientFailureException extends RuntimeException {

    public TransientFailureException(String message) {
        super(message);
    }
}
