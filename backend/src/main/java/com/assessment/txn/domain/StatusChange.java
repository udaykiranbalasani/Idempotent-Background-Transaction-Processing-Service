package com.assessment.txn.domain;

import java.time.Instant;

/** One entry in a record's audit trail. */
public record StatusChange(Instant at, TransactionStatus from, TransactionStatus to, String note) {
}
