package com.assessment.txn.ledger;

import com.assessment.txn.domain.ErrorCode;

/** Result of posting to the ledger. ALREADY_APPLIED is the idempotent "you sent this before" answer. */
public record PostingResult(Outcome outcome, LedgerEntry entry, ErrorCode error, String detail) {

    public enum Outcome { APPLIED, ALREADY_APPLIED, REJECTED }

    public static PostingResult applied(LedgerEntry entry) {
        return new PostingResult(Outcome.APPLIED, entry, null, null);
    }

    public static PostingResult alreadyApplied(LedgerEntry entry) {
        return new PostingResult(Outcome.ALREADY_APPLIED, entry, null, null);
    }

    public static PostingResult rejected(ErrorCode error, String detail) {
        return new PostingResult(Outcome.REJECTED, null, error, detail);
    }
}
