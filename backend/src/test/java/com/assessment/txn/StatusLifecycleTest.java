package com.assessment.txn;

import com.assessment.txn.domain.ErrorCode;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.TransactionStatus;
import org.junit.jupiter.api.Test;

import java.time.Clock;

import static com.assessment.txn.domain.TransactionStatus.*;
import static org.junit.jupiter.api.Assertions.*;

class StatusLifecycleTest {

    private ProcessingRecord record() {
        return new ProcessingRecord(1, RawTransactionRequest.builder().build(), Clock.systemUTC());
    }

    @Test
    void happyPathWithRetryIsAllowedAndAudited() {
        ProcessingRecord r = record();
        r.transition(PENDING, "wait");
        assertEquals(1, r.beginAttempt());
        r.transition(RETRY_PENDING, "transient");
        assertEquals(2, r.beginAttempt());
        r.transition(PROCESSED, "ok");
        assertEquals(PROCESSED, r.status());
        assertEquals(java.util.List.of(RECEIVED, PENDING, PROCESSING, RETRY_PENDING, PROCESSING, PROCESSED),
                r.history().stream().map(h -> h.to()).toList());
    }

    @Test
    void terminalStatesCannotBeLeft() {
        ProcessingRecord processed = record();
        processed.beginAttempt();
        processed.transition(PROCESSED, "ok");
        for (TransactionStatus s : TransactionStatus.values()) {
            assertThrows(IllegalStateException.class, () -> processed.transition(s, "nope"));
        }
    }

    @Test
    void cannotSkipProcessing() {
        assertThrows(IllegalStateException.class, () -> record().transition(PROCESSED, "skip"));
        assertThrows(IllegalStateException.class, () -> record().transition(RETRY_PENDING, "skip"));
    }

    @Test
    void onlyRetryableFailuresCanBeReplayed() {
        ProcessingRecord business = record();
        business.fail(ErrorCode.INSUFFICIENT_FUNDS, "x");
        assertThrows(IllegalStateException.class, business::resetForReplay);

        ProcessingRecord transientFailure = record();
        transientFailure.beginAttempt();
        transientFailure.fail(ErrorCode.RETRY_EXHAUSTED, "x");
        transientFailure.resetForReplay();
        assertEquals(RETRY_PENDING, transientFailure.status());
        assertEquals(0, transientFailure.attempts());
        assertNull(transientFailure.errorCode());
    }

    @Test
    void sequenceSlotIsReleasedOnlyOnce() {
        ProcessingRecord r = record();
        assertTrue(r.claimSequenceRelease());
        assertFalse(r.claimSequenceRelease());
    }
}
