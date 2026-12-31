package com.assessment.txn.processing;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/** Exponential backoff with "equal jitter", capped at {@code maxDelay}. */
public record RetryPolicy(int maxAttempts, Duration baseDelay, Duration maxDelay) {

    public boolean canRetry(int attemptsSoFar) {
        return attemptsSoFar < maxAttempts;
    }

    /** Delay before attempt {@code attemptsSoFar + 1}. */
    public Duration backoff(int attemptsSoFar) {
        long base = baseDelay.toMillis();
        if (base == 0) {
            return Duration.ZERO;
        }
        long exp = Math.min(maxDelay.toMillis(), base * (1L << Math.min(20, attemptsSoFar - 1)));
        long half = exp / 2;
        return Duration.ofMillis(half + ThreadLocalRandom.current().nextLong(half + 1));
    }
}
