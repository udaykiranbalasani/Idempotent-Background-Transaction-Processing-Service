package com.assessment.txn.ordering;

import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.TransactionStatus;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Sequence-based ordering (option A in the problem statement).
 * <p>
 * Each partition has a cursor, {@code nextExpected}. A request is released for processing only when its
 * sequence number equals the cursor. Requests further ahead are parked as PENDING. The cursor moves on
 * only when the released request reaches a terminal state (PROCESSED or FAILED), so each partition has at
 * most one request in flight and effects are applied strictly in sequence order. Different partitions
 * proceed in parallel.
 * <p>
 * Slots taken by invalid records are marked SKIP, so a malformed message never blocks the stream.
 * Gaps (missing sequence numbers) are never skipped automatically. They show up in {@link #gaps()} so an
 * operator can decide, because silently skipping a missing financial event is worse than waiting.
 */
public final class Sequencer {

    public enum Scope {
        /** One global sequence across the whole input stream (matches the sample data). */
        STREAM,
        /** An independent sequence per account: per-account ordering with cross-account parallelism. */
        ACCOUNT
    }

    public enum OfferResult { READY, PENDING, CONFLICT }

    public record Gap(String partition, long nextExpected, List<Long> missing, int parkedCount) {
    }

    private static final String STREAM_KEY = "stream";
    private static final Object SKIP = new Object();

    private final Scope scope;
    private final long initialSequence;
    private final Consumer<ProcessingRecord> dispatcher;
    private final Map<String, Partition> partitions = new ConcurrentHashMap<>();

    public Sequencer(Scope scope, long initialSequence, Consumer<ProcessingRecord> dispatcher) {
        this.scope = scope;
        this.initialSequence = initialSequence;
        this.dispatcher = dispatcher;
    }

    public Scope scope() {
        return scope;
    }

    public String partitionKey(String accountId) {
        return scope == Scope.STREAM ? STREAM_KEY : accountId;
    }

    /** Offers a validated, non-duplicate request. PENDING records are moved to PENDING status under the lock. */
    public OfferResult offer(String partitionKey, long seq, ProcessingRecord record) {
        Partition p = partition(partitionKey);
        synchronized (p) {
            Object existing = p.slots.get(seq);
            if (seq < p.nextExpected || (existing != null && existing != SKIP)) {
                return OfferResult.CONFLICT;
            }
            // A valid record may take over a future slot that an invalid (e.g. garbled) copy marked SKIP.
            if (seq == p.nextExpected) {
                p.slots.put(seq, record);
                dispatcher.accept(record);
                return OfferResult.READY;
            }
            record.transition(TransactionStatus.PENDING, "waiting for sequence " + p.nextExpected);
            p.slots.put(seq, record);
            return OfferResult.PENDING;
        }
    }

    /** Releases a slot taken by an invalid record so it does not block later sequences. */
    public void skip(String partitionKey, long seq) {
        Partition p = partition(partitionKey);
        synchronized (p) {
            if (seq < p.nextExpected || p.slots.containsKey(seq)) {
                return; // already consumed by a valid record: an invalid copy must not disturb it
            }
            if (seq == p.nextExpected) {
                p.nextExpected++;
                advance(p);
            } else {
                p.slots.put(seq, SKIP);
            }
        }
    }

    /** Called once the in-flight head reaches a terminal state: moves the cursor and dispatches the next one. */
    public void complete(String partitionKey, long seq) {
        Partition p = partition(partitionKey);
        synchronized (p) {
            if (seq != p.nextExpected) {
                throw new IllegalStateException("Completed sequence " + seq + " is not the head ("
                        + p.nextExpected + ") of partition " + partitionKey);
            }
            p.slots.remove(seq);
            p.nextExpected++;
            advance(p);
        }
    }

    private void advance(Partition p) {
        while (true) {
            Object head = p.slots.get(p.nextExpected);
            if (head == SKIP) {
                p.slots.remove(p.nextExpected);
                p.nextExpected++;
            } else {
                if (head != null) {
                    dispatcher.accept((ProcessingRecord) head);
                }
                return;
            }
        }
    }

    /** Partitions that have parked requests behind a missing sequence number. */
    public List<Gap> gaps() {
        List<Gap> result = new ArrayList<>();
        new TreeMap<>(partitions).forEach((key, p) -> {
            synchronized (p) {
                if (p.slots.isEmpty() || p.slots.containsKey(p.nextExpected)) {
                    return;
                }
                List<Long> missing = new ArrayList<>();
                int parked = 0;
                long expected = p.nextExpected;
                for (Map.Entry<Long, Object> e : p.slots.entrySet()) {
                    for (long s = expected; s < e.getKey() && missing.size() < 50; s++) {
                        missing.add(s);
                    }
                    expected = e.getKey() + 1;
                    if (e.getValue() != SKIP) {
                        parked++;
                    }
                }
                if (parked > 0) {
                    result.add(new Gap(key, p.nextExpected, List.copyOf(missing), parked));
                }
            }
        });
        return result;
    }

    private Partition partition(String key) {
        return partitions.computeIfAbsent(key, k -> new Partition(initialSequence));
    }

    private static final class Partition {
        long nextExpected;
        final TreeMap<Long, Object> slots = new TreeMap<>();

        Partition(long initial) {
            this.nextExpected = initial;
        }
    }
}
