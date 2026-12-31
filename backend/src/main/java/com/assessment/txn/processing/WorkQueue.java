package com.assessment.txn.processing;

import com.assessment.txn.domain.ProcessingRecord;

import java.time.Duration;
import java.util.concurrent.DelayQueue;
import java.util.concurrent.Delayed;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Delay-aware work queue (immediate work and scheduled retries) with outstanding-work tracking.
 * <p>
 * {@code outstanding} counts items enqueued but not yet fully handled. A worker calls {@link #done()}
 * only after handling finishes, including any follow-up it enqueued (a retry, or the next sequence
 * released by the sequencer). So {@code outstanding == 0} really means idle.
 * In production this would be the broker (SQS visibility timeout, Kafka retry topics) or a DB job table.
 */
public final class WorkQueue {

    private final DelayQueue<Item> queue = new DelayQueue<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition idle = lock.newCondition();
    private long outstanding;

    public void submit(ProcessingRecord record) {
        schedule(record, Duration.ZERO);
    }

    public void schedule(ProcessingRecord record, Duration delay) {
        lock.lock();
        try {
            outstanding++;
        } finally {
            lock.unlock();
        }
        queue.put(new Item(record, System.nanoTime() + delay.toNanos()));
    }

    public ProcessingRecord poll(Duration timeout) throws InterruptedException {
        Item item = queue.poll(timeout.toNanos(), TimeUnit.NANOSECONDS);
        return item == null ? null : item.record;
    }

    public void done() {
        lock.lock();
        try {
            outstanding--;
            if (outstanding == 0) {
                idle.signalAll();
            }
        } finally {
            lock.unlock();
        }
    }

    public boolean awaitIdle(Duration timeout) throws InterruptedException {
        long nanos = timeout.toNanos();
        lock.lock();
        try {
            while (outstanding > 0) {
                if (nanos <= 0) {
                    return false;
                }
                nanos = idle.awaitNanos(nanos);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        return queue.size();
    }

    private record Item(ProcessingRecord record, long readyAtNanos) implements Delayed {
        @Override
        public long getDelay(TimeUnit unit) {
            return unit.convert(readyAtNanos - System.nanoTime(), TimeUnit.NANOSECONDS);
        }

        @Override
        public int compareTo(Delayed o) {
            return Long.compare(readyAtNanos, ((Item) o).readyAtNanos);
        }
    }
}
