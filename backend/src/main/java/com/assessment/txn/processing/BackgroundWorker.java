package com.assessment.txn.processing;

import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.observability.EventLogger;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Pool of background threads draining the {@link WorkQueue}. One bad record never kills a worker. */
public final class BackgroundWorker {

    private static final Duration POLL = Duration.ofMillis(100);

    private final WorkQueue queue;
    private final TransactionProcessor processor;
    private final EventLogger events;
    private final int threads;
    private volatile boolean running;
    private ExecutorService executor;

    public BackgroundWorker(WorkQueue queue, TransactionProcessor processor, EventLogger events, int threads) {
        this.queue = queue;
        this.processor = processor;
        this.events = events;
        this.threads = threads;
    }

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        AtomicInteger n = new AtomicInteger();
        executor = Executors.newFixedThreadPool(threads, r -> {
            Thread t = new Thread(r, "txn-worker-" + n.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        for (int i = 0; i < threads; i++) {
            executor.submit(this::loop);
        }
        events.system("WORKERS_STARTED", "threads", threads);
    }

    private void loop() {
        while (running) {
            ProcessingRecord record;
            try {
                record = queue.poll(POLL);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
            if (record == null) {
                continue;
            }
            try {
                processor.process(record);
            } catch (RuntimeException e) {
                // Defensive: the processor already classifies failures. Reaching here is a bug, so log the type only.
                events.record("WORKER_ERROR", record, "errorType", e.getClass().getSimpleName());
            } finally {
                queue.done();
            }
        }
    }

    /** Graceful stop: finish the in-progress attempts and leave scheduled retries in the queue. */
    public synchronized void stop(Duration timeout) throws InterruptedException {
        if (!running) {
            return;
        }
        running = false;
        executor.shutdown();
        if (!executor.awaitTermination(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
            executor.shutdownNow();
        }
        events.system("WORKERS_STOPPED", "queuedItems", queue.size());
    }
}
