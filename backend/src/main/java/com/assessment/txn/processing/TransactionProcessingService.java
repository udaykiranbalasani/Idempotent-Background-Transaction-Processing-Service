package com.assessment.txn.processing;

import com.assessment.txn.config.ServiceConfig;
import com.assessment.txn.domain.ProcessingRecord;
import com.assessment.txn.domain.RawTransactionRequest;
import com.assessment.txn.domain.RequestValidator;
import com.assessment.txn.domain.TransactionStatus;
import com.assessment.txn.ingestion.TransactionSource;
import com.assessment.txn.ledger.FaultInjectingLedger;
import com.assessment.txn.ledger.FaultPlan;
import com.assessment.txn.ledger.InMemoryLedger;
import com.assessment.txn.ledger.LedgerGateway;
import com.assessment.txn.observability.EventLogger;
import com.assessment.txn.observability.Metrics;
import com.assessment.txn.observability.ProcessingReport;
import com.assessment.txn.ordering.Sequencer;
import com.assessment.txn.store.InMemoryTransactionStateStore;
import com.assessment.txn.store.TransactionStateStore;

import java.io.IOException;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import java.util.List;

/**
 * Composition root and public facade: wires the adapters (store, ledger, queue) to the business
 * components (validator, sequencer, processor) and exposes the operations an operator or host needs:
 * start, submit, drain, replay, report, shutdown.
 */
public final class TransactionProcessingService implements AutoCloseable {

    private final ServiceConfig config;
    private final Clock clock;
    private final TransactionStateStore store;
    private final LedgerGateway ledger;
    private final FaultPlan faultPlan;
    private final Metrics metrics;
    private final EventLogger events;
    private final WorkQueue queue;
    private final Sequencer sequencer;
    private final IntakeService intake;
    private final BackgroundWorker worker;

    public TransactionProcessingService(ServiceConfig config, Clock clock, PrintStream logSink) {
        this(config, clock, logSink, new InMemoryLedger(clock));
    }

    public TransactionProcessingService(ServiceConfig config, Clock clock, PrintStream logSink, LedgerGateway realLedger) {
        this.config = config;
        this.clock = clock;
        this.metrics = new Metrics();
        this.events = new EventLogger(logSink, clock, metrics);
        this.store = new InMemoryTransactionStateStore(clock);
        this.faultPlan = FaultPlan.parse(config.faultSpec());
        this.ledger = new FaultInjectingLedger(realLedger, faultPlan);
        this.queue = new WorkQueue();
        this.sequencer = new Sequencer(config.orderingScope(), config.initialSequence(), queue::submit);
        this.intake = new IntakeService(store, new RequestValidator(), sequencer, events);
        RetryPolicy retry = new RetryPolicy(config.maxAttempts(), config.baseBackoff(), config.maxBackoff());
        TransactionProcessor processor = new TransactionProcessor(ledger, retry, queue, sequencer, events, clock);
        this.worker = new BackgroundWorker(queue, processor, events, config.workerThreads());
    }

    public void start() {
        events.system("SERVICE_STARTED", "orderingScope", config.orderingScope().name(),
                "maxAttempts", config.maxAttempts(), "workers", config.workerThreads());
        worker.start();
    }

    /** Thread-safe: may be called concurrently by several consumers. */
    public ProcessingRecord submit(RawTransactionRequest raw) {
        return intake.accept(raw);
    }

    public int ingest(TransactionSource source) throws IOException {
        int[] count = {0};
        events.system("INGESTION_STARTED", "source", source.name());
        source.forEach(raw -> {
            submit(raw);
            count[0]++;
        });
        events.system("INGESTION_COMPLETED", "source", source.name(), "records", count[0]);
        return count[0];
    }

    /** Waits until nothing is queued, retrying or in flight (parked PENDING gaps do not count). */
    public boolean awaitIdle(Duration timeout) throws InterruptedException {
        return queue.awaitIdle(timeout);
    }

    /**
     * Operator recovery: re-drives a FAILED record with a retryable reason (RETRY_EXHAUSTED,
     * UNEXPECTED_ERROR). Safe to call at any time: the ledger is idempotent, so if the earlier attempt
     * actually posted (lost ack), the replay just confirms it.
     */
    public void replay(long receiptNo) {
        ProcessingRecord record = store.findByReceipt(receiptNo)
                .orElseThrow(() -> new IllegalArgumentException("Unknown receipt #" + receiptNo));
        record.resetForReplay();
        events.record("REPLAY_REQUESTED", record);
        queue.submit(record);
    }

    /** Replays every retryable failure (dead-letter redrive). @return number of records replayed. */
    public int replayAllRetryable() {
        List<ProcessingRecord> candidates = store.all().stream()
                .filter(r -> r.status() == TransactionStatus.FAILED && r.errorCode() != null && r.errorCode().isRetryable())
                .toList();
        candidates.forEach(r -> replay(r.receiptNo()));
        return candidates.size();
    }

    public List<ProcessingRecord> deadLetters() {
        return store.all().stream().filter(r -> r.status() == TransactionStatus.FAILED).toList();
    }

    public ProcessingReport report() {
        return ProcessingReport.build(clock.instant(), store, ledger, sequencer, metrics);
    }

    public TransactionStateStore store() { return store; }
    public LedgerGateway ledger() { return ledger; }
    public FaultPlan faultPlan() { return faultPlan; }
    public Metrics metrics() { return metrics; }
    public EventLogger events() { return events; }
    public int queuedItems() { return queue.size(); }

    @Override
    public void close() throws InterruptedException {
        worker.stop(Duration.ofSeconds(5));
        events.system("SERVICE_STOPPED");
    }
}
