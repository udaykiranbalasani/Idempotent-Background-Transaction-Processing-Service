package com.assessment.txn.ingestion;

import com.assessment.txn.domain.RawTransactionRequest;

import java.io.IOException;
import java.util.function.Consumer;

/**
 * Replaceable input port (L2-FR-01). Implementations: a JSON file, an in-memory list; later a Kafka/SQS
 * consumer, an HTTP endpoint or a DB polling job. A source delivers raw, untrusted records. Malformed
 * individual records are passed on (they fail validation) rather than aborting the whole batch.
 */
public interface TransactionSource {

    String name();

    void forEach(Consumer<RawTransactionRequest> consumer) throws IOException;
}
