# Idempotent-Background-Transaction-Processing-Service

Business Context: Modern enterprise platforms frequently receive transaction requests asynchronously from upstream systems, APIs, files, schedulers, queues, or retrying clients. These requests may arrive out of order, may be duplicated, and may be retried after partial failures. The candidate must build a background processing service that processes transaction requests safely, consistently, and with sufficient operational resilience.

A background service built for the FDE L2 practical assessment that ensures each transaction request produces its effect exactly once, even when requests arrive duplicated, out of order, or during transient downstream failures. Every request concludes with a well-defined status, and each run finishes with an operational summary report.

Stack: Java 17, Maven, Jackson (JSON), and JUnit 5. No additional components—no framework, database, or message broker.

Design note: docs/DESIGN.md describes the architecture, idempotency model, ordering strategy, retry behavior, observability approach, AI-assisted development usage, and production-hardening considerations.

Code
Copy
backend/    Java service (Maven): processing engine, CLI batch runner, REST API, tests, sample data
frontend/   Angular test console for the REST API (optional, for manual testing)
docs/       Design note
