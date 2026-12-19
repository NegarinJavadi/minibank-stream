# MiniBank design decisions

## Use the account key at ingestion and transaction key after enrichment

Raw transactions stay ordered within an account. Elasticsearch receives the transaction ID as the Kafka key and uses it as the document ID. A transaction revision must preserve its account ID. Warehouse facts use the transaction ID as their primary key, and the fraud detector groups events by the stable synthetic card token.

## Commit enriched messages, state, and input offsets together

The enricher writes the transformed message or dead-letter entry alongside the consumed offsets in a Kafka transaction. It also writes the latest accepted revision to a compacted topic. On restart it restores that state before consuming new input. The warehouse, fraud worker, and search connector read committed messages. The enrichment process holds one state entry per transaction and uses a fixed Kafka transactional ID designed for one worker. A larger deployment could distribute state by partition.

Dead-letter entries contain a reason and a reference to the original Kafka record. They contain neither the raw card number nor the raw message. Replay needs the original record to remain within the raw topic's retention period. The generator and raw topic use synthetic card numbers. The enriched topic contains the last four digits and a stable HMAC token.

## Batch warehouse upserts and update accounts through CDC

The warehouse loader reads at most 500 records or waits up to one second per batch. It keeps the highest revision per transaction and applies one revision-guarded fact upsert. Offsets are committed after PostgreSQL commits. Debezium snapshots and streams the accounts table, and the CDC consumer applies each account's latest position from its single-partition topic. Facts may initially create account placeholders. CDC fills them in later.

## Persist fraud state and the alert outbox

The velocity rule fires once per continuous card activity session after more than five approved purchases appear in any 60-second event-time window. The 15-second allowed lateness and idle flush handle events arriving out of order. Reversals and duplicate transaction IDs add no velocity count. The amount score is a separate log-amount anomaly model. PostgreSQL stores the buffer, deduplication state, and an outbox as durable state. An uncertain Kafka acknowledgment can cause redelivery of the same stable alert ID, so downstream consumers can deduplicate it.

## Measure the demo under local conditions

The classifier's evaluation uses a synthetic time split. Its metrics and the PostgreSQL benchmark are reproducible locally. Benchmark timings compare fact upserts within one transaction per trial, with table setup and verification outside the timing. Demo timings cover the local pipeline, including the fraud worker's idle wait.

The Compose deployment uses one broker, a single Elasticsearch node, loopback-bound host ports, and demo credentials. It is designed for synthetic data on a developer machine. The revision ledger and fraud deduplication data grow with the number of transactions. The CLI verifiers scan retained Kafka data, and the drift check reports drift only after it has at least 30 warehouse rows.
