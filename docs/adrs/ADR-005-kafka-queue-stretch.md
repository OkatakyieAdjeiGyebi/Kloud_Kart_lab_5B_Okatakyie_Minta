# ADR-005: Keep the folder as the production input; evaluate Kafka when operations need it

- **Date:** 2026-12-20
- **Status:** Accepted for the lab stretch; no production migration approved

## Context

The lab asks whether replacing the folder feed with a queue would avoid rework. The same Spark job was run against a local Redpanda Kafka API topic and its writes were replay-tested. The broker is single-node and the topic has three partitions, one replica, and seven-day retention.

## Decision

Keep the folder input for the current local trial. The optional Kafka path is implemented and demonstrated, so the interface can be swapped with a small source selection and source-specific row adapter. Reconsider Kafka if the feed needs multiple producers/consumers, durable buffering across outages, or independent producer and processing lifecycles. Before migration, require an operational broker plan, retention policy, monitoring, and recovery ownership.

## What changed and what stayed the same

- Changed: Spark selects `format("kafka")`, subscribes to a configured topic, maps Kafka message values and headers into the existing batch contract, and uses its own checkpoint directory for source progress.
- Stayed the same: event parsing and normalization, malformed-row quarantine, PostgreSQL schema and transaction, `event_id` uniqueness, scoreboards, and freshness health update.
- The generator publishes one CSV row per Kafka message. The short feed produced 361 rows; the job inserted 356, quarantined two, and classified three as duplicate IDs.
- Replaying four previously ingested files sent 328 rows; 326 valid rows were duplicates and none were inserted. PostgreSQL stayed at 146,456 raw rows, with 4,313 purchase events and 5,991 units. Scoreboard mismatch count remained zero. Evidence: `docs/evidence/kafka_stretch.md`.

## Position and recovery

Spark Structured Streaming records Kafka source offsets in `/opt/kloudkart/checkpoints/shopper_activity_kafka`. Keep that checkpoint when restarting the same query. Losing it can cause replay from configured starting offsets; the database's unique `event_id` constraint protects raw events and scoreboard increments from double counting, but replay still consumes capacity and can increase quarantine/ingestion ledger records. Kafka retention is seven days (`retention.ms=604800000`); if the checkpoint is lost and the needed messages have expired, Kafka cannot supply them. Broker consumer-group offsets are not used as the resume authority for this query.

## Partitions, ordering, and scale

The topic has three partitions. Kafka preserves order within each partition, not across the whole topic. The generator keys messages by `session_id`, so a session is routed consistently to one partition when the key is present; unkeyed messages have no such session-order guarantee. Three partitions allow at most three-way partition-level consumption for this topic. More partitions can increase parallelism but cannot make a single Spark driver or PostgreSQL write path scale without measurement, and increasing partition count changes key routing for some partitioners.

## Tradeoffs and limits

Kafka adds a broker, topic/partition and retention management, security, monitoring, and recovery work. The local single-node Redpanda setup has one replica and no high availability. The short functional run and replay establish that the code path works; they do not establish production resilience, sustained throughput, broker failover, or a full retention/recovery plan.

The separate five-minute normal-feed benchmark found the simpler Python watcher had lower measured latency and sampled resource use at 27 events/s. It has not passed the higher-rate and instructor-directed recovery tests. Keep the currently supported Spark path for the lab; make a production choice only after the watcher passes those checks and business operations actually need queue capabilities.
