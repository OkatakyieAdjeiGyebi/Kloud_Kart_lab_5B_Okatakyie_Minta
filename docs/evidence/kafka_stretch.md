# Kafka stretch evidence

**Run date:** 2026-12-20. **Topic:** `shopper-events-stretch` (3 partitions, 1 replica). **Spark checkpoint:** `shopper_activity_kafka`.

## Source swap and first feed

Started the Redpanda Kafka API service and pointed the existing Spark job to the topic using `STREAM_SOURCE=kafka`, `KAFKA_TOPIC=shopper-events-stretch`, and a dedicated checkpoint. The parser, PostgreSQL transaction, event-ID deduplication, quarantine handling, and both scoreboards use the same processing path as folder mode.

The generated short cohort published 361 messages. Spark processed 361 input rows: 359 valid, 2 quarantined, 3 duplicate IDs, and 356 inserted raw events. PostgreSQL raw events rose from 146,100 to 146,456. The database alert remained clear and the daily scoreboard reconciled with grouped raw events (zero mismatched date/category groups).

## Kafka replay proof

Replayed four already-ingested files from `landing/drill2` to the topic. Spark processed 328 rows: 326 valid, 2 quarantined, 326 duplicates, and zero inserted raw events. After replay, the database remained at 146,456 raw events, 4,313 purchase events and 5,991 purchase units. The daily scoreboard still had zero mismatched groups and the freshness alert remained false.

The two quarantines in the replay are malformed rows already quarantined during the original ingestion; the replay did not create valid raw events or increment either scoreboard. This proves event-ID idempotency on this replay corpus, not a formal Finance reconciliation.

## Operational notes and limits

- Spark's checkpoint at `/opt/kloudkart/checkpoints/shopper_activity_kafka` records source progress. On restart, retain that checkpoint to resume. The topic's consumer-group offsets are not the source of truth for this Spark query.
- The topic has three partitions and one replica. Kafka ordering is per partition; keyed messages using the same session key stay ordered within their partition. Three partitions cap useful consumer parallelism at three tasks for this topic. A single replica has no broker-level redundancy.
- Topic `retention.ms` is 604800000 (seven days). Recovery after more than seven days of broker retention may be impossible from Kafka alone; preserve the Spark checkpoint and define replay/backup procedures before production.
- This was a short local stretch run, not a production soak, broker-failure test, or proof of high-availability operation.

See ADR-005 for the recommendation and tradeoffs.
