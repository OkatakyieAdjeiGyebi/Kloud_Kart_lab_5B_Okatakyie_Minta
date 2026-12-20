# Reviewer walkthrough: Kloud Kart Module 5B

## Short presentation script

### 1. Problem and acceptance goals

Kloud Kart's operations team used to receive shopper activity in a next-day report. That delay could hide a promotion problem such as many accessory cart additions but few purchases. The lab asks for trustworthy category counts that are queryable quickly, duplicate-safe ingestion, recovery from interruptions and late/out-of-order files, an alert when data is stale, and evidence about whether Spark is justified on ordinary hardware.

### 2. Input data and diagnosis

The supplied generator emits one CSV row per event with event, time, optional session/customer/product identifiers, category, activity type, quantity, price/currency, device and city. The feed deliberately contains inconsistent event labels, repeated IDs, malformed timestamps and quantities, optional/malformed prices, and late events. The project profiled and quantified those issues in `data_findings.md`; the parser maps accepted aliases to canonical event types, keeps bad optional-price text with a quality flag, and quarantines rows that cannot be safely processed.

The source is a flat feed, not a normalized commerce database. The original-data ER diagram records the inferred optional customer/session/product links and explains that no order ID or Finance transaction ID is supplied: `docs/original_data_erd.md`.

### 3. Show the running Spark application

Open **http://localhost:4040**. The live application is `kloudkart-live-shopper-activity` on Spark 4.1.3. The current query is reading the Kafka stretch topic `shopper-events-stretch` and resumes from checkpoint `shopper_activity_kafka`. Use the Spark UI to show the application and its jobs/stages while the terminal or project evidence shows the source/checkpoint log line.

The processing path is: event generator → folder or Kafka → Spark Structured Streaming micro-batches → validation/normalization → PostgreSQL transaction → raw events, quarantine, lifetime and Ghana-local daily category scoreboards. The stream uses a two-second trigger; the business freshness target is under 30 seconds from landing to queryable. PostgreSQL uniqueness on `event_id` plus transactional scoreboard increments prevents a repeated valid event from increasing counts twice. Spark checkpoint state tracks input progress.

### 4. Show correctness and replay evidence

The corpus includes malformed rows and repeated IDs. Invalid rows are counted and quarantined; valid duplicates are ignored after the first raw insert. An exact file re-upload under new filenames did not increase the raw event or scoreboard counts. The mid-write recovery rehearsal killed the Spark driver with a database write open; PostgreSQL rolled the uncommitted transaction back, Spark resumed the pending input from its checkpoint, and reconciliation showed no lost or double-counted valid events. That rehearsal is documented, but the instructor-directed Drill 1 is still pending.

The daily category scoreboard was backfilled from raw events and then updated by a separate checkpoint in the self-defined Drill 2 rehearsal. Reconciliation found zero mismatched date/category groups. The instructor's exact aggregation change was not supplied, so this does not replace the official Drill 2.

For the Kafka stretch, the short feed inserted 356 new rows (359 valid, 2 quarantined, 3 duplicates from 361 input). Replaying four old files sent 328 rows; 326 valid rows were duplicates and zero were inserted. Raw events remained at 146,456, purchase events at 4,313 and purchase units at 5,991. The daily scoreboard still had zero mismatches and the freshness alert was clear. Evidence and queue tradeoffs are in `docs/evidence/kafka_stretch.md` and `docs/adrs/ADR-005-kafka-queue-stretch.md`.

### 5. Performance and whether Spark is needed

The measured environment is local Spark constrained to 2 CPUs and 4 GiB, with PostgreSQL 16. The measured 30-second freshness target passed through 1,296 events/second (maximum 21.303 seconds) and failed at 1,944 events/second (maximum 41.359 seconds). The five-minute normal-feed comparison at 27 events/second used the exact same CSV corpus for Spark and a simple Python folder poller. Both produced the same event payload fingerprint and row dispositions. The watcher had lower observed p95/max latency and sampled resource use in that run.

Recommendation: do not claim Spark is justified by normal traffic alone. The watcher remains a prototype and has not been tested at 81/162 events per second or through the instructor recovery drills. Keep the lab's Spark implementation as the measured baseline; assess the simpler watcher at higher rates and recovery before recommending a production replacement. The queue is also optional and adds operational cost; its local functional path passed, but it is not a high-availability test.

### 6. Purchase value and Finance limitation

The available event data gives an internal purchase baseline: 4,313 purchase events, 5,991 units, and GHS 8,061,669.27 in known-price extended purchase-event value. Sixteen purchase events have no numeric price. This is not confirmed revenue or an external reconciliation: no Finance ledger, order/transaction reference, or accounting rules were provided. The project reports the estimate as a proxy and keeps Finance matching pending in `docs/finance_reconciliation.md`.

### 7. Operational evidence and remaining acceptance work

The runbook cold-start walkthrough passed as a self-run test. The alert fired under overload and cleared after recovery. The repository contains the load report, evidence status, runbook and postmortem. Remaining formal acceptance work is the instructor-directed Drill 1, instructor-specific Drill 2, cold handover by another operator, watcher runs at 81/162 events per second, and reconciliation if Finance supplies its ledger. These limits are listed in `evidence_status.md`.

## Reviewer-ready conclusion

The project demonstrates a working, measured streaming pipeline with duplicate-safe database writes, quarantine handling, daily and lifetime category scoreboards, checkpoint recovery rehearsal, freshness alerting and a functional Kafka source swap. It also gives a measured answer about Spark versus a simpler normal-feed alternative. It is not a complete production sign-off: the external Finance match and instructor-directed operational drills remain open.
