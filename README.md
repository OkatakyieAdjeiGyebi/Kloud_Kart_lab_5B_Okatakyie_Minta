# Kloud Kart Module 5B

## Current implementation

The Spark Structured Streaming entry point is jobs/shopper_activity.py. It reads CSV files by default and has an optional Kafka source for the stretch run. PostgreSQL definitions for every written table and the category funnel view are in jobs/schema.sql. The job normalizes the feed, quarantines invalid rows, commits unique raw events and scoreboard increments transactionally, records batch counts and freshness, and uses a PostgreSQL advisory lock to prevent concurrent driver starts.

## Start

- Copy .env.example to .env, replace both password placeholders with the same locally generated password, and keep .env local and uncommitted.
- Start PostgreSQL and Spark: docker compose up -d --build
- Create the normal-feed folder: `New-Item -ItemType Directory -Force .\landing\live`
- Start the daily query in an attached terminal: `docker compose exec -it -e LANDING_DIR=/opt/kloudkart/landing/live -e STREAM_CHECKPOINT_NAME=shopper_activity_live -e SCOREBOARD_MODE=daily_category spark spark-submit /opt/kloudkart/jobs/shopper_activity.py`
- Run a unique cohort in another terminal: `python event_generator.py --cohort <unique_cohort_name> --out ./landing/live`
- Stop the feed and job with Ctrl-C in their attached terminals.

See runbook.md for health checks, alert response and checkpoint recovery.

## SQL objects

Apply the idempotent definitions in jobs/schema.sql before querying. The streaming job also applies the script at startup. The objects include kloudkart.raw_events, kloudkart.quarantined_events, kloudkart.category_scoreboard, kloudkart.category_scoreboard_daily_v2, kloudkart.ingest_batches, kloudkart.pipeline_health and the category_funnel view. Run jobs/reconcile.sql through psql to check row disposition, raw counts, category counts and quarantine reasons.

## Deliverables

- data_findings.md
- latency_report.md
- load_test_results.md
- docs/adrs/
- runbook.md
- postmortem.md
- memo_to_nana.md
- evidence_status.md
- docs/finance_reconciliation.md

## Evidence and open acceptance work

The generated corpus reconciles internally, and exact re-upload under new filenames did not increase the scoreboard. The measured 30-second target passed through 1,296 events/s and failed at 1,944 events/s. A self-run Drill 1 rehearsal now has evidence in docs/evidence/drill1_rehearsal.md; the instructor-directed Drill 1 and exact-change Drill 2 remain pending. The self-run cold-start walkthrough passed; see docs/evidence/runbook_cold_test.md. See evidence_status.md for all completed and pending acceptance tests. Finance ledger matching, both instructor-directed drills, a separate-operator runbook handover, and watcher testing at 81/162 events/s remain outstanding. The five-minute normal-feed comparison and simpler watcher benchmark are documented in docs/evidence/simpler_alternative_benchmark.md. The Kafka stretch passed a short local feed and replay check; see docs/evidence/kafka_stretch.md and docs/adrs/ADR-005-kafka-queue-stretch.md.


