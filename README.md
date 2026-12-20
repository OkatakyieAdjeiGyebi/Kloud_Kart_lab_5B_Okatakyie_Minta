# Kloud Kart Module 5B

## Current implementation

The Spark Structured Streaming entry point is jobs/shopper_activity.py. It reads CSV files by default and has an optional Kafka source for the stretch run. PostgreSQL definitions for every written table and the category funnel view are in jobs/schema.sql. The job normalizes the feed, quarantines invalid rows, commits unique raw events and scoreboard increments transactionally, records batch counts and freshness, and uses a PostgreSQL advisory lock to prevent concurrent driver starts.

## Start

- Copy .env.example to .env, replace both password placeholders with the same locally generated password, and keep .env local and uncommitted.
- Start PostgreSQL and Spark: docker compose up -d --build
- Create the normal-feed folder:
  - PowerShell: `New-Item -ItemType Directory -Force .\landing\live`
  - Bash: `mkdir -p ./landing/live`
- Start the daily query in an attached terminal: `docker compose exec -it -e LANDING_DIR=/opt/kloudkart/landing/live -e STREAM_CHECKPOINT_NAME=shopper_activity_live -e SCOREBOARD_MODE=daily_category spark spark-submit /opt/kloudkart/jobs/shopper_activity.py`
- Run a unique cohort in another terminal: `python event_generator.py --cohort <unique_cohort_name> --out ./landing/live`
- Stop the feed and job with Ctrl-C in their attached terminals.

The stream options in the command are configurable: `LANDING_DIR` selects the container-side folder, `STREAM_CHECKPOINT_NAME` selects the checkpoint name under `CHECKPOINT_DIR`, and `SCOREBOARD_MODE` is `category_total` or `daily_category`. Defaults are `/opt/kloudkart/landing`, `shopper_activity_v1`, and `category_total`. `STREAM_SOURCE` defaults to `folder`; Kafka mode uses `STREAM_SOURCE=kafka`, `KAFKA_TOPIC`, and `KAFKA_MAX_OFFSETS_PER_TRIGGER` (default 2,000). Set `ALLOW_INITIAL_REPLAY=1` only when intentionally starting a new folder checkpoint against existing CSV files.

See runbook.md for health checks, alert response and checkpoint recovery.

## SQL objects

Apply the idempotent definitions in jobs/schema.sql before querying. The streaming job also applies the script at startup. The objects include `kloudkart.raw_events`, `kloudkart.quarantined_events`, `kloudkart.event_id_conflicts`, both category scoreboards, `kloudkart.ingest_batches`, `kloudkart.pipeline_health`, and the `category_funnel` view. Run `jobs/reconcile.sql` through psql; an optional `query_key_prefix` filters batch-ledger checks to one checkpoint query, while scoreboard checks remain global.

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

The generated corpus reconciles internally, and exact re-upload under new filenames did not increase the scoreboard. The measured 30-second target passed through 1,296 events/s and failed at 1,944 events/s. The Kafka stretch passed a short local feed and replay check; see `docs/evidence/kafka_stretch.md` and `docs/adrs/ADR-005-kafka-queue-stretch.md`.

Completed evidence includes the self-run Drill 1 rehearsal, self-defined daily scoreboard rehearsal, cold-start walkthrough, and five-minute Spark-versus-watcher normal-feed benchmark. See `evidence_status.md` for details.

Still open:

- Instructor-directed Drill 1 and the instructor's exact Drill 2 aggregation change.
- Cold runbook handover by another operator.
- Watcher measurements at 81 and 162 events/second.
- Finance ledger comparison if Finance supplies its ledger and accounting definitions.
- Extended soak and broker failure testing for Kafka; the current stretch is a short local functional check.


