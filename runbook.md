# Runbook: live shopper activity

## Start

1. Keep `.env` local. Never paste its values into commands, evidence or reports.
2. Start the supplied services: `docker compose up -d --build`.
3. Check containers with `docker compose ps`. PostgreSQL must be healthy and Spark must be up.
4. Create a clean normal-feed folder:
   - PowerShell: `New-Item -ItemType Directory -Force .\landing\live`
   - Bash: `mkdir -p ./landing/live`
5. Start exactly one stream in an attached terminal, using the daily aggregation state and its matching live-feed folder:
   `docker compose exec -it -e LANDING_DIR=/opt/kloudkart/landing/live -e STREAM_CHECKPOINT_NAME=shopper_activity_live -e SCOREBOARD_MODE=daily_category spark spark-submit /opt/kloudkart/jobs/shopper_activity.py`
6. Start the feed in another terminal with a unique cohort name:
   `python event_generator.py --cohort <unique_cohort_name> --out ./landing/live`
7. Keep the Spark terminal open. Its batch lines include input, valid, quarantined, inserted, duplicate and landed_to_queryable_seconds.

The job takes a PostgreSQL advisory lock at startup and exits if another shopper activity driver is already running. Do not bypass that check or start two jobs against one checkpoint. Confirm a previous driver has exited before restarting.

Daily mode maintains both `category_scoreboard_daily_v2` and the lifetime `category_scoreboard`. The daily key uses the event date in `Africa/Accra`. Keep the `shopper_activity_live` checkpoint paired with `landing/live` for this normal-feed query. The separate `shopper_activity_drill2` checkpoint and `landing/drill2` folder are reserved for the Drill 2 rehearsal.

Run Python jobs that import PySpark with `spark-submit` inside the Spark container. Plain host Python or `docker compose exec spark python3 ...` does not include the container's PySpark runtime.

## Stop

Stop the generator with Ctrl-C. Stop the Spark job with Ctrl-C in its attached terminal and confirm it exits. For a detached or unresponsive driver, list processes inside the Spark container with `docker compose exec -T spark bash -lc "ps -eo pid,etime,args | grep '[s]hopper_activity.py'"`. Verify the Python PID and then send TERM to that PID. Confirm it is gone before starting another job. Do not use `docker compose down` as a routine job stop.

## Health checks

- Containers: `docker compose ps`
- Resource sample: `docker stats --no-stream --format "{{.Name}} {{.CPUPerc}} {{.MemUsage}}"`
- Database health: `docker compose exec -T db psql -U kloudkart -d kloudkart -c "SELECT * FROM kloudkart.pipeline_health"`
- Lifetime scoreboard: `docker compose exec -T db psql -U kloudkart -d kloudkart -c "SELECT * FROM kloudkart.category_scoreboard ORDER BY category"`
- Daily scoreboard: `docker compose exec -T db psql -U kloudkart -d kloudkart -c "SELECT * FROM kloudkart.category_scoreboard_daily_v2 ORDER BY activity_date, category"`
- Funnel view: `docker compose exec -T db psql -U kloudkart -d kloudkart -c "SELECT * FROM kloudkart.category_funnel ORDER BY category"`

Healthy means the query process is present, recent batch lines continue during feed activity, last_latency_seconds is below 30, alert_active is false, and both scoreboards agree with raw_events. A quiet feed can have no new batch lines; freshness is about files that have landed, not a requirement to invent events.

## Freshness alert

The job writes FRESHNESS_ALERT FIRING or CLEAR to its log when batch latency crosses or recovers below 30 seconds. It also records alert_active and last_latency_seconds in pipeline_health. The alert is log-based; the on-call data engineer monitors the Spark service logs. First check whether the query is alive, whether file listing or database writes are slow, and whether PostgreSQL is healthy. If files are queued, do not delete them. Let the query drain and verify a later fresh file clears the alert. If no new file arrives after recovery, the state changes on the next processed batch.

## Checkpoint loss and retirement

- For an ordinary restart, keep the exact checkpoint path and source folder/topic. Never delete or reuse a checkpoint to recover an interrupted batch.
- If a checkpoint is missing or corrupt, stop the old driver and preserve the original checkpoint directory for investigation. Do not recreate a checkpoint at the same name: the batch ledger key is derived from checkpoint path and batch number, so a reset batch number can collide with an old ledger row and skip new input.
- Recover with a **new, unique** `STREAM_CHECKPOINT_NAME`. For folder mode, retain every source file needed for replay in the configured feed folder. For Kafka, use a new checkpoint with `KAFKA_STARTING_OFFSETS=earliest` and verify the topic still retains the required messages (the current topic retention is seven days). The new checkpoint name gives replayed batches distinct ledger keys; PostgreSQL event-ID uniqueness prevents already-stored events from incrementing scoreboards again.

For example, recover the normal folder feed with a never-before-used checkpoint name:

```powershell
docker compose exec -it -e LANDING_DIR=/opt/kloudkart/landing/live -e STREAM_CHECKPOINT_NAME=shopper_activity_recovery_20261220 -e SCOREBOARD_MODE=daily_category spark spark-submit /opt/kloudkart/jobs/shopper_activity.py
```

Keep the feed files in `./landing/live` until the replay is reconciled. For Kafka recovery, add `-e STREAM_SOURCE=kafka -e KAFKA_TOPIC=shopper-events-stretch -e KAFKA_STARTING_OFFSETS=earliest` and confirm all required messages are still inside broker retention.
- Reconcile raw events, quarantines, and both scoreboards after replay. If source files were deleted or Kafka retention expired, do not claim complete recovery; use a preserved source backup or report the unrecoverable interval.
- Delete or archive the old checkpoint only after the new query has reconciled successfully, rollback is no longer needed, and the evidence has been saved. Never delete the active checkpoint as a first troubleshooting step.

## Drill 1: job dies while writing

1. Record the failure time and the last batch line. Do not delete or rename the checkpoint.
2. Confirm the old Spark process is gone. Do not run a second driver against the same checkpoint.
3. Restart using the same command and same checkpoint path.
4. Let the query resume. PostgreSQL's event_id key prevents duplicate raw rows; scoreboard increments happen only for newly inserted raw IDs in the same transaction.
5. Reconcile input, quarantine, duplicates and raw rows. See `jobs/reconcile.sql`; ledger totals across different checkpoint replays must be interpreted per query, not blindly summed.
6. Record the last committed batch and the files that were still in flight. If the database committed before the process died, the retried batch ledger or event_id constraint makes the retry harmless.

The existing checkpoint is required for normal recovery. Never delete it for Drill 1.

### Rehearsal result

A self-run Drill 1 rehearsal completed on 2026-12-18. A 90-second PostgreSQL pause was active during a raw-event insert; the Spark driver was killed, committed counts stayed unchanged, and the same checkpoint replayed the pending 3,908-row batch exactly once. See `docs/evidence/drill1_rehearsal.md`. This does not replace the instructor-directed drill.

## Drill 2: aggregation change needs new state

1. Stop the feed and Spark job; wait until the last in-flight database transaction commits.
2. Preserve the old checkpoint. Use a new checkpoint for incompatible changed state; do not restore incompatible state.
3. In one PostgreSQL transaction, build the new scoreboard from durable `raw_events` history using the required aggregation. Validate against an independent `GROUP BY` over raw events.
4. Start the changed query with its matching checkpoint and feed folder. If the folder already contains CSV files and the checkpoint is new, explicitly set `ALLOW_INITIAL_REPLAY=1` to acknowledge the historical replay. Historical replays can trigger freshness alerts; `event_id` uniqueness prevents duplicate raw rows.
5. Reconcile files that landed during the pause, raw events, and both scoreboards. Compare old and new results before switching analysts.
6. Keep the old checkpoint and scoreboard for rollback until the new query is validated and accepted.

The self-defined rehearsal uses daily category counts in `Africa/Accra`; its table is backfilled by `jobs/rebuild_daily_scoreboard.sql`. Evidence is in `docs/evidence/drill2_rehearsal.md`. This does not substitute for an instructor-directed aggregation if one is later supplied.

## Cold recovery checklist

The self-run Drill 1 recovery and self-defined Drill 2 rehearsal are complete. Instructor-directed Drill 1 and the instructor's exact Drill 2 change are pending. The self-run cold-start walkthrough passed on 2026-12-19; see `docs/evidence/runbook_cold_test.md`. A separate operator has not yet performed the handover.

