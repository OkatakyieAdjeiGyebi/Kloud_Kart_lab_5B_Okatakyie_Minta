# Runbook cold-start walkthrough

**Result:** Self-followed runbook procedure passed on 2026-12-19. This was not an independent operator handover.

## Preparation and documentation fixes

Reviewing the runbook exposed that its start instructions still described lifetime-only mode and its daily branch stopped updating the lifetime scoreboard. The job now updates both scoreboards transactionally from newly inserted events. The lifetime scoreboard was rebuilt from authoritative `raw_events`, then both scoreboards were verified against raw history. The runbook and README now specify the daily query's feed folder and matching checkpoint.

## Cold service start and recovery

- The live stream was stopped cleanly; no feed was active and no transaction was left in flight.
- Followed the documented service lifecycle: `docker compose stop`, then `docker compose up -d --build`.
- Both containers started; PostgreSQL reported healthy and Spark was up.
- Started the streaming job with the runbook command, using `LANDING_DIR=/opt/kloudkart/landing/drill2`, `STREAM_CHECKPOINT_NAME=shopper_activity_drill2`, and `SCOREBOARD_MODE=daily_category`.
- Spark reported `stream started` with the existing checkpoint after the service restart.
- Generated cohort `cohort_1_coldtest_restart`: 192 input rows across two files at 27 events/s target. The job recorded 192 input, 190 valid, 2 quarantined, 0 duplicates and inserted 190 raw events.
- Raw count increased from 145,586 to 145,776, matching the 190 inserted valid events.

## Health and reconciliation

- Both scoreboards were compared independently with grouped `raw_events`: zero lifetime mismatches and zero daily date/category mismatches.
- `pipeline_health.alert_active=false`; latest latency was 1.401 seconds. The two cold-test batches reported 4.018 and 1.401 seconds.
- `docker compose ps`, the Spark process, PostgreSQL health, `pipeline_health`, resource sample, lifetime scoreboard, daily scoreboard and category funnel checks all completed successfully.
- The Spark query remains active using the documented command, `shopper_activity_drill2` checkpoint and `landing/drill2` feed directory.

## Limit

This confirms the documented commands work after a service restart and the saved checkpoint resumes. It is a self-run walkthrough, not the separate-operator cold handover requested by the acceptance matrix; an independent operator should still follow the runbook without coaching.
