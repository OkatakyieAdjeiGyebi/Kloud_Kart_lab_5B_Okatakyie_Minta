# Drill 1 rehearsal: mid-write termination and checkpoint recovery

**Status:** Self-run rehearsal passed. This is not the instructor-directed drill.

## Procedure and commands

- Started with the existing checkpoint and a live unique feed. The first feed command was: python event_generator.py --cohort cohort_1_drill1 --out ./landing --rate 324 --minutes 0.2 --emit-truth ./drill1_truth.json
- A 20-second pause was used in a first attempt. The termination command reached the process after the pause elapsed; batch 123 committed 3,943 inputs at 14:05:58. That attempt did not interrupt the transaction and is retained here as a failed attempt.
- Installed a temporary 90-second statement-level pause on raw_events, then ran: python event_generator.py --cohort cohort_1_drill1_retry --out ./landing --rate 324 --minutes 0.2 --emit-truth ./drill1_retry_truth.json. The feed landed 3,908 rows from 14:07:49 onward.
- PostgreSQL showed the Spark insert active with wait_event_type=Timeout and wait_event=PgSleep. The Spark Python driver (PID 10044) was force-stopped with docker compose exec -T spark kill -KILL 10044 while that transaction was open.
- Removed the temporary trigger and function. PostgreSQL showed no active raw insert. Before restart, the batch ledger and raw table were unchanged from the pre-attempt values: 147,596 input, 145,867 valid, 1,729 quarantined, 4,695 duplicate, 141,172 raw.
- Restarted using docker compose exec -d spark spark-submit /opt/kloudkart/jobs/shopper_activity.py with the same checkpoint. Batch 124 was retried and committed at 14:12:13.

The original hand-entered trigger DDL was not retained, so this evidence does not claim the following files reproduce the historical SQL byte for byte. For a repeatable equivalent rehearsal, apply `jobs/drill1_pause_trigger.sql`, stop the Spark driver after PostgreSQL shows its raw insert waiting on `PgSleep`, and immediately remove the delay with `jobs/drill1_remove_pause_trigger.sql`. The trigger pauses each raw_events insert statement for 90 seconds. Example PowerShell commands:

```powershell
Get-Content -Raw jobs/drill1_pause_trigger.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
Get-Content -Raw jobs/drill1_remove_pause_trigger.sql | docker compose exec -T db psql -U kloudkart -d kloudkart
```

Always run the removal command after the rehearsal, including after an unsuccessful attempt. Do not leave the trigger installed during ordinary ingestion.

## Reconciliation

The retry batch records 3,908 input rows: 3,870 valid, 38 quarantined and 47 duplicate identities. The valid rows divide into 3,823 newly inserted raw events and 47 duplicates. No row was lost from the feed manifest.

After the retry, the batch ledger totals were 151,504 input, 149,737 valid, 1,767 quarantined and 4,742 duplicates; raw_events contained 144,995 rows. Both reconciliation equations held with zero difference.

A separate recovery feed ran with python event_generator.py --cohort cohort_1_drill1_recovery --out ./landing --rate 27 --minutes 0.1 --emit-truth ./drill1_recovery_truth.json and wrote 181 rows. Final totals are 151,685 input, 149,915 valid, 1,770 quarantined, 4,743 duplicates and 145,172 raw events. The category scoreboard matched grouped raw_events for all four categories.

## Freshness and alert

The retried batch reported 263.389 seconds and pipeline_health.alert_active=true. The delay includes the intentional pause, restart interval and the large Windows-mounted landing directory. A fresh recovery batch became queryable in 25.930 seconds at 14:14:19 and alert_active returned to false.

## Conclusion and limit

The open PostgreSQL transaction rolled back when the driver died. The checkpoint preserved the pending source batch, and restarting from that same checkpoint processed it once. Database uniqueness and the coupled scoreboard transaction prevented double counting. This rehearsal validates the recovery mechanism; the instructor's official Drill 1 remains pending.
