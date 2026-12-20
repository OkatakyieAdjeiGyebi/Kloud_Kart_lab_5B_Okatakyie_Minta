# Postmortem: overlapping stream restart

## Summary

During implementation, a second Spark driver was started while the earlier driver still held the same file-source checkpoint. Spark rejected one query with a concurrent checkpoint-use error. The team stopped the orphaned driver and restarted one query from the existing checkpoint. This was an operational restart error, not a data corruption event.

## Timeline (UTC, 2026-12-18)

- 11:46:29 - First driver started. Spark rejected the binary file stream because its streaming schema had not yet been specified. No batch was committed.
- 11:47:40 - Corrected driver started with an explicit source schema.
- 11:47:45 - Initial batch committed: 1,622 input rows, 1,600 valid, 22 quarantined, 10 duplicate IDs. Initial files had waited before the stream started; the first implementation logged 477.265 seconds and the alert fired. Later review showed this used the newest file and understated the oldest-file delay, which was approximately 535 seconds.
- 11:52:41 - A code correction was made for multi-file latency measurement and a restart was attempted.
- 11:53:52 - Spark reported multiple streaming queries using the same checkpoint. One attached command failed while a Spark process remained in the container.
- 11:55:16 - Process inspection identified the remaining driver. It was stopped, then one driver was restarted from the existing checkpoint.
- 11:58 onward - New files continued processing. Database checks showed no duplicate scoreboard growth from replayed IDs.
- 12:09:51 - At 1,944 events/s, measured freshness crossed 30 seconds and the alert fired.
- 12:11:42 - A recovery file became queryable in 8.764 seconds and the alert cleared.

## Impact

The failed duplicate driver did not commit a second copy of a batch. The original process remained present until it was identified. No lost rows were found in the final reconciliation: at postmortem close, the baseline corpus accounted for 141,571 inputs, 1,669 quarantined rows, 4,599 valid duplicate identities and 135,303 unique raw events. The checkpoint was preserved. The high-rate test separately caused a measured freshness breach; this was visible in the alert log.

## Contributing factors

- The job was launched through a non-interactive container command, and the client session ending did not prove the container process had exited.
- The runbook had not yet been written, and there was no preflight check for an existing driver.
- Spark correctly protects a checkpoint from concurrent writers, but the operator did not initially inspect the container process list.

## What went well

- Spark's checkpoint protection prevented concurrent offset commits.
- The database transaction and event_id uniqueness kept raw and scoreboard data safe through retries.
- Process inspection found the remaining driver. Restarting from the preserved checkpoint resumed the feed.
- The freshness alert fired at the measured threshold and cleared after fresh data was processed.

## Follow-up actions

| Action | Owner | Status |
|---|---|---|
| Add a pre-start process check and single-driver guard | Data engineering | PostgreSQL advisory lock implemented; restart from checkpoint succeeded and a second start was rejected |
| Keep the checkpoint on ordinary restarts | On-call data engineer | Documented |
| Record per-batch latency in PostgreSQL | Data engineering | Implemented |
| Run instructor Drill 1 and reconcile against its feed | Student team | Pending instructor scheduling |
| Run instructor Drill 2 with a changed aggregation and new checkpoint | Student team | Pending instructor change |
| Cold-test this runbook with another operator | Student team | Pending |

This was an early implementation incident, not the instructor's required Drill 1 or Drill 2. It does not satisfy those acceptance tests.

## Drill 1 rehearsal addendum (UTC, 2026-12-18)

A controlled self-run rehearsal was performed after the implementation incident. A first 20-second pause attempt did not interrupt the write; the 3,943-row batch committed before the termination reached the process, and that failed attempt is retained in the evidence record.

For the successful rehearsal, a 90-second PostgreSQL statement pause held batch 124's raw-event insert open. PostgreSQL showed the statement waiting on PgSleep. The Spark Python driver was force-stopped. The temporary trigger was removed, the active transaction disappeared, and the ledger and raw count remained at their pre-attempt values. The query restarted from its existing checkpoint and committed the same feed manifest once: 3,908 input rows, 3,870 valid, 38 quarantined and 47 duplicates, producing 3,823 new raw rows. The category scoreboard matched raw_events.

The resumed batch took 263.389 seconds and set the freshness alert active. A fresh 181-row recovery feed was queryable at 14:14:19 in 25.930 seconds and cleared the alert. Final reconciliation had zero disposition or raw-count delta. Full evidence is in docs/evidence/drill1_rehearsal.md.

This was a self-run rehearsal, not the instructor-directed Drill 1. The official drill and Drill 2 remain pending.
