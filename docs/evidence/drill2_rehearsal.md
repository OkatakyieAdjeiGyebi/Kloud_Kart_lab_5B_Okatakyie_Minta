# Drill 2 rehearsal: daily category scoreboard

**Status:** Self-defined rehearsal completed. The instructor's exact aggregation change was not supplied, so this is evidence for the chosen daily-by-category aggregation, not the official instructor drill.

## Change implemented

- Added `SCOREBOARD_MODE` with `category_total` as the default and `daily_category` as the rehearsal mode.
- Added `STREAM_CHECKPOINT_NAME` so the daily mode can run with an isolated checkpoint while retaining `shopper_activity_v1` for rollback.
- Added `kloudkart.category_scoreboard_daily_v2`, keyed by Ghana-local activity date and category, with views, cart additions and purchases.
- The stream increments the daily table and lifetime `category_scoreboard` only from rows newly inserted into `raw_events`, in the same transaction.
- Added `jobs/rebuild_daily_scoreboard.sql` to rebuild the new table from raw events.

## Backfill and live rehearsal

- Rebuilt the new daily table from all existing raw events using `(event_time AT TIME ZONE 'Africa/Accra')::date`.
- A full-folder start with a new checkpoint began replaying historic files and temporarily activated the freshness alert. The unique `event_id` constraint prevented duplicate raw inserts and daily increments. That exploratory checkpoint is retained as `shopper_activity_v2` and is not the active rehearsal query.
- The current job now refuses to start a folder source with CSV files and no initialized checkpoint unless `ALLOW_INITIAL_REPLAY=1` is explicitly set. Set it only for an intentional historical replay such as this backfill; this guard was added after the original rehearsal.
- To isolate live verification, started the job with `LANDING_DIR=/opt/kloudkart/landing/drill2`, `STREAM_CHECKPOINT_NAME=shopper_activity_drill2`, and `SCOREBOARD_MODE=daily_category`.
- Generated cohort `cohort_1_drill2` at a target 27 events/s for 0.1 minutes. The generator wrote 203 rows in two files; its observed throughput was 27 events/s over 7.5 seconds.
- The new query recorded 203 input rows: 202 valid, 1 quarantined, 0 duplicate IDs. The raw table increased from 145,172 to 145,374.

## Verification

- Compared all date/category counts in `category_scoreboard_daily_v2` with a fresh `GROUP BY` over `raw_events`, using Ghana-local dates. Result: 0 mismatched groups (12 groups after the rehearsal cohort).
- The batch ledger can be reconciled for this checkpoint with `query_key_prefix=8fcfbcf8b17fa5aba51be2f8`; use `jobs/reconcile.sql` with `psql -v query_key_prefix=8fcfbcf8b17fa5aba51be2f8`. Its disposition check is scoped to this query. The scoreboard comparison remains global against `raw_events`.
- At the end of the original Drill 2 rehearsal, daily totals matched raw history. The follow-up cold-start walkthrough then rebuilt the lifetime scoreboard and confirmed both scoreboards match raw events; it also verified ongoing updates to both tables.
- `pipeline_health.alert_active` was false after the live feed; the two feed batches had measured latencies of 3.617s and 1.600s.
- The original `shopper_activity_v1` checkpoint and lifetime scoreboard remain available for rollback. No checkpoint was deleted.

## Limitation

The full-folder exploratory start created extra `ingest_batches` entries for old files and temporarily raised freshness during historical replay. Since more than one checkpoint has read overlapping landing data, totals across the entire batch ledger now include replay attempts and must not be compared directly with the original one-checkpoint input reconciliation. The reconciliation script now accepts a query-key prefix and checks `input = valid + quarantined` and `valid = duplicate + inserted` at that scope. The raw event table and both scoreboard representations remain deduplicated and reconcile. For an instructor-directed drill, use the exact aggregation and cutover procedure supplied by the instructor.
