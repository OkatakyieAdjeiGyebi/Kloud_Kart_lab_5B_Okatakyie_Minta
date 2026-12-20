# Purchase accuracy: committed micro-batch replay

**Result: pass for the committed-batch idempotency path.** This was a self-run test, not the instructor-directed Drill 1.

## Test input and setup

- The active stream used checkpoint `shopper_activity_drill2`; its query key was `8fcfbcf8b17fa5aba51be2f8`.
- Selected committed batch ID `6`, key `8fcfbcf8b17fa5aba51be2f8:6`, source file `events_000010_20261219T140027.csv`.
- The file contained 74 rows, all accepted by the original batch; one row was `checkout`, normalized as a purchase.
- Before replay, the batch ledger recorded 74 input, 74 valid, 0 quarantined and 0 duplicates. The active query key had 7 committed batch rows.

## Procedure

The same file was loaded with Spark's `binaryFile` source and passed to `shopper_activity.process_batch` with the original `batch_id=6` and matching environment (`STREAM_CHECKPOINT_NAME=shopper_activity_drill2`, `LANDING_DIR=/opt/kloudkart/landing/drill2`, `SCOREBOARD_MODE=daily_category`). Command:

`docker compose exec -T -e STREAM_CHECKPOINT_NAME=shopper_activity_drill2 -e LANDING_DIR=/opt/kloudkart/landing/drill2 -e SCOREBOARD_MODE=daily_category spark spark-submit /opt/kloudkart/jobs/replay_committed_batch_check.py`

Actual output: `batch 8fcfbcf8b17fa5aba51be2f8:6 already committed; skipped`.

A first harness attempt used the container's plain `python3` and stopped before Spark started (`ModuleNotFoundError: No module named 'pyspark'`). It made no database changes. The replay was then run successfully with `spark-submit`. The one-off harness was removed after the test; no checkpoint was modified.

The one-off harness used by that command was:

```python
import sys
from pyspark.sql import SparkSession
sys.path.insert(0, "/opt/kloudkart/jobs")
import shopper_activity as job

source = "/opt/kloudkart/landing/drill2/events_000010_20261219T140027.csv"
batch_id = 6
spark = (SparkSession.builder.appName("replay-committed-batch-check")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
batch_df = spark.read.format("binaryFile").load(source)
job.process_batch(batch_df, batch_id)
spark.stop()
```
## Before and after purchase totals

| Category | Raw purchase events before | Lifetime scoreboard before | Daily scoreboard before | Raw purchase events after | Lifetime scoreboard after | Daily scoreboard after |
|---|---:|---:|---:|---:|---:|---:|
| Appliances | 997 | 997 | 997 | 997 | 997 | 997 |
| Fashion | 936 | 936 | 936 | 936 | 936 | 936 |
| Groceries | 993 | 993 | 993 | 993 | 993 | 993 |
| Phones and Accessories | 1,373 | 1,373 | 1,373 | 1,373 | 1,373 | 1,373 |
| **Total** | **4,299** | **4,299** | **4,299** | **4,299** | **4,299** | **4,299** |

Purchase units were 5,975 before and after. The query-key batch ledger stayed at 7 rows. No raw purchase event, purchase unit, lifetime count, daily count or batch record was added by the replay.

## Verification queries

Before and after, grouped raw purchase counts and units by category were compared with the lifetime and daily scoreboards:

```sql
WITH raw AS (
    SELECT category,
           count(*) FILTER (WHERE event_type='purchase') AS purchase_events,
           sum(quantity) FILTER (WHERE event_type='purchase') AS purchase_units
    FROM kloudkart.raw_events GROUP BY category
), life AS (
    SELECT category, purchases FROM kloudkart.category_scoreboard
), daily AS (
    SELECT category, sum(purchases) AS daily_purchases
    FROM kloudkart.category_scoreboard_daily_v2 GROUP BY category
)
SELECT r.category, r.purchase_events, r.purchase_units,
       life.purchases, daily.daily_purchases
FROM raw r
FULL JOIN life USING (category)
FULL JOIN daily USING (category)
ORDER BY r.category;

SELECT count(*) AS purchase_events, sum(quantity) AS purchase_units
FROM kloudkart.raw_events WHERE event_type='purchase';

SELECT count(*) AS committed_batches
FROM kloudkart.ingest_batches
WHERE batch_key LIKE '8fcfbcf8b17fa5aba51be2f8:%';
```

## Limit

This validates the application's committed-batch ledger guard by replaying the same file with the same batch ID. It does not prove a Finance match. The Finance ledger was not supplied, and instructor-directed incident drills remain pending.
