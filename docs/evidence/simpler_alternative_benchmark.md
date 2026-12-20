# Simpler alternative benchmark and extended normal feed

**Result:** A one-process Python folder poller handled the measured normal feed with lower observed latency and resource use than Spark in this five-minute comparison. This supports the simpler design as a viable candidate at normal traffic; it does not establish production readiness or performance at 3x/flash-sale rates.

## Method

- Spark baseline: Spark 4.1.3, local mode, 2 CPU / 4 GiB container, PostgreSQL 16, isolated database `kloudkart_spark_bench`, landing folder `landing/bench_spark`, checkpoint `shopper_activity_bench_spark`.
- Alternative: benchmark-only `jobs/simple_watcher_benchmark.py`, one Python process polling once per second, standard-library CSV parsing and psycopg, same 2 CPU / 4 GiB container and PostgreSQL host, isolated database `kloudkart_watcher_exact`.
- The watcher uses the same event normalization rules, PostgreSQL `event_id` uniqueness, transactional raw/quarantine/batch writes, lifetime and Ghana-local daily scoreboard updates, and freshness state/alert logic. The implementation is an independent prototype; it duplicates parsing/SQL and is not a maintained production replacement.
- Normal-feed rate was paced at 27 events/s for five minutes. First run through Spark wrote 99 files / 8,139 rows in 301.4 seconds. The exact same CSV bytes were then replayed into the watcher folder at 27 events/s by `jobs/paced_replay_benchmark.py` (99 files / 8,139 rows in 301.445 seconds).
- Both runs used separate empty benchmark databases to avoid cross-run deduplication. The final normalized event payload fingerprints match exactly: `3b2134776f3aabe20b6079e2fd484e74`. The event-ID fingerprint also matched: `48d54484b2768d9324947c40e57c0d1a`.

## Commands and validation SQL

Spark run:

```powershell
docker compose exec -T -e PGDATABASE=kloudkart_spark_bench -e LANDING_DIR=/opt/kloudkart/landing/bench_spark -e STREAM_CHECKPOINT_NAME=shopper_activity_bench_spark -e SCOREBOARD_MODE=daily_category spark spark-submit /opt/kloudkart/jobs/shopper_activity.py
python event_generator.py --cohort cohort_1_extended_benchmark --out ./landing/bench_spark --rate 27 --minutes 5 --emit-truth ./bench_spark_truth.json
```

The exact files were replayed through the watcher database:

```powershell
docker compose exec -T -e PGDATABASE=kloudkart_watcher_exact -e LANDING_DIR=/opt/kloudkart/landing/bench_watcher_exact -e BATCH_KEY_PREFIX=watcher_exact: spark python3 /opt/kloudkart/jobs/simple_watcher_benchmark.py --input /opt/kloudkart/landing/bench_watcher_exact --poll-seconds 1 --duration-seconds 420
python jobs/paced_replay_benchmark.py --source ./landing/bench_spark --out ./landing/bench_watcher_exact --rate 27
```

The paced replay reported 99 files, 8,139 rows, 301.445 seconds, 27.000 events/s, and content manifest SHA-256 `c07b94ad4ac3f8deae0f45aef2413774fed2399de45f4e859e5231b479837a93`.

Summary query used in each benchmark database (with the corresponding batch-key prefix):

```sql
SELECT count(*) AS batches, sum(input_rows), sum(valid_rows),
       sum(quarantined_rows), sum(duplicate_rows),
       percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_seconds),
       max(latency_seconds)
FROM kloudkart.ingest_batches
WHERE batch_key LIKE '<benchmark-prefix>:%';

SELECT count(*) AS raw_events,
       count(*) FILTER (WHERE event_type='purchase') AS purchase_events,
       sum(quantity) FILTER (WHERE event_type='purchase') AS purchase_units,
       md5(string_agg(event_id || ':' || payload_hash, ',' ORDER BY event_id)) AS payload_fingerprint
FROM kloudkart.raw_events;
```
## Results

| Measure | Spark Structured Streaming | Python polling watcher |
|---|---:|---:|
| Requested / achieved feed rate | 27 / 27 events/s | 27 / 27 events/s |
| Feed duration | 301.4 s | 301.445 s |
| Input files / rows | 99 / 8,139 | 99 / 8,139 |
| Ingestion batches | 97 (some triggers grouped two files) | 99 (one file per poll transaction) |
| Valid / quarantined / duplicate rows | 8,055 / 84 / 93 | 8,055 / 84 / 93 |
| Unique raw events | 7,962 | 7,962 |
| Batch latency p95 / max | 4.569 / 5.662 s | 1.493 / 1.949 s |
| Purchase events / units | 230 / 335 | 230 / 335 |
| Freshness alert | Clear | Clear |

Per-category view/cart/purchase counts matched exactly in both databases:

| Category | Views | Cart additions | Purchases |
|---|---:|---:|---:|
| Appliances | 1,505 | 229 | 54 |
| Fashion | 1,516 | 225 | 46 |
| Groceries | 1,595 | 238 | 47 |
| Phones and Accessories | 2,114 | 310 | 83 |

## Resource samples

Both applications ran inside the same Spark service container constrained to 2 CPUs and 4 GiB; PostgreSQL 16 ran in the same local Compose environment. `docker stats --no-stream` snapshots were taken during each run, not sampled continuously.

- Spark: observed sample range reached 78.35% CPU and 647.7 MiB container memory. Other sampled CPU values were 45.35%, 22.13% and 5.19%.
- Watcher, with the idle Spark driver stopped for the comparison: observed samples reached 1.79% CPU and 22.76 MiB container memory. The watcher process RSS was about 38 MiB in `ps` samples.

Treat these as sampled observations, not lifetime peaks. The separate PostgreSQL container was shared by both runs; its CPU varied independently and is not attributed to either client.

## Failed and exploratory attempts retained

- The first watcher smoke feed exposed an `UnboundLocalError` in the timestamp parser before any database transaction. The parser was fixed and the same two files were then processed.
- Because those smoke files had landed while the parser was being fixed, their first successful processing measured 97.985 and 96.215 seconds and fired the freshness alert. This is a real startup-backlog breach, not steady-state benchmark data. A fresh recovery cohort cleared it at 1.086 seconds (next file 0.848 seconds); the alert returned to false.
- An initial comparison generated the same cohort seed independently for Spark and watcher. Event IDs and aggregate counts matched, but payload hashes did not, so it is not used as the final same-corpus comparison. The final watcher result above replays the exact Spark CSV bytes, paced at the same rate.

## Conclusion and limits

At the measured normal rate, the small watcher processed the exact same events with lower p95/max latency and much lower sampled container use. Spark is not justified by normal-feed throughput alone. The watcher remains a benchmark prototype: it has not been tested at 81 or 162 events/s, through a full-day run, or through the instructor-directed recovery drills. It duplicates parser/SQL code, which can drift. Keep the known Spark trial running until the watcher has passed those higher-rate, recovery, security and handover checks; evaluate the watcher first at 81 and then 162 events/s.

The five-minute run is an extended normal-feed check, not a full-day soak. See the smoke-test and setup failures above rather than treating them as part of the steady-state result.
