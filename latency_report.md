# Latency report

## Measurement method

Landed-to-queryable latency is measured from the landing file's modification time to the PostgreSQL transaction commit that makes the batch queryable. The job stores the oldest file landing time in a micro-batch and writes each batch's latency to kloudkart.ingest_batches.latency_seconds. Using the oldest file avoids understating delay when Spark groups files.

All measurements ran with Spark 4.1.3 in local mode, constrained by Docker Compose to 2 CPUs and 4 GiB memory. PostgreSQL was version 16. The landing and checkpoint folders are Windows host folders mounted into Docker Desktop.

## Results

The initial one-minute cohort feed had 1,622 events, or 27.0 events/s. Once the query was running, single-file batches in the follow-up normal feed were queryable in about 0.7 to 1.9 seconds. The initial files waited for job setup. The first implementation logged 477.265 seconds using the newest file in a multi-file batch. After correction to measure the oldest file, the earliest input had landed about 11:38:53 and the initial batch committed at 11:47:48, approximately 535 seconds later. This was a real startup backlog breach, not representative steady-state latency.

| Asked rate | Achieved rate | p95 latency | Maximum latency | 30 seconds |
|---:|---:|---:|---:|---|
| 81 events/s | 81 events/s | 7.378 s | 7.754 s | Pass |
| 162 events/s | 162 events/s | 3.266 s | 3.997 s | Pass |
| 324 events/s | 324 events/s | 3.580 s | 3.599 s | Pass |
| 648 events/s | 648 events/s | 6.762 s | 7.145 s | Pass |
| 1,296 events/s | 1,296 events/s | 21.168 s | 21.303 s | Pass |
| 1,944 events/s | 1,944 events/s | 41.352 s | 41.359 s | Fail |

After the price-quality correction, a focused 1,727-row feed was processed with the landing folder already holding more than 1,700 files. Its batch latency ranged from 11.772 to 22.343 seconds, still under 30 seconds but close to the limit at about 29 events/s. This confirms that unbounded Windows folder listing becomes a material operating cost. The complete rate steps and resource samples are in load_test_results.md. Every rate used the same 2 CPU / 4 GiB Spark container. During sampled load windows, Spark reached 43.73% CPU and 699.9 MiB at 648 events/s, and 163.16% CPU and 818.3 MiB at 1,944 events/s. CPU percentages are Docker's aggregate across the two assigned CPUs.

## Alert result

The log-based alert fired when a batch reached 30.147 seconds at 1,944 events/s. While the backlog drained, latency reached 41.359 seconds. After the backlog was drained, a new low-rate recovery file became queryable at 12:11:42 in 8.764 seconds and the alert logged CLEAR. The alert state is also queryable in kloudkart.pipeline_health.

## Simpler watcher comparison

An exact five-minute normal-feed corpus (8,139 rows, 27 events/s) was also processed by the Python polling prototype. Its p95/max latency was 1.493/1.949 seconds, compared with Spark at 4.569/5.662 seconds. Both stayed within 30 seconds and reconciled to the same 7,962 event payloads. This is a short normal-rate comparison, not a full-day soak or proof at 81/162 events/s. See `docs/evidence/simpler_alternative_benchmark.md`.
## Conclusion

Steady-state normal and expected growth traffic met the target in this run. The target failed at 1,944 events/s on this Windows shared-folder setup. Directory listing itself took roughly 3 to 6 seconds once the folder held over a thousand files, so these results describe this mounted-folder configuration and should not be generalized to a Linux-native disk or a queue.
