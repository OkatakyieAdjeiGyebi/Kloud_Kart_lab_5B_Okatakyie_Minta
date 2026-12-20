# Load test results

## Setup

Spark 4.1.3 local mode and PostgreSQL 16 ran in the supplied containers. Spark was limited to 2 CPUs and 4 GiB. Each paced generator step lasted 30 seconds. The generator uses `random.Random(f"kloudkart::{cohort_name}")`; the load cohorts were `cohort_1_load_81`, `cohort_1_load_162`, `cohort_1_load_324`, `cohort_1_load_648`, `cohort_1_load_1296`, and `cohort_1_load_1944`, so event IDs did not repeat between steps. The generator's achieved rate matched its requested rate through the failure point. The normal feed baseline was measured separately: 1,622 events in one minute, about 27 events/s.

## Results

| Scenario | Run window (UTC) | Requested | Achieved | Rows written | p95 latency | Max latency | Target |
|---|---|---:|---:|---:|---:|---:|---|
| Normal cohort_1 | 11:38:53-11:39:53 | N/A | 27.0/s | 1,622 | about 1.9 s in the steady follow-up | about 1.9 s | Pass |
| 3x normal | 12:05:24-12:05:54 | 81/s | 81/s | 2,477 | 7.378 s | 7.754 s | Pass |
| 6x normal | 11:58:16-11:58:46 | 162/s | 162/s | 4,943 | 3.266 s | 3.997 s | Pass |
| 12x normal | 12:01:42-12:02:12 | 324/s | 324/s | 9,796 | 3.580 s | 3.599 s | Pass |
| 24x normal | 12:03:20-12:03:50 | 648/s | 648/s | 19,501 | 6.762 s | 7.145 s | Pass |
| 48x normal | 12:07:12-12:07:42 | 1,296/s | 1,296/s | 38,907 | 21.168 s | 21.303 s | Pass |
| 72x normal | 12:09:04-12:09:34 | 1,944/s | 1,944/s | 58,354 | 41.352 s | 41.359 s | Fail |

The normal window came from the generator's file timestamps. Load-step windows reflect the first and last landed files; every step ran with the 2 CPU / 4 GiB Spark container. A separate Docker sampling loop observed Spark at 43.73% CPU and 699.9 MiB during the 648/s run and 163.16% CPU and 818.3 MiB during the 1,944/s run. These are sampled maxima, not container-wide lifetime peaks.

## Interpretation

The generator kept pace through 1,944 events/s. The file-based Spark query did not keep a two-second trigger at the higher steps: it logged falling-behind warnings and folder listings took roughly 3 to 6 seconds after the directory grew beyond one thousand files. The 1,944/s step breached freshness and caused a backlog; processing all 58,354 rows took longer than the 30-second feed duration.

An initial 81/s run was interrupted by a duplicate streaming process using the same checkpoint and did not retain per-batch latency. It remains in the evidence history. The 81/s row above is a repeat with a distinct seed after the durable latency ledger was added. The 30-second results are not monotonic: the 81/s run had higher p95 latency than the 162/s run. These are single short runs, and no controlled cause was isolated; do not interpret that difference as a throughput benefit. Repeat both rates on clean, separate landing folders before using them to fit a capacity curve.

The paced rate table was collected before the optional-price preservation patch. The parser change was then checked on a 1,727-row feed; latency under the already-grown 1,754-file directory ranged from 11.772 to 22.343 seconds at about 29 events/s. The high-rate steps used a landing directory with over 1,000 files; measured file-listing time of roughly 3–6 seconds is a confound. These results use synthetic cohorts, not production traffic, and are not a clean-directory capacity curve. A single-process polling alternative was benchmarked on the exact five-minute, 8,139-row corpus; it measured 1.493 s p95 and 1.949 s maximum latency at 27 events/s. See docs/evidence/simpler_alternative_benchmark.md. Its capacity at 81/s and 162/s remains unmeasured.


## Extended normal feed and simpler alternative

Both Spark and the Python polling watcher processed the same exact 99 CSV files (8,139 rows) paced to 27 events/s over about five minutes, in isolated local databases. Each reconciled to 8,055 valid, 84 quarantined, 93 duplicates and 7,962 unique raw events; payload fingerprints and category event counts matched. Spark p95/max latency was 4.569/5.662 seconds; watcher p95/max was 1.493/1.949 seconds. Both remained under 30 seconds. Resource samples and the limits of this prototype are documented in docs/evidence/simpler_alternative_benchmark.md and ADR-004.
