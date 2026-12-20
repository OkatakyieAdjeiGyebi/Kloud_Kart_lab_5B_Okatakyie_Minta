# Is Spark justified at this volume?

## Context

The normal feed measured about 27 events/s, expected three-times growth is about 81/s, and twice that promotion envelope is about 162/s. The supplied local Spark container has 2 CPUs and 4 GiB memory. The freshness bar is 30 seconds.

## Decision

Spark is not justified by throughput alone at the measured normal rate. A benchmark-only Python polling watcher processed the exact same five-minute normal-feed files with lower observed latency and substantially lower sampled resource use. Keep the working Spark trial for now because it has the longer operational history and the watcher has not yet passed higher-rate, full-day, instructor recovery, and independent handover tests. Do not buy more compute on these results.

The decision is now based on a measured alternative, not only a proposed one. At 27 events/s, a single-process watcher with PostgreSQL transactions, `event_id` uniqueness and transactional scoreboard updates is sufficient in this five-minute test. At expected growth (81/s) and the promotion envelope (162/s), the watcher still needs measurement before a migration decision.

## Alternatives compared

- Spark: existing supported stream with checkpointing, tested replay handling and prior load tests through 1,296/s under 30 seconds; breached at 1,944/s.
- Single-process polling watcher: prototype polls once per second, parses the same CSV feed and uses the same core database guarantees. On an exact 8,139-row corpus over 301.445 seconds, it recorded 1.493s p95 and 1.949s maximum latency, versus Spark's 4.569s p95 and 5.662s maximum. Both results used the same event payloads, 2 CPU / 4 GiB service cap, PostgreSQL host and 27 events/s paced rate.
- Kafka or more Spark capacity: not warranted for current traffic. Neither removes the measured Windows shared-folder listing cost by itself.

## Evidence and consequences

Both runs reconciled 8,139 inputs into 8,055 valid, 84 quarantined and 93 duplicate identities, with 7,962 unique raw events. The two databases had matching normalized event payload fingerprints and matching category/event-type totals. Both purchase totals were 230 events and 335 units. The watcher has much lower observed container resource use in sampled snapshots (up to 1.79% CPU and 22.76 MiB container memory; process RSS about 38 MiB); Spark samples reached 78.35% CPU and 647.7 MiB. Sampling was periodic rather than continuous, so these are observed samples, not guaranteed maxima.

See `docs/evidence/simpler_alternative_benchmark.md` for the full method, SQL summaries, resource observations and retained failed setup attempts. The separate five-minute feed is not a full-day soak.

The watcher duplicates parser and SQL logic, which creates maintenance and drift risk. It passed the normal-rate benchmark and a short duplicate-ID smoke feed, but has not been tested at 81/s or 162/s or through the required instructor recovery drills. Do not replace the currently running Spark trial until those checks, a security review and a separate-operator cold handover pass.

## Review trigger

Test the watcher at 81 events/s and 162 events/s next. Revisit the choice if it breaches the 30-second freshness target, fails replay/recovery, or sustained workload rises above 162/s. The existing Spark folder implementation's measured freshness boundary lies between 1,296 and 1,944/s on the Windows-mounted landing folder; this is not a demonstrated watcher boundary.
