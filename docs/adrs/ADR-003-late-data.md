# ADR-003: Late-data policy

## Context

Event time can precede file arrival by seconds, minutes or hours. The scoreboard is an all-time category event count and re-upload safety matters more than dropping old records to keep a short aggregation window.

## Decision

Parse supported timestamp representations into UTC. Quarantine missing or invalid event times. Accept all valid timestamps, including events older than 30 seconds, and retain both event_time and source_landed_at. Do not use a watermark that discards late records for raw storage or the category scoreboard. Time-windowed analyst queries must use event_time and expect historical values to be corrected by accepted late arrivals.

## Alternatives considered

- Drop events later than a 30-second watermark: protects bounded Spark state but loses valid purchases and breaks daily reconciliation.
- Keep only recent events: incompatible with Finance's daily close.
- Treat late events as duplicates: confuses arrival delay with event identity.

## Reasons

The scoreboard currently has no stateful event-time aggregation; it counts newly inserted identities. It can accept late files without unbounded Spark aggregation state. The database retains the event timestamp needed for a later historical reconciliation.

## Consequences and risks

Late records remain visible and can change historical date-based reports. The feed can be up to 30 hours late in the observed corpus. The current score table is cumulative by category, not a daily close table. Analysts must use event_time for business dates and allow late corrections.

## Evidence

In the raw corpus, 4,946 events were more than one minute older than their file landing time, 555 were more than one hour old, and the maximum observed difference was 30 hours 6 minutes. All parseable late events were accepted.

## Revisit when

Revisit if Operations defines a close window, retention policy, or correction workflow, or if a future stateful window aggregation requires bounded state. Any threshold must be approved with Finance and must not silently discard purchase events.
