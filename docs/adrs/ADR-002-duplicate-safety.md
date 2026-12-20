# ADR-002: Raw and scoreboard duplicate safety

## Context

The feed repeats rows within a file, reuses event IDs, and supports re-upload under new filenames. Spark can replay a batch after a crash. Both raw events and scoreboard counts must remain stable.

## Decision

Treat event_id as the source event identity and enforce it as the PostgreSQL primary key. Preserve the raw payload hash for diagnosis. Within a batch, choose one deterministic row per event_id. Insert with ON CONFLICT DO NOTHING. Increment scoreboard counts only from newly inserted raw rows, within the same database transaction. Key the committed batch ledger by checkpoint identity and Spark batch ID to make whole-batch retries safe.

## Alternatives considered

- File name as identity: fails when the same rows arrive under a new name.
- Event time plus session/product as identity: risks merging legitimate repeated shopper actions.
- Spark dropDuplicates alone: state is checkpoint-bound and does not defend against a new checkpoint or old-file re-read.
- Add scoreboard counts independently: retry can double-count them.

## Reasons

event_id is supplied explicitly by the feed and is stable for exact replay. PostgreSQL uniqueness remains effective across different filenames, Spark retries and process restarts. The same transaction couples raw insertion with score changes.

## Consequences and risks

Yes, exact re-upload is safe for raw rows and scoreboard counts. This conclusion depends on event_id being globally unique for one logical event. If a repeated event_id arrives with different content, the current job retains the first stored version and does not separately report the conflict. A future change should add a durable payload-conflict quarantine before production use. Hash collisions are not expected for SHA-256 but identity quality remains a source contract.

## Evidence

The supplied re-upload copied already-landed CSV files under new names. The database still contained 1,590 raw IDs after the initial cohort and repeated feed; category scoreboard totals were unchanged. The complete corpus had 4,599 valid duplicate identities and produced exactly 135,303 raw rows.

## Revisit when

Revisit if the web team changes event_id generation, if valid corrections reuse event IDs, or if independent producers can issue overlapping IDs. Require a producer contract and collision test before changing the key.
