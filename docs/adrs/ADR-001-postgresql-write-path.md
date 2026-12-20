# ADR-001: PostgreSQL write path

## Context

The analyst database is PostgreSQL. Spark can retry a micro-batch after a process failure, including after the database commit but before Spark records its checkpoint. A plain append would duplicate rows and scoreboard totals.

## Decision

Use a single PostgreSQL transaction per Spark micro-batch. COPY valid normalized rows into a temporary staging table, preserving optional-price parse quality, insert into kloudkart.raw_events with ON CONFLICT (event_id) DO NOTHING, and derive scoreboard increments only from rows returned by that insert. Update the scoreboard, quarantine, batch ledger and freshness state in the same transaction. Keep database settings in the existing environment configuration.

## Alternatives considered

- Spark JDBC append: simple, but cannot express the required conflict-safe insert and coupled scoreboard update as one transaction.
- Upsert every raw row and add every batch aggregate: retries can increment totals twice.
- Write raw and scoreboard separately: a failure between writes can leave them inconsistent.

## Reasons

The database is the durable idempotency boundary. A retry that sees an existing event_id returns no newly inserted raw row, so it contributes no second scoreboard increment. The transaction commits the raw rows and derived counts together.

## Consequences and risks

The checkpoint and PostgreSQL do not share a distributed transaction. Safety depends on the event primary key, the transactional batch ledger, stable query/checkpoint identity, and deriving totals from newly inserted rows. Unparseable optional prices are retained with raw text and a quality flag so shopper counts are not discarded. The driver parses a bounded set of small files per trigger; this is appropriate for the supplied micro-batches but should be re-measured for larger files.

## Evidence

The feed corpus reconciled 141,571 inputs as 139,902 valid plus 1,669 quarantined, and 139,902 valid as 135,303 raw plus 4,599 duplicates. The explicit new-filename replay did not change raw or scoreboard totals. All category scoreboard counts matched grouped raw events.

## Revisit when

Revisit if files become large enough to exceed driver memory, if concurrent ingestion writers are introduced, if multi-region writes are required, or if measured rates approach the 30-second boundary.
