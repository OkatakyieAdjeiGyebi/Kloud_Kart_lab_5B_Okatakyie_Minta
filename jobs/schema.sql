-- Kloud Kart Module 5B analytics schema
CREATE SCHEMA IF NOT EXISTS kloudkart;

CREATE TABLE IF NOT EXISTS kloudkart.raw_events (
    event_id text PRIMARY KEY,
    payload_hash text NOT NULL,
    event_time timestamptz NOT NULL,
    event_time_raw text NOT NULL,
    session_id text,
    customer_id text,
    product_id integer,
    category text NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('view', 'add_to_cart', 'purchase')),
    quantity integer NOT NULL CHECK (quantity > 0),
    unit_price_ghs numeric(12,2),
    unit_price_raw text,
    unit_price_quality text NOT NULL DEFAULT 'parsed',
    currency_raw text,
    device text,
    city text,
    source_file text NOT NULL,
    source_row_number integer NOT NULL,
    source_landed_at timestamptz NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS raw_events_event_time_idx ON kloudkart.raw_events (event_time);
CREATE INDEX IF NOT EXISTS raw_events_category_time_idx ON kloudkart.raw_events (category, event_time);

CREATE TABLE IF NOT EXISTS kloudkart.quarantined_events (
    quarantine_id bigserial PRIMARY KEY,
    source_file text NOT NULL,
    source_row_number integer NOT NULL,
    event_id text,
    reason text NOT NULL,
    raw_record text NOT NULL,
    quarantined_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (source_file, source_row_number, reason)
);

CREATE TABLE IF NOT EXISTS kloudkart.category_scoreboard (
    category text PRIMARY KEY,
    views bigint NOT NULL DEFAULT 0,
    cart_adds bigint NOT NULL DEFAULT 0,
    purchases bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS kloudkart.ingest_batches (
    batch_key text PRIMARY KEY,
    source_file text NOT NULL,
    source_landed_at timestamptz NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    input_rows integer NOT NULL,
    valid_rows integer NOT NULL,
    quarantined_rows integer NOT NULL,
    duplicate_rows integer NOT NULL
);

CREATE TABLE IF NOT EXISTS kloudkart.pipeline_health (
    singleton_id smallint PRIMARY KEY DEFAULT 1 CHECK (singleton_id = 1),
    last_landed_at timestamptz,
    last_queryable_at timestamptz,
    last_latency_seconds numeric(12,3),
    alert_active boolean NOT NULL DEFAULT false,
    alert_changed_at timestamptz,
    last_error text
);

ALTER TABLE kloudkart.ingest_batches ADD COLUMN IF NOT EXISTS latency_seconds numeric(12,3);

CREATE OR REPLACE VIEW kloudkart.category_funnel AS
SELECT category, views, cart_adds, purchases,
       round(100.0 * cart_adds / NULLIF(views, 0), 2) AS view_to_cart_pct,
       round(100.0 * purchases / NULLIF(cart_adds, 0), 2) AS cart_to_purchase_pct,
       updated_at
FROM kloudkart.category_scoreboard;

ALTER TABLE kloudkart.raw_events ADD COLUMN IF NOT EXISTS unit_price_raw text;
ALTER TABLE kloudkart.raw_events ADD COLUMN IF NOT EXISTS unit_price_quality text NOT NULL DEFAULT 'parsed';

CREATE TABLE IF NOT EXISTS kloudkart.category_scoreboard_daily_v2 (
    activity_date date NOT NULL,
    category text NOT NULL,
    views bigint NOT NULL DEFAULT 0,
    cart_adds bigint NOT NULL DEFAULT 0,
    purchases bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (activity_date, category)
);
