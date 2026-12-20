#!/usr/bin/env python3
"""Kloud Kart folder-feed streaming ingestion with PostgreSQL idempotency."""
from __future__ import annotations

import csv
import hashlib
import io
import os
import smtplib
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path

import psycopg
from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, concat, element_at, length, lit, map_from_entries
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType, BinaryType


ROOT = Path("/opt/kloudkart")
LANDING = os.environ.get("LANDING_DIR", str(ROOT / "landing"))
CHECKPOINT = os.environ.get("CHECKPOINT_DIR", str(ROOT / "checkpoints"))
CHECKPOINT = str(Path(CHECKPOINT) / os.environ.get("STREAM_CHECKPOINT_NAME", "shopper_activity_v1"))
SCOREBOARD_MODE = os.environ.get("SCOREBOARD_MODE", "category_total")
STREAM_SOURCE = os.environ.get("STREAM_SOURCE", "folder").lower()
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "shopper-events")
KAFKA_MAX_OFFSETS_PER_TRIGGER = int(
    os.environ.get("KAFKA_MAX_OFFSETS_PER_TRIGGER", "2000")
)
if STREAM_SOURCE not in {"folder", "kafka"}:
    raise ValueError(f"unsupported STREAM_SOURCE: {STREAM_SOURCE}")
if SCOREBOARD_MODE not in {"category_total", "daily_category"}:
    raise ValueError(f"unsupported SCOREBOARD_MODE: {SCOREBOARD_MODE}")
if KAFKA_MAX_OFFSETS_PER_TRIGGER <= 0:
    raise ValueError("KAFKA_MAX_OFFSETS_PER_TRIGGER must be greater than zero")
SCHEMA_FILE = ROOT / "jobs" / "schema.sql"
ALERT_SECONDS = float(os.environ.get("FRESHNESS_LIMIT_SECONDS", "30"))
QUERY_KEY = hashlib.sha256(CHECKPOINT.encode()).hexdigest()[:24]

CATEGORIES = {
    "phones and accessories": "Phones and Accessories",
    "phones & accessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}
EVENT_TYPES = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "addtocart": "add_to_cart",
    "purchase": "purchase", "checkout": "purchase",
}
HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]


def pg_connect():
    return psycopg.connect(
        host=os.environ["PGHOST"], port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
    )


def parse_time(value: str):
    raw = value.strip()
    if not raw:
        raise ValueError("missing_event_time")
    if raw.isdigit() and len(raw) == 13:
        return datetime.fromtimestamp(int(raw) / 1000, tz=timezone.utc)
    if raw.isdigit() and len(raw) == 10:
        return datetime.fromtimestamp(int(raw), tz=timezone.utc)
    normalized = raw.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        parsed = None
        for fmt in ("%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M"):
            try:
                parsed = datetime.strptime(raw, fmt)
                break
            except ValueError:
                pass
        if parsed is None:
            raise ValueError("invalid_event_time")
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed


def normalize_row(row, file_name, row_number, landed_at):
    raw_record = csv_line(row)
    if len(row) < 8:
        return None, (file_name, row_number, row[0] if row else None, "too_few_columns", raw_record)
    row = row[:12] + [""] * max(0, 12 - len(row))
    event_id = row[0].strip()
    if not event_id:
        return None, (file_name, row_number, None, "missing_event_id", raw_record)
    try:
        event_time = parse_time(row[1])
    except ValueError as exc:
        return None, (file_name, row_number, event_id, str(exc), raw_record)
    category = CATEGORIES.get(row[5].strip().lower())
    if category is None:
        return None, (file_name, row_number, event_id, "unknown_category", raw_record)
    event_type = EVENT_TYPES.get(row[6].strip().lower())
    if event_type is None:
        return None, (file_name, row_number, event_id, "unknown_event_type", raw_record)
    try:
        quantity = int(row[7])
        if quantity <= 0:
            raise ValueError()
    except ValueError:
        return None, (file_name, row_number, event_id, "invalid_quantity", raw_record)
    price_raw = row[8].strip()
    currency = row[9].strip()
    price = None
    price_quality = "missing" if not price_raw else "parsed"
    if price_raw:
        try:
            clean_price = price_raw.replace(",", "").strip()
            if clean_price.lower().startswith("ghs"):
                clean_price = clean_price[3:].strip()
            price = float(clean_price)
            if currency.lower() == "ghp":
                price /= 100.0
        except ValueError:
            # Price is optional for event counts. Preserve the shopper event,
            # raw price text and quality flag instead of losing a valid action.
            price = None
            price_quality = "unparseable"
    payload_hash = hashlib.sha256(raw_record.encode("utf-8")).hexdigest()
    try:
        product_id = int(row[4]) if row[4].strip() else None
    except ValueError:
        product_id = None
    record = (
        event_id, payload_hash, event_time, row[1].strip(),
        row[2].strip() or None, row[3].strip() or None, product_id,
        category, event_type, quantity, price, price_raw or None, price_quality,
        currency or None, row[10].strip() or None, row[11].strip() or None,
        file_name, row_number, landed_at,
    )
    return record, None


def csv_line(fields):
    output = io.StringIO()
    csv.writer(output, lineterminator="").writerow(fields)
    return output.getvalue()


def parse_file(path, modification_time, content):
    file_name = Path(path).name
    landed_at = modification_time.astimezone(timezone.utc) if modification_time.tzinfo else modification_time.replace(tzinfo=timezone.utc)
    try:
        text = bytes(content).decode("utf-8-sig", errors="replace")
        rows = list(csv.reader(io.StringIO(text, newline="")))
    except Exception as exc:
        return [], [(file_name, 1, None, "file_decode_error:" + type(exc).__name__, str(exc))], 0
    if rows and rows[0] and rows[0][0].strip().lower() == "event_id":
        rows = rows[1:]
    good, bad = [], []
    duplicate_in_file = 0
    for row_number, row in enumerate(rows, start=2 if text.startswith("event_id,") else 1):
        record, rejected = normalize_row(row, file_name, row_number, landed_at)
        if rejected:
            bad.append(rejected)
        else:
            good.append(record)
    return good, bad, duplicate_in_file


def send_alert(active, latency, source_file):
    host = os.environ.get("ALERT_SMTP_HOST")
    if not host:
        print("FRESHNESS_ALERT " + ("FIRING" if active else "CLEAR") +
              f" latency_seconds={latency:.3f} source_file={source_file}", flush=True)
        return
    message = EmailMessage()
    message["From"] = os.environ.get("ALERT_FROM", "kloudkart-pipeline@localhost")
    message["To"] = os.environ.get("ALERT_TO", "operations@localhost")
    message["Subject"] = ("ALERT: shopper activity freshness breached"
                          if active else "RECOVERED: shopper activity freshness")
    message.set_content(
        f"Pipeline freshness is {'above' if active else 'back within'} the "
        f"{ALERT_SECONDS:g}-second limit. Measured delay: {latency:.3f}s. "
        f"Latest source file: {source_file}. First response: check Spark query "
        "progress and PostgreSQL health, then follow runbook.md."
    )
    with smtplib.SMTP(host, int(os.environ.get("ALERT_SMTP_PORT", "1025")), timeout=5) as smtp:
        smtp.send_message(message)


def process_batch(batch_df, batch_id):
    # Each source file is small; bounding files per trigger bounds driver memory.
    good, bad = [], []
    source_files = []
    for item in batch_df.select("path", "modificationTime", "content").collect():
        file_good, file_bad, _ = parse_file(item.path, item.modificationTime, item.content)
        good.extend(file_good)
        bad.extend(file_bad)
        source_files.append((Path(item.path).name, item.modificationTime))
    if not source_files:
        return
    source_files.sort(key=lambda x: x[0])
    batch_key = f"{QUERY_KEY}:{batch_id}"
    oldest_source_name, oldest_modification = min(source_files, key=lambda x: x[1])
    oldest_landed = oldest_modification.astimezone(timezone.utc) if oldest_modification.tzinfo else oldest_modification.replace(tzinfo=timezone.utc)

    alert_to_send = None
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM kloudkart.ingest_batches WHERE batch_key=%s", (batch_key,))
            if cur.fetchone():
                print(f"batch {batch_key} already committed; skipped", flush=True)
                return
            cur.execute("""
                CREATE TEMP TABLE stage_events (
                    event_id text, payload_hash text, event_time timestamptz,
                    event_time_raw text, session_id text, customer_id text,
                    product_id integer, category text, event_type text,
                    quantity integer, unit_price_ghs numeric, unit_price_raw text,
                    unit_price_quality text, currency_raw text,
                    device text, city text, source_file text,
                    source_row_number integer, source_landed_at timestamptz
                ) ON COMMIT DROP
            """)
            cur.execute("""
                CREATE TEMP TABLE inserted_events (
                    category text, event_type text, event_time timestamptz
                ) ON COMMIT DROP
            """)
            if good:
                with cur.copy("COPY stage_events FROM STDIN") as copy:
                    for event in good:
                        copy.write_row(event)
            if bad:
                cur.executemany("""
                    INSERT INTO kloudkart.quarantined_events
                        (source_file, source_row_number, event_id, reason, raw_record)
                    VALUES (%s,%s,%s,%s,%s)
                    ON CONFLICT (source_file, source_row_number, reason) DO NOTHING
                """, bad)
            cur.execute("""
                WITH ins AS (
                    INSERT INTO kloudkart.raw_events (
                        event_id, payload_hash, event_time, event_time_raw,
                        session_id, customer_id, product_id, category, event_type,
                        quantity, unit_price_ghs, unit_price_raw, unit_price_quality,
                        currency_raw, device, city, source_file, source_row_number,
                        source_landed_at
                    )
                    SELECT DISTINCT ON (event_id)
                        event_id, payload_hash, event_time, event_time_raw,
                        session_id, customer_id, product_id, category, event_type,
                        quantity, unit_price_ghs, unit_price_raw, unit_price_quality,
                        currency_raw, device, city,
                        source_file, source_row_number, source_landed_at
                    FROM stage_events
                    ORDER BY event_id, payload_hash, source_file, source_row_number
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING category, event_type, event_time
                )
                INSERT INTO inserted_events SELECT category, event_type, event_time FROM ins
            """)
            cur.execute("""
                INSERT INTO kloudkart.event_id_conflicts
                    (event_id, accepted_payload_hash, incoming_payload_hash,
                     source_file, source_row_number)
                SELECT DISTINCT s.event_id, accepted.payload_hash, s.payload_hash,
                       s.source_file, s.source_row_number
                FROM stage_events s
                JOIN kloudkart.raw_events accepted USING (event_id)
                WHERE s.payload_hash <> accepted.payload_hash
                ON CONFLICT (event_id, incoming_payload_hash,
                             source_file, source_row_number) DO NOTHING
            """)
            payload_conflicts = cur.rowcount
            if SCOREBOARD_MODE == "daily_category":
                cur.execute("""
                    INSERT INTO kloudkart.category_scoreboard_daily_v2
                        (activity_date, category, views, cart_adds, purchases, updated_at)
                    SELECT (event_time AT TIME ZONE 'Africa/Accra')::date, category,
                           count(*) FILTER (WHERE event_type='view'),
                           count(*) FILTER (WHERE event_type='add_to_cart'),
                           count(*) FILTER (WHERE event_type='purchase'), clock_timestamp()
                    FROM inserted_events GROUP BY 1, category
                    ON CONFLICT (activity_date, category) DO UPDATE SET
                        views = kloudkart.category_scoreboard_daily_v2.views + EXCLUDED.views,
                        cart_adds = kloudkart.category_scoreboard_daily_v2.cart_adds + EXCLUDED.cart_adds,
                        purchases = kloudkart.category_scoreboard_daily_v2.purchases + EXCLUDED.purchases,
                        updated_at = clock_timestamp()
                """)
            cur.execute("""
                INSERT INTO kloudkart.category_scoreboard
                    (category, views, cart_adds, purchases, updated_at)
                SELECT category,
                       count(*) FILTER (WHERE event_type='view'),
                       count(*) FILTER (WHERE event_type='add_to_cart'),
                       count(*) FILTER (WHERE event_type='purchase'),
                       clock_timestamp()
                FROM inserted_events GROUP BY category
                ON CONFLICT (category) DO UPDATE SET
                    views = kloudkart.category_scoreboard.views + EXCLUDED.views,
                    cart_adds = kloudkart.category_scoreboard.cart_adds + EXCLUDED.cart_adds,
                    purchases = kloudkart.category_scoreboard.purchases + EXCLUDED.purchases,
                    updated_at = clock_timestamp()
            """)
            inserted = cur.execute("SELECT count(*) FROM inserted_events").fetchone()[0]
            input_rows = len(good) + len(bad)
            duplicate_rows = max(0, len(good) - inserted)
            latency = max(0.0, (datetime.now(timezone.utc) - oldest_landed).total_seconds())
            cur.execute("""
                INSERT INTO kloudkart.ingest_batches
                    (batch_key, source_file, source_landed_at, input_rows,
                     valid_rows, quarantined_rows, duplicate_rows, inserted_rows,
                     latency_seconds)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """, (batch_key, ",".join(n for n, _ in source_files), oldest_landed,
                  input_rows, len(good), len(bad), duplicate_rows, inserted, latency))
            cur.execute("SELECT alert_active FROM kloudkart.pipeline_health WHERE singleton_id=1")
            prior = cur.fetchone()
            was_active = prior[0] if prior else False
            is_active = latency > ALERT_SECONDS
            if is_active != was_active:
                alert_to_send = (is_active, latency, oldest_source_name)
            cur.execute("""
                INSERT INTO kloudkart.pipeline_health
                    (singleton_id,last_landed_at,last_queryable_at,last_latency_seconds,
                     alert_active,alert_changed_at)
                VALUES (1,%s,clock_timestamp(),%s,%s,
                        CASE WHEN %s THEN clock_timestamp() ELSE NULL END)
                ON CONFLICT (singleton_id) DO UPDATE SET
                    last_landed_at=EXCLUDED.last_landed_at,
                    last_queryable_at=EXCLUDED.last_queryable_at,
                    last_latency_seconds=EXCLUDED.last_latency_seconds,
                    alert_active=EXCLUDED.alert_active,
                    alert_changed_at=CASE WHEN kloudkart.pipeline_health.alert_active
                        IS DISTINCT FROM EXCLUDED.alert_active THEN clock_timestamp()
                        ELSE kloudkart.pipeline_health.alert_changed_at END
            """, (oldest_landed, latency, is_active, is_active != was_active))
    if alert_to_send is not None:
        try:
            send_alert(*alert_to_send)
        except Exception as exc:
            print(
                "FRESHNESS_ALERT_DELIVERY_ERROR "
                f"error_type={type(exc).__name__}; database transaction committed",
                flush=True,
            )
    print(f"batch={batch_id} files={len(source_files)} input={input_rows} valid={len(good)} "
          f"quarantined={len(bad)} inserted={inserted} duplicate={duplicate_rows} "
          f"payload_conflicts={payload_conflicts} "
          f"landed_to_queryable_seconds={latency:.3f}", flush=True)




def process_kafka_batch(batch_df, batch_id):
    """Adapt one-message-per-row Kafka records to the shared transaction path."""
    headers = map_from_entries(col("headers"))
    batch_file = element_at(headers, lit("batch_file")).cast("string")
    unique_source = concat(
        coalesce(batch_file, lit("kafka")), lit("__p"),
        col("partition").cast("string"), lit("_o"),
        col("offset").cast("string"), lit(".csv"),
    )
    adapted = batch_df.select(
        unique_source.alias("path"),
        col("timestamp").alias("modificationTime"),
        length(col("value")).cast("long").alias("length"),
        col("value").alias("content"),
    )
    process_batch(adapted, batch_id)


def check_initial_folder_start():
    """Require explicit opt-in before replaying a populated folder fresh."""
    if STREAM_SOURCE != "folder":
        return
    checkpoint_metadata = Path(CHECKPOINT) / "metadata"
    if checkpoint_metadata.is_file():
        return

    existing_file = next(Path(LANDING).glob("events_*.csv"), None)
    allow_replay = os.environ.get("ALLOW_INITIAL_REPLAY", "0") == "1"
    if existing_file is not None and not allow_replay:
        raise RuntimeError(
            f"refusing empty checkpoint for populated folder {LANDING}; "
            "preserve the matching checkpoint or set ALLOW_INITIAL_REPLAY=1 "
            "for an intentional historical replay"
        )


def main():
    lock_conn = pg_connect()
    lock_conn.autocommit = True
    lock_name = "kloudkart-live-shopper-activity"
    with lock_conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (lock_name,))
        acquired = cur.fetchone()[0]
    if not acquired:
        lock_conn.close()
        raise RuntimeError("another shopper activity streaming driver holds the PostgreSQL lock")
    try:
        check_initial_folder_start()
        with pg_connect() as conn:
            with conn.cursor() as cur:
                cur.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
        spark = (SparkSession.builder.appName("kloudkart-live-shopper-activity")
                 .config("spark.sql.shuffle.partitions", "2")
                 .getOrCreate())
        spark.sparkContext.setLogLevel("WARN")
        if STREAM_SOURCE == "kafka":
            stream = (spark.readStream.format("kafka")
                      .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                      .option("subscribe", KAFKA_TOPIC)
                      .option("startingOffsets", os.environ.get("KAFKA_STARTING_OFFSETS", "earliest"))
                      .option("maxOffsetsPerTrigger", KAFKA_MAX_OFFSETS_PER_TRIGGER)
                      .option("includeHeaders", "true")
                      .load())
            foreach_batch = process_kafka_batch
            source_description = f"kafka={KAFKA_BOOTSTRAP}/{KAFKA_TOPIC}"
        else:
            schema = StructType([
                StructField("path", StringType(), False),
                StructField("modificationTime", TimestampType(), False),
                StructField("length", LongType(), False),
                StructField("content", BinaryType(), False),
            ])
            stream = (spark.readStream.format("binaryFile")
                      .schema(schema)
                      .option("path", LANDING)
                      .option("maxFilesPerTrigger", 100)
                      .load())
            foreach_batch = process_batch
            source_description = f"input={LANDING}"
        query = (stream.writeStream
                 .foreachBatch(foreach_batch)
                 .option("checkpointLocation", CHECKPOINT)
                 .trigger(processingTime="2 seconds")
                 .start())
        print(f"stream started {source_description} checkpoint={CHECKPOINT}", flush=True)
        query.awaitTermination()
    finally:
        lock_conn.close()

if __name__ == "__main__":
    main()
