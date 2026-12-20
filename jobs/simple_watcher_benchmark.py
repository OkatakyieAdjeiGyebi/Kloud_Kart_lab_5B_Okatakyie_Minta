#!/usr/bin/env python3
"""Benchmark-only polling alternative for the Kloud Kart folder feed.

This deliberately avoids Spark. It uses one Python process, stdlib CSV parsing,
psycopg and PostgreSQL transactions. Keep separate from the production entrypoint.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import os
import signal
import smtplib
import time
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path

import psycopg

ROOT = Path("/opt/kloudkart")
SCHEMA_FILE = ROOT / "jobs" / "schema.sql"
ALERT_SECONDS = float(os.environ.get("FRESHNESS_LIMIT_SECONDS", "30"))
BATCH_KEY_PREFIX = os.environ.get("BATCH_KEY_PREFIX", "simple_watcher:")
RUNNING = True
CATEGORIES = {
    "phones and accessories": "Phones and Accessories",
    "phones & accessories": "Phones and Accessories",
    "appliances": "Appliances", "fashion": "Fashion", "groceries": "Groceries",
}
EVENT_TYPES = {
    "view": "view", "page_view": "view", "product_view": "view",
    "add_to_cart": "add_to_cart", "cart_add": "add_to_cart", "addtocart": "add_to_cart",
    "purchase": "purchase", "checkout": "purchase",
}


def pg_connect():
    return psycopg.connect(
        host=os.environ["PGHOST"], port=os.environ.get("PGPORT", "5432"),
        dbname=os.environ["PGDATABASE"], user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
    )


def parse_time(value):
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


def csv_line(fields):
    output = io.StringIO()
    csv.writer(output, lineterminator="").writerow(fields)
    return output.getvalue()


def normalize_row(row, name, row_number, landed_at):
    raw_record = csv_line(row)
    if len(row) < 8:
        return None, (name, row_number, row[0] if row else None, "too_few_columns", raw_record)
    row = row[:12] + [""] * max(0, 12 - len(row))
    event_id = row[0].strip()
    if not event_id:
        return None, (name, row_number, None, "missing_event_id", raw_record)
    try:
        event_time = parse_time(row[1])
    except ValueError as exc:
        return None, (name, row_number, event_id, str(exc), raw_record)
    category = CATEGORIES.get(row[5].strip().lower())
    if category is None:
        return None, (name, row_number, event_id, "unknown_category", raw_record)
    event_type = EVENT_TYPES.get(row[6].strip().lower())
    if event_type is None:
        return None, (name, row_number, event_id, "unknown_event_type", raw_record)
    try:
        quantity = int(row[7])
        if quantity <= 0:
            raise ValueError()
    except ValueError:
        return None, (name, row_number, event_id, "invalid_quantity", raw_record)
    price_raw, currency = row[8].strip(), row[9].strip()
    price = None
    price_quality = "missing" if not price_raw else "parsed"
    if price_raw:
        try:
            clean = price_raw.replace(",", "").strip()
            if clean.lower().startswith("ghs"):
                clean = clean[3:].strip()
            price = float(clean)
            if currency.lower() == "ghp":
                price /= 100.0
        except ValueError:
            price_quality = "unparseable"
    payload_hash = hashlib.sha256(raw_record.encode("utf-8")).hexdigest()
    try:
        product_id = int(row[4]) if row[4].strip() else None
    except ValueError:
        product_id = None
    return (
        event_id, payload_hash, event_time, row[1].strip(),
        row[2].strip() or None, row[3].strip() or None, product_id,
        category, event_type, quantity, price, price_raw or None, price_quality,
        currency or None, row[10].strip() or None, row[11].strip() or None,
        name, row_number, landed_at,
    ), None


def parse_file(path):
    name = path.name
    landed_at = datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)
    text = path.read_bytes().decode("utf-8-sig", errors="replace")
    rows = list(csv.reader(io.StringIO(text, newline="")))
    has_header = bool(rows and rows[0] and rows[0][0].strip().lower() == "event_id")
    if has_header:
        rows = rows[1:]
    good, bad = [], []
    for number, row in enumerate(rows, start=2 if has_header else 1):
        record, rejected = normalize_row(row, name, number, landed_at)
        if rejected:
            bad.append(rejected)
        else:
            good.append(record)
    return good, bad, landed_at


def send_alert(active, latency, filename):
    host = os.environ.get("ALERT_SMTP_HOST")
    if not host:
        print("FRESHNESS_ALERT " + ("FIRING" if active else "CLEAR") +
              f" latency_seconds={latency:.3f} source_file={filename}", flush=True)
        return
    message = EmailMessage()
    message["From"] = os.environ.get("ALERT_FROM", "kloudkart-pipeline@localhost")
    message["To"] = os.environ.get("ALERT_TO", "operations@localhost")
    message["Subject"] = "ALERT: shopper activity freshness" if active else "RECOVERED: shopper activity freshness"
    message.set_content(f"Latency {latency:.3f}s for {filename}; check watcher progress and PostgreSQL health.")
    with smtplib.SMTP(host, int(os.environ.get("ALERT_SMTP_PORT", "1025")), timeout=5) as smtp:
        smtp.send_message(message)


def process_file(path):
    good, bad, landed_at = parse_file(path)
    key = BATCH_KEY_PREFIX + path.name
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM kloudkart.ingest_batches WHERE batch_key=%s", (key,))
            if cur.fetchone():
                print(f"file {path.name} already committed; skipped", flush=True)
                return
            cur.execute("""
                CREATE TEMP TABLE stage_events (
                    event_id text, payload_hash text, event_time timestamptz,
                    event_time_raw text, session_id text, customer_id text,
                    product_id integer, category text, event_type text,
                    quantity integer, unit_price_ghs numeric, unit_price_raw text,
                    unit_price_quality text, currency_raw text, device text, city text,
                    source_file text, source_row_number integer, source_landed_at timestamptz
                ) ON COMMIT DROP
            """)
            cur.execute("CREATE TEMP TABLE inserted_events (category text,event_type text,event_time timestamptz) ON COMMIT DROP")
            if good:
                with cur.copy("COPY stage_events FROM STDIN") as copy:
                    for row in good:
                        copy.write_row(row)
            if bad:
                cur.executemany("""
                    INSERT INTO kloudkart.quarantined_events(source_file,source_row_number,event_id,reason,raw_record)
                    VALUES (%s,%s,%s,%s,%s)
                    ON CONFLICT (source_file,source_row_number,reason) DO NOTHING
                """, bad)
            cur.execute("""
                WITH ins AS (
                    INSERT INTO kloudkart.raw_events (
                        event_id,payload_hash,event_time,event_time_raw,session_id,customer_id,
                        product_id,category,event_type,quantity,unit_price_ghs,unit_price_raw,
                        unit_price_quality,currency_raw,device,city,source_file,source_row_number,source_landed_at
                    )
                    SELECT DISTINCT ON (event_id)
                        event_id,payload_hash,event_time,event_time_raw,session_id,customer_id,
                        product_id,category,event_type,quantity,unit_price_ghs,unit_price_raw,
                        unit_price_quality,currency_raw,device,city,source_file,source_row_number,source_landed_at
                    FROM stage_events ORDER BY event_id,payload_hash,source_file,source_row_number
                    ON CONFLICT (event_id) DO NOTHING
                    RETURNING category,event_type,event_time
                )
                INSERT INTO inserted_events SELECT category,event_type,event_time FROM ins
            """)
            cur.execute("""
                INSERT INTO kloudkart.category_scoreboard_daily_v2
                    (activity_date,category,views,cart_adds,purchases,updated_at)
                SELECT (event_time AT TIME ZONE 'Africa/Accra')::date,category,
                       count(*) FILTER (WHERE event_type='view'),
                       count(*) FILTER (WHERE event_type='add_to_cart'),
                       count(*) FILTER (WHERE event_type='purchase'),clock_timestamp()
                FROM inserted_events GROUP BY 1,category
                ON CONFLICT (activity_date,category) DO UPDATE SET
                    views=kloudkart.category_scoreboard_daily_v2.views+EXCLUDED.views,
                    cart_adds=kloudkart.category_scoreboard_daily_v2.cart_adds+EXCLUDED.cart_adds,
                    purchases=kloudkart.category_scoreboard_daily_v2.purchases+EXCLUDED.purchases,
                    updated_at=clock_timestamp()
            """)
            cur.execute("""
                INSERT INTO kloudkart.category_scoreboard(category,views,cart_adds,purchases,updated_at)
                SELECT category,count(*) FILTER (WHERE event_type='view'),
                       count(*) FILTER (WHERE event_type='add_to_cart'),
                       count(*) FILTER (WHERE event_type='purchase'),clock_timestamp()
                FROM inserted_events GROUP BY category
                ON CONFLICT (category) DO UPDATE SET
                    views=kloudkart.category_scoreboard.views+EXCLUDED.views,
                    cart_adds=kloudkart.category_scoreboard.cart_adds+EXCLUDED.cart_adds,
                    purchases=kloudkart.category_scoreboard.purchases+EXCLUDED.purchases,
                    updated_at=clock_timestamp()
            """)
            inserted = cur.execute("SELECT count(*) FROM inserted_events").fetchone()[0]
            latency = max(0.0, (datetime.now(timezone.utc)-landed_at).total_seconds())
            cur.execute("""
                INSERT INTO kloudkart.ingest_batches
                    (batch_key,source_file,source_landed_at,input_rows,valid_rows,quarantined_rows,duplicate_rows,latency_seconds)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
            """, (key,path.name,landed_at,len(good)+len(bad),len(good),len(bad),max(0,len(good)-inserted),latency))
            cur.execute("SELECT alert_active FROM kloudkart.pipeline_health WHERE singleton_id=1")
            prior=cur.fetchone(); was_active=prior[0] if prior else False; is_active=latency>ALERT_SECONDS
            if is_active != was_active:
                send_alert(is_active,latency,path.name)
            cur.execute("""
                INSERT INTO kloudkart.pipeline_health(singleton_id,last_landed_at,last_queryable_at,last_latency_seconds,alert_active,alert_changed_at,last_error)
                VALUES (1,%s,clock_timestamp(),%s,%s,CASE WHEN %s THEN clock_timestamp() ELSE NULL END,NULL)
                ON CONFLICT(singleton_id) DO UPDATE SET
                    last_landed_at=EXCLUDED.last_landed_at,last_queryable_at=EXCLUDED.last_queryable_at,
                    last_latency_seconds=EXCLUDED.last_latency_seconds,alert_active=EXCLUDED.alert_active,
                    alert_changed_at=CASE WHEN kloudkart.pipeline_health.alert_active IS DISTINCT FROM EXCLUDED.alert_active
                        THEN clock_timestamp() ELSE kloudkart.pipeline_health.alert_changed_at END,last_error=NULL
            """, (landed_at,latency,is_active,is_active != was_active))
    print(f"file={path.name} input={len(good)+len(bad)} valid={len(good)} quarantined={len(bad)} inserted={inserted} duplicate={max(0,len(good)-inserted)} landed_to_queryable_seconds={latency:.3f}",flush=True)


def stop(*_):
    global RUNNING
    RUNNING=False


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--input",default=os.environ.get("LANDING_DIR",str(ROOT/"landing")))
    parser.add_argument("--poll-seconds",type=float,default=1.0)
    parser.add_argument("--duration-seconds",type=float,default=0.0,help="0 runs until interrupted")
    args=parser.parse_args()
    folder=Path(args.input)
    folder.mkdir(parents=True,exist_ok=True)
    lock=pg_connect(); lock.autocommit=True
    with lock.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(hashtext(%s))",("kloudkart-live-shopper-activity",))
        if not cur.fetchone()[0]:
            raise RuntimeError("another shopper activity process holds the PostgreSQL lock")
    with pg_connect() as conn:
        with conn.cursor() as cur:
            cur.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
    signal.signal(signal.SIGINT,stop); signal.signal(signal.SIGTERM,stop)
    deadline=time.monotonic()+args.duration_seconds if args.duration_seconds else None
    seen=set()
    print(f"simple watcher started input={folder} poll_seconds={args.poll_seconds}",flush=True)
    try:
        while RUNNING and (deadline is None or time.monotonic()<deadline):
            files=sorted(folder.glob("*.csv"),key=lambda p:(p.stat().st_mtime,p.name))
            for path in files:
                if path.name in seen:
                    continue
                process_file(path)
                seen.add(path.name)
            time.sleep(args.poll_seconds)
    finally:
        lock.close()

if __name__ == "__main__":
    main()