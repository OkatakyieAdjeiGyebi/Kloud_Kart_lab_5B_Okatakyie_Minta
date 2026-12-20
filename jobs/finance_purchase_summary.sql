-- Provisional internal purchase baseline. This does not compare against Finance.
-- Use the same event-date timezone and include/exclude policy on both sides.
WITH purchase_events AS (
    SELECT (event_time AT TIME ZONE 'Africa/Accra')::date AS activity_date,
           category, event_id, quantity, unit_price_ghs, currency_raw,
           unit_price_raw, unit_price_quality
    FROM kloudkart.raw_events
    WHERE event_type = 'purchase'
)
SELECT activity_date, category,
       count(*) AS purchase_event_rows,
       count(DISTINCT event_id) AS distinct_event_ids,
       sum(quantity) AS units,
       count(*) FILTER (WHERE unit_price_ghs IS NULL) AS events_missing_numeric_price,
       count(*) FILTER (WHERE upper(currency_raw) = 'GHP') AS source_rows_in_ghp,
       round(sum(quantity * unit_price_ghs), 2) AS known_price_extended_value_ghs
FROM purchase_events
GROUP BY activity_date, category
ORDER BY activity_date, category;

-- Overall totals. SUM intentionally excludes rows with a NULL numeric price;
-- the missing-price count must accompany the value.
SELECT count(*) AS purchase_event_rows,
       count(DISTINCT event_id) AS distinct_event_ids,
       count(DISTINCT session_id) AS sessions_with_purchase_events,
       count(DISTINCT customer_id) AS customers_with_purchase_events,
       sum(quantity) AS purchase_units,
       count(*) FILTER (WHERE unit_price_ghs IS NULL) AS events_missing_numeric_price,
       count(*) FILTER (WHERE upper(currency_raw) = 'GHP') AS source_rows_in_ghp,
       round(sum(quantity * unit_price_ghs), 2) AS known_price_extended_value_ghs
FROM kloudkart.raw_events
WHERE event_type = 'purchase';
