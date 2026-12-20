-- Run with psql. Optionally pass -v query_key_prefix=<24-hex-query-key>.
-- Without a prefix, batch disposition is checked across all committed ledger rows.
\if :{?query_key_prefix}
\else
\set query_key_prefix ''
\endif

SELECT :'query_key_prefix' AS query_key_prefix,
       sum(input_rows) AS input_rows,
       sum(valid_rows) AS valid_rows,
       sum(quarantined_rows) AS quarantined_rows,
       sum(duplicate_rows) AS duplicate_rows,
       sum(inserted_rows) AS inserted_rows,
       sum(input_rows) - sum(valid_rows) - sum(quarantined_rows)
           AS disposition_delta,
       sum(valid_rows) - sum(duplicate_rows) - sum(inserted_rows)
           AS valid_row_delta,
       (SELECT count(*) FROM kloudkart.raw_events) AS global_raw_events
FROM kloudkart.ingest_batches
WHERE :'query_key_prefix' = ''
   OR batch_key LIKE :'query_key_prefix' || ':%';

-- This scoreboard comparison is global because scoreboards summarize global
-- raw_events, regardless of which checkpoint first inserted each event.
WITH raw AS (
    SELECT category,
           count(*) FILTER (WHERE event_type = 'view') AS views,
           count(*) FILTER (WHERE event_type = 'add_to_cart') AS cart_adds,
           count(*) FILTER (WHERE event_type = 'purchase') AS purchases
    FROM kloudkart.raw_events
    GROUP BY category
)
SELECT coalesce(s.category, r.category) AS category,
       s.views AS scoreboard_views, r.views AS raw_views,
       s.cart_adds AS scoreboard_cart_adds, r.cart_adds AS raw_cart_adds,
       s.purchases AS scoreboard_purchases, r.purchases AS raw_purchases
FROM kloudkart.category_scoreboard s
FULL JOIN raw r USING (category)
ORDER BY category;

SELECT reason, count(*) AS quarantined_rows
FROM kloudkart.quarantined_events
GROUP BY reason
ORDER BY reason;
