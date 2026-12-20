-- Run with: docker compose exec -T db psql -U kloudkart -d kloudkart -f -
SELECT sum(input_rows) AS input_rows,
       sum(valid_rows) AS valid_rows,
       sum(quarantined_rows) AS quarantined_rows,
       sum(duplicate_rows) AS duplicate_rows,
       (SELECT count(*) FROM kloudkart.raw_events) AS raw_events,
       sum(input_rows)-sum(valid_rows)-sum(quarantined_rows) AS disposition_delta,
       sum(valid_rows)-sum(duplicate_rows)
           -(SELECT count(*) FROM kloudkart.raw_events) AS raw_delta
FROM kloudkart.ingest_batches;

WITH raw AS (
    SELECT category,
           count(*) FILTER (WHERE event_type='view') AS views,
           count(*) FILTER (WHERE event_type='add_to_cart') AS cart_adds,
           count(*) FILTER (WHERE event_type='purchase') AS purchases
    FROM kloudkart.raw_events
    GROUP BY category
)
SELECT coalesce(s.category,r.category) AS category,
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
