BEGIN;
TRUNCATE TABLE kloudkart.category_scoreboard_daily_v2;
INSERT INTO kloudkart.category_scoreboard_daily_v2
    (activity_date, category, views, cart_adds, purchases, updated_at)
SELECT (event_time AT TIME ZONE 'Africa/Accra')::date, category,
       count(*) FILTER (WHERE event_type='view'),
       count(*) FILTER (WHERE event_type='add_to_cart'),
       count(*) FILTER (WHERE event_type='purchase'), clock_timestamp()
FROM kloudkart.raw_events
GROUP BY 1, category;
COMMIT;
