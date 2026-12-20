-- Controlled Drill 1 rehearsal helper. This delays each INSERT statement on
-- raw_events for 90 seconds so the Spark driver can be stopped mid-write.
-- Apply only in a disposable rehearsal window, then run the removal script.
CREATE OR REPLACE FUNCTION kloudkart.drill1_pause_raw_insert()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM pg_sleep(90);
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS drill1_pause_raw_insert ON kloudkart.raw_events;
CREATE TRIGGER drill1_pause_raw_insert
BEFORE INSERT ON kloudkart.raw_events
FOR EACH STATEMENT
EXECUTE FUNCTION kloudkart.drill1_pause_raw_insert();
