-- Remove the controlled Drill 1 rehearsal delay immediately after the run.
DROP TRIGGER IF EXISTS drill1_pause_raw_insert ON kloudkart.raw_events;
DROP FUNCTION IF EXISTS kloudkart.drill1_pause_raw_insert();
