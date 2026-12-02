REVOKE UPDATE (status, attempts, next_time, last_error, done_time) ON monitor_engine_event FROM monitor_engine_role;
DROP INDEX IF EXISTS idx_monitor_engine_event_relay;
UPDATE monitor_engine_event SET status = 2 WHERE status = 4;
ALTER TABLE monitor_engine_event DROP CONSTRAINT ck_monitor_engine_event_status;
ALTER TABLE monitor_engine_event ADD CONSTRAINT ck_monitor_engine_event_status CHECK (status IN (1, 2, 3));
ALTER TABLE monitor_engine_event DROP COLUMN next_time;
DROP TABLE IF EXISTS job_event_outbox;
DROP TABLE IF EXISTS system_event_consumed;
DROP TABLE IF EXISTS system_event_outbox;
