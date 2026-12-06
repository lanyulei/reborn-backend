DROP TABLE IF EXISTS cicd_debug_record;
DROP TABLE IF EXISTS cicd_debug_session;
ALTER TABLE cicd_run_job DROP COLUMN IF EXISTS debug_until;
