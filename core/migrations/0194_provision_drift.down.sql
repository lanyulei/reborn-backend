-- 0194 回滚：删除带外变更（漂移）的表与列。漂移项、处理申请、豁免、审计事件全部丢失。
DROP TABLE IF EXISTS provision_audit_event;
DROP TABLE IF EXISTS provision_audit_cursor;
DROP TABLE IF EXISTS provision_waiver;
DROP TABLE IF EXISTS provision_drift_resolution;
DROP TABLE IF EXISTS provision_drift;
DROP INDEX IF EXISTS idx_provision_run_account_apply;
DROP INDEX IF EXISTS idx_provision_stack_resource_external;
DROP INDEX IF EXISTS idx_provision_stack_check_request;
DROP INDEX IF EXISTS idx_provision_stack_check_due;
ALTER TABLE provision_account
    DROP COLUMN IF EXISTS cmdb_source_id,
    DROP COLUMN IF EXISTS audit_identities,
    DROP COLUMN IF EXISTS audit_enabled;
ALTER TABLE provision_stack
    DROP COLUMN IF EXISTS check_request_cause,
    DROP COLUMN IF EXISTS check_request_time,
    DROP COLUMN IF EXISTS check_attempt_time;
ALTER TABLE provision_plan
    DROP COLUMN IF EXISTS drift,
    DROP COLUMN IF EXISTS drift_digest,
    DROP COLUMN IF EXISTS revert;
ALTER TABLE provision_run
    DROP COLUMN IF EXISTS trigger,
    DROP COLUMN IF EXISTS revert;
