-- 0201 回退：权威范围声明随列一起丢掉（快照回到「不声明」，走空集保护）。
DROP INDEX IF EXISTS idx_cmdb_ci_missing;
ALTER TABLE cmdb_sync_push DROP COLUMN IF EXISTS authoritative_models;
