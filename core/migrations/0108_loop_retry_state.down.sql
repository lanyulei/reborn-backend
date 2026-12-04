-- 0108 回滚：去掉循环重试状态列与权限申请队列的部分索引。
DROP INDEX IF EXISTS idx_k8s_change_permission_due;
ALTER TABLE oncall_shift DROP COLUMN IF EXISTS remind_next_time, DROP COLUMN IF EXISTS remind_attempts;
ALTER TABLE ticket_order DROP COLUMN IF EXISTS sla_error, DROP COLUMN IF EXISTS sla_next_time, DROP COLUMN IF EXISTS sla_attempts;
