-- 0165 回滚：删按天入库记录与账期锁定的三张表、补缺任务与新接口的授权。锁定状态与归属快照随表删除
-- （已锁定的月份此后会随规则变化重算）。
DELETE FROM system_grant WHERE resource_code IN ('cost.resource.export', 'cost.report.export_resources',
    'cost.allocation.list_periods', 'cost.allocation.lock', 'cost.allocation.lock_period',
    'cost.allocation.unlock', 'cost.allocation.unlock_period');
DELETE FROM system_permission WHERE operation IN ('cost.report.export_resources', 'cost.allocation.list_periods',
    'cost.allocation.lock_period', 'cost.allocation.unlock_period');

DROP TABLE IF EXISTS cost_period_alloc;
DROP TABLE IF EXISTS cost_period_lock;

DROP INDEX IF EXISTS idx_cost_sync_task_day;
DELETE FROM cost_sync_task WHERE reason = 5;
ALTER TABLE cost_sync_task DROP CONSTRAINT ck_cost_sync_task_reason;
ALTER TABLE cost_sync_task ADD CONSTRAINT ck_cost_sync_task_reason CHECK (reason IN (1, 2, 3, 4));
COMMENT ON COLUMN cost_sync_task.reason IS '来由：1 例行 / 2 月结重拉 / 3 首次回填 / 4 手动重拉';

DROP TABLE IF EXISTS cost_day_state;
