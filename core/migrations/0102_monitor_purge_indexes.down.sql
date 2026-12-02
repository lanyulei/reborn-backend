-- 0102 回滚：去掉本迁移补的索引。

DROP INDEX IF EXISTS idx_monitor_alert_cmd_alert;
DROP INDEX IF EXISTS idx_monitor_ci_index_sync_time;
