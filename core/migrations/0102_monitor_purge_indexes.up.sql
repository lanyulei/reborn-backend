-- 0102 监控域查询索引补充（只加索引，不改表结构）。
--
-- 1) monitor_ci_index：引擎按 sync_time 增量拉取资源索引（WHERE sync_time > $1 ORDER BY sync_time LIMIT …），
--    此前只有 source_update_time 上的索引，每一轮都是整表排序。
-- 2) monitor_alert_cmd：清理过期告警时按 alert_id 级联删除它的手动指令；现有索引只覆盖待执行的行
--    （uk_monitor_alert_cmd_pending 是 status = 1 的部分索引），已完成的指令只能顺序扫描。
--
-- 大表上建索引期间会短暂阻塞对应表的写入（非 CONCURRENTLY）：数据量很大的环境建议在低峰执行迁移。
-- 幂等：IF NOT EXISTS。

CREATE INDEX IF NOT EXISTS idx_monitor_ci_index_sync_time ON monitor_ci_index (sync_time);
CREATE INDEX IF NOT EXISTS idx_monitor_alert_cmd_alert ON monitor_alert_cmd (alert_id);
