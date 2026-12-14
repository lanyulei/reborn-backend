-- 0180 回退：尚未消费的增量快照一并删除（它们的含义依赖 mode 列）。
DELETE FROM cmdb_sync_push WHERE mode = 'merge';
ALTER TABLE cmdb_sync_push DROP CONSTRAINT IF EXISTS ck_cmdb_sync_push_mode;
ALTER TABLE cmdb_sync_push DROP COLUMN IF EXISTS mode;
