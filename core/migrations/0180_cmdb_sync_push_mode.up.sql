-- 0180 推送快照的模式：full（全量，缺省，与以前相同）/ merge（增量合并：只更新列出的资源，不做消失判定；多份累积、
-- 按接收顺序合并进下一次同步）。增量模式给主机上各自上报事实的脚本用（内置脚本 builtin_cmdb_report_host）。
ALTER TABLE cmdb_sync_push ADD COLUMN IF NOT EXISTS mode varchar(8) NOT NULL DEFAULT 'full';
ALTER TABLE cmdb_sync_push DROP CONSTRAINT IF EXISTS ck_cmdb_sync_push_mode;
ALTER TABLE cmdb_sync_push ADD CONSTRAINT ck_cmdb_sync_push_mode CHECK (mode IN ('full', 'merge'));
COMMENT ON COLUMN cmdb_sync_push.mode IS 'full = 全量快照（没推的资源按消失处理）；merge = 增量合并（只更新列出的资源）';
