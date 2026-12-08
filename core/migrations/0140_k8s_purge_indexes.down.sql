-- 0140 回滚：删掉两个清理用的部分索引。
DROP INDEX IF EXISTS idx_k8s_change_orphan;
DROP INDEX IF EXISTS idx_k8s_notify_outbox_done;
