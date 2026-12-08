-- 容器平台：清理路径用的两个部分索引（都只覆盖很少的行，写入代价可忽略）。

-- 发件箱已派发 / 已丢弃行的保留期清理（数据面维护任务按 done_time 分批删除）。
CREATE INDEX IF NOT EXISTS idx_k8s_notify_outbox_done ON k8s_notify_outbox (done_time) WHERE status IN (2, 3);
-- 孤儿变更单清扫（core 的 k8s-change 循环：待审批且没挂上工单、超过宽限期的行）；此前每轮全表扫描。
CREATE INDEX IF NOT EXISTS idx_k8s_change_orphan ON k8s_change (create_time) WHERE status = 1 AND ticket_id IS NULL;
