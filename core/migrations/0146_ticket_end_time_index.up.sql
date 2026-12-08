-- 0146 工单统计：按结束时间取数的索引（只加索引，不改表结构）。
--
-- 统计页的「每日结束数」改为按结束时间落在窗口内来数（此前只数窗口内提交的工单，窗口之前提交、
-- 窗口内才结束的被漏掉）。部分索引只收录已结束的工单。
--
-- 代码不依赖这条索引（没有时查询结果相同，只是慢）。
-- 建索引期间会短暂阻塞 ticket_order 的写入（非 CONCURRENTLY）：数据量很大的环境建议在低峰执行迁移。
-- 幂等：IF NOT EXISTS。

CREATE INDEX IF NOT EXISTS idx_ticket_order_end_time ON ticket_order (end_time) WHERE end_time IS NOT NULL;
