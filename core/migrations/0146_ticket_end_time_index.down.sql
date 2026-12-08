-- 0146 回滚：去掉按结束时间取数的索引。

DROP INDEX IF EXISTS idx_ticket_order_end_time;
