-- 0138 补齐流程作业的死信索引（只加索引，不改表结构）。
--
-- idx_workflow_job_dead 由 0060 定义（死信数量指标：count(*) WHERE status = 4），但有的库迁移版本已越过 0060
-- 却没有这条索引（库在 0060 定稿前执行过它的早期版本）。这里按 0060 的原定义补齐，已有的库不受影响。
--
-- 代码不依赖这条索引（没有时查询结果相同，只是慢）。
-- 建索引期间会短暂阻塞 workflow_job 的写入（非 CONCURRENTLY）：部分索引只收录死信行，数据量很小。
-- 幂等：IF NOT EXISTS。

CREATE INDEX IF NOT EXISTS idx_workflow_job_dead ON workflow_job (update_time) WHERE status = 4;
