-- 0139 持续交付域查询索引补充（只加索引，不改表结构）。
--
-- 1) cicd_run_job：总览的两条统计（近 1 小时排队等待按 start_time、近 24 小时结束作业按 finish_time 且 status >= 5）
--    此前没有可用索引，每次打开总览都全表扫两遍。
-- 2) cicd_run：保留期清理逐项目取「已结束且 finish_time 早于保留期」的运行；建单 / 准入在项目行锁内数项目的活跃运行。
--    前者此前只能读出全部已结束运行再过滤，后者要读该项目的全部历史运行。
--
-- 代码不依赖这些索引（没有时查询结果相同，只是慢）。
-- 大表上建索引期间会短暂阻塞对应表的写入（非 CONCURRENTLY）：数据量很大的环境建议在低峰执行迁移。
-- 幂等：IF NOT EXISTS。

CREATE INDEX IF NOT EXISTS idx_cicd_run_job_started ON cicd_run_job (start_time);
CREATE INDEX IF NOT EXISTS idx_cicd_run_job_finished ON cicd_run_job (finish_time) WHERE status >= 5;
CREATE INDEX IF NOT EXISTS idx_cicd_run_project_finished ON cicd_run (project_id, finish_time) WHERE status >= 4;
CREATE INDEX IF NOT EXISTS idx_cicd_run_project_active ON cicd_run (project_id) WHERE status IN (1, 2, 3);
