-- 0119 智能体域索引补齐：
--   1) agent_run 不带筛选的列表按创建时间倒序，以及清理循环按结束时间扫描，此前都没有可用索引；
--   2) agent_memory 写入前的同作用域同内容查重（md5 表达式索引，只覆盖仍生效的行）。
CREATE INDEX IF NOT EXISTS idx_agent_run_create_time ON agent_run (create_time DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_agent_run_finished ON agent_run (finish_time) WHERE finish_time IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_agent_memory_dedup ON agent_memory (scope, scope_key, md5(content))
    WHERE delete_time IS NULL AND status IN ('pending', 'active');
