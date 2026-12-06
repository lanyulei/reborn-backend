-- 0119 回滚：去掉补齐的索引。
DROP INDEX IF EXISTS idx_agent_memory_dedup;
DROP INDEX IF EXISTS idx_agent_run_finished;
DROP INDEX IF EXISTS idx_agent_run_create_time;
