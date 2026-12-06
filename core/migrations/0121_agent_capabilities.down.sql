-- 0121 回滚：去掉轮次表与各新增列（向量列若存在一并去掉）。
DROP TABLE IF EXISTS assistant_turn;
ALTER TABLE assistant_conversation DROP COLUMN IF EXISTS plan;
ALTER TABLE assistant_tool_call DROP COLUMN IF EXISTS intent, DROP COLUMN IF EXISTS output_full;
ALTER TABLE agent_skill
    DROP CONSTRAINT IF EXISTS ck_agent_skill_modules,
    DROP CONSTRAINT IF EXISTS ck_agent_skill_source,
    DROP COLUMN IF EXISTS output_schema, DROP COLUMN IF EXISTS modules, DROP COLUMN IF EXISTS source, DROP COLUMN IF EXISTS origin_run_id;
ALTER TABLE agent_run DROP COLUMN IF EXISTS result_json;
DROP INDEX IF EXISTS idx_agent_memory_embedding;
ALTER TABLE agent_memory DROP COLUMN IF EXISTS embedding, DROP COLUMN IF EXISTS hit_count, DROP COLUMN IF EXISTS last_hit_time;
