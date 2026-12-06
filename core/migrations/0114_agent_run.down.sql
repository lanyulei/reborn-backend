-- 0114 回滚：删运行队列、触发器、Agent 定义；用量表 scope 收回只允许 complete（先删 agent 的行）。
DROP TABLE IF EXISTS agent_run;
DROP TABLE IF EXISTS agent_trigger;
DROP TABLE IF EXISTS agent_definition;
DELETE FROM assistant_usage WHERE scope = 'agent';
ALTER TABLE assistant_usage DROP CONSTRAINT IF EXISTS ck_assistant_usage_scope;
ALTER TABLE assistant_usage ADD CONSTRAINT ck_assistant_usage_scope CHECK (scope IN ('complete'));
