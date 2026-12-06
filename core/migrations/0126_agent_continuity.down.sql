-- 0126 回退。接力 / 跟进产生的运行与接力触发器先删掉（旧约束不认这些 kind）。
ALTER TABLE assistant_turn DROP COLUMN strong_steps, DROP COLUMN fallback_steps, DROP COLUMN guard_blocks, DROP COLUMN auto_approved, DROP COLUMN verify_status;
ALTER TABLE agent_definition
    DROP CONSTRAINT ck_agent_definition_followups, DROP CONSTRAINT ck_agent_definition_strong,
    DROP COLUMN max_followups, DROP COLUMN post_result, DROP COLUMN strong_steps;
DROP INDEX IF EXISTS idx_agent_trigger_feed;
DELETE FROM agent_trigger WHERE kind = 'agent';
ALTER TABLE agent_trigger DROP CONSTRAINT ck_agent_trigger_kind;
ALTER TABLE agent_trigger ADD CONSTRAINT ck_agent_trigger_kind CHECK (kind IN ('manual', 'schedule', 'incident', 'alert', 'ticket'));
COMMENT ON COLUMN agent_trigger.kind IS '触发方式：manual 手动 / schedule 定时 / incident 故障开启 / alert 告警触发 / ticket 工单创建';
CREATE INDEX idx_agent_trigger_feed ON agent_trigger (kind, id) WHERE enabled AND kind IN ('alert', 'ticket');
DELETE FROM agent_run WHERE kind IN ('agent', 'followup');
ALTER TABLE agent_run DROP CONSTRAINT ck_agent_run_kind;
ALTER TABLE agent_run ADD CONSTRAINT ck_agent_run_kind CHECK (kind IN ('manual', 'schedule', 'incident', 'alert', 'ticket'));
DROP INDEX IF EXISTS idx_agent_run_anchor_post;
ALTER TABLE agent_run DROP COLUMN root_run_id, DROP COLUMN followup_seq, DROP COLUMN chain_depth, DROP COLUMN source_run_id, DROP COLUMN input_tainted, DROP COLUMN anchor_posted;
DROP TABLE agent_followup;
