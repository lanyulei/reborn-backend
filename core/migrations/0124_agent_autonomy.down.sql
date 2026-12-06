-- 0124 回退。alert / ticket 触发器与它们产生的运行先删掉（旧约束不认这两种 kind）。
DELETE FROM notify_template WHERE id IN ('018f3e1a-0cb3-7000-8000-000000000020', '018f3e1a-0cb3-7000-8000-000000000021', '018f3e1a-0cb3-7000-8000-000000000022');
DELETE FROM notify_route WHERE id = '018f3e1a-0cb1-7000-8000-000000000020';
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_route', 'notify_template');

DROP INDEX IF EXISTS idx_ticket_order_create;
DROP INDEX IF EXISTS idx_agent_trigger_feed;
DELETE FROM agent_run WHERE kind IN ('alert', 'ticket');
DELETE FROM agent_trigger WHERE kind IN ('alert', 'ticket');
ALTER TABLE agent_trigger DROP COLUMN cursor_time, DROP COLUMN cursor_id;
ALTER TABLE agent_trigger DROP CONSTRAINT ck_agent_trigger_kind;
ALTER TABLE agent_trigger ADD CONSTRAINT ck_agent_trigger_kind CHECK (kind IN ('manual', 'schedule', 'incident'));
COMMENT ON COLUMN agent_trigger.kind IS '触发方式：manual 手动 / schedule 定时 / incident 故障开启';
ALTER TABLE agent_run DROP CONSTRAINT ck_agent_run_kind;
ALTER TABLE agent_run ADD CONSTRAINT ck_agent_run_kind CHECK (kind IN ('manual', 'schedule', 'incident'));

DROP INDEX IF EXISTS idx_agent_run_notify;
ALTER TABLE agent_run
    DROP CONSTRAINT ck_agent_run_verify,
    DROP COLUMN verify_status, DROP COLUMN verify_issues, DROP COLUMN notified_status, DROP COLUMN notify_attempts, DROP COLUMN notify_after;
ALTER TABLE agent_definition
    DROP CONSTRAINT ck_agent_definition_auto_tools, DROP CONSTRAINT ck_agent_definition_notify_users, DROP CONSTRAINT ck_agent_definition_notify_events,
    DROP COLUMN auto_tools, DROP COLUMN notify_user_ids, DROP COLUMN notify_events;
ALTER TABLE assistant_tool_call DROP COLUMN auto_approved;
