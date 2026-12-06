-- 0124 智能体自主闭环：低风险写操作自动放行、结论核验结果、运行通知、告警 / 工单触发。
--
-- 1) assistant_tool_call.auto_approved：自主运行里按 Agent 定义的自动放行清单直接执行、没有经过人裁决的写操作（审计留痕）。
-- 2) agent_definition.auto_tools：自动放行的写工具名。只能从契约点名的追加性操作里选（kit/aicontract.AutoApprovable：认领 / 转交 /
--    备注告警、故障备注与处置提议、建工单与评论、新建知识文档、重放死信），且必须在该 Agent 的工具白名单内；空 = 全部写操作等人。
--    notify_user_ids / notify_events：运行通知的收件人与要通知的状态（waiting 待裁决 / failed 失败 / succeeded 成功）。
-- 3) agent_run.verify_status / verify_issues：结论落地前的核验结果（verified 全部有出处 / unverified 有对不上的陈述 / skipped 核验没做成；
--    空 = 没有核验）。notified_status / notify_attempts / notify_after：core 的 agent-notify 循环按「状态变了且还没通知过」领取。
-- 4) 触发器新增 alert（告警触发）与 ticket（工单创建）两种：都是「按游标读事件流」，cursor_time / cursor_id 是读到的位置
--    （首次启用从当前时刻开始，不回放历史）。运行的 kind 同步放开。
-- 5) 内置通知路由与模板（agent.run.*）：做法与 0116 一致，只绑定迁移执行时已启用的邮件渠道。

ALTER TABLE assistant_tool_call ADD COLUMN auto_approved boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN assistant_tool_call.auto_approved IS '自主运行里按自动放行清单直接执行的写操作（未经人裁决）';

ALTER TABLE agent_definition
    ADD COLUMN auto_tools      jsonb NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN notify_user_ids jsonb NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN notify_events   jsonb NOT NULL DEFAULT '["waiting", "failed"]'::jsonb,
    ADD CONSTRAINT ck_agent_definition_auto_tools CHECK (jsonb_typeof(auto_tools) = 'array'),
    ADD CONSTRAINT ck_agent_definition_notify_users CHECK (jsonb_typeof(notify_user_ids) = 'array'),
    ADD CONSTRAINT ck_agent_definition_notify_events CHECK (jsonb_typeof(notify_events) = 'array');
COMMENT ON COLUMN agent_definition.auto_tools IS '自动放行的写工具名（须在工具白名单内、且契约认定可自动放行）；空 = 全部写操作等人裁决';
COMMENT ON COLUMN agent_definition.notify_user_ids IS '运行通知的收件人（用户 ID，至多 20 个）；手动发起的运行另通知发起人';
COMMENT ON COLUMN agent_definition.notify_events IS '要通知的运行状态：waiting 待裁决 / failed 失败 / succeeded 成功';

ALTER TABLE agent_run
    ADD COLUMN verify_status   varchar(16) NOT NULL DEFAULT '',
    ADD COLUMN verify_issues   jsonb       NULL,
    ADD COLUMN notified_status varchar(16) NOT NULL DEFAULT '',
    ADD COLUMN notify_attempts integer     NOT NULL DEFAULT 0,
    ADD COLUMN notify_after    timestamptz NULL,
    ADD CONSTRAINT ck_agent_run_verify CHECK (verify_status IN ('', 'verified', 'unverified', 'skipped'));
COMMENT ON COLUMN agent_run.verify_status IS '结论核验：verified 全部有出处 / unverified 有找不到出处的陈述 / skipped 核验没做成；空 = 没有核验';
COMMENT ON COLUMN agent_run.verify_issues IS '核验时找不到出处的陈述（jsonb 字符串数组）';
COMMENT ON COLUMN agent_run.notified_status IS '已发过通知的状态：与 status 不同且 status 属于 waiting / succeeded / failed 时待通知';
COMMENT ON COLUMN agent_run.notify_attempts IS '当前状态的通知已失败次数（达到上限放弃）';
COMMENT ON COLUMN agent_run.notify_after IS '通知失败后的退避：此前不再领取';
-- 存量运行不补发通知。
UPDATE agent_run SET notified_status = status;
CREATE INDEX idx_agent_run_notify ON agent_run (update_time) WHERE status IN ('waiting', 'succeeded', 'failed') AND notified_status <> status;

ALTER TABLE agent_run DROP CONSTRAINT ck_agent_run_kind;
ALTER TABLE agent_run ADD CONSTRAINT ck_agent_run_kind CHECK (kind IN ('manual', 'schedule', 'incident', 'alert', 'ticket'));
ALTER TABLE agent_trigger DROP CONSTRAINT ck_agent_trigger_kind;
ALTER TABLE agent_trigger ADD CONSTRAINT ck_agent_trigger_kind CHECK (kind IN ('manual', 'schedule', 'incident', 'alert', 'ticket'));
ALTER TABLE agent_trigger
    ADD COLUMN cursor_time timestamptz NULL,
    ADD COLUMN cursor_id   uuid        NULL;
COMMENT ON COLUMN agent_trigger.kind IS '触发方式：manual 手动 / schedule 定时 / incident 故障开启 / alert 告警触发 / ticket 工单创建';
COMMENT ON COLUMN agent_trigger.cursor_time IS '事件流触发器（alert / ticket）读到的位置：事件时间；NULL = 还没读过（首次从当前时刻开始）';
COMMENT ON COLUMN agent_trigger.cursor_id IS '事件流触发器读到的位置：同一时刻内的事件 ID';
CREATE INDEX idx_agent_trigger_feed ON agent_trigger (kind, id) WHERE enabled AND kind IN ('alert', 'ticket');
-- 工单触发器按 (提单时间, ID) 键集翻页读新工单：此前工单表没有单独按提单时间的索引。
CREATE INDEX idx_ticket_order_create ON ticket_order (create_time, id);

-- 内置通知路由与模板。事件自带收件人（Agent 定义的通知对象 + 手动发起人）；subscription=true 满足「邮件渠道须有收件策略」。
INSERT INTO notify_route (id, biz_id, name, description, event_pattern, severity_min, priority, channel_ids, recipient_policy)
VALUES ('018f3e1a-0cb1-7000-8000-000000000020', 'default', '智能体运行通知',
        '智能体运行有写操作待裁决、运行失败或成功：发给 Agent 定义里的通知对象与手动发起人', 'agent.run.*', 1, 5,
        ARRAY(SELECT id FROM notify_channel
              WHERE biz_id = 'default' AND type = 'email' AND enabled AND delete_time IS NULL ORDER BY create_time),
        '{"subscription": true}')
ON CONFLICT (id) DO NOTHING;

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000020', 'default', 'agent.run.waiting', '*', 'text',
 '智能体待裁决：{{.Payload.agent_title}}',
 '智能体 {{.Payload.agent_title}}（{{.Payload.agent_name}}）的一次运行有写操作等待裁决。
触发：{{.Payload.trigger_text}}
操作：{{.Payload.pending_title}}
{{if .Payload.pending_intent}}说明：{{.Payload.pending_intent}}
{{end}}详情：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-000000000021', 'default', 'agent.run.failed', '*', 'text',
 '智能体运行失败：{{.Payload.agent_title}}',
 '智能体 {{.Payload.agent_title}}（{{.Payload.agent_name}}）的一次运行失败。
触发：{{.Payload.trigger_text}}
原因：{{.Payload.error}}
详情：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-000000000022', 'default', 'agent.run.succeeded', '*', 'text',
 '智能体运行完成：{{.Payload.agent_title}}',
 '智能体 {{.Payload.agent_title}}（{{.Payload.agent_name}}）的一次运行已完成。
触发：{{.Payload.trigger_text}}
{{if .Payload.verify_text}}核验：{{.Payload.verify_text}}
{{end}}结论：
{{.Payload.result}}
详情：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_route', 'notify_template');
