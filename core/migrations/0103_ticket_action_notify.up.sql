-- 0103 工单「流程通过后的自动动作」失败通知：内置路由与模板（只加数据，不改表结构）。
--
-- 自动动作（如审批通过后自动绑定角色）最终失败时，此前只在工单上写一条系统评论、详情页标出状态——没人打开
-- 工单就没人知道审批通过的事其实没做成。现在工单域发出事件 ticket.action.failed（收件人 = 提单人 + 模板
-- 配置的处理部门负责人），这里预置它的路由与模板。做法与 0064 的 SLA 通知一致：
-- 渠道无法由迁移创建，只绑定迁移执行时 default 命名空间下已启用的邮件渠道；没有则路由的渠道为空（不投递），
-- 之后在「通知管理 → 规则」里为这条路由选择渠道即可。事件自带收件人；subscription=true 满足「邮件渠道须有
-- 收件策略」的校验。幂等：同一事件已有模板 / 同 ID 路由已存在则不动。
INSERT INTO notify_route (id, biz_id, name, description, event_pattern, severity_min, priority, channel_ids, recipient_policy)
VALUES ('018f3e1a-0cb1-7000-8000-000000000003', 'default', '工单自动动作通知',
        '审批通过后的自动动作没有完成：发给提单人与模板配置的处理部门负责人', 'ticket.action.*', 1, 5,
        ARRAY(SELECT id FROM notify_channel
              WHERE biz_id = 'default' AND type = 'email' AND enabled AND delete_time IS NULL ORDER BY create_time),
        '{"subscription": true}')
ON CONFLICT (id) DO NOTHING;

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000002', 'default', 'ticket.action.failed', '*', 'text',
 '工单自动操作未完成：{{.Title}}',
 '工单审批已通过，但通过后的自动操作没有完成，请手动处理。
工单号：{{.Payload.number}}
标题：{{.Payload.title}}
动作：{{.Payload.kind}}
原因：{{.Payload.message}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- 配置版本 +1：通知管道据此刷新路由与模板缓存。
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_route', 'notify_template');
