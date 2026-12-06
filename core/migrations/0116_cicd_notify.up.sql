-- 0116 持续交付通知：内置路由与模板（只加数据，不改表结构）。
--
-- cicd 域发出三类事件：运行失败（收件人 = 触发人 + 提交人）、发布待审批、发布结束（收件人 = 发起人）。做法与 0103
-- 一致：渠道无法由迁移创建，只绑定迁移执行时 default 命名空间下已启用的邮件渠道；没有则路由的渠道为空（不投递），
-- 之后在「通知管理 → 规则」里为这条路由选择渠道即可。事件自带收件人；subscription=true 满足「邮件渠道须有收件策略」。
-- 幂等：同一事件已有模板 / 同 ID 路由已存在则不动。
INSERT INTO notify_route (id, biz_id, name, description, event_pattern, severity_min, priority, channel_ids, recipient_policy)
VALUES ('018f3e1a-0cb1-7000-8000-000000000010', 'default', '持续交付通知',
        '流水线运行失败、发布待审批与发布结束：发给触发人 / 提交人 / 发起人', 'cicd.*', 1, 5,
        ARRAY(SELECT id FROM notify_channel
              WHERE biz_id = 'default' AND type = 'email' AND enabled AND delete_time IS NULL ORDER BY create_time),
        '{"subscription": true}')
ON CONFLICT (id) DO NOTHING;

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000010', 'default', 'cicd.run.failed', '*', 'text',
 '流水线{{.Payload.status_text}}：{{.Payload.pipeline_name}} #{{.Payload.number}}',
 '流水线 {{.Payload.pipeline_name}} 的第 {{.Payload.number}} 次运行{{.Payload.status_text}}。
项目：{{.Payload.project_name}}　应用：{{.Payload.app_name}}
触发：{{.Payload.trigger_text}}　分支：{{.Payload.branch}}　提交：{{.Payload.commit}}
分类：{{.Payload.failure_text}}
原因：{{.Payload.error}}
耗时：{{.Payload.duration}}
详情：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-000000000011', 'default', 'cicd.release.pending_approval', '*', 'text',
 '{{.Payload.kind_text}}待审批：{{.Payload.app_name}} → {{.Payload.env_name}}',
 '{{.Payload.actor_name}} 发起了{{.Payload.kind_text}}：{{.Payload.app_name}} → {{.Payload.env_name}}（{{.Payload.version_name}}），等待审批。
镜像：{{.Payload.image}}
工单：{{.Payload.ticket_number}}
详情：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-000000000012', 'default', 'cicd.release.finished', '*', 'text',
 '{{.Payload.kind_text}}{{.Payload.status_text}}：{{.Payload.app_name}} → {{.Payload.env_name}}',
 '{{.Payload.kind_text}}{{.Payload.status_text}}：{{.Payload.app_name}} → {{.Payload.env_name}}（{{.Payload.version_name}}）。
镜像：{{.Payload.image}}
发起人：{{.Payload.actor_name}}
{{if .Payload.error}}原因：{{.Payload.error}}
{{end}}详情：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- 配置版本 +1：通知管道据此刷新路由与模板缓存。
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_route', 'notify_template');
