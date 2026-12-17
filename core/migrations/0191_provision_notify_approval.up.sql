-- 0191 资源编排的待审批通知：变更计划待审批、销毁许可待审批两个事件的预置模板。
-- 事件由 core 在建计划 / 申请许可的同一事务里写入，收件人是有审批权、且够档位改这个栈的人（不含申请人）。
-- 路由沿用 0189 的内置路由「资源编排通知」（event_pattern = provision.*），这里只补模板。
-- 幂等：已有同一事件的模板（管理员自建的）不覆盖。

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000191', 'default', 'provision.plan.pending_approval', '*', 'text',
 '{{if .Payload.destroy}}整栈销毁计划{{else}}变更计划{{end}}待审批：{{.Payload.stack_name}}',
 '资源栈 {{.Payload.stack_name}}{{if .Payload.env}}（{{.Payload.env}}）{{end}}{{if .Payload.production}}［生产环境］{{end}} 有一份{{if .Payload.destroy}}整栈销毁{{else}}变更{{end}}计划等待审批。
变更：新建 {{.Payload.creates}}，修改 {{.Payload.updates}}，替换 {{.Payload.replaces}}，销毁 {{.Payload.deletes}}{{if .Payload.elevated}}
这份计划需要两个人批准，其中至少一人有高级审批权限。{{end}}
计划在{{.Payload.expire_text}}后过期。
计划：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-000000000192', 'default', 'provision.permit.pending_approval', '*', 'text',
 '销毁许可待审批：{{.Payload.stack_name}}',
 '资源栈 {{.Payload.stack_name}}{{if .Payload.env}}（{{.Payload.env}}）{{end}}{{if .Payload.production}}［生产环境］{{end}} 有一份销毁许可等待审批：{{if .Payload.whole_stack}}整栈{{else}}点名 {{.Payload.targets}} 个资源{{end}}。
理由：{{.Payload.reason}}
备份说明：{{.Payload.backup_note}}{{if .Payload.elevated}}
生产环境的销毁许可需要两个人批准，其中至少一人有高级审批权限。{{end}}
许可：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- 配置版本 +1：通知管道据此刷新模板缓存。
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name = 'notify_template';
