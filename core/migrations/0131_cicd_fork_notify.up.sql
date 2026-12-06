-- 0131 持续交付 P2（治理）：派生合并请求待放行的通知模板（只加数据，不改表结构）。
-- 路由沿用 0116 的 cicd.* 内置路由；事件自带收件人（应用负责人）。幂等：同一事件已有模板则不动。
INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000013', 'default', 'cicd.fork.pending', '*', 'text',
 '派生合并请求待放行：{{.Payload.app_name}} !{{.Payload.mr_iid}}',
 '{{.Payload.author}} 从派生仓库向 {{.Payload.app_name}} 发起了合并请求 !{{.Payload.mr_iid}}：{{.Payload.mr_title}}
分支：{{.Payload.source_branch}} → {{.Payload.target_branch}}
来自派生仓库的合并请求缺省不触发流水线，请确认代码后放行或拒绝。
处理：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_template');
