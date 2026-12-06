-- 持续交付 P3：发布后自动回滚的处理标记与通知模板。

-- 处理说明：非空 = 这次发布的自动回滚已处理过（已发起 / 被拒绝 / 条件不允许而跳过），后台循环不再尝试。
ALTER TABLE cicd_release ADD COLUMN IF NOT EXISTS auto_rollback_note varchar(512) NULL;
COMMENT ON COLUMN cicd_release.auto_rollback_note IS '自动回滚的处理说明（已发起 / 为什么没有回滚）；NULL = 未处理过';
-- 后台循环按结束时间回看最近失败的发布（status = 5）。
CREATE INDEX IF NOT EXISTS idx_cicd_release_failed_finish ON cicd_release (finish_time) WHERE status = 5;

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000070', 'default', 'cicd.release.auto_rollback', '*', 'text',
 '{{if .Payload.started}}已自动回滚{{else}}自动回滚未执行{{end}}：{{.Payload.app_name}} → {{.Payload.env_name}}（{{.Payload.version_name}}）',
 '{{.Payload.actor_name}} 发布的 {{.Payload.app_name}} → {{.Payload.env_name}}（{{.Payload.version_name}}）触发了自动回滚。
原因：{{.Payload.reason}}
结果：{{.Payload.result}}
{{if .Payload.started}}回滚发布：{{.Payload.rollback_version_name}}（{{.Payload.rollback_status_text}}）{{.Payload.rollback_url}}
{{end}}原发布：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- 配置版本 +1：通知管道据此刷新路由与模板缓存。
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_template');
