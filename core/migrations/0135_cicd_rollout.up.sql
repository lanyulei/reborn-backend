-- 0135 持续交付 P3（灰度 / 蓝绿，Argo Rollouts）：预置「等待推进」的通知模板。进度快照列 cicd_release.rollout 已由 0134 建好。
-- 契约见 kit/cicdcontract/p3.go EventRolloutPaused。路由沿用 0116 的 cicd.* 路由。全部语句幂等。

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000050', 'default', 'cicd.rollout.paused', '*', 'text',
 '{{.Payload.strategy_text}}发布等待推进：{{.Payload.app_name}} → {{.Payload.env_name}}（新版本 {{.Payload.weight}}%）',
 '{{.Payload.kind_text}} {{.Payload.app_name}} → {{.Payload.env_name}}（{{.Payload.version_name}}）的{{.Payload.strategy_text}}发布已暂停，等待推进或中止。
目标：{{.Payload.target}}{{if .Payload.step_total}}（第 {{.Payload.step}}/{{.Payload.step_total}} 步）{{end}}
新版本比例：{{.Payload.weight}}%
镜像：{{.Payload.image}}
发起人：{{.Payload.actor_name}}
详情：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- 配置版本 +1：通知管道据此刷新路由与模板缓存。
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_template');
