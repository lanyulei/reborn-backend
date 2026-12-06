-- 0129 持续交付 P2（发布编排）：job 域触发来源放开 5=持续交付（主机部署 / platform/job），并预置分批等待、发布单的通知模板。
-- 契约见 kit/jobcontract TriggerCICD 与 kit/cicdcontract/p2.go Event*。全部语句幂等。

ALTER TABLE job_execution DROP CONSTRAINT IF EXISTS ck_job_execution_trigger;
ALTER TABLE job_execution ADD CONSTRAINT ck_job_execution_trigger CHECK (trigger BETWEEN 1 AND 5);
COMMENT ON COLUMN job_execution.trigger IS '触发来源：1=手动 2=定时作业 3=开放接口（流程节点等） 4=告警自愈 5=持续交付（主机部署 / platform/job）';

-- 通知模板：分批发布等待确认、发布单待审批、发布单结束。路由沿用 0116 的 cicd.* 路由。
INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000030', 'default', 'cicd.batch.waiting', '*', 'text',
 '分批发布等待确认：{{.Payload.app_name}} → {{.Payload.env_name}}（第 {{.Payload.batch}}/{{.Payload.batch_total}} 批已完成）',
 '{{.Payload.kind_text}} {{.Payload.app_name}} → {{.Payload.env_name}}（{{.Payload.version_name}}）第 {{.Payload.batch}}/{{.Payload.batch_total}} 批已完成，等待确认后继续下一批。
镜像：{{.Payload.image}}
发起人：{{.Payload.actor_name}}
详情：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-000000000031', 'default', 'cicd.train.pending_approval', '*', 'text',
 '发布单待审批：{{.Payload.title}} → {{.Payload.env_name}}',
 '{{.Payload.actor_name}} 提交了发布单「{{.Payload.title}}」→ {{.Payload.env_name}}（{{.Payload.app_count}} 个应用），等待审批。
工单：{{.Payload.ticket_number}}
详情：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-000000000032', 'default', 'cicd.train.finished', '*', 'text',
 '发布单{{.Payload.status_text}}：{{.Payload.title}} → {{.Payload.env_name}}',
 '发布单「{{.Payload.title}}」→ {{.Payload.env_name}}（{{.Payload.app_count}} 个应用）{{.Payload.status_text}}。
发起人：{{.Payload.actor_name}}
{{if .Payload.error}}原因：{{.Payload.error}}
{{end}}详情：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- 配置版本 +1：通知管道据此刷新路由与模板缓存。
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_template');
