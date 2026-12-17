-- 0189 资源编排通知：内置路由与模板（只加数据，不改表结构）。
--
-- provision 域发出四类事件，收件人都由事件自带（申请人 / 运行发起人 + 栈负责人）：
--   provision.plan.voided         变更计划被系统作废或过期（执行前核对不一致、状态在计划之后变过、引用过期、冷静期内
--                                 打开了禁止销毁、超过有效期），要重新计划
--   provision.run.failed          运行失败（计划 / 执行 / 核对 / 状态同步）；执行类可能已完成一部分
--   provision.stack.needs_check   栈进入「需要核对」：执行结果未知（节点失联）或恢复纪元变化，围栏期内只能只读核对
--   provision.stack.drifted       栈进入「漂移待处理」：云上实际与记录的状态不一致，栈已锁定
-- 做法与 0116 一致：渠道无法由迁移创建，只绑定迁移执行时 default 命名空间下已启用的邮件渠道；没有则路由的渠道为空
-- （不投递），之后在「通知管理 → 规则」里为这条路由选择渠道即可。subscription=true 满足「邮件渠道须有收件策略」。
-- 幂等：同一事件已有模板 / 同 ID 路由已存在则不动。
INSERT INTO notify_route (id, biz_id, name, description, event_pattern, severity_min, priority, channel_ids, recipient_policy)
VALUES ('018f3e1a-0cb1-7000-8000-000000000189', 'default', '资源编排通知',
        '变更计划作废、运行失败、资源栈需要核对或出现漂移：发给申请人 / 发起人与栈负责人', 'provision.*', 1, 5,
        ARRAY(SELECT id FROM notify_channel
              WHERE biz_id = 'default' AND type = 'email' AND enabled AND delete_time IS NULL ORDER BY create_time),
        '{"subscription": true}')
ON CONFLICT (id) DO NOTHING;

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000189', 'default', 'provision.plan.voided', '*', 'text',
 '变更计划{{.Payload.status_text}}：{{.Payload.stack_name}}',
 '资源栈 {{.Payload.stack_name}}{{if .Payload.env}}（{{.Payload.env}}）{{end}} 的{{if .Payload.destroy}}整栈销毁{{else}}变更{{end}}计划{{.Payload.status_text}}，需要重新生成计划并审批。
原因：{{.Payload.reason}}
计划：{{.Payload.url}}
资源栈：{{.Payload.stack_url}}'),
('018f3e1a-0cb3-7000-8000-00000000018a', 'default', 'provision.run.failed', '*', 'text',
 '{{.Payload.kind_text}}失败：{{.Payload.stack_name}}',
 '资源栈 {{.Payload.stack_name}}{{if .Payload.env}}（{{.Payload.env}}）{{end}} 的{{.Payload.kind_text}}失败{{if .Payload.applied}}，已经改动了一部分资源，栈现在是「部分完成」，请查看失败原因后重新生成计划{{end}}。
原因：{{.Payload.error}}
运行：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-00000000018b', 'default', 'provision.stack.needs_check', '*', 'text',
 '资源栈需要核对：{{.Payload.stack_name}}',
 '资源栈 {{.Payload.stack_name}}{{if .Payload.env}}（{{.Payload.env}}）{{end}} 进入「需要核对」：{{.Payload.reason}}
{{if .Payload.fence_wait}}失联的执行节点可能还在改动云上资源，{{.Payload.fence_wait}}之内只能做只读核对。
{{end}}平台不会自动重跑执行。请先做一次只读核对，再决定下一步。
资源栈：{{.Payload.url}}'),
('018f3e1a-0cb3-7000-8000-00000000018c', 'default', 'provision.stack.drifted', '*', 'text',
 '资源栈出现漂移：{{.Payload.stack_name}}',
 '资源栈 {{.Payload.stack_name}}{{if .Payload.env}}（{{.Payload.env}}）{{end}} 的云上实际与记录的状态不一致，栈已锁定，不能执行变更。
来源：{{.Payload.reason}}
处理：到栈详情查看差异，再次核对（差异消失即解锁），或「状态跟随实际」。
资源栈：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- 配置版本 +1：通知管道据此刷新路由与模板缓存。
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_route', 'notify_template');
