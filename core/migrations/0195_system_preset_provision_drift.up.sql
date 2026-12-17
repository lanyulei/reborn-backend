-- 0195 资源编排二期（0194）的预置数据：
--   1. 预置角色补上带外变更的接口与页面元素：四个有「资源栈」页面的预置角色都补三个读接口（进栈详情即调用）；
--      builtin_ops 运维工程师另有「申请处理带外变更」「审批带外变更的处理」「取消属性豁免」三个元素
--      （审批人不得是申请人，由后端判定），以及云账号页的「审计日志接入进度」读接口。
--   2. 处理申请待审批通知的预置模板（路由沿用 0189 的内置路由 provision.*）。
-- 授权行由权限目录（core/internal/biz/system/catalog_provision.go）生成；守护测试 preset_roles_migration_test.go 核对。
-- 只包含功能授权，不动数据范围、用户绑定与管理员自建的角色。角色已被删除的跳过。幂等：已有的行跳过。

CREATE TEMP TABLE builtin_preset_role_grant_0195 ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('builtin_viewer', 'api', 'provision.drift.list'),
    ('builtin_viewer', 'api', 'provision.drift.list_resolutions'),
    ('builtin_viewer', 'api', 'provision.drift.list_waivers'),
    ('builtin_developer', 'api', 'provision.drift.list'),
    ('builtin_developer', 'api', 'provision.drift.list_resolutions'),
    ('builtin_developer', 'api', 'provision.drift.list_waivers'),
    ('builtin_oncall', 'api', 'provision.drift.list'),
    ('builtin_oncall', 'api', 'provision.drift.list_resolutions'),
    ('builtin_oncall', 'api', 'provision.drift.list_waivers'),
    ('builtin_ops', 'api', 'provision.drift.list'),
    ('builtin_ops', 'api', 'provision.drift.list_resolutions'),
    ('builtin_ops', 'api', 'provision.drift.list_waivers'),
    ('builtin_ops', 'api', 'provision.drift.audit_cursors'),
    ('builtin_ops', 'element', 'provision.stack.resolve_drift'),
    ('builtin_ops', 'api', 'provision.drift.resolve'),
    ('builtin_ops', 'api', 'provision.drift.cancel'),
    ('builtin_ops', 'element', 'provision.stack.review_drift'),
    ('builtin_ops', 'api', 'provision.drift.approve'),
    ('builtin_ops', 'api', 'provision.drift.reject'),
    ('builtin_ops', 'element', 'provision.stack.remove_waiver'),
    ('builtin_ops', 'api', 'provision.drift.remove_waiver')
) AS v(role_code, kind, code) ON v.role_code = r.code
WHERE r.id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND r.delete_time IS NULL;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM builtin_preset_role_grant_0195
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM builtin_preset_role_grant_0195 WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;

-- 待审批通知的预置模板。幂等：已有同一事件的模板不覆盖。
INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000195', 'default', 'provision.drift.pending_approval', '*', 'text',
 '带外变更处理待审批：{{.Payload.stack_name}}',
 '资源栈 {{.Payload.stack_name}}{{if .Payload.env}}（{{.Payload.env}}）{{end}}{{if .Payload.production}}［生产环境］{{end}} 有一份带外变更的处理申请等待审批：{{.Payload.kind_text}}，涉及 {{.Payload.items}} 项。
理由：{{.Payload.reason}}
资源栈：{{.Payload.url}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name = 'notify_template';
