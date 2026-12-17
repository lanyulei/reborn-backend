-- 0193 预置角色补上资源编排「恢复到旧的状态版本」（0192）的接口与页面元素：
--   四个有「资源栈」页面的预置角色都补「查询状态版本恢复申请」（进栈详情即调用的读接口）；
--   builtin_ops 运维工程师另有「申请恢复状态版本」「审批状态版本恢复」两个元素（审批人不得是申请人，由后端判定）。
-- 行由权限目录（core/internal/biz/system/catalog_provision.go）生成；守护测试 preset_roles_migration_test.go 核对。
-- 只包含功能授权，不动数据范围、用户绑定与管理员自建的角色。角色已被删除的跳过。幂等：已有的行跳过。

CREATE TEMP TABLE builtin_preset_role_grant_0193 ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('builtin_viewer', 'api', 'provision.stack.list_state_restores'),
    ('builtin_developer', 'api', 'provision.stack.list_state_restores'),
    ('builtin_oncall', 'api', 'provision.stack.list_state_restores'),
    ('builtin_ops', 'api', 'provision.stack.list_state_restores'),
    ('builtin_ops', 'element', 'provision.stack.restore_state'),
    ('builtin_ops', 'api', 'provision.stack.request_state_restore'),
    ('builtin_ops', 'element', 'provision.stack.review_state_restore'),
    ('builtin_ops', 'api', 'provision.stack.approve_state_restore'),
    ('builtin_ops', 'api', 'provision.stack.reject_state_restore')
) AS v(role_code, kind, code) ON v.role_code = r.code
WHERE r.id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND r.delete_time IS NULL;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM builtin_preset_role_grant_0193
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM builtin_preset_role_grant_0193 WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;
