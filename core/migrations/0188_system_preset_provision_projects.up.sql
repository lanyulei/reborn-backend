-- 0188 预置角色补上资源编排新增的读接口：查询可归属的交付项目（资源栈归属交付项目后，新建 / 编辑资源栈的
-- 表单一打开就要拉这个下拉）。它属于「资源栈」页面进页面即调用的读接口，四个预置角色里有这个页面的都要有。
-- 行由权限目录（core/internal/biz/system/catalog_provision.go）生成；守护测试 preset_roles_migration_test.go 核对。
-- 只包含功能授权，不动数据范围、用户绑定与管理员自建的角色。角色已被删除的跳过。幂等：已有的行跳过。

CREATE TEMP TABLE builtin_preset_role_grant_0188 ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('builtin_viewer', 'api', 'provision.stack.list_projects'),
    ('builtin_developer', 'api', 'provision.stack.list_projects'),
    ('builtin_oncall', 'api', 'provision.stack.list_projects'),
    ('builtin_ops', 'api', 'provision.stack.list_projects')
) AS v(role_code, kind, code) ON v.role_code = r.code
WHERE r.id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND r.delete_time IS NULL;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM builtin_preset_role_grant_0188
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM builtin_preset_role_grant_0188 WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;
