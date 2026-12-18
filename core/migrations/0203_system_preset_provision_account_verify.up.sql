-- 0203 预置角色补上资源编排云账号的「测试连接」：执行引擎用云账号的两组凭据各向云厂商查一次「当前身份」，
-- 保存云账号后与点「测试连接」时调用。只给已经能新建、编辑云账号的 builtin_ops 运维工程师；其它角色由管理员按需授权。
-- 行由权限目录（core/internal/biz/system/catalog_provision.go）对应；守护测试 preset_roles_migration_test.go 核对。
-- 只包含功能授权，不动数据范围、用户绑定与管理员自建的角色。角色已被删除的跳过。幂等：已有的行跳过。

CREATE TEMP TABLE builtin_preset_role_grant_0203 ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('builtin_ops', 'element', 'provision.account.verify'),
    ('builtin_ops', 'api', 'provision.account.verify')
) AS v(role_code, kind, code) ON v.role_code = r.code
WHERE r.id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND r.delete_time IS NULL;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM builtin_preset_role_grant_0203
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM builtin_preset_role_grant_0203 WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;
