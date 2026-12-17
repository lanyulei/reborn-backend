-- 0196 集群列表操作列的「测试连接」（校验已保存集群的连通性）：新接口权限码发给持有「接入集群 /
-- 编辑集群」页面元素的预置角色 builtin_ops（运维工程师）。权限码在 proto 上声明
-- （k8s.cluster.check_cluster），目录条目挂在 k8s.cluster.create / k8s.cluster.edit 两个元素下；
-- 本迁移只补存量角色的授权行。只包含功能授权，不动数据范围、用户绑定与管理员自建的角色。
-- 角色已被删除的跳过。幂等：已有的行跳过。

CREATE TEMP TABLE builtin_preset_role_grant_0196 ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('builtin_ops', 'api', 'k8s.cluster.check_cluster')
) AS v(role_code, kind, code) ON v.role_code = r.code
WHERE r.id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7671']::uuid[])
  AND r.delete_time IS NULL;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM builtin_preset_role_grant_0196
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM builtin_preset_role_grant_0196 WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;
