-- 0182 预置角色补上资源管理新增的两个读接口。
--
-- 0173 起资源管理有了环境字典（接口 cmdb.insight.list_envs，资源 / 模型 / 采集源页面进页面即调用），资源实例页
-- 的标签筛选也改成从接口取候选（cmdb.insight.list_tag_suggestions）。0143 预置的四个岗位角色是按当时的权限目录
-- 生成的，没有这两个码：持有这些角色的人打开资源页会撞到 403（环境下拉与标签候选取不到）。这里给 0143 以固定
-- 主键写入的那几行角色补上：
--   cmdb.insight.list_envs             角色仍持有资源实例 / 资源模型 / 资源同步任一页面时补
--   cmdb.insight.list_tag_suggestions  角色仍持有资源实例页面时补
-- 管理员已经从预置角色上收掉这些页面的，不补；管理员自建的角色一律不动。幂等：已有的行跳过。

CREATE TEMP TABLE builtin_preset_role_grant_0182 ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('builtin_viewer', 'api', 'cmdb.insight.list_envs'),
    ('builtin_viewer', 'api', 'cmdb.insight.list_tag_suggestions'),
    ('builtin_ops', 'api', 'cmdb.insight.list_envs'),
    ('builtin_ops', 'api', 'cmdb.insight.list_tag_suggestions'),
    ('builtin_developer', 'api', 'cmdb.insight.list_envs'),
    ('builtin_developer', 'api', 'cmdb.insight.list_tag_suggestions'),
    ('builtin_oncall', 'api', 'cmdb.insight.list_envs'),
    ('builtin_oncall', 'api', 'cmdb.insight.list_tag_suggestions')
) AS v(role_code, kind, code) ON v.role_code = r.code
WHERE r.id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND r.delete_time IS NULL
  AND EXISTS (
      SELECT 1 FROM system_grant g
      WHERE g.role_id = r.id AND g.resource_type = 'menu'
        AND g.resource_code = ANY (CASE v.code
            WHEN 'cmdb.insight.list_envs' THEN ARRAY['cmdb.ci', 'cmdb.model', 'cmdb.sync']
            ELSE ARRAY['cmdb.ci'] END)
  );

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM builtin_preset_role_grant_0182
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM builtin_preset_role_grant_0182 WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;
