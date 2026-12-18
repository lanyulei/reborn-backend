-- 0202 预置角色补上资源编排三期（0200）的接口与页面元素：
--   四个有「资源栈」页面的预置角色都补进页面即调用的读接口：模板目录、变量的实时候选项、状态操作清单、栈迁移的列表与详情；
--   builtin_ops 运维工程师另有：导入存量资源、移出资源（不销毁）、导出资源栈、迁入状态文件、迁出平台、拆分 / 合并资源栈（含终止栈迁移）、
--   重新校验模板版本、修改估价规则。导出包与状态文件含敏感值，迁出与拆分合并不可逆：只给运维工程师，其它角色由管理员按需授权。
-- 这些写入口另受配置 provision.phase3_enabled 控制（缺省关闭）：授权先到位，功能在全部实例升级后由运维打开。
-- 行由权限目录（core/internal/biz/system/catalog_provision.go）对应；守护测试 preset_roles_migration_test.go 核对。
-- 只包含功能授权，不动数据范围、用户绑定与管理员自建的角色。角色已被删除的跳过。幂等：已有的行跳过。

CREATE TEMP TABLE builtin_preset_role_grant_0202 ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('builtin_viewer', 'api', 'provision.template.catalog'),
    ('builtin_viewer', 'api', 'provision.template.options'),
    ('builtin_viewer', 'api', 'provision.stack.list_state_ops'),
    ('builtin_viewer', 'api', 'provision.stack.list_transfers'),
    ('builtin_viewer', 'api', 'provision.stack.get_transfer'),
    ('builtin_developer', 'api', 'provision.template.catalog'),
    ('builtin_developer', 'api', 'provision.template.options'),
    ('builtin_developer', 'api', 'provision.stack.list_state_ops'),
    ('builtin_developer', 'api', 'provision.stack.list_transfers'),
    ('builtin_developer', 'api', 'provision.stack.get_transfer'),
    ('builtin_oncall', 'api', 'provision.template.catalog'),
    ('builtin_oncall', 'api', 'provision.template.options'),
    ('builtin_oncall', 'api', 'provision.stack.list_state_ops'),
    ('builtin_oncall', 'api', 'provision.stack.list_transfers'),
    ('builtin_oncall', 'api', 'provision.stack.get_transfer'),
    ('builtin_ops', 'api', 'provision.template.catalog'),
    ('builtin_ops', 'api', 'provision.template.options'),
    ('builtin_ops', 'api', 'provision.stack.list_state_ops'),
    ('builtin_ops', 'api', 'provision.stack.list_transfers'),
    ('builtin_ops', 'api', 'provision.stack.get_transfer'),
    ('builtin_ops', 'element', 'provision.stack.import'),
    ('builtin_ops', 'api', 'provision.stack.import'),
    ('builtin_ops', 'api', 'provision.stack.import_orphan'),
    ('builtin_ops', 'api', 'provision.stack.delete_state_op'),
    ('builtin_ops', 'element', 'provision.stack.forget'),
    ('builtin_ops', 'api', 'provision.stack.forget'),
    ('builtin_ops', 'element', 'provision.stack.export_state'),
    ('builtin_ops', 'api', 'provision.stack.export_state'),
    ('builtin_ops', 'element', 'provision.stack.import_state'),
    ('builtin_ops', 'api', 'provision.stack.inspect_state'),
    ('builtin_ops', 'api', 'provision.stack.import_state'),
    ('builtin_ops', 'element', 'provision.stack.detach'),
    ('builtin_ops', 'api', 'provision.stack.detach'),
    ('builtin_ops', 'element', 'provision.stack.transfer'),
    ('builtin_ops', 'api', 'provision.stack.transfer'),
    ('builtin_ops', 'api', 'provision.stack.abort_transfer'),
    ('builtin_ops', 'element', 'provision.template.validate'),
    ('builtin_ops', 'api', 'provision.template.validate'),
    ('builtin_ops', 'element', 'provision.template.pricing'),
    ('builtin_ops', 'api', 'provision.template.pricing')
) AS v(role_code, kind, code) ON v.role_code = r.code
WHERE r.id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND r.delete_time IS NULL;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM builtin_preset_role_grant_0202
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM builtin_preset_role_grant_0202 WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;
