-- 0169 日志链路：数据源名称清单接口的授权补齐。
--
-- 访问范围、检索设置（关联规则 / 脱敏规则）与审计中心的查询审计页面的数据源下拉，原先用数据源管理的完整列表接口
-- （telemetry.datasource.list_datasources：带地址、认证方式、健康状态），现在改用只有 id / 名称 / 信号 / 类型 / 启用
-- 状态的名称清单接口（telemetry.datasource.list_datasource_names）。权限目录（代码内置，不落库）里这三个页面的
-- 默认接口随之替换；这里把已有角色的接口授权补齐：原来能调完整列表的角色、以及持有这三个页面菜单权限的角色，
-- 都补上名称清单接口，升级后页面照常可用。完整列表接口的授权不收回：数据源管理页面仍然用它，收不收由管理员在
-- 授权页决定。
--
-- 直接授权（system_grant，授权页回显）与物化策略（system_permission，运行时判定）两张表一起写，已有的行跳过。幂等。

CREATE TEMP TABLE telemetry_name_grant ON COMMIT DROP AS
SELECT DISTINCT g.role_id
FROM system_grant g
JOIN system_role r ON r.id = g.role_id AND r.delete_time IS NULL
WHERE (g.resource_type = 'api' AND g.resource_code = 'telemetry.datasource.list_datasources')
   OR (g.resource_type = 'menu' AND g.resource_code IN ('telemetry.scope', 'telemetry.setting', 'audit.telemetry'));

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, 'api', 'telemetry.datasource.list_datasource_names' FROM telemetry_name_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, 'telemetry.datasource.list_datasource_names' FROM telemetry_name_grant
ON CONFLICT (role_id, operation) DO NOTHING;

DROP TABLE telemetry_name_grant;
