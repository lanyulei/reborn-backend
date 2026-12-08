-- 0147 审计中心的独立权限码：四个审计页面的菜单码与一个元素码改到 audit 名下。
--
-- 登录日志、操作日志、资源变更审计、容器操作审计原先分属系统管理 / 资源管理 / 容器平台，菜单入口收拢到
-- 「审计中心」之后，权限码也归到 audit 名下。这里把已有角色授权（system_grant 的 menu / element 行）里的
-- 旧码原样改写成新码：谁原来能看哪个页面，升级后仍然能看，不多也不少。
--
-- 只改菜单码与元素码（只管页面与按钮是否可见）。接口权限码（resource_type = 'api' 的行与 system_permission）
-- 不变，接口授权判定不受影响。
--
-- 幂等：旧码不存在时不改任何行；新码此前不存在，不会与唯一索引 (role_id, resource_type, resource_code) 冲突。

UPDATE system_grant g
SET resource_code = m.new_code
FROM (VALUES
    ('menu', 'system.operation_log', 'audit.operation_log'),
    ('menu', 'system.login_log', 'audit.login_log'),
    ('menu', 'cmdb.audit', 'audit.cmdb'),
    ('menu', 'k8s.audit', 'audit.k8s'),
    ('element', 'k8s.audit.replay', 'audit.k8s.replay')
) AS m(resource_type, old_code, new_code)
WHERE g.resource_type = m.resource_type
  AND g.resource_code = m.old_code
  AND NOT EXISTS (
      SELECT 1 FROM system_grant x
      WHERE x.role_id = g.role_id AND x.resource_type = m.resource_type AND x.resource_code = m.new_code
  );

-- 兜底：同一角色新旧两个码都在时（不应出现），上面跳过了旧码那一行，这里把它删掉。
DELETE FROM system_grant g
USING (VALUES
    ('menu', 'system.operation_log'),
    ('menu', 'system.login_log'),
    ('menu', 'cmdb.audit'),
    ('menu', 'k8s.audit'),
    ('element', 'k8s.audit.replay')
) AS m(resource_type, old_code)
WHERE g.resource_type = m.resource_type AND g.resource_code = m.old_code;
