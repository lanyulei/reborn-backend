-- 0147 回滚：把 audit 名下的四个菜单码与一个元素码改回原来的码。

UPDATE system_grant g
SET resource_code = m.old_code
FROM (VALUES
    ('menu', 'system.operation_log', 'audit.operation_log'),
    ('menu', 'system.login_log', 'audit.login_log'),
    ('menu', 'cmdb.audit', 'audit.cmdb'),
    ('menu', 'k8s.audit', 'audit.k8s'),
    ('element', 'k8s.audit.replay', 'audit.k8s.replay')
) AS m(resource_type, old_code, new_code)
WHERE g.resource_type = m.resource_type
  AND g.resource_code = m.new_code
  AND NOT EXISTS (
      SELECT 1 FROM system_grant x
      WHERE x.role_id = g.role_id AND x.resource_type = m.resource_type AND x.resource_code = m.old_code
  );

DELETE FROM system_grant g
USING (VALUES
    ('menu', 'audit.operation_log'),
    ('menu', 'audit.login_log'),
    ('menu', 'audit.cmdb'),
    ('menu', 'audit.k8s'),
    ('element', 'audit.k8s.replay')
) AS m(resource_type, new_code)
WHERE g.resource_type = m.resource_type AND g.resource_code = m.new_code;
