-- 0153 回滚：把持续交付全局设置的两个元素与三个接口码还给预置角色「研发工程师」（角色还在时）。

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), r.id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('element', 'cicd.overview.maintenance'),
    ('element', 'cicd.overview.features'),
    ('api', 'cicd.stats.set_cicd_maintenance'),
    ('api', 'cicd.stats.set_cicd_probe'),
    ('api', 'cicd.stats.set_cicd_features')
) AS v(kind, code) ON true
WHERE r.id = '01a1b987-129c-7186-9a25-92bd159a7672' AND r.delete_time IS NULL
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), r.id, v.code
FROM system_role r
JOIN (VALUES
    ('cicd.stats.set_cicd_maintenance'),
    ('cicd.stats.set_cicd_probe'),
    ('cicd.stats.set_cicd_features')
) AS v(code) ON true
WHERE r.id = '01a1b987-129c-7186-9a25-92bd159a7672' AND r.delete_time IS NULL
ON CONFLICT (role_id, operation) DO NOTHING;
