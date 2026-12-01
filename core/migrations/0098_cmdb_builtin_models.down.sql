-- 0098 回退：删除内置的关系类型、模型（连同字段、唯一规则、详情页布局）与分组。仍在使用的不删：
--   * 关系类型下还有关系实例的保留；
--   * 模型下还有资源（含回收站里的）、被别的模型的引用字段指向、或仍被保留下来的关系类型引用的，整个保留；
--   * 分组下还有模型的保留。
-- 0098 之前就存在的同编码内置模型（旧版本预置的）没有资源时同样会被删除。

DELETE FROM cmdb_relation_type t
 WHERE t.code IN ('host_runs_vm', 'uplink', 'uplink_router', 'uplink_firewall', 'load_balancer_backend', 'installed_cpu', 'installed_memory', 'installed_disk', 'installed_gpu', 'installed_nic', 'installed_raid_card', 'installed_power_supply', 'vpc_has_subnet', 'subnet_has_host', 'host_attaches_disk', 'host_binds_eip', 'lb_binds_eip', 'security_group_applies', 'lb_backend', 'domain_has_record', 'record_resolves_to', 'certificate_covers_domain', 'certificate_deployed_on')
   AND NOT EXISTS (SELECT 1 FROM cmdb_relation r WHERE r.type_code = t.code);

CREATE TEMP TABLE cmdb_seed_drop_model ON COMMIT DROP AS
SELECT m.code FROM cmdb_model m
 WHERE m.builtin AND m.code IN ('physical_server', 'virtual_machine', 'switch', 'router', 'firewall', 'load_balancer', 'cpu', 'memory', 'disk', 'gpu', 'nic', 'raid_card', 'power_supply', 'cloud_account', 'cloud_host', 'cloud_database', 'cloud_lb', 'cloud_disk', 'cloud_bucket', 'cloud_vpc', 'cloud_subnet', 'cloud_eip', 'cloud_security_group', 'cloud_cdn', 'domain', 'dns_record', 'certificate')
   AND NOT EXISTS (SELECT 1 FROM cmdb_ci c WHERE c.model_code = m.code)
   AND NOT EXISTS (SELECT 1 FROM cmdb_model_field f WHERE f.ref_model = m.code AND f.model_code <> m.code)
   AND NOT EXISTS (SELECT 1 FROM cmdb_relation_type t WHERE t.src_model = m.code OR t.dst_model = m.code);

DELETE FROM cmdb_model_favorite WHERE model_code IN (SELECT code FROM cmdb_seed_drop_model);
DELETE FROM cmdb_ci_view WHERE model_code IN (SELECT code FROM cmdb_seed_drop_model);
DELETE FROM cmdb_model_view WHERE model_code IN (SELECT code FROM cmdb_seed_drop_model);
DELETE FROM cmdb_model_unique_rule WHERE model_code IN (SELECT code FROM cmdb_seed_drop_model);
DELETE FROM cmdb_model_field WHERE model_code IN (SELECT code FROM cmdb_seed_drop_model);
DELETE FROM cmdb_model WHERE code IN (SELECT code FROM cmdb_seed_drop_model);

DELETE FROM cmdb_model_group g
 WHERE g.builtin AND g.code IN ('compute', 'network', 'cloud', 'component', 'domain')
   AND NOT EXISTS (SELECT 1 FROM cmdb_model m WHERE m.category = g.code);
