-- 0179 回退：与 0098 同一口径——关系类型下还有关系实例的保留；模型下还有资源（含回收站）、被引用字段指向或仍被
-- 关系类型引用的保留；分组下还有模型的保留。提供方为 container 的采集源本身不动（数据面对未知提供方的任务按失败处理）。

DELETE FROM cmdb_relation_type t
 WHERE t.code = 'cluster_has_node'
   AND NOT EXISTS (SELECT 1 FROM cmdb_relation r WHERE r.type_code = t.code);

CREATE TEMP TABLE cmdb_seed_drop_model ON COMMIT DROP AS
SELECT m.code FROM cmdb_model m
 WHERE m.builtin AND m.code IN ('container_cluster', 'container_node')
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
 WHERE g.builtin AND g.code = 'container'
   AND NOT EXISTS (SELECT 1 FROM cmdb_model m WHERE m.category = g.code);
