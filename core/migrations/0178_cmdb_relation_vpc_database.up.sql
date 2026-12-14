-- 0178 云数据库所属专有网络：关系类型 vpc_has_database（cloud_vpc → cloud_database）。
--
-- 云采集器此前只声明 vpc_has_subnet / host_binds_eip / security_group_applies；现在还声明云硬盘挂载到的云主机
-- （host_attaches_disk）、云主机所在子网（subnet_has_host）与云数据库所在专有网络。前两种关系类型迁移 0098 已预置，
-- 只有本条是新增的。与 0098 一样：两端模型此刻确实存在才建；已有同编码的关系类型不动；只给已经配置过详情布局且
-- 还没有这个面板的两个模型追加关联面板（用户删掉的面板不会被加回来：没有这个面板的布局视为「没有」，但只在
-- 布局里也没有同类型面板时追加一次，重复执行不会叠加）。

INSERT INTO cmdb_relation_type (code, name, forward_name, backward_name, src_model, dst_model, cardinality, on_delete, description)
SELECT 'vpc_has_database', '专有网络包含云数据库', '云数据库', '所属专有网络', 'cloud_vpc', 'cloud_database', 'one_to_many', 'restrict', '一个专有网络下有多个云数据库实例'
 WHERE EXISTS (SELECT 1 FROM cmdb_model m WHERE m.code = 'cloud_vpc' AND m.builtin AND m.delete_time IS NULL)
   AND EXISTS (SELECT 1 FROM cmdb_model m WHERE m.code = 'cloud_database' AND m.builtin AND m.delete_time IS NULL)
ON CONFLICT (code) DO NOTHING;

UPDATE cmdb_model_view v
   SET sections = v.sections || '[{"type":"relation","relationType":"vpc_has_database","direction":"outgoing"}]'::jsonb
 WHERE v.model_code = 'cloud_vpc'
   AND EXISTS (SELECT 1 FROM cmdb_relation_type t WHERE t.code = 'vpc_has_database' AND t.delete_time IS NULL)
   AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v.sections) s WHERE s ->> 'relationType' = 'vpc_has_database');

UPDATE cmdb_model_view v
   SET sections = v.sections || '[{"type":"relation","relationType":"vpc_has_database","direction":"incoming"}]'::jsonb
 WHERE v.model_code = 'cloud_database'
   AND EXISTS (SELECT 1 FROM cmdb_relation_type t WHERE t.code = 'vpc_has_database' AND t.delete_time IS NULL)
   AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v.sections) s WHERE s ->> 'relationType' = 'vpc_has_database');
