-- 0178 回退：先摘掉两个模型布局里的关联面板，再删关系类型。已经建立的关系实例（cmdb_relation）随关系类型一起删，
-- 与删除关系类型的页面操作一致；用户自建的同编码关系类型（非本迁移写入）这里分辨不出来，和 0098 的回退口径一样。

UPDATE cmdb_model_view v
   SET sections = (SELECT COALESCE(jsonb_agg(s.item ORDER BY s.ord), '[]'::jsonb)
                     FROM jsonb_array_elements(v.sections) WITH ORDINALITY AS s(item, ord)
                    WHERE COALESCE(s.item ->> 'relationType', '') <> 'vpc_has_database')
 WHERE v.model_code IN ('cloud_vpc', 'cloud_database')
   AND EXISTS (SELECT 1 FROM jsonb_array_elements(v.sections) s WHERE s ->> 'relationType' = 'vpc_has_database');

DELETE FROM cmdb_relation WHERE type_code = 'vpc_has_database';
DELETE FROM cmdb_relation_type WHERE code = 'vpc_has_database';
