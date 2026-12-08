-- 0142 回滚：从内置云资源模型的「云厂商」枚举里去掉 ksyun / ctyun / ecloud 及其展示值。
-- 只回收 0098 预置里没有的这三个（huawei / baidu / volcengine 本来就在预置里，不动）；分不清是迁移加的还是管理员
-- 自己加的，一律去掉。已经写成这三个取值的资源不动（读取不受影响，再次编辑时需要改选别的取值）。
UPDATE cmdb_model_field f
   SET enum_values = (
         SELECT COALESCE(jsonb_agg(e.v ORDER BY e.ord), '[]'::jsonb)
           FROM jsonb_array_elements_text(f.enum_values) WITH ORDINALITY AS e(v, ord)
          WHERE e.v NOT IN ('ksyun', 'ctyun', 'ecloud')
       ),
       enum_labels = CASE WHEN jsonb_typeof(f.enum_labels) = 'object' THEN f.enum_labels - 'ksyun' - 'ctyun' - 'ecloud' ELSE f.enum_labels END,
       update_time = now()
  FROM cmdb_model m
 WHERE m.code = f.model_code AND m.builtin
   AND f.code = 'provider' AND f.type = 'enum'
   AND jsonb_typeof(f.enum_values) = 'array'
   AND f.enum_values ?| ARRAY['ksyun', 'ctyun', 'ecloud'];
