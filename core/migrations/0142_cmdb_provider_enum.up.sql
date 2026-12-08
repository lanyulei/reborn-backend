-- 0142 云厂商枚举补齐采集源新增的六家：华为云 huawei、百度智能云 baidu、火山引擎 volcengine、金山云 ksyun、
-- 天翼云 ctyun、移动云 ecloud。
--
-- 内置云资源模型的「云厂商」字段（provider）是枚举。0098 预置的取值里没有后三家；枚举被管理员改过的安装里
-- 前三家也可能没有。采集写入不校验枚举，但取值不在枚举里的资源在界面上没有展示名，人工编辑时也选不到。
--
-- 只追加缺少的取值，不删除、不调整已有取值的相对顺序（管理员自己加的原样保留）：「其他」排在最后时新取值插在它
-- 之前，否则追加在末尾。展示值只在该字段已经配置过展示值（是一个对象）时补上，已有的展示值不覆盖。可重复执行。
UPDATE cmdb_model_field f
   SET enum_values = (
         SELECT jsonb_agg(x.v ORDER BY x.ord)
           FROM (
             SELECT e.v,
                    CASE WHEN e.v = 'other' AND e.ord = jsonb_array_length(f.enum_values) THEN 200000 ELSE e.ord END::numeric AS ord
               FROM jsonb_array_elements_text(f.enum_values) WITH ORDINALITY AS e(v, ord)
             UNION ALL
             SELECT n.v, 100000 + n.ord
               FROM unnest(ARRAY['huawei', 'baidu', 'volcengine', 'ksyun', 'ctyun', 'ecloud']) WITH ORDINALITY AS n(v, ord)
              WHERE NOT f.enum_values ? n.v
           ) x
       ),
       enum_labels = CASE WHEN jsonb_typeof(f.enum_labels) = 'object'
                          THEN '{"huawei":"华为云","baidu":"百度智能云","volcengine":"火山引擎","ksyun":"金山云","ctyun":"天翼云","ecloud":"移动云"}'::jsonb || f.enum_labels
                          ELSE f.enum_labels END,
       update_time = now()
  FROM cmdb_model m
 WHERE m.code = f.model_code AND m.builtin AND m.delete_time IS NULL
   AND f.code = 'provider' AND f.type = 'enum' AND NOT f.deprecated
   AND jsonb_typeof(f.enum_values) = 'array'
   AND NOT f.enum_values ?& ARRAY['huawei', 'baidu', 'volcengine', 'ksyun', 'ctyun', 'ecloud'];
