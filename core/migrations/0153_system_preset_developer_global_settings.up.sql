-- 0153 预置角色「研发工程师」不再带持续交付的全局设置权限。
--
-- 0143 按「持续交付全部操作」给 builtin_developer 生成授权时，把交付总览页上的两个元素也带了进去：
--   cicd.overview.maintenance  维护模式 / 探针（接口 set_cicd_maintenance、set_cicd_probe）
--   cicd.overview.features     功能开关（接口 set_cicd_features）
-- 这三个接口改的是全平台的设置：打开维护模式会停掉所有项目的流水线，功能开关对所有项目生效。它们不属于某个项目，
-- 不应随「研发」这个岗位角色下发——持有该角色的任何人都能停掉整个平台的交付。这里把这两个元素与三个接口码从
-- 该角色收回；总览页本身与读接口（get_cicd_overview / get_cicd_features / get_cicd_probe）不动，页面照常能看。
--
-- 只动 0143 以固定主键写入的那一行角色；管理员自建的角色、其它预置角色（本来就没有这几项）一律不动。
-- 确实需要让某些研发管理全局设置时，在角色管理里给相应角色勾上「维护模式 / 探针」「功能开关」即可。
-- 幂等：没有这些行时不改任何东西。

DELETE FROM system_grant
WHERE role_id = '01a1b987-129c-7186-9a25-92bd159a7672'
  AND (resource_type, resource_code) IN (
      ('element', 'cicd.overview.maintenance'),
      ('element', 'cicd.overview.features'),
      ('api', 'cicd.stats.set_cicd_maintenance'),
      ('api', 'cicd.stats.set_cicd_probe'),
      ('api', 'cicd.stats.set_cicd_features')
  );

DELETE FROM system_permission
WHERE role_id = '01a1b987-129c-7186-9a25-92bd159a7672'
  AND operation IN ('cicd.stats.set_cicd_maintenance', 'cicd.stats.set_cicd_probe', 'cicd.stats.set_cicd_features');
