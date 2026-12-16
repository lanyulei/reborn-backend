-- 0185 回滚：从四个预置角色上收回资源编排的页面、页面元素与接口（只动 0143 以固定主键写入的那几行角色）。

DELETE FROM system_grant
WHERE role_id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND resource_code LIKE 'provision.%';

DELETE FROM system_permission
WHERE role_id = ANY (ARRAY['01a1b987-129c-7186-9a25-92bd159a7670', '01a1b987-129c-7186-9a25-92bd159a7671', '01a1b987-129c-7186-9a25-92bd159a7672', '01a1b987-129c-7186-9a25-92bd159a7673']::uuid[])
  AND operation LIKE 'provision.%';
