-- 0116 回滚：删 cicd 的内置路由与模板。
DELETE FROM notify_template WHERE id IN ('018f3e1a-0cb3-7000-8000-000000000010', '018f3e1a-0cb3-7000-8000-000000000011', '018f3e1a-0cb3-7000-8000-000000000012');
DELETE FROM notify_route WHERE id = '018f3e1a-0cb1-7000-8000-000000000010';
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_route', 'notify_template');
