-- 0103 回滚：去掉预置的路由与模板。
DELETE FROM notify_template WHERE id = '018f3e1a-0cb3-7000-8000-000000000002';
DELETE FROM notify_route WHERE id = '018f3e1a-0cb1-7000-8000-000000000003';
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_route', 'notify_template');
