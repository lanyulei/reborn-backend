-- 0131 回滚：删派生合并请求待放行的模板。
DELETE FROM notify_template WHERE id = '018f3e1a-0cb3-7000-8000-000000000013';
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_template');
