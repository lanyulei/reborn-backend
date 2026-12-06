-- 0135 回滚：删掉灰度 / 蓝绿「等待推进」的通知模板。
DELETE FROM notify_template WHERE id IN ('018f3e1a-0cb3-7000-8000-000000000050');
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_template');
