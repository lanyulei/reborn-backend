-- 0191 回滚：删待审批通知的两个预置模板。
DELETE FROM notify_template WHERE id IN ('018f3e1a-0cb3-7000-8000-000000000191', '018f3e1a-0cb3-7000-8000-000000000192');
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name = 'notify_template';
