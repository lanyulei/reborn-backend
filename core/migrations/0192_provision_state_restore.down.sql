-- 0192 回滚：删状态版本恢复申请表与待审批通知的预置模板。
DELETE FROM notify_template WHERE id = '018f3e1a-0cb3-7000-8000-000000000193';
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name = 'notify_template';
DROP TABLE IF EXISTS provision_state_restore;
