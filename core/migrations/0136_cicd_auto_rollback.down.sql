-- 0136 回滚：删掉自动回滚的通知模板、处理标记与索引。
DELETE FROM notify_template WHERE id IN ('018f3e1a-0cb3-7000-8000-000000000070');
UPDATE notify_cfg_version SET version = version + 1, update_time = now() WHERE table_name IN ('notify_template');
DROP INDEX IF EXISTS idx_cicd_release_failed_finish;
ALTER TABLE cicd_release DROP COLUMN IF EXISTS auto_rollback_note;
