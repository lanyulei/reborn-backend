-- 0190 回滚：去掉模板版本的运行时限列。
ALTER TABLE provision_template_version DROP CONSTRAINT IF EXISTS ck_provision_template_version_run_timeout;
ALTER TABLE provision_template_version DROP COLUMN IF EXISTS run_timeout_s;
