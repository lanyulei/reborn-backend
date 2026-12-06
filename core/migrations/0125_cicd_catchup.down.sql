-- 0125 回滚：只撤销本迁移新增的索引与列（0115 定稿版本会再次建齐）。
DROP INDEX IF EXISTS idx_cicd_release_create;
DROP INDEX IF EXISTS idx_cicd_run_job_failed;
DROP INDEX IF EXISTS idx_cicd_run_job_active;
DROP INDEX IF EXISTS idx_cicd_run_finished;
DROP INDEX IF EXISTS idx_cicd_run_create;
ALTER TABLE cicd_run_job DROP COLUMN IF EXISTS dispatch_failures;
ALTER TABLE cicd_run DROP COLUMN IF EXISTS notify_after;
ALTER TABLE cicd_run DROP COLUMN IF EXISTS notify_attempts;
