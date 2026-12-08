-- 0139 回滚：去掉本迁移补的四个索引。

DROP INDEX IF EXISTS idx_cicd_run_project_active;
DROP INDEX IF EXISTS idx_cicd_run_project_finished;
DROP INDEX IF EXISTS idx_cicd_run_job_finished;
DROP INDEX IF EXISTS idx_cicd_run_job_started;
