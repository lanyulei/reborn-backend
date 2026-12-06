-- 0125 持续交付：0115 定稿前已迁移过的库补齐后来加入 0115 的列与索引（全部幂等；全新安装由 0115 一次建齐，这里全是空操作）。
ALTER TABLE cicd_run ADD COLUMN IF NOT EXISTS notify_attempts smallint NOT NULL DEFAULT 0;
ALTER TABLE cicd_run ADD COLUMN IF NOT EXISTS notify_after timestamptz NULL;
ALTER TABLE cicd_run_job ADD COLUMN IF NOT EXISTS dispatch_failures smallint NOT NULL DEFAULT 0;
COMMENT ON COLUMN cicd_run_job.dispatch_failures IS 'runner 作业组装任务（解密凭据、读应用）连续失败次数；达到上限置为失败';
-- 平台作业领取要覆盖租约过期的执行中作业（status 3）；旧谓词没有它，领取会退化为全表扫描。
DROP INDEX IF EXISTS idx_cicd_run_job_platform;
CREATE INDEX idx_cicd_run_job_platform ON cicd_run_job (next_time) WHERE kind = 2 AND status IN (2, 3, 4);
CREATE INDEX IF NOT EXISTS idx_cicd_run_create ON cicd_run (create_time DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_cicd_run_finished ON cicd_run (finish_time) WHERE status >= 4;
CREATE INDEX IF NOT EXISTS idx_cicd_run_job_active ON cicd_run_job (status) WHERE status IN (2, 3, 9);
CREATE INDEX IF NOT EXISTS idx_cicd_run_job_failed ON cicd_run_job (finish_time) WHERE status = 6;
CREATE INDEX IF NOT EXISTS idx_cicd_release_create ON cicd_release (create_time DESC, id DESC);
