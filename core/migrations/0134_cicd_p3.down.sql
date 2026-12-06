ALTER TABLE cicd_identity DROP COLUMN IF EXISTS external_id;
DROP TABLE IF EXISTS cicd_mr_command;
DROP INDEX IF EXISTS idx_cicd_release_env_finish;
DROP INDEX IF EXISTS idx_cicd_release_watch;
ALTER TABLE cicd_release DROP COLUMN IF EXISTS gitops_commits;
ALTER TABLE cicd_release DROP COLUMN IF EXISTS watch_until;
ALTER TABLE cicd_release DROP COLUMN IF EXISTS rolled_back_by;
ALTER TABLE cicd_release DROP COLUMN IF EXISTS auto_rollback_of;
ALTER TABLE cicd_release DROP COLUMN IF EXISTS rollout;
ALTER TABLE cicd_environment DROP CONSTRAINT IF EXISTS ck_cicd_environment_auto_rollback;
ALTER TABLE cicd_environment DROP COLUMN IF EXISTS auto_rollback_window_s;
ALTER TABLE cicd_environment DROP COLUMN IF EXISTS auto_rollback;
ALTER TABLE cicd_version DROP COLUMN IF EXISTS commit_time;
ALTER TABLE cicd_version DROP COLUMN IF EXISTS attestation;
DELETE FROM cicd_policy WHERE kind IN ('require_signature', 'require_sbom');
ALTER TABLE cicd_policy DROP CONSTRAINT IF EXISTS ck_cicd_policy_kind;
ALTER TABLE cicd_policy ADD CONSTRAINT ck_cicd_policy_kind CHECK (kind IN ('required_step', 'quality_gate', 'image_allowlist', 'source_restriction', 'release_window', 'auto_deploy_scope', 'rollback_approval'));
-- GitOps 绑定在旧结构里无法表达：直接删除（没有外键指向 cicd_app_env；应用需重新绑定环境）。不能改成方式 1——
-- 那会留下一份指向配置仓库的配置，却按「直接写集群」去执行。历史发布（cicd_release.config 里的快照）保留，仅作记录。
DELETE FROM cicd_app_env WHERE method = 6;
ALTER TABLE cicd_app_env DROP CONSTRAINT IF EXISTS ck_cicd_app_env_method;
ALTER TABLE cicd_app_env ADD CONSTRAINT ck_cicd_app_env_method CHECK (method BETWEEN 1 AND 5);
