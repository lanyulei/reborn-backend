-- 作业凭据的使用范围：允许使用该凭据提交执行的角色清单。
-- 空数组 = 不限制（与加列之前一致，存量凭据全部如此）；配了之后，提交执行（快速执行、按模板执行、定时作业、
-- 触发器）的提交人须是超级管理员或持有其中任一启用的角色，否则拒绝（403 JOB_CREDENTIAL_FORBIDDEN）。
ALTER TABLE job_credential ADD COLUMN IF NOT EXISTS allowed_role_ids uuid[] NOT NULL DEFAULT '{}';
COMMENT ON COLUMN job_credential.allowed_role_ids IS '允许使用本凭据提交执行的角色 ID；空数组 = 不限制';
