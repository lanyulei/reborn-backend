-- 持续交付 P3：矩阵作业（无表结构变化，展开结果冻结在 cicd_run_job.spec）、供应链（SBOM / 签名 / 来源证明）、
-- 灰度 / 蓝绿（Argo Rollouts）、GitOps、发布后自动回滚、合并请求评论命令、DORA。

-- 部署方式放开到 6（GitOps：提交到配置仓库）。gitops / strategy 的参数在既有的 deploy jsonb 里。
ALTER TABLE cicd_app_env DROP CONSTRAINT IF EXISTS ck_cicd_app_env_method;
ALTER TABLE cicd_app_env ADD CONSTRAINT ck_cicd_app_env_method CHECK (method BETWEEN 1 AND 6);

-- 策略规则类型：须已签名 / 须带 SBOM。
ALTER TABLE cicd_policy DROP CONSTRAINT IF EXISTS ck_cicd_policy_kind;
ALTER TABLE cicd_policy ADD CONSTRAINT ck_cicd_policy_kind CHECK (kind IN (
    'required_step', 'quality_gate', 'image_allowlist', 'source_restriction', 'release_window', 'auto_deploy_scope', 'rollback_approval',
    'require_signature', 'require_sbom'));

-- 版本的供应链信息（kit/cicdcontract.Attestation）：SBOM 摘要、签名信息；由内置步骤的输出在登记版本时汇总。
ALTER TABLE cicd_version ADD COLUMN IF NOT EXISTS attestation jsonb NOT NULL DEFAULT '{}';
ALTER TABLE cicd_version ADD COLUMN IF NOT EXISTS commit_time timestamptz NULL;
COMMENT ON COLUMN cicd_version.attestation IS '供应链信息（sbom / signature），kit/cicdcontract.Attestation';
COMMENT ON COLUMN cicd_version.commit_time IS '对应提交的提交时间（DORA 变更前置时间的起点）；取不到为空，统计时退回版本创建时间';

-- 环境：发布后自动回滚（0 关 / 1 失败时 / 2 失败时 + 观察窗内有新告警）与观察窗秒数。
ALTER TABLE cicd_environment ADD COLUMN IF NOT EXISTS auto_rollback smallint NOT NULL DEFAULT 0;
ALTER TABLE cicd_environment ADD COLUMN IF NOT EXISTS auto_rollback_window_s integer NOT NULL DEFAULT 600;
ALTER TABLE cicd_environment DROP CONSTRAINT IF EXISTS ck_cicd_environment_auto_rollback;
ALTER TABLE cicd_environment ADD CONSTRAINT ck_cicd_environment_auto_rollback CHECK (auto_rollback BETWEEN 0 AND 2 AND auto_rollback_window_s BETWEEN 60 AND 7200);

-- 发布：渐进式发布的进度快照、自动回滚的来龙去脉、成功后的告警观察截止时刻、GitOps 提交。
ALTER TABLE cicd_release ADD COLUMN IF NOT EXISTS rollout jsonb NULL;
ALTER TABLE cicd_release ADD COLUMN IF NOT EXISTS auto_rollback_of uuid NULL;
ALTER TABLE cicd_release ADD COLUMN IF NOT EXISTS rolled_back_by uuid NULL;
ALTER TABLE cicd_release ADD COLUMN IF NOT EXISTS watch_until timestamptz NULL;
ALTER TABLE cicd_release ADD COLUMN IF NOT EXISTS gitops_commits text[] NOT NULL DEFAULT '{}';
COMMENT ON COLUMN cicd_release.rollout IS '渐进式发布（Argo Rollouts）的进度快照：phase / strategy / step / steps / weight / message / 各目标';
COMMENT ON COLUMN cicd_release.auto_rollback_of IS '本次发布是对哪次发布的自动回滚（人工回滚为空）';
COMMENT ON COLUMN cicd_release.rolled_back_by IS '本次发布被哪次（自动）回滚发布回滚';
COMMENT ON COLUMN cicd_release.watch_until IS '发布成功后的告警观察窗截止时刻（auto_rollback = 2）；到期或已处理后置空';
COMMENT ON COLUMN cicd_release.gitops_commits IS 'GitOps 部署产生的配置仓库提交（repo@sha）';
CREATE INDEX IF NOT EXISTS idx_cicd_release_watch ON cicd_release (watch_until) WHERE watch_until IS NOT NULL;
-- DORA：按环境 + 结束时间扫描已结束的发布。
CREATE INDEX IF NOT EXISTS idx_cicd_release_env_finish ON cicd_release (env_id, finish_time DESC) WHERE finish_time IS NOT NULL;

-- 合并请求评论命令：审计与去重（同一条评论只处理一次）。
CREATE TABLE IF NOT EXISTS cicd_mr_command (
    id          uuid          PRIMARY KEY,
    source_id   uuid          NOT NULL,
    repo        varchar(255)  NOT NULL,
    mr_iid      bigint        NOT NULL,
    note_id     varchar(64)   NOT NULL,
    command     varchar(32)   NOT NULL,
    args        varchar(255)  NOT NULL DEFAULT '',
    author      varchar(128)  NOT NULL DEFAULT '',
    user_id     uuid          NULL,
    result      varchar(16)   NOT NULL,
    message     varchar(512)  NOT NULL DEFAULT '',
    run_id      uuid          NULL,
    release_id  uuid          NULL,
    create_time timestamptz   NOT NULL DEFAULT now(),
    CONSTRAINT uk_cicd_mr_command_note UNIQUE (source_id, repo, note_id),
    CONSTRAINT ck_cicd_mr_command_result CHECK (result IN ('accepted', 'rejected', 'ignored'))
);
COMMENT ON TABLE cicd_mr_command IS '合并请求评论命令（/retest、/deploy <环境>、/cancel）：谁在哪个合并请求下发了什么命令、结果如何';
CREATE INDEX IF NOT EXISTS idx_cicd_mr_command_create ON cicd_mr_command (create_time DESC);

GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_mr_command TO cicd_core_role;

-- 账号映射：代码平台上不可变的用户 ID。评论命令按登录名找到手动绑定后，首次核实时记下评论人的用户 ID，此后只认这个 ID
-- ——登录名可以改名 / 注销后被别人重新注册，不能单凭登录名授权。重新绑定（手动写入）时清空。
ALTER TABLE cicd_identity ADD COLUMN IF NOT EXISTS external_id varchar(64) NULL;
COMMENT ON COLUMN cicd_identity.external_id IS '代码平台上不可变的用户 ID（评论命令首次核实时记下，之后据此校验评论人）；NULL = 尚未核实';
