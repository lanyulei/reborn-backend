-- 持续交付 P2：制品、策略（规则 / 豁免 / 命中）、发布单、派生 MR 放行、模板版本、分批 / 主机部署、按分支保留、漂移。
-- 契约见 kit/cicdcontract/p2.go。全部语句幂等（开发库可能已手工建过部分对象）。

-- ---------------------------------------------------------------------------
-- 制品：引擎按作业租约写入 / 读取（对象键 cicd-artifact/<project_id>/<run_id>/<name>.tgz），core 只读元数据；
-- 运行级保留期（expire_time），运行被清除时级联删除行，对象由引擎清理循环按 expire_time 删除。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cicd_artifact (
    run_id      uuid         NOT NULL REFERENCES cicd_run (id) ON DELETE CASCADE,
    project_id  uuid         NOT NULL,
    name        varchar(64)  NOT NULL,
    job_id      uuid         NOT NULL,
    job_name    varchar(64)  NOT NULL DEFAULT '',
    bytes       bigint       NOT NULL,
    sha256      char(64)     NOT NULL,
    entries     integer      NOT NULL DEFAULT 0,
    create_time timestamptz  NOT NULL DEFAULT now(),
    expire_time timestamptz  NOT NULL,
    PRIMARY KEY (run_id, name),
    CONSTRAINT ck_cicd_artifact_name CHECK (name ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    CONSTRAINT ck_cicd_artifact_bytes CHECK (bytes >= 0)
);
COMMENT ON TABLE cicd_artifact IS '运行制品（builtin/upload-artifact）：对象键 cicd-artifact/<project_id>/<run_id>/<name>.tgz；expire_time 到期由引擎清理';
CREATE INDEX IF NOT EXISTS idx_cicd_artifact_expire ON cicd_artifact (expire_time);
GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_artifact TO cicd_engine_role;
GRANT SELECT, DELETE ON cicd_artifact TO cicd_core_role;

-- ---------------------------------------------------------------------------
-- 策略：预置规则类型 + 参数（jsonb），作用范围 global / project / env_class，下级只能收紧；mode audit = 试运行只记命中。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cicd_policy (
    id           uuid         PRIMARY KEY,
    name         varchar(64)  NOT NULL,
    kind         varchar(32)  NOT NULL,
    scope        varchar(16)  NOT NULL DEFAULT 'global',
    project_id   uuid         NULL REFERENCES cicd_project (id),
    env_class    varchar(16)  NOT NULL DEFAULT '',
    params       jsonb        NOT NULL DEFAULT '{}',
    mode         varchar(16)  NOT NULL DEFAULT 'enforce',
    enabled      boolean      NOT NULL DEFAULT true,
    description  varchar(255) NOT NULL DEFAULT '',
    version      integer      NOT NULL DEFAULT 1,
    create_time  timestamptz  NOT NULL DEFAULT now(),
    update_time  timestamptz  NOT NULL DEFAULT now(),
    delete_time  timestamptz  NULL,
    create_user  uuid         NULL,
    update_user  uuid         NULL,
    delete_user  uuid         NULL,
    CONSTRAINT ck_cicd_policy_kind CHECK (kind IN ('required_step', 'quality_gate', 'image_allowlist', 'source_restriction', 'release_window', 'auto_deploy_scope', 'rollback_approval')),
    CONSTRAINT ck_cicd_policy_scope CHECK (scope IN ('global', 'project', 'env_class')),
    CONSTRAINT ck_cicd_policy_scope_ref CHECK ((scope = 'project') = (project_id IS NOT NULL) AND (scope = 'env_class') = (env_class <> '')),
    CONSTRAINT ck_cicd_policy_mode CHECK (mode IN ('enforce', 'audit')),
    CONSTRAINT ck_cicd_policy_params CHECK (jsonb_typeof(params) = 'object')
);
COMMENT ON TABLE cicd_policy IS '交付策略：kind 规则类型（kit/cicdcontract Policy*），params 参数；scope 作用范围（global / project / env_class）；mode enforce 拦截 / audit 仅记录';
CREATE INDEX IF NOT EXISTS idx_cicd_policy_alive ON cicd_policy (scope, project_id, env_class) WHERE delete_time IS NULL;

CREATE TABLE IF NOT EXISTS cicd_policy_exemption (
    id          uuid         PRIMARY KEY,
    policy_id   uuid         NOT NULL REFERENCES cicd_policy (id) ON DELETE CASCADE,
    project_id  uuid         NULL,
    app_id      uuid         NULL,
    pipeline_id uuid         NULL,
    reason      varchar(512) NOT NULL,
    expire_time timestamptz  NOT NULL,
    revoked     boolean      NOT NULL DEFAULT false,
    create_user uuid         NOT NULL,
    create_time timestamptz  NOT NULL DEFAULT now(),
    revoke_user uuid         NULL,
    revoke_time timestamptz  NULL,
    CONSTRAINT ck_cicd_policy_exemption_reason CHECK (length(reason) >= 4)
);
COMMENT ON TABLE cicd_policy_exemption IS '策略豁免：限定项目 / 应用 / 流水线（空 = 该范围全部），须填原因与到期时间；撤销与到期后失效，全部留档';
CREATE INDEX IF NOT EXISTS idx_cicd_policy_exemption_policy ON cicd_policy_exemption (policy_id, expire_time) WHERE NOT revoked;

CREATE TABLE IF NOT EXISTS cicd_policy_hit (
    id          uuid         PRIMARY KEY,
    policy_id   uuid         NOT NULL REFERENCES cicd_policy (id) ON DELETE CASCADE,
    project_id  uuid         NOT NULL,
    app_id      uuid         NULL,
    pipeline_id uuid         NULL,
    run_id      uuid         NULL,
    release_id  uuid         NULL,
    result      varchar(16)  NOT NULL,
    message     varchar(512) NOT NULL DEFAULT '',
    actor       uuid         NULL,
    create_time timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_cicd_policy_hit_result CHECK (result IN ('blocked', 'audited', 'exempted'))
);
COMMENT ON TABLE cicd_policy_hit IS '策略命中记录：blocked 拦截 / audited 试运行命中 / exempted 命中但有豁免；总览与策略页统计据此';
CREATE INDEX IF NOT EXISTS idx_cicd_policy_hit_policy ON cicd_policy_hit (policy_id, create_time DESC);
CREATE INDEX IF NOT EXISTS idx_cicd_policy_hit_time ON cicd_policy_hit (create_time DESC);

-- ---------------------------------------------------------------------------
-- 发布单：一个环境 × 多个应用及各自版本 × 分批排序；一次汇总 Diff、一次审批；按批执行，失败停下，可回滚已完成部分。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cicd_release_train (
    id            uuid          PRIMARY KEY,
    project_id    uuid          NOT NULL REFERENCES cicd_project (id),
    env_id        uuid          NOT NULL REFERENCES cicd_environment (id),
    title         varchar(128)  NOT NULL,
    description   varchar(1024) NOT NULL DEFAULT '',
    status        smallint      NOT NULL DEFAULT 1,
    error         varchar(1024) NOT NULL DEFAULT '',
    actor         uuid          NOT NULL,
    ticket_id     uuid          NULL,
    ticket_number varchar(64)   NOT NULL DEFAULT '',
    current_batch integer       NOT NULL DEFAULT 0,
    pause_between boolean       NOT NULL DEFAULT true,
    request_id    varchar(64)   NULL,
    create_time   timestamptz   NOT NULL DEFAULT now(),
    start_time    timestamptz   NULL,
    finish_time   timestamptz   NULL,
    update_time   timestamptz   NOT NULL DEFAULT now(),
    CONSTRAINT ck_cicd_release_train_status CHECK (status BETWEEN 1 AND 8)
);
COMMENT ON TABLE cicd_release_train IS '发布单：状态 1=草稿 2=待审批 3=执行中 4=批间暂停 5=成功 6=失败 7=已取消 8=审批未通过；current_batch 正在执行 / 等待确认的批号（从 1 起）';
CREATE INDEX IF NOT EXISTS idx_cicd_release_train_project ON cicd_release_train (project_id, create_time DESC);
CREATE INDEX IF NOT EXISTS idx_cicd_release_train_ticket ON cicd_release_train (ticket_id) WHERE ticket_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uk_cicd_release_train_request ON cicd_release_train (actor, request_id) WHERE request_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS cicd_release_train_item (
    train_id    uuid        NOT NULL REFERENCES cicd_release_train (id) ON DELETE CASCADE,
    app_id      uuid        NOT NULL REFERENCES cicd_application (id),
    version_id  uuid        NOT NULL REFERENCES cicd_version (id),
    batch       integer     NOT NULL DEFAULT 1,
    position    integer     NOT NULL DEFAULT 0,
    release_id  uuid        NULL,
    status      smallint    NOT NULL DEFAULT 0,
    error       varchar(1024) NOT NULL DEFAULT '',
    PRIMARY KEY (train_id, app_id),
    CONSTRAINT ck_cicd_release_train_item_batch CHECK (batch >= 1)
);
COMMENT ON TABLE cicd_release_train_item IS '发布单条目：应用 × 版本 × 批号；status 0=待执行，其余同 cicd_release.status；release_id 为该条目实际创建的发布';

-- 发布记录：所属发布单与批号（发布单创建的发布，审批由发布单承担）。
ALTER TABLE cicd_release ADD COLUMN IF NOT EXISTS train_id uuid NULL;
ALTER TABLE cicd_release ADD COLUMN IF NOT EXISTS batch integer NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS idx_cicd_release_train ON cicd_release (train_id) WHERE train_id IS NOT NULL;
COMMENT ON COLUMN cicd_release.train_id IS '所属发布单（发布单内的发布不再单独审批）';

-- ---------------------------------------------------------------------------
-- 环境：分批（batch_size 每批目标数，0 = 不分批；batch_pause 批间暂停等人确认）；部署目标 kind 允许 host。
-- ---------------------------------------------------------------------------
ALTER TABLE cicd_environment ADD COLUMN IF NOT EXISTS batch_size integer NOT NULL DEFAULT 0;
ALTER TABLE cicd_environment ADD COLUMN IF NOT EXISTS batch_pause boolean NOT NULL DEFAULT false;
ALTER TABLE cicd_environment DROP CONSTRAINT IF EXISTS ck_cicd_environment_batch;
ALTER TABLE cicd_environment ADD CONSTRAINT ck_cicd_environment_batch CHECK (batch_size BETWEEN 0 AND 10);
COMMENT ON COLUMN cicd_environment.batch_size IS '多目标分批：每批目标数，0 = 全部一批';
COMMENT ON COLUMN cicd_environment.batch_pause IS '批间暂停：每批完成后等待人工确认（ResumeCicdRelease）再继续';

-- 应用环境绑定：部署方式 4 表单生成清单、5 主机。
ALTER TABLE cicd_app_env DROP CONSTRAINT IF EXISTS ck_cicd_app_env_method;
ALTER TABLE cicd_app_env ADD CONSTRAINT ck_cicd_app_env_method CHECK (method BETWEEN 1 AND 5);

-- 项目：合并请求触发运行的保留天数（按分支保留策略）。
ALTER TABLE cicd_project ADD COLUMN IF NOT EXISTS retention_days_mr integer NOT NULL DEFAULT 30;
ALTER TABLE cicd_project DROP CONSTRAINT IF EXISTS ck_cicd_project_retention_mr;
ALTER TABLE cicd_project ADD CONSTRAINT ck_cicd_project_retention_mr CHECK (retention_days_mr BETWEEN 1 AND 3650);
COMMENT ON COLUMN cicd_project.retention_days_mr IS '合并请求触发的运行保留天数（缺省 30）；主干 / 标签 / 手动等按 retention_days';

-- 运行：上游运行（platform/trigger 触发）与派生 MR 放行记录。
ALTER TABLE cicd_run ADD COLUMN IF NOT EXISTS upstream_run_id uuid NULL;
CREATE INDEX IF NOT EXISTS idx_cicd_run_upstream ON cicd_run (upstream_run_id) WHERE upstream_run_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 派生仓库合并请求放行：缺省不触发，记一条待放行；有 cicd.pipeline.fork_approve 权限的人逐次放行后按原载荷触发。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cicd_fork_request (
    id            uuid         PRIMARY KEY,
    project_id    uuid         NOT NULL,
    app_id        uuid         NOT NULL REFERENCES cicd_application (id) ON DELETE CASCADE,
    delivery_id   uuid         NOT NULL,
    mr_iid        bigint       NOT NULL,
    mr_title      varchar(255) NOT NULL DEFAULT '',
    source_branch varchar(255) NOT NULL DEFAULT '',
    target_branch varchar(255) NOT NULL DEFAULT '',
    author        varchar(255) NOT NULL DEFAULT '',
    sha           varchar(64)  NOT NULL DEFAULT '',
    url           varchar(512) NOT NULL DEFAULT '',
    status        smallint     NOT NULL DEFAULT 1,
    decided_by    uuid         NULL,
    decided_time  timestamptz  NULL,
    run_ids       text[]       NOT NULL DEFAULT '{}',
    create_time   timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_cicd_fork_request_status CHECK (status IN (1, 2, 3)),
    CONSTRAINT uk_cicd_fork_request UNIQUE (app_id, mr_iid, sha)
);
COMMENT ON TABLE cicd_fork_request IS '派生仓库合并请求的放行记录：status 1=待放行 2=已放行 3=已拒绝；放行后按投递原始载荷触发，run_ids 记产生的运行';
CREATE INDEX IF NOT EXISTS idx_cicd_fork_request_pending ON cicd_fork_request (project_id, create_time DESC) WHERE status = 1;

-- ---------------------------------------------------------------------------
-- 模板版本：平台维护的流水线模板有版本；流水线记引用的 模板@版本；发布前自测（示例仓库跑一次）、分级发布（灰度项目）、可撤回。
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cicd_template (
    id               uuid          PRIMARY KEY,
    key              varchar(32)   NOT NULL,
    version          integer       NOT NULL,
    name             varchar(64)   NOT NULL,
    description      varchar(255)  NOT NULL DEFAULT '',
    languages        text[]        NOT NULL DEFAULT '{}',
    params           jsonb         NOT NULL DEFAULT '[]',
    yaml             text          NOT NULL,
    status           varchar(16)   NOT NULL DEFAULT 'draft',
    canary_projects  uuid[]        NOT NULL DEFAULT '{}',
    self_test_run_id uuid          NULL,
    self_test_status smallint      NOT NULL DEFAULT 0,
    note             varchar(512)  NOT NULL DEFAULT '',
    create_time      timestamptz   NOT NULL DEFAULT now(),
    update_time      timestamptz   NOT NULL DEFAULT now(),
    create_user      uuid          NULL,
    update_user      uuid          NULL,
    CONSTRAINT ck_cicd_template_key CHECK (key ~ '^[a-z][a-z0-9-]{0,31}$'),
    CONSTRAINT ck_cicd_template_status CHECK (status IN ('draft', 'canary', 'released', 'withdrawn')),
    CONSTRAINT ck_cicd_template_params CHECK (jsonb_typeof(params) = 'array'),
    CONSTRAINT uk_cicd_template UNIQUE (key, version)
);
COMMENT ON TABLE cicd_template IS '流水线模板版本：status draft 草稿 / canary 灰度（只对 canary_projects 可见）/ released 全量 / withdrawn 已撤回；同 key 只有一个 released 作为缺省';
CREATE INDEX IF NOT EXISTS idx_cicd_template_key ON cicd_template (key, version DESC);

ALTER TABLE cicd_pipeline ADD COLUMN IF NOT EXISTS template_ref varchar(48) NOT NULL DEFAULT '';
COMMENT ON COLUMN cicd_pipeline.template_ref IS '定义来自的模板引用 <key>@<version>（内置模板为 <key>@0）；空 = 手写';

-- ---------------------------------------------------------------------------
-- 漂移：应用环境绑定记录最近一次检测结果（当前发布镜像 vs 集群实际镜像）。
-- ---------------------------------------------------------------------------
ALTER TABLE cicd_app_env ADD COLUMN IF NOT EXISTS drift jsonb NULL;
COMMENT ON COLUMN cicd_app_env.drift IS '漂移检测结果 {checked_time, drifted, expected_image, actual_image, message}；NULL = 未检测';

GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_policy, cicd_policy_exemption, cicd_policy_hit, cicd_release_train, cicd_release_train_item, cicd_fork_request, cicd_template TO cicd_core_role;
GRANT SELECT ON cicd_policy, cicd_release_train TO cicd_engine_role;
