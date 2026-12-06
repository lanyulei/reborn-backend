-- 0115 持续交付（cicd）：项目 / 环境 / 数据范围 / 凭据 / 集成（代码源、镜像仓库）/ 执行节点 / 流水线 /
-- 应用 / 应用环境绑定，以及运行表（运行、作业、步骤日志、版本、发布、webhook 投递、事件发件箱、账号映射）。
-- jsonb 列结构与状态字面量的唯一事实源是 kit/cicdcontract；设计见 docs/cicd-design.md。
-- 约定同 0001：id 为应用侧生成的 UUIDv7；时间一律 timestamptz；配置表软删 + 审计六列，唯一约束只约束未删除行。
-- 跨域引用（用户、集群、工单）不设外键。
-- 写入分工：配置表由 core 写、引擎只读（执行节点的心跳列除外）；运行 / 作业由 core 建单、引擎推进 runner 作业、
-- core 推进平台作业；步骤日志由引擎写、core 读；凭据密文只有引擎解密（core 只加密写入）。

-- ---------------------------------------------------------------------------
-- 配置表
-- ---------------------------------------------------------------------------

CREATE TABLE cicd_project (
    id             uuid         PRIMARY KEY,
    name           varchar(64)  NOT NULL,
    code           varchar(32)  NOT NULL,
    description    varchar(255) NOT NULL DEFAULT '',
    max_concurrent integer      NOT NULL DEFAULT 10,
    retention_days integer      NOT NULL DEFAULT 180,
    version        integer      NOT NULL DEFAULT 1,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    delete_time    timestamptz  NULL,
    create_user    uuid         NULL,
    update_user    uuid         NULL,
    delete_user    uuid         NULL,
    CONSTRAINT ck_cicd_project_code CHECK (code ~ '^[a-z][a-z0-9-]{1,31}$'),
    CONSTRAINT ck_cicd_project_quota CHECK (max_concurrent BETWEEN 1 AND 500 AND retention_days BETWEEN 1 AND 3650)
);
COMMENT ON TABLE cicd_project IS '交付项目：权限、配额、变量 / 凭据、环境与专属节点的边界，软删';
COMMENT ON COLUMN cicd_project.code IS '标识（命名空间等命名规则引用它），未删除行内唯一，不可改';
COMMENT ON COLUMN cicd_project.max_concurrent IS '同时运行的运行数上限（超出的排队）';
COMMENT ON COLUMN cicd_project.retention_days IS '运行与发布记录的保留天数';
CREATE UNIQUE INDEX uk_cicd_project_name ON cicd_project (name) WHERE delete_time IS NULL;
CREATE UNIQUE INDEX uk_cicd_project_code ON cicd_project (code) WHERE delete_time IS NULL;

CREATE TABLE cicd_role_scope (
    role_id     uuid        NOT NULL,
    project_id  uuid        NOT NULL REFERENCES cicd_project (id),
    level       smallint    NOT NULL,
    update_user uuid        NULL,
    update_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (role_id, project_id),
    CONSTRAINT ck_cicd_role_scope_level CHECK (level BETWEEN 1 AND 4)
);
COMMENT ON TABLE cicd_role_scope IS '角色数据范围（物理删除）：角色在某项目的档位 1=查看 2=开发 3=发布 4=项目管理；用户有效范围为其全部启用角色的并集';
COMMENT ON COLUMN cicd_role_scope.role_id IS '角色 ID（不设外键：角色删除后范围行无害，解析时按启用角色读取）';
CREATE INDEX idx_cicd_role_scope_project ON cicd_role_scope (project_id);

CREATE TABLE cicd_environment (
    id                   uuid         PRIMARY KEY,
    project_id           uuid         NOT NULL REFERENCES cicd_project (id),
    name                 varchar(32)  NOT NULL,
    class                varchar(16)  NOT NULL,
    position             integer      NOT NULL DEFAULT 0,
    approval_required    boolean      NOT NULL DEFAULT false,
    approval_template_id uuid         NULL,
    targets              jsonb        NOT NULL DEFAULT '[]',
    variables            jsonb        NOT NULL DEFAULT '{}',
    lock_user            uuid         NULL,
    lock_reason          varchar(255) NOT NULL DEFAULT '',
    lock_time            timestamptz  NULL,
    version              integer      NOT NULL DEFAULT 1,
    create_time          timestamptz  NOT NULL DEFAULT now(),
    update_time          timestamptz  NOT NULL DEFAULT now(),
    delete_time          timestamptz  NULL,
    create_user          uuid         NULL,
    update_user          uuid         NULL,
    delete_user          uuid         NULL,
    CONSTRAINT ck_cicd_environment_name CHECK (name ~ '^[a-z][a-z0-9-]{0,31}$'),
    CONSTRAINT ck_cicd_environment_class CHECK (class IN ('dev', 'test', 'staging', 'prod')),
    CONSTRAINT ck_cicd_environment_targets CHECK (jsonb_typeof(targets) = 'array'),
    CONSTRAINT ck_cicd_environment_variables CHECK (jsonb_typeof(variables) = 'object')
);
COMMENT ON TABLE cicd_environment IS '环境：项目内有序（position）的部署目的地，类别决定缺省保护；targets 为部署目标数组（kit/cicdcontract.DeployTarget）；可被锁定';
COMMENT ON COLUMN cicd_environment.approval_required IS '发布到本环境是否需要审批（新建时按类别缺省：prod 为真）';
COMMENT ON COLUMN cicd_environment.approval_template_id IS '审批用的工单模板 ticket_template.id；需要审批而未配置时发布被拒';
COMMENT ON COLUMN cicd_environment.lock_user IS '锁定人；非空 = 环境已锁定，发布被拒并显示原因';
CREATE UNIQUE INDEX uk_cicd_environment_name ON cicd_environment (project_id, name) WHERE delete_time IS NULL;
CREATE INDEX idx_cicd_environment_project ON cicd_environment (project_id, position) WHERE delete_time IS NULL;

CREATE TABLE cicd_credential (
    id          uuid         PRIMARY KEY,
    project_id  uuid         NULL REFERENCES cicd_project (id),
    name        varchar(64)  NOT NULL,
    kind        smallint     NOT NULL,
    username    varchar(128) NOT NULL DEFAULT '',
    secret      bytea        NOT NULL,
    protected   boolean      NOT NULL DEFAULT false,
    description varchar(255) NOT NULL DEFAULT '',
    version     integer      NOT NULL DEFAULT 1,
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    delete_time timestamptz  NULL,
    create_user uuid         NULL,
    update_user uuid         NULL,
    delete_user uuid         NULL,
    CONSTRAINT ck_cicd_credential_kind CHECK (kind IN (1, 2)),
    CONSTRAINT ck_cicd_credential_name CHECK (name ~ '^[A-Za-z_][A-Za-z0-9_]{0,63}$')
);
COMMENT ON TABLE cicd_credential IS '凭据：以环境变量形式注入作业的密文（kind 1=单个密文 2=用户名+口令），项目级或全局（project_id 为空）；core 只加密写入，引擎派发时解密';
COMMENT ON COLUMN cicd_credential.name IS '变量名（注入作业时的环境变量名；用户名+口令类型另注入 <name>_USERNAME），同一项目内唯一';
COMMENT ON COLUMN cicd_credential.protected IS '受保护：只注入受保护分支 / 标签的运行与 prod 类环境的发布，合并请求拿不到';
CREATE UNIQUE INDEX uk_cicd_credential_name ON cicd_credential (COALESCE(project_id, '00000000-0000-0000-0000-000000000000'::uuid), name) WHERE delete_time IS NULL;
CREATE INDEX idx_cicd_credential_project ON cicd_credential (project_id) WHERE delete_time IS NULL;

CREATE TABLE cicd_scm_source (
    id             uuid         PRIMARY KEY,
    name           varchar(64)  NOT NULL,
    kind           smallint     NOT NULL,
    base_url       varchar(512) NOT NULL,
    token          bytea        NULL,
    webhook_secret bytea        NULL,
    ca_cert        text         NOT NULL DEFAULT '',
    enabled        boolean      NOT NULL DEFAULT true,
    description    varchar(255) NOT NULL DEFAULT '',
    version        integer      NOT NULL DEFAULT 1,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    delete_time    timestamptz  NULL,
    create_user    uuid         NULL,
    update_user    uuid         NULL,
    delete_user    uuid         NULL,
    CONSTRAINT ck_cicd_scm_source_kind CHECK (kind BETWEEN 1 AND 4)
);
COMMENT ON TABLE cicd_scm_source IS '代码源：GitLab / GitHub / Gitea / Gitee 的一个实例（kind 1-4），访问令牌与 webhook 密钥为密文（只写不读；core 读定义文件、回写状态时经引擎同一主密钥解密——core 持有 Opener 只为这两个出站动作）';
COMMENT ON COLUMN cicd_scm_source.base_url IS '实例地址（如 https://gitlab.example.com）；github.com 固定为 https://github.com';
COMMENT ON COLUMN cicd_scm_source.webhook_secret IS 'webhook 签名密钥的密文；平台创建 webhook 时写入代码平台，收到投递时校验';
CREATE UNIQUE INDEX uk_cicd_scm_source_name ON cicd_scm_source (name) WHERE delete_time IS NULL;

CREATE TABLE cicd_registry (
    id          uuid         PRIMARY KEY,
    name        varchar(64)  NOT NULL,
    kind        smallint     NOT NULL,
    server      varchar(255) NOT NULL,
    prefix      varchar(255) NOT NULL DEFAULT '',
    username    varchar(128) NOT NULL DEFAULT '',
    secret      bytea        NULL,
    insecure    boolean      NOT NULL DEFAULT false,
    enabled     boolean      NOT NULL DEFAULT true,
    description varchar(255) NOT NULL DEFAULT '',
    version     integer      NOT NULL DEFAULT 1,
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    delete_time timestamptz  NULL,
    create_user uuid         NULL,
    update_user uuid         NULL,
    delete_user uuid         NULL,
    CONSTRAINT ck_cicd_registry_kind CHECK (kind IN (1, 2))
);
COMMENT ON TABLE cicd_registry IS '镜像仓库：通用 Registry v2 或 Harbor（kind 1 / 2）；server 为推送地址（host[:port]），prefix 为镜像路径前缀（如 reborn/），口令为密文';
CREATE UNIQUE INDEX uk_cicd_registry_name ON cicd_registry (name) WHERE delete_time IS NULL;

CREATE TABLE cicd_runner (
    id            uuid         PRIMARY KEY,
    name          varchar(64)  NOT NULL,
    zone          varchar(64)  NOT NULL DEFAULT '',
    labels        text[]       NOT NULL DEFAULT '{}',
    executor      smallint     NOT NULL DEFAULT 1,
    project_id    uuid         NULL REFERENCES cicd_project (id),
    enabled       boolean      NOT NULL DEFAULT true,
    maintenance   boolean      NOT NULL DEFAULT false,
    token_hash    bytea        NOT NULL,
    description   varchar(255) NOT NULL DEFAULT '',
    agent_version varchar(32)  NOT NULL DEFAULT '',
    hostname      varchar(255) NOT NULL DEFAULT '',
    capacity      integer      NOT NULL DEFAULT 0,
    running       integer      NOT NULL DEFAULT 0,
    last_seen     timestamptz  NULL,
    version       integer      NOT NULL DEFAULT 1,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    update_time   timestamptz  NOT NULL DEFAULT now(),
    delete_time   timestamptz  NULL,
    create_user   uuid         NULL,
    update_user   uuid         NULL,
    delete_user   uuid         NULL,
    CONSTRAINT ck_cicd_runner_executor CHECK (executor IN (1, 2))
);
COMMENT ON TABLE cicd_runner IS '执行节点：运行步骤容器的进程（executor 1=docker 2=kubernetes）；凭接入令牌（SHA-256 落库）连接引擎领取作业；project_id 非空 = 项目专属节点；心跳列由引擎回写';
COMMENT ON COLUMN cicd_runner.labels IS '节点标签；作业的 runs_on.labels 必须全部包含在内才能派发给它';
COMMENT ON COLUMN cicd_runner.maintenance IS '维护中：跑完手上的，不再领取新作业';
CREATE UNIQUE INDEX uk_cicd_runner_name ON cicd_runner (name) WHERE delete_time IS NULL;

CREATE TABLE cicd_application (
    id             uuid         PRIMARY KEY,
    project_id     uuid         NOT NULL REFERENCES cicd_project (id),
    name           varchar(64)  NOT NULL,
    kind           smallint     NOT NULL DEFAULT 1,
    scm_source_id  uuid         NOT NULL REFERENCES cicd_scm_source (id),
    repo           varchar(255) NOT NULL,
    repo_url       varchar(512) NOT NULL,
    default_branch varchar(128) NOT NULL DEFAULT 'main',
    subdir         varchar(255) NOT NULL DEFAULT '',
    owner          uuid         NOT NULL,
    cmdb_ci_id     uuid         NULL,
    registry_id    uuid         NULL REFERENCES cicd_registry (id),
    image_repo     varchar(255) NOT NULL DEFAULT '',
    variables      jsonb        NOT NULL DEFAULT '{}',
    webhook_state  varchar(16)  NOT NULL DEFAULT 'pending',
    enabled        boolean      NOT NULL DEFAULT true,
    description    varchar(255) NOT NULL DEFAULT '',
    version        integer      NOT NULL DEFAULT 1,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    delete_time    timestamptz  NULL,
    create_user    uuid         NULL,
    update_user    uuid         NULL,
    delete_user    uuid         NULL,
    CONSTRAINT ck_cicd_application_name CHECK (name ~ '^[a-z][a-z0-9-]{0,63}$'),
    CONSTRAINT ck_cicd_application_kind CHECK (kind BETWEEN 1 AND 4),
    CONSTRAINT ck_cicd_application_variables CHECK (jsonb_typeof(variables) = 'object'),
    CONSTRAINT ck_cicd_application_webhook CHECK (webhook_state IN ('pending', 'ok', 'manual', 'failed'))
);
COMMENT ON TABLE cicd_application IS '应用：一个仓库（或其子目录）；负责人（owner）是自动触发的运行与自动部署的执行身份；image_repo 为镜像路径（不含仓库地址与标签）';
COMMENT ON COLUMN cicd_application.webhook_state IS 'webhook 状态：pending=待创建 ok=已自动创建 manual=需手动配置 failed=创建失败';
CREATE UNIQUE INDEX uk_cicd_application_name ON cicd_application (project_id, name) WHERE delete_time IS NULL;
CREATE INDEX idx_cicd_application_repo ON cicd_application (scm_source_id, repo) WHERE delete_time IS NULL;
CREATE INDEX idx_cicd_application_owner ON cicd_application (owner) WHERE delete_time IS NULL;

CREATE TABLE cicd_pipeline (
    id             uuid         PRIMARY KEY,
    project_id     uuid         NOT NULL REFERENCES cicd_project (id),
    app_id         uuid         NULL REFERENCES cicd_application (id),
    name           varchar(64)  NOT NULL,
    source         smallint     NOT NULL DEFAULT 1,
    repo_path      varchar(255) NOT NULL DEFAULT '',
    yaml           text         NOT NULL DEFAULT '',
    spec           jsonb        NULL,
    lint_error     varchar(512) NOT NULL DEFAULT '',
    variables      jsonb        NOT NULL DEFAULT '{}',
    group_name     varchar(64)  NOT NULL DEFAULT '',
    tags           text[]       NOT NULL DEFAULT '{}',
    owner          uuid         NOT NULL,
    enabled        boolean      NOT NULL DEFAULT true,
    is_main        boolean      NOT NULL DEFAULT false,
    is_release     boolean      NOT NULL DEFAULT false,
    token_hash     bytea        NULL,
    token_owner    uuid         NULL,
    next_time      timestamptz  NULL,
    run_counter    bigint       NOT NULL DEFAULT 0,
    description    varchar(255) NOT NULL DEFAULT '',
    version        integer      NOT NULL DEFAULT 1,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    delete_time    timestamptz  NULL,
    create_user    uuid         NULL,
    update_user    uuid         NULL,
    delete_user    uuid         NULL,
    CONSTRAINT ck_cicd_pipeline_source CHECK (source IN (1, 2)),
    CONSTRAINT ck_cicd_pipeline_spec CHECK (spec IS NULL OR jsonb_typeof(spec) = 'object'),
    CONSTRAINT ck_cicd_pipeline_variables CHECK (jsonb_typeof(variables) = 'object'),
    CONSTRAINT ck_cicd_pipeline_repo CHECK ((source = 2) = (repo_path <> '') OR delete_time IS NOT NULL)
);
COMMENT ON TABLE cicd_pipeline IS '流水线：归项目，可绑定应用（app_id）；source 1=平台编辑（yaml 与编译后的 spec 同存）2=仓库文件（repo_path，运行时读取编译）；is_main 应用的主构建流水线；is_release 环境的发布流水线';
COMMENT ON COLUMN cicd_pipeline.spec IS '编译后的规范化规格（kit/cicdcontract.Spec）；仓库文件来源为空（每次触发按提交编译）';
COMMENT ON COLUMN cicd_pipeline.lint_error IS '最近一次编译 / 校验的错误；空 = 通过';
COMMENT ON COLUMN cicd_pipeline.owner IS '负责人：定时触发以其身份运行';
COMMENT ON COLUMN cicd_pipeline.token_hash IS 'API 触发令牌的 SHA-256；NULL = 未启用 API 触发';
COMMENT ON COLUMN cicd_pipeline.next_time IS '下一次定时触发时间；NULL = 无定时触发';
COMMENT ON COLUMN cicd_pipeline.run_counter IS '运行序号计数器（每条流水线独立递增）';
CREATE UNIQUE INDEX uk_cicd_pipeline_name ON cicd_pipeline (project_id, name) WHERE delete_time IS NULL;
CREATE INDEX idx_cicd_pipeline_app ON cicd_pipeline (app_id) WHERE delete_time IS NULL;
-- 每个项目一条内置发布流水线。
CREATE UNIQUE INDEX uk_cicd_pipeline_release ON cicd_pipeline (project_id) WHERE is_release AND delete_time IS NULL;
-- 一个应用一条主构建流水线。
CREATE UNIQUE INDEX uk_cicd_pipeline_main ON cicd_pipeline (app_id) WHERE is_main AND delete_time IS NULL;
CREATE INDEX idx_cicd_pipeline_due ON cicd_pipeline (next_time) WHERE enabled AND delete_time IS NULL AND next_time IS NOT NULL;

CREATE TABLE cicd_pipeline_favorite (
    user_id     uuid        NOT NULL,
    pipeline_id uuid        NOT NULL REFERENCES cicd_pipeline (id) ON DELETE CASCADE,
    create_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (user_id, pipeline_id)
);
COMMENT ON TABLE cicd_pipeline_favorite IS '用户收藏的流水线（物理删除）';

CREATE TABLE cicd_app_env (
    app_id             uuid        NOT NULL REFERENCES cicd_application (id),
    env_id             uuid        NOT NULL REFERENCES cicd_environment (id),
    method             smallint    NOT NULL DEFAULT 1,
    config             jsonb       NOT NULL DEFAULT '{}',
    variables          jsonb       NOT NULL DEFAULT '{}',
    current_release_id uuid        NULL,
    pending_config     boolean     NOT NULL DEFAULT false,
    update_user        uuid        NULL,
    update_time        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (app_id, env_id),
    CONSTRAINT ck_cicd_app_env_method CHECK (method BETWEEN 1 AND 3),
    CONSTRAINT ck_cicd_app_env_config CHECK (jsonb_typeof(config) = 'object'),
    CONSTRAINT ck_cicd_app_env_variables CHECK (jsonb_typeof(variables) = 'object')
);
COMMENT ON TABLE cicd_app_env IS '应用在某环境的部署绑定：部署方式（1=更新镜像 2=清单目录 3=Helm）与配置（kit/cicdcontract.DeployConfig）、环境变量、当前发布指针；pending_config = 配置已改但未经发布生效';

-- ---------------------------------------------------------------------------
-- 运行表
-- ---------------------------------------------------------------------------

CREATE TABLE cicd_run (
    id                uuid          PRIMARY KEY,
    project_id        uuid          NOT NULL,
    pipeline_id       uuid          NOT NULL,
    pipeline_name     varchar(64)   NOT NULL,
    app_id            uuid          NULL,
    number            bigint        NOT NULL,
    trigger           smallint      NOT NULL,
    trigger_ref       varchar(128)  NOT NULL DEFAULT '',
    actor             uuid          NULL,
    event             jsonb         NOT NULL DEFAULT '{}',
    inputs            jsonb         NOT NULL DEFAULT '{}',
    spec              jsonb         NOT NULL,
    status            smallint      NOT NULL DEFAULT 2,
    failure_class     varchar(16)   NOT NULL DEFAULT '',
    error             varchar(1024) NOT NULL DEFAULT '',
    cancel_requested  boolean       NOT NULL DEFAULT false,
    cancel_user       uuid          NULL,
    held              boolean       NOT NULL DEFAULT false,
    concurrency_group varchar(255)  NOT NULL DEFAULT '',
    release_id        uuid          NULL,
    version_id        uuid          NULL,
    timeout_s         integer       NOT NULL DEFAULT 7200,
    notify_time       timestamptz   NULL,
    notify_attempts   smallint      NOT NULL DEFAULT 0,
    notify_after      timestamptz   NULL,
    create_time       timestamptz   NOT NULL DEFAULT now(),
    start_time        timestamptz   NULL,
    finish_time       timestamptz   NULL,
    CONSTRAINT ck_cicd_run_trigger CHECK (trigger BETWEEN 1 AND 8),
    CONSTRAINT ck_cicd_run_status CHECK (status BETWEEN 1 AND 7),
    CONSTRAINT ck_cicd_run_spec CHECK (jsonb_typeof(spec) = 'object'),
    CONSTRAINT ck_cicd_run_finish CHECK ((status IN (1, 2, 3)) = (finish_time IS NULL))
);
COMMENT ON TABLE cicd_run IS '运行：一次触发；spec 为冻结的规范化规格，event 为触发事件快照；状态 1=待处理 2=排队 3=执行中 4=成功 5=失败 6=已取消 7=结果未知；由作业结算（kit/cicdcontract.Settle）推进';
COMMENT ON COLUMN cicd_run.number IS '流水线内的运行序号（#N）';
COMMENT ON COLUMN cicd_run.held IS '因项目并发配额已满而暂缓：作业不被领取；准入循环按配额逐个放行';
COMMENT ON COLUMN cicd_run.actor IS '触发人；自动触发为应用 / 流水线负责人';
COMMENT ON COLUMN cicd_run.release_id IS '发布流水线的运行所属的发布';
COMMENT ON COLUMN cicd_run.version_id IS '本次运行产出的版本';
CREATE UNIQUE INDEX uk_cicd_run_number ON cicd_run (pipeline_id, number);
CREATE INDEX idx_cicd_run_pipeline ON cicd_run (pipeline_id, create_time DESC);
CREATE INDEX idx_cicd_run_project ON cicd_run (project_id, create_time DESC);
CREATE INDEX idx_cicd_run_app ON cicd_run (app_id, create_time DESC) WHERE app_id IS NOT NULL;
CREATE INDEX idx_cicd_run_active ON cicd_run (pipeline_id) WHERE status IN (1, 2, 3);
CREATE INDEX idx_cicd_run_group ON cicd_run (concurrency_group) WHERE status IN (1, 2, 3) AND concurrency_group <> '';
CREATE INDEX idx_cicd_run_notify ON cicd_run (finish_time) WHERE notify_time IS NULL AND status >= 4;
CREATE INDEX idx_cicd_run_actor ON cicd_run (actor, create_time DESC) WHERE actor IS NOT NULL;
CREATE INDEX idx_cicd_run_held ON cicd_run (project_id, create_time) WHERE held;
-- 管理端全量列表与统计按时间范围扫描；已结束的运行按结束时间清理。
CREATE INDEX idx_cicd_run_create ON cicd_run (create_time DESC, id DESC);
CREATE INDEX idx_cicd_run_finished ON cicd_run (finish_time) WHERE status >= 4;

CREATE TABLE cicd_run_job (
    id            uuid          PRIMARY KEY,
    run_id        uuid          NOT NULL REFERENCES cicd_run (id) ON DELETE CASCADE,
    project_id    uuid          NOT NULL,
    name          varchar(64)   NOT NULL,
    stage         varchar(32)   NOT NULL DEFAULT '',
    position      integer       NOT NULL,
    kind          smallint      NOT NULL,
    needs         text[]        NOT NULL DEFAULT '{}',
    run_on        varchar(8)    NOT NULL DEFAULT 'success',
    spec          jsonb         NOT NULL,
    zone          varchar(64)   NOT NULL DEFAULT '',
    labels        text[]        NOT NULL DEFAULT '{}',
    status        smallint      NOT NULL DEFAULT 1,
    failure_class varchar(16)   NOT NULL DEFAULT '',
    error         varchar(1024) NOT NULL DEFAULT '',
    attempt       integer       NOT NULL DEFAULT 1,
    dispatch_failures smallint  NOT NULL DEFAULT 0,
    runner_id     uuid          NULL,
    lease_token   varchar(64)   NOT NULL DEFAULT '',
    lease_until   timestamptz   NULL,
    external_ref  varchar(64)   NOT NULL DEFAULT '',
    next_time     timestamptz   NOT NULL DEFAULT now(),
    steps         jsonb         NOT NULL DEFAULT '[]',
    outputs       jsonb         NOT NULL DEFAULT '{}',
    reports       jsonb         NULL,
    log_seq       bigint        NOT NULL DEFAULT 0,
    log_bytes     bigint        NOT NULL DEFAULT 0,
    log_truncated boolean       NOT NULL DEFAULT false,
    log_archived  boolean       NOT NULL DEFAULT false,
    create_time   timestamptz   NOT NULL DEFAULT now(),
    start_time    timestamptz   NULL,
    finish_time   timestamptz   NULL,
    CONSTRAINT ck_cicd_run_job_kind CHECK (kind IN (1, 2)),
    CONSTRAINT ck_cicd_run_job_status CHECK (status BETWEEN 1 AND 9),
    CONSTRAINT ck_cicd_run_job_run_on CHECK (run_on IN ('success', 'always', 'failure')),
    CONSTRAINT ck_cicd_run_job_spec CHECK (jsonb_typeof(spec) = 'object'),
    CONSTRAINT ck_cicd_run_job_steps CHECK (jsonb_typeof(steps) = 'array'),
    CONSTRAINT ck_cicd_run_job_outputs CHECK (jsonb_typeof(outputs) = 'object'),
    CONSTRAINT uk_cicd_run_job_name UNIQUE (run_id, name)
);
COMMENT ON TABLE cicd_run_job IS '作业：运行的 DAG 节点（kind 1=执行节点上跑步骤容器 2=core 执行的平台动作）；状态 1=等待前置 2=排队 3=执行中 4=等待外部 5=成功 6=失败 7=已取消 8=跳过 9=结果未知；runner 作业由引擎领取（租约）推进，平台作业由 core 循环领取（next_time）推进';
COMMENT ON COLUMN cicd_run_job.needs IS '前置作业名；run_on 决定相对前置的运行条件';
COMMENT ON COLUMN cicd_run_job.external_ref IS '平台作业等待的外部对象（发布 ID 等）';
COMMENT ON COLUMN cicd_run_job.next_time IS '下次可处理时间：平台作业的轮询退避；runner 作业组装失败放回队列后的退避（领取只取 next_time <= now()）';
COMMENT ON COLUMN cicd_run_job.dispatch_failures IS 'runner 作业组装任务（解密凭据、读应用）连续失败次数；达到上限置为失败';
COMMENT ON COLUMN cicd_run_job.steps IS '步骤状态数组（kit/cicdcontract.StepState）';
COMMENT ON COLUMN cicd_run_job.outputs IS '作业输出（key → value），下游作业与版本登记引用';
CREATE INDEX idx_cicd_run_job_queue ON cicd_run_job (create_time, id) WHERE kind = 1 AND status = 2;
CREATE INDEX idx_cicd_run_job_platform ON cicd_run_job (next_time) WHERE kind = 2 AND status IN (2, 3, 4);
-- 总览（排队 / 执行中 / 结果未知的作业数）与统计（失败作业按结束时间）。
CREATE INDEX idx_cicd_run_job_active ON cicd_run_job (status) WHERE status IN (2, 3, 9);
CREATE INDEX idx_cicd_run_job_failed ON cicd_run_job (finish_time) WHERE status = 6;
CREATE INDEX idx_cicd_run_job_lease ON cicd_run_job (lease_until) WHERE status = 3 AND kind = 1;
CREATE INDEX idx_cicd_run_job_archive ON cicd_run_job (finish_time) WHERE status >= 5 AND NOT log_archived AND log_seq > 0;

CREATE TABLE cicd_step_log (
    job_id      uuid        NOT NULL,
    seq         bigint      NOT NULL,
    step        integer     NOT NULL DEFAULT 0,
    content     text        NOT NULL,
    create_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, seq)
);
COMMENT ON TABLE cicd_step_log IS '步骤日志：执行节点按序号分块上报的输出（凭据已掩码），step 为步骤序号（0 = 作业级）；由引擎写入，运行结束后归档到对象存储并删除';
CREATE INDEX idx_cicd_step_log_create_time ON cicd_step_log USING brin (create_time);

CREATE TABLE cicd_version (
    id          uuid         PRIMARY KEY,
    project_id  uuid         NOT NULL,
    app_id      uuid         NOT NULL,
    name        varchar(128) NOT NULL,
    kind        smallint     NOT NULL DEFAULT 1,
    image       varchar(512) NOT NULL DEFAULT '',
    digest      varchar(80)  NOT NULL DEFAULT '',
    commit_sha  varchar(64)  NOT NULL DEFAULT '',
    ref         varchar(255) NOT NULL DEFAULT '',
    run_id      uuid         NULL,
    reports     jsonb        NULL,
    create_time timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_cicd_version_kind CHECK (kind IN (1, 2)),
    CONSTRAINT uk_cicd_version_name UNIQUE (app_id, name)
);
COMMENT ON TABLE cicd_version IS '版本：构建产出的不可变制品（镜像引用 + 摘要 + 提交），只追加；发布消费它';
CREATE INDEX idx_cicd_version_app ON cicd_version (app_id, create_time DESC);

CREATE TABLE cicd_release (
    id                  uuid          PRIMARY KEY,
    project_id          uuid          NOT NULL,
    app_id              uuid          NOT NULL,
    env_id              uuid          NOT NULL,
    version_id          uuid          NOT NULL,
    kind                smallint      NOT NULL DEFAULT 1,
    trigger             smallint      NOT NULL DEFAULT 1,
    actor               uuid          NOT NULL,
    config              jsonb         NOT NULL DEFAULT '{}',
    status              smallint      NOT NULL DEFAULT 2,
    error               varchar(1024) NOT NULL DEFAULT '',
    ticket_id           uuid          NULL,
    ticket_number       varchar(64)   NOT NULL DEFAULT '',
    change_ids          text[]        NOT NULL DEFAULT '{}',
    run_id              uuid          NULL,
    previous_release_id uuid          NULL,
    request_id          varchar(64)   NULL,
    create_time         timestamptz   NOT NULL DEFAULT now(),
    start_time          timestamptz   NULL,
    finish_time         timestamptz   NULL,
    CONSTRAINT ck_cicd_release_kind CHECK (kind IN (1, 2, 3)),
    CONSTRAINT ck_cicd_release_status CHECK (status BETWEEN 1 AND 7),
    CONSTRAINT ck_cicd_release_config CHECK (jsonb_typeof(config) = 'object')
);
COMMENT ON TABLE cicd_release IS '发布：应用 × 环境 × 版本 × 配置快照（kind 1=发布 2=回滚 3=只应用配置）；状态 1=待审批 2=排队 3=执行中 4=成功 5=失败 6=审批未通过 7=已取消；本身是发布流水线的一次运行（run_id）';
COMMENT ON COLUMN cicd_release.config IS '发布时的部署配置快照（kit/cicdcontract.DeployConfig + 环境变量），回滚据此还原';
COMMENT ON COLUMN cicd_release.change_ids IS '部署过程中产生的 k8s 变更单 ID';
CREATE INDEX idx_cicd_release_app_env ON cicd_release (app_id, env_id, create_time DESC);
CREATE INDEX idx_cicd_release_project ON cicd_release (project_id, create_time DESC);
CREATE INDEX idx_cicd_release_create ON cicd_release (create_time DESC, id DESC);
-- 同一应用同一环境同一时刻只有一次发布在进行。
CREATE UNIQUE INDEX uk_cicd_release_active ON cicd_release (app_id, env_id) WHERE status IN (1, 2, 3);
CREATE UNIQUE INDEX uk_cicd_release_request ON cicd_release (actor, request_id) WHERE request_id IS NOT NULL;
CREATE INDEX idx_cicd_release_ticket ON cicd_release (ticket_id) WHERE ticket_id IS NOT NULL;

CREATE TABLE cicd_webhook_delivery (
    id          uuid         PRIMARY KEY,
    source_id   uuid         NOT NULL,
    delivery_id varchar(128) NOT NULL,
    event       varchar(32)  NOT NULL,
    repo        varchar(255) NOT NULL DEFAULT '',
    ref         varchar(255) NOT NULL DEFAULT '',
    result      smallint     NOT NULL,
    reason      varchar(512) NOT NULL DEFAULT '',
    run_ids     text[]       NOT NULL DEFAULT '{}',
    payload     jsonb        NULL,
    create_time timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_cicd_webhook_delivery_result CHECK (result IN (1, 2, 3)),
    CONSTRAINT uk_cicd_webhook_delivery UNIQUE (source_id, delivery_id)
);
COMMENT ON TABLE cicd_webhook_delivery IS 'webhook 投递记录：每次收到的投递（含被跳过与失败的），兼作去重表；原始载荷保留供重放，按保留期清理';
CREATE INDEX idx_cicd_webhook_delivery_time ON cicd_webhook_delivery (create_time DESC);

CREATE TABLE cicd_identity (
    source_id   uuid         NOT NULL,
    login       varchar(255) NOT NULL,
    email       varchar(255) NOT NULL DEFAULT '',
    user_id     uuid         NOT NULL,
    manual      boolean      NOT NULL DEFAULT false,
    update_time timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, login)
);
COMMENT ON TABLE cicd_identity IS '代码平台账号 → 平台用户的映射：按邮箱 / 用户名自动匹配写入，用户也可在个人设置里手动绑定（manual）；用于通知提交人、我的运行、派生 MR 放行';
CREATE INDEX idx_cicd_identity_user ON cicd_identity (user_id);

CREATE TABLE cicd_event_outbox (
    id           uuid         PRIMARY KEY,
    producer     varchar(32)  NOT NULL,
    topic        varchar(128) NOT NULL,
    key          varchar(128) NOT NULL DEFAULT '',
    trace_id     varchar(64)  NOT NULL DEFAULT '',
    payload      jsonb        NOT NULL DEFAULT '{}',
    event_time   timestamptz  NOT NULL DEFAULT now(),
    status       smallint     NOT NULL DEFAULT 1,
    attempts     integer      NOT NULL DEFAULT 0,
    next_time    timestamptz  NOT NULL DEFAULT now(),
    last_error   varchar(512) NOT NULL DEFAULT '',
    publish_time timestamptz  NULL,
    CONSTRAINT ck_cicd_event_outbox_status CHECK (status IN (1, 2, 3))
);
COMMENT ON TABLE cicd_event_outbox IS '事件发件箱（执行引擎发布）：runner 作业到达终态、运行到达终态时在同一事务写一行；relay 发到 NATS';
CREATE INDEX idx_cicd_event_outbox_pending ON cicd_event_outbox (next_time) WHERE status = 1;
CREATE INDEX idx_cicd_event_outbox_key ON cicd_event_outbox (topic, key) WHERE status = 1;
CREATE INDEX idx_cicd_event_outbox_published ON cicd_event_outbox (publish_time) WHERE status <> 1;

CREATE TABLE cicd_setting (
    key         varchar(64) PRIMARY KEY,
    value       jsonb       NOT NULL DEFAULT '{}',
    update_user uuid        NULL,
    update_time timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE cicd_setting IS '持续交付的全局设置（键 → jsonb）：maintenance（维护模式）等；没有行 = 缺省';

-- ---------------------------------------------------------------------------
-- DB 角色（NOLOGIN 组角色；部署时各服务登录账号 GRANT 为成员，本地开发沿用 postgres 账号）
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cicd_engine_role') THEN
        CREATE ROLE cicd_engine_role NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cicd_core_role') THEN
        CREATE ROLE cicd_core_role NOLOGIN;
    END IF;
END
$$;
-- 引擎：凭据 / 集成 / 应用 / 节点只读（派发时解密、组装任务），节点仅可回写心跳列；运行与作业只更新（不建单、不删）；
-- 步骤日志读写与清理；发件箱全权。
GRANT SELECT ON cicd_project, cicd_environment, cicd_credential, cicd_scm_source, cicd_registry, cicd_runner, cicd_application, cicd_pipeline, cicd_app_env, cicd_setting TO cicd_engine_role;
GRANT UPDATE (agent_version, hostname, capacity, running, last_seen, labels, executor) ON cicd_runner TO cicd_engine_role;
GRANT SELECT, UPDATE ON cicd_run, cicd_run_job TO cicd_engine_role;
GRANT SELECT, INSERT, DELETE ON cicd_step_log TO cicd_engine_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_event_outbox TO cicd_engine_role;
-- core：配置表全权；运行 / 作业建单、读取、更新（平台作业与取消 / 结算由 core 推进）；日志只读与归档后删除；
-- 版本 / 发布 / 投递 / 账号映射全权。
GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_project, cicd_role_scope, cicd_environment, cicd_credential, cicd_scm_source, cicd_registry, cicd_runner,
  cicd_application, cicd_pipeline, cicd_pipeline_favorite, cicd_app_env, cicd_version, cicd_release, cicd_webhook_delivery, cicd_identity, cicd_setting TO cicd_core_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON cicd_run, cicd_run_job TO cicd_core_role;
GRANT SELECT, DELETE ON cicd_step_log TO cicd_core_role;
