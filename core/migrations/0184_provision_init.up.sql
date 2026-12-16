-- 0184 资源编排（provision）：按声明创建、变更、回收云资源。控制面在 core 的 provision 域，
-- 执行引擎与执行节点在 backend/provision。jsonb 列结构与状态字面量的唯一事实源是 kit/provisioncontract。
-- 约定同 0001：id 为应用侧生成的 UUIDv7；时间一律 timestamptz 且由数据库 now() 写入；
-- 配置表软删 + 审计六列，唯一约束只约束未删除行。跨域引用（用户）不设外键。
--
-- 写入分工：
--   core   配置表（云账号、模板、栈、修订、引用、销毁许可）、计划与审批、运行的建单与落账、栈状态机。
--   引擎   运行的领取 / 租约 / 结束、栈锁与围栏令牌、状态版本与资源清单、日志与进度事件、未采纳状态入库、
--          执行节点心跳。云凭据与敏感变量的密文只有引擎解密（core 只加密写入）。
--
-- 状态文件与计划文件存在本库（加密的 bytea），不放对象存储：状态写入与序号递增在同一事务里，
-- 不存在「对象写了而索引没写」的中间态，备份恢复也只有一份数据。

-- ---------------------------------------------------------------------------
-- 全局控制：暂停开关与恢复纪元（单行表）
-- ---------------------------------------------------------------------------

CREATE TABLE provision_control (
    id             smallint     PRIMARY KEY DEFAULT 1,
    paused         boolean      NOT NULL DEFAULT false,
    pause_reason   varchar(255) NOT NULL DEFAULT '',
    pause_user     uuid         NULL,
    pause_time     timestamptz  NULL,
    recovery_epoch integer      NOT NULL DEFAULT 0,
    recovery_user  uuid         NULL,
    recovery_time  timestamptz  NULL,
    update_time    timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_provision_control_single CHECK (id = 1)
);
COMMENT ON TABLE provision_control IS '资源编排的全局控制，只有 id = 1 一行：暂停执行开关、恢复纪元';
COMMENT ON COLUMN provision_control.id IS '固定为 1';
COMMENT ON COLUMN provision_control.paused IS '全局暂停：为真时不再派发会改动云上资源的运行，已在执行的不受影响，只读核对照常';
COMMENT ON COLUMN provision_control.pause_reason IS '暂停原因';
COMMENT ON COLUMN provision_control.pause_user IS '最近一次开关暂停的用户 ID';
COMMENT ON COLUMN provision_control.pause_time IS '最近一次开关暂停的时间';
COMMENT ON COLUMN provision_control.recovery_epoch IS '恢复纪元：从备份恢复后声明一次即加一；运行、计划、销毁许可记着建立时的纪元，不等于当前值的一律作废';
COMMENT ON COLUMN provision_control.recovery_user IS '最近一次声明恢复的用户 ID';
COMMENT ON COLUMN provision_control.recovery_time IS '最近一次声明恢复的时间';
COMMENT ON COLUMN provision_control.update_time IS '最后更新时间';
INSERT INTO provision_control (id) VALUES (1) ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- 配置表
-- ---------------------------------------------------------------------------

CREATE TABLE provision_account (
    id               uuid         PRIMARY KEY,
    name             varchar(64)  NOT NULL,
    provider         varchar(32)  NOT NULL,
    description      varchar(255) NOT NULL DEFAULT '',
    read_env         bytea        NOT NULL,
    write_env        bytea        NOT NULL,
    write_fenceable  boolean      NOT NULL DEFAULT false,
    allow_production boolean      NOT NULL DEFAULT false,
    max_concurrency  integer      NOT NULL DEFAULT 3,
    paused           boolean      NOT NULL DEFAULT false,
    pause_reason     varchar(255) NOT NULL DEFAULT '',
    version          integer      NOT NULL DEFAULT 1,
    create_time      timestamptz  NOT NULL DEFAULT now(),
    update_time      timestamptz  NOT NULL DEFAULT now(),
    delete_time      timestamptz  NULL,
    create_user      uuid         NULL,
    update_user      uuid         NULL,
    delete_user      uuid         NULL,
    CONSTRAINT ck_provision_account_concurrency CHECK (max_concurrency BETWEEN 1 AND 20)
);
COMMENT ON TABLE provision_account IS '资源编排的云账号：只读凭据与写凭据分开存放，软删；core 只加密写入，引擎派发任务时解密';
COMMENT ON COLUMN provision_account.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_account.name IS '名称，未删除行内唯一';
COMMENT ON COLUMN provision_account.provider IS '云厂商标识（如 alicloud、tencentcloud），仅用于展示与筛选';
COMMENT ON COLUMN provision_account.description IS '说明';
COMMENT ON COLUMN provision_account.read_env IS '只读凭据：环境变量名到取值的 JSON，kit/secretbox 密文；计划、核对、状态同步用；只写不读';
COMMENT ON COLUMN provision_account.write_env IS '写凭据：同上；只下发给执行类运行；只写不读';
COMMENT ON COLUMN provision_account.write_fenceable IS '写凭据是否是可按租约续取的短时临时凭据；长期密钥为假，节点失联后只能靠运行时限兜底';
COMMENT ON COLUMN provision_account.allow_production IS '是否允许生产环境的栈用本账号执行；写凭据不可围栏时须由管理员显式打开';
COMMENT ON COLUMN provision_account.max_concurrency IS '本账号同时进行的运行数上限（云接口配额是账号内全部栈共用的）';
COMMENT ON COLUMN provision_account.paused IS '暂停本账号：不再派发会改动云上资源的运行';
COMMENT ON COLUMN provision_account.pause_reason IS '暂停原因';
COMMENT ON COLUMN provision_account.version IS '乐观锁版本号，每次更新 +1';
COMMENT ON COLUMN provision_account.create_time IS '创建时间';
COMMENT ON COLUMN provision_account.update_time IS '最后更新时间';
COMMENT ON COLUMN provision_account.delete_time IS '软删除时间，NULL=未删除';
COMMENT ON COLUMN provision_account.create_user IS '创建人用户 ID';
COMMENT ON COLUMN provision_account.update_user IS '最后更新人用户 ID';
COMMENT ON COLUMN provision_account.delete_user IS '删除人用户 ID';
CREATE UNIQUE INDEX uk_provision_account_name ON provision_account (name) WHERE delete_time IS NULL;

CREATE TABLE provision_template (
    id          uuid         PRIMARY KEY,
    name        varchar(64)  NOT NULL,
    layer       varchar(16)  NOT NULL DEFAULT 'other',
    description varchar(255) NOT NULL DEFAULT '',
    enabled     boolean      NOT NULL DEFAULT true,
    version     integer      NOT NULL DEFAULT 1,
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    delete_time timestamptz  NULL,
    create_user uuid         NULL,
    update_user uuid         NULL,
    delete_user uuid         NULL,
    CONSTRAINT ck_provision_template_layer CHECK (layer IN ('network', 'data', 'compute', 'other'))
);
COMMENT ON TABLE provision_template IS '资源模板：一个模块的登记，软删；内容在不可变的版本里';
COMMENT ON COLUMN provision_template.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_template.name IS '名称，未删除行内唯一';
COMMENT ON COLUMN provision_template.layer IS '分层：network=网络基础层 data=数据层 compute=计算层 other=其它';
COMMENT ON COLUMN provision_template.description IS '说明';
COMMENT ON COLUMN provision_template.enabled IS '是否启用；停用后不能用它新建栈或升级，已有的栈不受影响';
COMMENT ON COLUMN provision_template.version IS '乐观锁版本号，每次更新 +1';
COMMENT ON COLUMN provision_template.create_time IS '创建时间';
COMMENT ON COLUMN provision_template.update_time IS '最后更新时间';
COMMENT ON COLUMN provision_template.delete_time IS '软删除时间，NULL=未删除';
COMMENT ON COLUMN provision_template.create_user IS '创建人用户 ID';
COMMENT ON COLUMN provision_template.update_user IS '最后更新人用户 ID';
COMMENT ON COLUMN provision_template.delete_user IS '删除人用户 ID';
CREATE UNIQUE INDEX uk_provision_template_name ON provision_template (name) WHERE delete_time IS NULL;

CREATE TABLE provision_template_version (
    id              uuid         PRIMARY KEY,
    template_id     uuid         NOT NULL REFERENCES provision_template (id),
    label           varchar(32)  NOT NULL,
    note            varchar(255) NOT NULL DEFAULT '',
    files           jsonb        NOT NULL,
    files_sha256    char(64)     NOT NULL,
    variables       jsonb        NOT NULL DEFAULT '[]',
    providers       jsonb        NOT NULL DEFAULT '[]',
    protected_types jsonb        NOT NULL DEFAULT '[]',
    create_time     timestamptz  NOT NULL DEFAULT now(),
    create_user     uuid         NULL
);
COMMENT ON TABLE provision_template_version IS '模板版本：内容不可变，只增不改不删；栈的修订固定引用其中一个';
COMMENT ON COLUMN provision_template_version.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_template_version.template_id IS '所属模板 provision_template.id';
COMMENT ON COLUMN provision_template_version.label IS '版本标签，同一模板内唯一';
COMMENT ON COLUMN provision_template_version.note IS '版本说明';
COMMENT ON COLUMN provision_template_version.files IS '模块的全部文件：相对路径到文本内容的 JSON 对象';
COMMENT ON COLUMN provision_template_version.files_sha256 IS '文件集合的摘要（kit/provisioncontract.FilesDigest），节点落盘前核对';
COMMENT ON COLUMN provision_template_version.variables IS '变量的表单定义（kit/provisioncontract.Variable 数组）';
COMMENT ON COLUMN provision_template_version.providers IS '允许使用的 provider 来源地址（字符串数组）';
COMMENT ON COLUMN provision_template_version.protected_types IS '本模板额外登记的有状态资源类型（字符串数组），与平台内置清单合并';
COMMENT ON COLUMN provision_template_version.create_time IS '创建时间';
COMMENT ON COLUMN provision_template_version.create_user IS '创建人用户 ID';
CREATE UNIQUE INDEX uk_provision_template_version_label ON provision_template_version (template_id, label);

CREATE TABLE provision_stack (
    id                  uuid         PRIMARY KEY,
    name                varchar(64)  NOT NULL,
    description         varchar(255) NOT NULL DEFAULT '',
    template_id         uuid         NOT NULL REFERENCES provision_template (id),
    account_id          uuid         NOT NULL REFERENCES provision_account (id),
    region              varchar(64)  NOT NULL,
    env                 varchar(64)  NOT NULL DEFAULT '',
    production          boolean      NOT NULL DEFAULT false,
    tier                varchar(16)  NOT NULL DEFAULT 'standard',
    owner_user          uuid         NOT NULL,
    destroy_protect     boolean      NOT NULL DEFAULT false,
    protect_off_user    uuid         NULL,
    status              varchar(16)  NOT NULL DEFAULT 'empty',
    current_revision_id uuid         NULL,
    active_run_id       uuid         NULL,
    active_plan_id      uuid         NULL,
    state_serial        bigint       NOT NULL DEFAULT 0,
    state_lineage       varchar(64)  NOT NULL DEFAULT '',
    resource_count      integer      NOT NULL DEFAULT 0,
    lock_run_id         uuid         NULL,
    lock_token          bigint       NOT NULL DEFAULT 0,
    lock_until          timestamptz  NULL,
    fence_until         timestamptz  NULL,
    unknown_run_id      uuid         NULL,
    last_check_time     timestamptz  NULL,
    recovery_epoch      integer      NOT NULL DEFAULT 0,
    version             integer      NOT NULL DEFAULT 1,
    create_time         timestamptz  NOT NULL DEFAULT now(),
    update_time         timestamptz  NOT NULL DEFAULT now(),
    delete_time         timestamptz  NULL,
    create_user         uuid         NULL,
    update_user         uuid         NULL,
    delete_user         uuid         NULL,
    CONSTRAINT ck_provision_stack_status CHECK (status IN ('empty', 'synced', 'partial', 'needs_check', 'drifted', 'destroyed')),
    CONSTRAINT ck_provision_stack_tier CHECK (tier IN ('standard', 'strict')),
    CONSTRAINT ck_provision_stack_serial CHECK (state_serial >= 0 AND lock_token >= 0)
);
COMMENT ON TABLE provision_stack IS '资源栈：模板 + 一组变量 + 一份状态，对应一组一起创建、变更、销毁的云资源；软删（只有空栈与已销毁的栈可删）';
COMMENT ON COLUMN provision_stack.id IS '主键，UUIDv7，应用侧生成；同时是资源上栈标签的取值';
COMMENT ON COLUMN provision_stack.name IS '名称，未删除行内唯一';
COMMENT ON COLUMN provision_stack.description IS '说明';
COMMENT ON COLUMN provision_stack.template_id IS '所用模板 provision_template.id，建栈后不可修改';
COMMENT ON COLUMN provision_stack.account_id IS '云账号 provision_account.id，建栈后不可修改';
COMMENT ON COLUMN provision_stack.region IS '地域，建栈后不可修改';
COMMENT ON COLUMN provision_stack.env IS '环境标识（展示与筛选用）';
COMMENT ON COLUMN provision_stack.production IS '是否生产环境：为真时栈内全部资源受保护，建栈后不可修改';
COMMENT ON COLUMN provision_stack.tier IS '档位：standard=标准档 strict=严格档';
COMMENT ON COLUMN provision_stack.owner_user IS '栈负责人用户 ID';
COMMENT ON COLUMN provision_stack.destroy_protect IS '禁止销毁开关：打开时任何销毁或替换都被拦截；生产环境的栈缺省打开';
COMMENT ON COLUMN provision_stack.protect_off_user IS '最近一次关闭「禁止销毁」开关的用户 ID；此人不能批准本栈的销毁许可';
COMMENT ON COLUMN provision_stack.status IS '稳定状态：empty=空 synced=已同步 partial=部分完成 needs_check=需要核对 drifted=漂移待处理 destroyed=已销毁';
COMMENT ON COLUMN provision_stack.current_revision_id IS '最近一次成功执行所用的修订 provision_revision.id';
COMMENT ON COLUMN provision_stack.active_run_id IS '在途的运行 provision_run.id；非空期间不能再发起任何运行（提交时的单写者）';
COMMENT ON COLUMN provision_stack.active_plan_id IS '占着「当前计划」位的计划 provision_plan.id（待审批 / 已批准 / 执行中）';
COMMENT ON COLUMN provision_stack.state_serial IS '平台的状态序号：每采纳一份状态加一；0 = 从未写过状态';
COMMENT ON COLUMN provision_stack.state_lineage IS '状态文件的谱系标识：第一次写入时登记，之后每次写入必须一致';
COMMENT ON COLUMN provision_stack.resource_count IS '当前状态里的资源实例数';
COMMENT ON COLUMN provision_stack.lock_run_id IS '持有栈锁的运行；NULL = 未加锁';
COMMENT ON COLUMN provision_stack.lock_token IS '围栏令牌：每次加锁递增，状态写入必须带当前值';
COMMENT ON COLUMN provision_stack.lock_until IS '栈锁的租约到期时间';
COMMENT ON COLUMN provision_stack.fence_until IS '在此时间之前不允许任何会写状态的运行：节点失联后，旧的执行最迟到此时无法再写云';
COMMENT ON COLUMN provision_stack.unknown_run_id IS '最近一次结果未知的执行类运行：提示可能存在已创建而未入状态的资源';
COMMENT ON COLUMN provision_stack.last_check_time IS '最近一次只读核对完成的时间';
COMMENT ON COLUMN provision_stack.recovery_epoch IS '最近一次核对通过时的恢复纪元；小于全局纪元的栈只允许只读核对';
COMMENT ON COLUMN provision_stack.version IS '乐观锁版本号，每次更新 +1';
COMMENT ON COLUMN provision_stack.create_time IS '创建时间';
COMMENT ON COLUMN provision_stack.update_time IS '最后更新时间';
COMMENT ON COLUMN provision_stack.delete_time IS '软删除时间，NULL=未删除';
COMMENT ON COLUMN provision_stack.create_user IS '创建人用户 ID';
COMMENT ON COLUMN provision_stack.update_user IS '最后更新人用户 ID';
COMMENT ON COLUMN provision_stack.delete_user IS '删除人用户 ID';
CREATE UNIQUE INDEX uk_provision_stack_name ON provision_stack (name) WHERE delete_time IS NULL;
CREATE INDEX idx_provision_stack_account ON provision_stack (account_id) WHERE delete_time IS NULL;
CREATE INDEX idx_provision_stack_check ON provision_stack (last_check_time NULLS FIRST, id) WHERE delete_time IS NULL AND status <> 'destroyed';

CREATE TABLE provision_revision (
    id                  uuid         PRIMARY KEY,
    stack_id            uuid         NOT NULL REFERENCES provision_stack (id),
    seq                 integer      NOT NULL,
    template_version_id uuid         NOT NULL REFERENCES provision_template_version (id),
    variables           jsonb        NOT NULL DEFAULT '{}',
    secret_variables    bytea        NULL,
    secret_names        jsonb        NOT NULL DEFAULT '[]',
    refs                jsonb        NOT NULL DEFAULT '[]',
    upgrade             boolean      NOT NULL DEFAULT false,
    note                varchar(255) NOT NULL DEFAULT '',
    create_time         timestamptz  NOT NULL DEFAULT now(),
    create_user         uuid         NULL
);
COMMENT ON TABLE provision_revision IS '修订：一次输入的不可变快照（模板版本 + 变量 + 跨栈引用取值），只增不改';
COMMENT ON COLUMN provision_revision.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_revision.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_revision.seq IS '栈内序号，从 1 递增';
COMMENT ON COLUMN provision_revision.template_version_id IS '模板版本 provision_template_version.id';
COMMENT ON COLUMN provision_revision.variables IS '非敏感变量：变量名到 JSON 字面量';
COMMENT ON COLUMN provision_revision.secret_variables IS '敏感变量：变量名到 JSON 字面量的对象，kit/secretbox 密文；NULL = 没有敏感变量';
COMMENT ON COLUMN provision_revision.secret_names IS '已取值的敏感变量名（字符串数组，升序）：core 不能解密 secret_variables，靠它回显「哪些已设置」并判定沿用';
COMMENT ON COLUMN provision_revision.refs IS '跨栈引用的取值快照（kit/provisioncontract.ReferenceSnapshot 数组）';
COMMENT ON COLUMN provision_revision.upgrade IS '是否只升级了模板版本而变量未变：这类修订引出的资源变更在审批页单独提示';
COMMENT ON COLUMN provision_revision.note IS '变更说明';
COMMENT ON COLUMN provision_revision.create_time IS '创建时间';
COMMENT ON COLUMN provision_revision.create_user IS '创建人用户 ID';
CREATE UNIQUE INDEX uk_provision_revision_seq ON provision_revision (stack_id, seq);

CREATE TABLE provision_stack_reference (
    id              uuid         PRIMARY KEY,
    stack_id        uuid         NOT NULL REFERENCES provision_stack (id),
    variable        varchar(64)  NOT NULL,
    source_stack_id uuid         NOT NULL REFERENCES provision_stack (id),
    output          varchar(128) NOT NULL,
    create_time     timestamptz  NOT NULL DEFAULT now(),
    create_user     uuid         NULL,
    CONSTRAINT ck_provision_stack_reference_self CHECK (stack_id <> source_stack_id)
);
COMMENT ON TABLE provision_stack_reference IS '跨栈引用：上层栈的一个变量取自下层栈的一个输出；只读、单向、不成环';
COMMENT ON COLUMN provision_stack_reference.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_stack_reference.stack_id IS '上层栈（引用方）provision_stack.id';
COMMENT ON COLUMN provision_stack_reference.variable IS '注入到上层栈的变量名';
COMMENT ON COLUMN provision_stack_reference.source_stack_id IS '下层栈（被引用方）provision_stack.id；被引用期间不能销毁';
COMMENT ON COLUMN provision_stack_reference.output IS '下层栈的输出名';
COMMENT ON COLUMN provision_stack_reference.create_time IS '创建时间';
COMMENT ON COLUMN provision_stack_reference.create_user IS '创建人用户 ID';
CREATE UNIQUE INDEX uk_provision_stack_reference_variable ON provision_stack_reference (stack_id, variable);
CREATE INDEX idx_provision_stack_reference_source ON provision_stack_reference (source_stack_id);

CREATE TABLE provision_runner (
    id            uuid         PRIMARY KEY,
    name          varchar(64)  NOT NULL,
    description   varchar(255) NOT NULL DEFAULT '',
    token_hash    bytea        NOT NULL,
    enabled       boolean      NOT NULL DEFAULT true,
    agent_version varchar(64)  NOT NULL DEFAULT '',
    hostname      varchar(255) NOT NULL DEFAULT '',
    capacity      integer      NOT NULL DEFAULT 0,
    running       integer      NOT NULL DEFAULT 0,
    draining      boolean      NOT NULL DEFAULT false,
    contract      integer      NOT NULL DEFAULT 0,
    last_seen     timestamptz  NULL,
    version       integer      NOT NULL DEFAULT 1,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    update_time   timestamptz  NOT NULL DEFAULT now(),
    delete_time   timestamptz  NULL,
    create_user   uuid         NULL,
    update_user   uuid         NULL,
    delete_user   uuid         NULL
);
COMMENT ON TABLE provision_runner IS '资源编排的执行节点登记，软删；节点不连库，心跳由引擎回写';
COMMENT ON COLUMN provision_runner.id IS '主键，UUIDv7，应用侧生成；接入令牌的前半段';
COMMENT ON COLUMN provision_runner.name IS '名称，未删除行内唯一';
COMMENT ON COLUMN provision_runner.description IS '说明';
COMMENT ON COLUMN provision_runner.token_hash IS '接入令牌密钥的 SHA-256；明文只在创建与重置时返回一次';
COMMENT ON COLUMN provision_runner.enabled IS '是否启用；停用后不再领取，在途运行的上报仍被接受';
COMMENT ON COLUMN provision_runner.agent_version IS '节点程序版本（心跳上报）';
COMMENT ON COLUMN provision_runner.hostname IS '节点主机名（心跳上报）';
COMMENT ON COLUMN provision_runner.capacity IS '可同时执行的运行数（心跳上报）';
COMMENT ON COLUMN provision_runner.running IS '正在执行的运行数（心跳上报）';
COMMENT ON COLUMN provision_runner.draining IS '节点是否正在排空（心跳上报）';
COMMENT ON COLUMN provision_runner.contract IS '节点支持的契约版本（心跳上报）';
COMMENT ON COLUMN provision_runner.last_seen IS '最近一次心跳时间';
COMMENT ON COLUMN provision_runner.version IS '乐观锁版本号，每次更新 +1';
COMMENT ON COLUMN provision_runner.create_time IS '创建时间';
COMMENT ON COLUMN provision_runner.update_time IS '最后更新时间';
COMMENT ON COLUMN provision_runner.delete_time IS '软删除时间，NULL=未删除';
COMMENT ON COLUMN provision_runner.create_user IS '创建人用户 ID';
COMMENT ON COLUMN provision_runner.update_user IS '最后更新人用户 ID';
COMMENT ON COLUMN provision_runner.delete_user IS '删除人用户 ID';
CREATE UNIQUE INDEX uk_provision_runner_name ON provision_runner (name) WHERE delete_time IS NULL;

-- ---------------------------------------------------------------------------
-- 运行表
-- ---------------------------------------------------------------------------

CREATE TABLE provision_run (
    id               uuid          PRIMARY KEY,
    stack_id         uuid          NOT NULL REFERENCES provision_stack (id),
    account_id       uuid          NOT NULL REFERENCES provision_account (id),
    revision_id      uuid          NOT NULL REFERENCES provision_revision (id),
    plan_id          uuid          NULL,
    kind             varchar(16)   NOT NULL,
    destroy          boolean       NOT NULL DEFAULT false,
    status           varchar(16)   NOT NULL DEFAULT 'queued',
    outcome          varchar(16)   NOT NULL DEFAULT '',
    applied          boolean       NOT NULL DEFAULT false,
    error            varchar(2048) NOT NULL DEFAULT '',
    result           jsonb         NULL,
    changeset        jsonb         NULL,
    changeset_digest char(64)      NULL,
    drift            jsonb         NULL,
    base_serial      bigint        NOT NULL DEFAULT 0,
    recovery_epoch   integer       NOT NULL DEFAULT 0,
    timeout_s        integer       NOT NULL,
    creator          uuid          NULL,
    stop_requested   boolean       NOT NULL DEFAULT false,
    stop_user        uuid          NULL,
    runner_id        uuid          NULL,
    lease_token      varchar(64)   NULL,
    lease_until      timestamptz   NULL,
    fence_token      bigint        NOT NULL DEFAULT 0,
    deadline_time    timestamptz   NULL,
    log_seq          bigint        NOT NULL DEFAULT 0,
    log_bytes        bigint        NOT NULL DEFAULT 0,
    log_truncated    boolean       NOT NULL DEFAULT false,
    event_seq        bigint        NOT NULL DEFAULT 0,
    create_time      timestamptz   NOT NULL DEFAULT now(),
    start_time       timestamptz   NULL,
    finish_time      timestamptz   NULL,
    settle_time      timestamptz   NULL,
    CONSTRAINT ck_provision_run_kind CHECK (kind IN ('plan', 'apply', 'check', 'sync')),
    CONSTRAINT ck_provision_run_status CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'unknown', 'canceled')),
    CONSTRAINT ck_provision_run_apply_plan CHECK (kind <> 'apply' OR plan_id IS NOT NULL),
    CONSTRAINT ck_provision_run_timeout CHECK (timeout_s BETWEEN 60 AND 86400)
);
COMMENT ON TABLE provision_run IS '运行：一次计划、执行、只读核对或状态同步的过程与结果；core 建单与落账，引擎推进状态';
COMMENT ON COLUMN provision_run.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_run.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_run.account_id IS '云账号 provision_account.id（冗余，按账号限并发用）';
COMMENT ON COLUMN provision_run.revision_id IS '所用修订 provision_revision.id';
COMMENT ON COLUMN provision_run.plan_id IS '执行类运行要执行的计划 provision_plan.id；其余类型为 NULL';
COMMENT ON COLUMN provision_run.kind IS '类型：plan=计划 apply=执行 check=只读核对 sync=状态跟随实际';
COMMENT ON COLUMN provision_run.destroy IS '是否整栈销毁（计划类生成销毁计划）';
COMMENT ON COLUMN provision_run.status IS '状态：queued=排队中 running=执行中 succeeded=成功 failed=失败 unknown=结果未知（节点失联）canceled=已撤销';
COMMENT ON COLUMN provision_run.outcome IS '节点上报的结束方式（kit/provisioncontract.Outcome*）；未结束或节点失联为空';
COMMENT ON COLUMN provision_run.applied IS '执行类：是否已调用过执行器的执行命令（为真即云上资源可能已被改动）';
COMMENT ON COLUMN provision_run.error IS '失败原因（已打码，不含凭据）';
COMMENT ON COLUMN provision_run.result IS '结果摘要（kit/provisioncontract.RunResult）';
COMMENT ON COLUMN provision_run.changeset IS '计划类：生成的中性变更集（kit/provisioncontract.ChangeSet，已打码）';
COMMENT ON COLUMN provision_run.changeset_digest IS '变更集摘要（十六进制 SHA-256）';
COMMENT ON COLUMN provision_run.drift IS '实际与状态的差异（kit/provisioncontract.ChangeSet）；无差异为 NULL';
COMMENT ON COLUMN provision_run.base_serial IS '建单时栈的状态序号；领取时与栈的当前序号不一致则不派发';
COMMENT ON COLUMN provision_run.recovery_epoch IS '建单时的恢复纪元；不等于当前纪元的排队运行被撤销';
COMMENT ON COLUMN provision_run.timeout_s IS '运行的最长时限（秒）：到时节点先发中断、等收尾';
COMMENT ON COLUMN provision_run.creator IS '发起人用户 ID；定时核对为 NULL';
COMMENT ON COLUMN provision_run.stop_requested IS '是否已请求紧急停止；节点在下一次上报时得知';
COMMENT ON COLUMN provision_run.stop_user IS '请求紧急停止的用户 ID';
COMMENT ON COLUMN provision_run.runner_id IS '领取本次运行的节点 provision_runner.id';
COMMENT ON COLUMN provision_run.lease_token IS '领取令牌：节点上报、结束、读写状态时须携带';
COMMENT ON COLUMN provision_run.lease_until IS '租约到期时间；到期未续即判定节点失联，运行记为结果未知，绝不重派';
COMMENT ON COLUMN provision_run.fence_token IS '领取时拿到的围栏令牌（等于当时栈的 lock_token）';
COMMENT ON COLUMN provision_run.deadline_time IS '运行的最迟结束时间（开始时间 + 时限 + 收尾宽限）；节点失联后栈的 fence_until 取它';
COMMENT ON COLUMN provision_run.log_seq IS '已收到的最大日志序号';
COMMENT ON COLUMN provision_run.log_bytes IS '已收到的日志字节数';
COMMENT ON COLUMN provision_run.log_truncated IS '日志是否因超出上限被截断';
COMMENT ON COLUMN provision_run.event_seq IS '已收到的最大进度事件序号';
COMMENT ON COLUMN provision_run.create_time IS '提交时间';
COMMENT ON COLUMN provision_run.start_time IS '开始执行时间（被节点领取）';
COMMENT ON COLUMN provision_run.finish_time IS '结束时间';
COMMENT ON COLUMN provision_run.settle_time IS '控制面落账时间：结果已反映到栈状态与计划；NULL = 尚未落账';
CREATE INDEX idx_provision_run_queue ON provision_run (create_time, id) WHERE status = 'queued';
CREATE INDEX idx_provision_run_lease ON provision_run (lease_until) WHERE status = 'running';
CREATE INDEX idx_provision_run_account_running ON provision_run (account_id) WHERE status = 'running';
CREATE INDEX idx_provision_run_unsettled ON provision_run (finish_time, id) WHERE settle_time IS NULL AND status IN ('succeeded', 'failed', 'unknown', 'canceled');
CREATE INDEX idx_provision_run_stack ON provision_run (stack_id, create_time DESC);
CREATE INDEX idx_provision_run_create_time ON provision_run (create_time DESC, id DESC);

CREATE TABLE provision_run_blob (
    run_id      uuid        NOT NULL REFERENCES provision_run (id) ON DELETE CASCADE,
    kind        varchar(16) NOT NULL,
    sha256      char(64)    NOT NULL,
    size        integer     NOT NULL,
    content     bytea       NOT NULL,
    create_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, kind),
    CONSTRAINT ck_provision_run_blob_kind CHECK (kind IN ('plan_file'))
);
COMMENT ON TABLE provision_run_blob IS '运行产出的二进制内容：计划类运行生成的计划文件，执行时原样取回；计划结束后由引擎清理';
COMMENT ON COLUMN provision_run_blob.run_id IS '产出它的运行 provision_run.id';
COMMENT ON COLUMN provision_run_blob.kind IS '内容类型：plan_file=执行器的计划文件';
COMMENT ON COLUMN provision_run_blob.sha256 IS '明文的 SHA-256（十六进制），取回时核对';
COMMENT ON COLUMN provision_run_blob.size IS '明文字节数';
COMMENT ON COLUMN provision_run_blob.content IS '内容：gzip 压缩后经 kit/secretbox 加密（计划文件里有敏感值）';
COMMENT ON COLUMN provision_run_blob.create_time IS '写入时间';

CREATE TABLE provision_run_log (
    run_id      uuid        NOT NULL REFERENCES provision_run (id) ON DELETE CASCADE,
    seq         bigint      NOT NULL,
    content     text        NOT NULL,
    create_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, seq)
);
COMMENT ON TABLE provision_run_log IS '运行日志（已由节点打码），按块追加；超过保留期由引擎清理';
COMMENT ON COLUMN provision_run_log.run_id IS '所属运行 provision_run.id';
COMMENT ON COLUMN provision_run_log.seq IS '块序号，从 1 开始连续递增；重复上报同一序号是空操作';
COMMENT ON COLUMN provision_run_log.content IS '日志内容';
COMMENT ON COLUMN provision_run_log.create_time IS '写入时间';
CREATE INDEX idx_provision_run_log_create_time ON provision_run_log USING brin (create_time);

CREATE TABLE provision_run_event (
    run_id         uuid          NOT NULL REFERENCES provision_run (id) ON DELETE CASCADE,
    seq            bigint        NOT NULL,
    address        varchar(512)  NOT NULL,
    action         varchar(16)   NOT NULL,
    phase          varchar(16)   NOT NULL,
    message        varchar(2048) NOT NULL DEFAULT '',
    elapsed_millis bigint        NOT NULL DEFAULT 0,
    create_time    timestamptz   NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, seq)
);
COMMENT ON TABLE provision_run_event IS '运行的资源级进度事件：开始、完成、失败及原因';
COMMENT ON COLUMN provision_run_event.run_id IS '所属运行 provision_run.id';
COMMENT ON COLUMN provision_run_event.seq IS '事件序号，从 1 开始连续递增；重复上报同一序号是空操作';
COMMENT ON COLUMN provision_run_event.address IS '资源实例地址';
COMMENT ON COLUMN provision_run_event.action IS '动作：create update delete（替换拆成一次 delete 与一次 create）';
COMMENT ON COLUMN provision_run_event.phase IS '阶段：start complete errored';
COMMENT ON COLUMN provision_run_event.message IS '失败原因（已打码）';
COMMENT ON COLUMN provision_run_event.elapsed_millis IS '自运行开始的毫秒数（节点单调时钟）';
COMMENT ON COLUMN provision_run_event.create_time IS '写入时间';

-- ---------------------------------------------------------------------------
-- 计划、审批、销毁许可
-- ---------------------------------------------------------------------------

CREATE TABLE provision_plan (
    id               uuid         PRIMARY KEY,
    stack_id         uuid         NOT NULL REFERENCES provision_stack (id),
    revision_id      uuid         NOT NULL REFERENCES provision_revision (id),
    run_id           uuid         NOT NULL REFERENCES provision_run (id),
    status           varchar(16)  NOT NULL,
    destroy          boolean      NOT NULL DEFAULT false,
    base_serial      bigint       NOT NULL,
    changeset        jsonb        NOT NULL,
    changeset_digest char(64)     NOT NULL,
    count_create     integer      NOT NULL DEFAULT 0,
    count_update     integer      NOT NULL DEFAULT 0,
    count_replace    integer      NOT NULL DEFAULT 0,
    count_delete     integer      NOT NULL DEFAULT 0,
    guard            jsonb        NOT NULL DEFAULT '[]',
    elevated         boolean      NOT NULL DEFAULT false,
    permit_id        uuid         NULL,
    expire_time      timestamptz  NOT NULL,
    execute_after    timestamptz  NULL,
    apply_run_id     uuid         NULL,
    void_reason      varchar(255) NOT NULL DEFAULT '',
    recovery_epoch   integer      NOT NULL DEFAULT 0,
    creator          uuid         NULL,
    version          integer      NOT NULL DEFAULT 1,
    create_time      timestamptz  NOT NULL DEFAULT now(),
    update_time      timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_provision_plan_status CHECK (status IN ('blocked', 'pending', 'approved', 'rejected', 'applying', 'applied', 'failed', 'void', 'expired', 'no_changes'))
);
COMMENT ON TABLE provision_plan IS '计划：一次计划类运行生成的中性变更集及其审批、执行情况；审批人看到的就是要执行的';
COMMENT ON COLUMN provision_plan.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_plan.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_plan.revision_id IS '所用修订 provision_revision.id';
COMMENT ON COLUMN provision_plan.run_id IS '生成它的计划类运行 provision_run.id；计划文件挂在该运行的 provision_run_blob 上';
COMMENT ON COLUMN provision_plan.status IS '状态：blocked=被守卫拦截 pending=待审批 approved=已批准 rejected=未通过 applying=执行中 applied=已执行 failed=执行失败或结果未知 void=作废 expired=已过期 no_changes=无变更';
COMMENT ON COLUMN provision_plan.destroy IS '是否整栈销毁';
COMMENT ON COLUMN provision_plan.base_serial IS '计划所基于的栈状态序号；执行时与栈的当前序号不一致即作废';
COMMENT ON COLUMN provision_plan.changeset IS '中性变更集（kit/provisioncontract.ChangeSet，已规范化、已打码）';
COMMENT ON COLUMN provision_plan.changeset_digest IS '变更集摘要：节点执行前从计划文件重新导出变更集并与之比对';
COMMENT ON COLUMN provision_plan.count_create IS '新增的资源数';
COMMENT ON COLUMN provision_plan.count_update IS '修改的资源数';
COMMENT ON COLUMN provision_plan.count_replace IS '替换的资源数';
COMMENT ON COLUMN provision_plan.count_delete IS '销毁的资源数';
COMMENT ON COLUMN provision_plan.guard IS '计划守卫的发现（kit/provisioncontract.GuardFinding 数组）';
COMMENT ON COLUMN provision_plan.elevated IS '是否需要更高一级的第二个批准人（销毁或替换过多、整栈销毁、使用了销毁许可）';
COMMENT ON COLUMN provision_plan.permit_id IS '本计划消耗的销毁许可 provision_destroy_permit.id';
COMMENT ON COLUMN provision_plan.expire_time IS '有效期截止时间；到期未执行即过期';
COMMENT ON COLUMN provision_plan.execute_after IS '冷静期截止时间：批准后在此之前不执行，期间可撤销；NULL = 无冷静期';
COMMENT ON COLUMN provision_plan.apply_run_id IS '执行它的运行 provision_run.id';
COMMENT ON COLUMN provision_plan.void_reason IS '作废、过期、撤回的原因';
COMMENT ON COLUMN provision_plan.recovery_epoch IS '建立时的恢复纪元；不等于当前纪元即作废';
COMMENT ON COLUMN provision_plan.creator IS '申请人用户 ID（发起计划的人）；不能审批自己的计划';
COMMENT ON COLUMN provision_plan.version IS '乐观锁版本号，每次更新 +1';
COMMENT ON COLUMN provision_plan.create_time IS '创建时间';
COMMENT ON COLUMN provision_plan.update_time IS '最后更新时间';
CREATE UNIQUE INDEX uk_provision_plan_run ON provision_plan (run_id);
CREATE INDEX idx_provision_plan_stack ON provision_plan (stack_id, create_time DESC);
CREATE INDEX idx_provision_plan_open ON provision_plan (expire_time) WHERE status IN ('pending', 'approved');
CREATE INDEX idx_provision_plan_ready ON provision_plan (execute_after NULLS FIRST, id) WHERE status = 'approved';

CREATE TABLE provision_approval (
    id          uuid         PRIMARY KEY,
    target_kind varchar(16)  NOT NULL,
    target_id   uuid         NOT NULL,
    user_id     uuid         NOT NULL,
    elevated    boolean      NOT NULL DEFAULT false,
    approved    boolean      NOT NULL,
    comment     varchar(512) NOT NULL DEFAULT '',
    create_time timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_provision_approval_target CHECK (target_kind IN ('plan', 'permit'))
);
COMMENT ON TABLE provision_approval IS '计划与销毁许可的审批意见：一人对一个对象只能表态一次，只增不改';
COMMENT ON COLUMN provision_approval.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_approval.target_kind IS '对象类型：plan=计划 permit=销毁许可';
COMMENT ON COLUMN provision_approval.target_id IS '对象 ID';
COMMENT ON COLUMN provision_approval.user_id IS '审批人用户 ID';
COMMENT ON COLUMN provision_approval.elevated IS '是否以更高一级的审批权限表态';
COMMENT ON COLUMN provision_approval.approved IS '是否同意';
COMMENT ON COLUMN provision_approval.comment IS '审批意见';
COMMENT ON COLUMN provision_approval.create_time IS '表态时间';
CREATE UNIQUE INDEX uk_provision_approval_user ON provision_approval (target_kind, target_id, user_id);

CREATE TABLE provision_destroy_permit (
    id             uuid         PRIMARY KEY,
    stack_id       uuid         NOT NULL REFERENCES provision_stack (id),
    status         varchar(16)  NOT NULL DEFAULT 'pending',
    whole_stack    boolean      NOT NULL DEFAULT false,
    targets        jsonb        NOT NULL DEFAULT '[]',
    reason         varchar(512) NOT NULL,
    backup_note    varchar(512) NOT NULL,
    expire_time    timestamptz  NOT NULL,
    used_plan_id   uuid         NULL,
    recovery_epoch integer      NOT NULL DEFAULT 0,
    creator        uuid         NOT NULL,
    version        integer      NOT NULL DEFAULT 1,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_provision_destroy_permit_status CHECK (status IN ('pending', 'approved', 'rejected', 'used', 'revoked', 'expired'))
);
COMMENT ON TABLE provision_destroy_permit IS '销毁许可：点名到具体资源、单次有效、有截止时间；受保护资源的销毁与替换必须与一张已批准的许可逐项一致';
COMMENT ON COLUMN provision_destroy_permit.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_destroy_permit.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_destroy_permit.status IS '状态：pending=待审批 approved=已批准 rejected=未通过 used=已使用 revoked=已撤销 expired=已过期';
COMMENT ON COLUMN provision_destroy_permit.whole_stack IS '是否整栈销毁的许可（此时 targets 为空，覆盖栈内全部资源）';
COMMENT ON COLUMN provision_destroy_permit.targets IS '点名的资源（kit/provisioncontract.PermitTarget 数组）：资源地址与云上的资源标识';
COMMENT ON COLUMN provision_destroy_permit.reason IS '销毁原因';
COMMENT ON COLUMN provision_destroy_permit.backup_note IS '备份或快照的标识，或「不需要备份」及理由；必填';
COMMENT ON COLUMN provision_destroy_permit.expire_time IS '截止时间；到期未使用即过期';
COMMENT ON COLUMN provision_destroy_permit.used_plan_id IS '消耗本许可的计划 provision_plan.id';
COMMENT ON COLUMN provision_destroy_permit.recovery_epoch IS '建立时的恢复纪元；不等于当前纪元即作废';
COMMENT ON COLUMN provision_destroy_permit.creator IS '申请人用户 ID；不能审批自己的许可';
COMMENT ON COLUMN provision_destroy_permit.version IS '乐观锁版本号，每次更新 +1';
COMMENT ON COLUMN provision_destroy_permit.create_time IS '创建时间';
COMMENT ON COLUMN provision_destroy_permit.update_time IS '最后更新时间';
CREATE INDEX idx_provision_destroy_permit_stack ON provision_destroy_permit (stack_id, create_time DESC);
CREATE INDEX idx_provision_destroy_permit_open ON provision_destroy_permit (expire_time) WHERE status IN ('pending', 'approved');

-- ---------------------------------------------------------------------------
-- 状态
-- ---------------------------------------------------------------------------

CREATE TABLE provision_state_version (
    id             uuid        PRIMARY KEY,
    stack_id       uuid        NOT NULL REFERENCES provision_stack (id),
    serial         bigint      NOT NULL,
    executor_serial bigint      NOT NULL,
    lineage        varchar(64) NOT NULL,
    sha256         char(64)    NOT NULL,
    size           integer     NOT NULL,
    resource_count integer     NOT NULL,
    outputs        jsonb       NOT NULL DEFAULT '{}',
    content        bytea       NOT NULL,
    run_id         uuid        NULL,
    final          boolean     NOT NULL DEFAULT false,
    create_time    timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_provision_state_version_serial CHECK (serial > 0)
);
COMMENT ON TABLE provision_state_version IS '状态版本：每采纳一份状态追加一行，只增不改；一次运行的中间快照在落账后清理，只留最后一份';
COMMENT ON COLUMN provision_state_version.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_state_version.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_state_version.serial IS '平台的状态序号，栈内从 1 连续递增';
COMMENT ON COLUMN provision_state_version.executor_serial IS '状态文件内执行器自己的序号；同一栈内只增不减';
COMMENT ON COLUMN provision_state_version.lineage IS '状态文件的谱系标识';
COMMENT ON COLUMN provision_state_version.sha256 IS '状态文件明文的 SHA-256（十六进制），读取时核对';
COMMENT ON COLUMN provision_state_version.size IS '状态文件明文的字节数';
COMMENT ON COLUMN provision_state_version.resource_count IS '资源实例数';
COMMENT ON COLUMN provision_state_version.outputs IS '输出值：输出名到 kit/provisioncontract.StateOutput；敏感输出不存值';
COMMENT ON COLUMN provision_state_version.content IS '状态文件：gzip 压缩后经 kit/secretbox 加密';
COMMENT ON COLUMN provision_state_version.run_id IS '写入它的运行 provision_run.id；采纳未采纳状态或导入的为 NULL';
COMMENT ON COLUMN provision_state_version.final IS '是否是该运行的最后一份状态（落账时标记，中间快照随后清理）';
COMMENT ON COLUMN provision_state_version.create_time IS '写入时间';
CREATE UNIQUE INDEX uk_provision_state_version_serial ON provision_state_version (stack_id, serial);
CREATE INDEX idx_provision_state_version_run ON provision_state_version (run_id) WHERE run_id IS NOT NULL;

CREATE TABLE provision_stack_resource (
    stack_id    uuid         NOT NULL REFERENCES provision_stack (id),
    address     varchar(512) NOT NULL,
    type        varchar(128) NOT NULL,
    provider    varchar(255) NOT NULL DEFAULT '',
    external_id varchar(512) NOT NULL DEFAULT '',
    update_time timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (stack_id, address)
);
COMMENT ON TABLE provision_stack_resource IS '栈当前状态里的资源清单：引擎每采纳一份状态整体重写，供页面展示与计划守卫使用';
COMMENT ON COLUMN provision_stack_resource.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_stack_resource.address IS '资源实例的完整地址';
COMMENT ON COLUMN provision_stack_resource.type IS '资源类型';
COMMENT ON COLUMN provision_stack_resource.provider IS 'provider 来源地址';
COMMENT ON COLUMN provision_stack_resource.external_id IS '云上的资源标识（状态里的 id 属性）；没有则为空';
COMMENT ON COLUMN provision_stack_resource.update_time IS '写入时间';
CREATE INDEX idx_provision_stack_resource_external ON provision_stack_resource (type, external_id) WHERE external_id <> '';

CREATE TABLE provision_pending_state (
    id             uuid         PRIMARY KEY,
    stack_id       uuid         NOT NULL REFERENCES provision_stack (id),
    run_id         uuid         NOT NULL REFERENCES provision_run (id),
    status         varchar(16)  NOT NULL DEFAULT 'pending',
    reason         varchar(255) NOT NULL DEFAULT '',
    lineage        varchar(64)  NOT NULL DEFAULT '',
    executor_serial bigint       NOT NULL DEFAULT 0,
    sha256         char(64)     NOT NULL,
    size           integer      NOT NULL,
    resource_count integer      NOT NULL DEFAULT 0,
    content        bytea        NOT NULL,
    review_user    uuid         NULL,
    review_note    varchar(512) NOT NULL DEFAULT '',
    review_time    timestamptz  NULL,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_provision_pending_state_status CHECK (status IN ('pending', 'approved', 'adopted', 'discarded', 'failed'))
);
COMMENT ON TABLE provision_pending_state IS '未采纳状态：状态写入失败或不被接受时节点取回的最终状态，挂在运行上由人审核后决定是否采纳';
COMMENT ON COLUMN provision_pending_state.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN provision_pending_state.stack_id IS '所属栈 provision_stack.id';
COMMENT ON COLUMN provision_pending_state.run_id IS '来源运行 provision_run.id';
COMMENT ON COLUMN provision_pending_state.status IS '状态：pending=待审核 approved=已批准采纳、等引擎写入 adopted=已采纳为新的状态版本 discarded=已放弃 failed=采纳失败（原因见 reason）';
COMMENT ON COLUMN provision_pending_state.reason IS '没有被直接采纳的原因';
COMMENT ON COLUMN provision_pending_state.lineage IS '状态文件的谱系标识';
COMMENT ON COLUMN provision_pending_state.executor_serial IS '状态文件内执行器自己的序号';
COMMENT ON COLUMN provision_pending_state.sha256 IS '状态文件明文的 SHA-256（十六进制）';
COMMENT ON COLUMN provision_pending_state.size IS '状态文件明文的字节数';
COMMENT ON COLUMN provision_pending_state.resource_count IS '资源实例数';
COMMENT ON COLUMN provision_pending_state.content IS '状态文件：gzip 压缩后经 kit/secretbox 加密';
COMMENT ON COLUMN provision_pending_state.review_user IS '审核人用户 ID';
COMMENT ON COLUMN provision_pending_state.review_note IS '审核说明';
COMMENT ON COLUMN provision_pending_state.review_time IS '审核时间';
COMMENT ON COLUMN provision_pending_state.create_time IS '入库时间';
CREATE UNIQUE INDEX uk_provision_pending_state_run ON provision_pending_state (run_id, sha256);
CREATE INDEX idx_provision_pending_state_stack ON provision_pending_state (stack_id, create_time DESC);

-- ---------------------------------------------------------------------------
-- DB 角色（NOLOGIN 组角色；部署时各服务登录账号 GRANT 为成员，本地开发沿用 postgres 账号）
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'provision_engine_role') THEN
        CREATE ROLE provision_engine_role NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'provision_core_role') THEN
        CREATE ROLE provision_core_role NOLOGIN;
    END IF;
END
$$;
-- 引擎：配置只读；栈只能改锁、围栏、状态序号与资源数这几列（状态机在 core）；运行只能推进不能建单；
-- 计划只读（取变更集核对状态变化）；状态版本、资源清单、未采纳状态、日志、事件、计划文件由它写。
GRANT SELECT ON provision_control, provision_account, provision_template_version, provision_revision,
    provision_runner, provision_plan TO provision_engine_role;
GRANT UPDATE (agent_version, hostname, capacity, running, draining, contract, last_seen) ON provision_runner TO provision_engine_role;
GRANT SELECT ON provision_stack TO provision_engine_role;
GRANT UPDATE (state_serial, state_lineage, resource_count, lock_run_id, lock_token, lock_until, fence_until, update_time)
    ON provision_stack TO provision_engine_role;
GRANT SELECT ON provision_run TO provision_engine_role;
GRANT UPDATE (status, outcome, applied, error, result, changeset, changeset_digest, drift, runner_id, lease_token,
    lease_until, fence_token, deadline_time, log_seq, log_bytes, log_truncated, event_seq, start_time, finish_time)
    ON provision_run TO provision_engine_role;
GRANT SELECT, INSERT, DELETE ON provision_run_blob, provision_run_log, provision_run_event TO provision_engine_role;
GRANT SELECT, INSERT ON provision_state_version, provision_pending_state TO provision_engine_role;
GRANT UPDATE (status, reason) ON provision_pending_state TO provision_engine_role;
GRANT SELECT, INSERT, DELETE ON provision_stack_resource TO provision_engine_role;
-- core：配置表全权；运行建单、读取，只能改撤销、紧急停止与落账相关的列；计划、审批、许可全权；
-- 状态版本只读其元数据并做落账后的清理与标记（内容列不授权读取）；未采纳状态只改审核列。
GRANT SELECT, UPDATE ON provision_control TO provision_core_role;
GRANT SELECT, INSERT, UPDATE ON provision_account, provision_template, provision_stack, provision_runner,
    provision_plan, provision_destroy_permit TO provision_core_role;
GRANT SELECT, INSERT ON provision_template_version, provision_revision, provision_approval TO provision_core_role;
GRANT SELECT, INSERT, DELETE ON provision_stack_reference TO provision_core_role;
GRANT SELECT, INSERT ON provision_run TO provision_core_role;
GRANT UPDATE (status, stop_requested, stop_user, finish_time, error, settle_time) ON provision_run TO provision_core_role;
GRANT SELECT ON provision_run_log, provision_run_event, provision_stack_resource TO provision_core_role;
GRANT SELECT (id, stack_id, serial, executor_serial, lineage, sha256, size, resource_count, outputs, run_id, final, create_time)
    ON provision_state_version TO provision_core_role;
GRANT UPDATE (final) ON provision_state_version TO provision_core_role;
GRANT DELETE ON provision_state_version TO provision_core_role;
GRANT SELECT (id, stack_id, run_id, status, reason, lineage, executor_serial, sha256, size, resource_count, review_user,
    review_note, review_time, create_time) ON provision_pending_state TO provision_core_role;
GRANT UPDATE (status, review_user, review_note, review_time) ON provision_pending_state TO provision_core_role;
