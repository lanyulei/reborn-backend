-- 0163 成本管理（cost）域初始化。
--
-- 只新增：cost_* 表、给 cmdb_ci 的外部标识补一个查找索引、账单通知的缺省路由与模板，以及给 0143 预置角色补上
-- 新模块的页面与接口授权。不改任何已有表的结构与数据。全部表只由 core 读写（账单拉取是 core 的后台循环）。
--
-- 数据流：账单账号 → 按天的拉取任务（租约队列）→ 账单明细（按天、按资源、按费用类别归并）→ 按天汇总 → 报表。
-- 金额一律 numeric(20,6)，币种跟账号走；时间列一律数据库时钟；计费日是云厂商账单上的自然日（date，不带时区）。

-- ---------------------------------------------------------------------------
-- 账单账号：一个云账号的计费凭据（只读计费权限的 AccessKey，与采集源的凭据分开），或一个「文件导入」账号。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_account (
    id               uuid         PRIMARY KEY,
    name             varchar(64)  NOT NULL,
    provider         varchar(16)  NOT NULL,
    access_key_id    varchar(128) NOT NULL DEFAULT '',
    credential       bytea        NULL,
    currency         varchar(3)   NOT NULL DEFAULT 'CNY',
    enabled          boolean      NOT NULL DEFAULT true,
    description      varchar(255) NOT NULL DEFAULT '',
    sync_from        date         NOT NULL,
    next_sync_time   timestamptz  NULL,
    last_sync_time   timestamptz  NULL,
    last_status      smallint     NOT NULL DEFAULT 0,
    last_error       varchar(512) NOT NULL DEFAULT '',
    last_bill_day    date         NULL,
    closed_month     date         NULL,
    alloc_seq        bigint       NOT NULL DEFAULT 0,
    daily_seq        bigint       NOT NULL DEFAULT 0,
    version          bigint       NOT NULL DEFAULT 1,
    create_user      uuid         NULL,
    update_user      uuid         NULL,
    create_time      timestamptz  NOT NULL DEFAULT now(),
    update_time      timestamptz  NOT NULL DEFAULT now(),
    delete_time      timestamptz  NULL,
    CONSTRAINT ck_cost_account_provider CHECK (provider IN ('aliyun', 'tencent', 'file')),
    CONSTRAINT ck_cost_account_status CHECK (last_status IN (0, 1, 2)),
    CONSTRAINT ck_cost_account_currency CHECK (currency ~ '^[A-Z]{3}$')
);
COMMENT ON TABLE cost_account IS '成本管理：账单账号（云账号的计费凭据，或文件导入账号）';
COMMENT ON COLUMN cost_account.provider IS 'aliyun / tencent：按接口拉取；file：只接受账单文件导入';
COMMENT ON COLUMN cost_account.access_key_id IS 'AccessKey ID / SecretId（不是密钥，原样回显）';
COMMENT ON COLUMN cost_account.credential IS '密钥密文（kit/secretbox），只写不读；NULL = 未配置（file 账号恒为 NULL）';
COMMENT ON COLUMN cost_account.currency IS '账单币种（ISO 4217）；与账单不一致的明细拒绝入库';
COMMENT ON COLUMN cost_account.sync_from IS '最早拉取的计费日';
COMMENT ON COLUMN cost_account.next_sync_time IS '下一次例行拉取的时刻；NULL = 不调度（已停用或文件账号）';
COMMENT ON COLUMN cost_account.last_status IS '最近一次拉取：0 从未 / 1 成功 / 2 失败';
COMMENT ON COLUMN cost_account.last_bill_day IS '已入库的最新计费日';
COMMENT ON COLUMN cost_account.closed_month IS '已做过月结重拉的最新月份（当月 1 日）';
COMMENT ON COLUMN cost_account.alloc_seq IS '资源归属部门每变一次 +1；大于 daily_seq 表示按天汇总待整体重建';
COMMENT ON COLUMN cost_account.daily_seq IS '按天汇总最近一次整体重建时读到的 alloc_seq';
CREATE UNIQUE INDEX uk_cost_account_name ON cost_account (name) WHERE delete_time IS NULL;
CREATE INDEX idx_cost_account_due ON cost_account (next_sync_time) WHERE delete_time IS NULL AND enabled AND next_sync_time IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 拉取任务：一个账号一个计费日一条（租约队列，kit/dbx.LeaseQueue 的标准列）。同一账号同一天至多一条待处理。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_sync_task (
    id          uuid         PRIMARY KEY,
    account_id  uuid         NOT NULL REFERENCES cost_account (id),
    billing_day date         NOT NULL,
    reason      smallint     NOT NULL DEFAULT 1,
    status      smallint     NOT NULL DEFAULT 1,
    attempts    integer      NOT NULL DEFAULT 0,
    next_time   timestamptz  NOT NULL DEFAULT now(),
    last_error  varchar(512) NOT NULL DEFAULT '',
    done_time   timestamptz  NULL,
    line_count  integer      NOT NULL DEFAULT 0,
    billed_cost numeric(20, 6) NOT NULL DEFAULT 0,
    create_time timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_cost_sync_task_status CHECK (status IN (1, 2, 3)),
    CONSTRAINT ck_cost_sync_task_reason CHECK (reason IN (1, 2, 3, 4))
);
COMMENT ON TABLE cost_sync_task IS '成本管理：按天的账单拉取任务（租约队列）';
COMMENT ON COLUMN cost_sync_task.reason IS '来由：1 例行 / 2 月结重拉 / 3 首次回填 / 4 手动重拉';
COMMENT ON COLUMN cost_sync_task.status IS '1 待处理 / 2 完成 / 3 失败（重试耗尽或不可能成功）';
COMMENT ON COLUMN cost_sync_task.line_count IS '入库的明细行数（完成时写）';
COMMENT ON COLUMN cost_sync_task.billed_cost IS '当天应付金额合计（完成时写）';
CREATE UNIQUE INDEX uk_cost_sync_task_pending ON cost_sync_task (account_id, billing_day) WHERE status = 1;
CREATE INDEX idx_cost_sync_task_claim ON cost_sync_task (next_time) WHERE status = 1;
CREATE INDEX idx_cost_sync_task_account ON cost_sync_task (account_id, create_time DESC);
CREATE INDEX idx_cost_sync_task_done ON cost_sync_task (done_time) WHERE status <> 1;

-- ---------------------------------------------------------------------------
-- 资源维表：账单里出现过的资源（账号 + 产品 + 地域 + 资源标识唯一；没有资源标识的费用按产品 + 地域归到一行）。
-- 归属（dept_id）与关联的 CMDB 资源（ci_id）记在这里，明细行只引用它。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_resource (
    id            uuid         PRIMARY KEY,
    account_id    uuid         NOT NULL REFERENCES cost_account (id),
    service_code  varchar(64)  NOT NULL,
    region        varchar(64)  NOT NULL DEFAULT '',
    resource_id   varchar(255) NOT NULL DEFAULT '',
    service_name  varchar(128) NOT NULL DEFAULT '',
    resource_name varchar(255) NOT NULL DEFAULT '',
    sub_account   varchar(64)  NOT NULL DEFAULT '',
    project       varchar(128) NOT NULL DEFAULT '',
    tags          jsonb        NOT NULL DEFAULT '{}',
    ci_id         uuid         NULL,
    dept_id       uuid         NULL,
    rule_id       uuid         NULL,
    alloc_version bigint       NOT NULL DEFAULT 0,
    first_day     date         NOT NULL,
    last_day      date         NOT NULL,
    update_time   timestamptz  NOT NULL DEFAULT now()
);
COMMENT ON TABLE cost_resource IS '成本管理：账单里出现过的资源（维表），含归属部门与关联的 CMDB 资源';
COMMENT ON COLUMN cost_resource.resource_id IS '云厂商侧的资源标识；空串 = 这类费用不落到具体资源（税、支持费、共享带宽等）';
COMMENT ON COLUMN cost_resource.project IS '云上的项目 / 资源组 / 企业项目';
COMMENT ON COLUMN cost_resource.tags IS '云标签 {键: 值}';
COMMENT ON COLUMN cost_resource.ci_id IS '关联的 CMDB 资源（按资源标识匹配）；NULL = 没匹配上';
COMMENT ON COLUMN cost_resource.dept_id IS '分摊到的部门；NULL = 未分摊';
COMMENT ON COLUMN cost_resource.rule_id IS '命中的分摊规则';
COMMENT ON COLUMN cost_resource.alloc_version IS '计算归属时用的规则集版本（cost_alloc_state.version）；旧版本的结果不覆盖新版本的';
CREATE UNIQUE INDEX uk_cost_resource_key ON cost_resource (account_id, service_code, region, resource_id);
CREATE INDEX idx_cost_resource_ci ON cost_resource (ci_id) WHERE ci_id IS NOT NULL;
CREATE INDEX idx_cost_resource_dept ON cost_resource (dept_id);

-- ---------------------------------------------------------------------------
-- 账单明细：一个账号一个计费日里，一个资源在一种费用类别 / 计费方式下的金额（云厂商的多条计费项已归并）。
-- 每次拉取整天替换（先删后插，同一事务），所以云厂商事后修订的数字会被改正。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_line (
    account_id       uuid           NOT NULL,
    billing_day      date           NOT NULL,
    resource_ref     uuid           NOT NULL,
    charge_category  smallint       NOT NULL,
    pricing_category smallint       NOT NULL,
    billed_cost      numeric(20, 6) NOT NULL,
    list_cost        numeric(20, 6) NOT NULL,
    item_count       integer        NOT NULL DEFAULT 1,
    PRIMARY KEY (account_id, billing_day, resource_ref, charge_category, pricing_category)
);
COMMENT ON TABLE cost_line IS '成本管理：账单明细（按天、按资源、按费用类别归并）';
COMMENT ON COLUMN cost_line.resource_ref IS 'cost_resource.id';
COMMENT ON COLUMN cost_line.charge_category IS '费用类别：1 用量 / 2 购买（包年包月订单）/ 3 退款 / 4 调账 / 5 税 / 6 其它';
COMMENT ON COLUMN cost_line.pricing_category IS '计费方式：1 按量 / 2 包年包月 / 3 其它';
COMMENT ON COLUMN cost_line.billed_cost IS '应付金额（折扣后、抵扣前）';
COMMENT ON COLUMN cost_line.list_cost IS '目录价金额（折扣前）';
COMMENT ON COLUMN cost_line.item_count IS '归并进来的原始计费项条数';
CREATE INDEX idx_cost_line_day ON cost_line (billing_day, account_id);
CREATE INDEX idx_cost_line_resource ON cost_line (resource_ref, billing_day);

-- ---------------------------------------------------------------------------
-- 按天汇总：报表只查这张表。与明细在同一事务里按（账号, 计费日）重建；归属变化后按账号整体重建。
-- dept_key：归属部门；全零 UUID = 未分摊（主键列不能为 NULL）。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_daily (
    billing_day      date           NOT NULL,
    account_id       uuid           NOT NULL,
    service_code     varchar(64)    NOT NULL,
    region           varchar(64)    NOT NULL,
    project          varchar(128)   NOT NULL,
    dept_key         uuid           NOT NULL,
    charge_category  smallint       NOT NULL,
    pricing_category smallint       NOT NULL,
    currency         varchar(3)     NOT NULL,
    service_name     varchar(128)   NOT NULL DEFAULT '',
    billed_cost      numeric(20, 6) NOT NULL,
    list_cost        numeric(20, 6) NOT NULL,
    PRIMARY KEY (billing_day, account_id, service_code, region, project, dept_key, charge_category, pricing_category)
);
COMMENT ON TABLE cost_daily IS '成本管理：按天汇总（报表的数据来源）';
COMMENT ON COLUMN cost_daily.dept_key IS '归属部门；00000000-0000-0000-0000-000000000000 = 未分摊';
CREATE INDEX idx_cost_daily_account ON cost_daily (account_id, billing_day);
CREATE INDEX idx_cost_daily_dept ON cost_daily (dept_key, billing_day);

-- ---------------------------------------------------------------------------
-- 月度对账：已结月份里，云厂商给出的整月应付金额与本平台明细合计的比对。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_month_check (
    account_id     uuid           NOT NULL REFERENCES cost_account (id),
    billing_month  date           NOT NULL,
    provider_total numeric(20, 6) NULL,
    line_total     numeric(20, 6) NOT NULL,
    status         smallint       NOT NULL,
    message        varchar(255)   NOT NULL DEFAULT '',
    check_time     timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, billing_month),
    CONSTRAINT ck_cost_month_check_status CHECK (status IN (1, 2, 3))
);
COMMENT ON TABLE cost_month_check IS '成本管理：月度对账结果';
COMMENT ON COLUMN cost_month_check.provider_total IS '云厂商的整月应付金额；NULL = 取不到（文件账号，或接口失败）';
COMMENT ON COLUMN cost_month_check.status IS '1 一致 / 2 不一致 / 3 无法核对';

-- ---------------------------------------------------------------------------
-- 分摊规则：按优先级（数值小的先）逐条匹配，第一条命中的规则决定资源归到哪个部门。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_alloc_rule (
    id          uuid         PRIMARY KEY,
    name        varchar(64)  NOT NULL,
    priority    integer      NOT NULL DEFAULT 100,
    enabled     boolean      NOT NULL DEFAULT true,
    conditions  jsonb        NOT NULL DEFAULT '[]',
    dept_id     uuid         NOT NULL,
    description varchar(255) NOT NULL DEFAULT '',
    version     bigint       NOT NULL DEFAULT 1,
    create_user uuid         NULL,
    update_user uuid         NULL,
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    delete_time timestamptz  NULL
);
COMMENT ON TABLE cost_alloc_rule IS '成本管理：分摊规则';
COMMENT ON COLUMN cost_alloc_rule.conditions IS '[{field, op, values}]，全部满足才命中；结构见 core/internal/biz/cost';
COMMENT ON COLUMN cost_alloc_rule.dept_id IS '命中后归到的部门（system_dept.id）';
CREATE UNIQUE INDEX uk_cost_alloc_rule_name ON cost_alloc_rule (name) WHERE delete_time IS NULL;

-- 规则集的版本与已应用到全部资源上的版本（单行）。规则增删改时 version + 1；后台循环发现两者不等就重算归属。
CREATE TABLE cost_alloc_state (
    id              smallint    PRIMARY KEY DEFAULT 1,
    version         bigint      NOT NULL DEFAULT 1,
    applied_version bigint      NOT NULL DEFAULT 1,
    applied_time    timestamptz NULL,
    CONSTRAINT ck_cost_alloc_state_single CHECK (id = 1)
);
COMMENT ON TABLE cost_alloc_state IS '成本管理：分摊规则集的版本与已应用版本（单行）';
INSERT INTO cost_alloc_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING;

-- ---------------------------------------------------------------------------
-- 预算：按月的额度；超过阈值（实际或预测）时通知。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_budget (
    id          uuid           PRIMARY KEY,
    name        varchar(64)    NOT NULL,
    scope_kind  smallint       NOT NULL,
    scope_id    uuid           NULL,
    currency    varchar(3)     NOT NULL DEFAULT 'CNY',
    amount      numeric(20, 6) NOT NULL,
    thresholds  integer[]      NOT NULL DEFAULT '{80,100}',
    forecast    boolean        NOT NULL DEFAULT true,
    notify_user_ids uuid[]     NOT NULL DEFAULT '{}',
    enabled     boolean        NOT NULL DEFAULT true,
    description varchar(255)   NOT NULL DEFAULT '',
    version     bigint         NOT NULL DEFAULT 1,
    create_user uuid           NULL,
    update_user uuid           NULL,
    create_time timestamptz    NOT NULL DEFAULT now(),
    update_time timestamptz    NOT NULL DEFAULT now(),
    delete_time timestamptz    NULL,
    CONSTRAINT ck_cost_budget_scope CHECK ((scope_kind = 1 AND scope_id IS NULL) OR (scope_kind IN (2, 3) AND scope_id IS NOT NULL)),
    CONSTRAINT ck_cost_budget_amount CHECK (amount > 0)
);
COMMENT ON TABLE cost_budget IS '成本管理：月度预算';
COMMENT ON COLUMN cost_budget.scope_kind IS '范围：1 全部 / 2 账单账号 / 3 部门（含下级部门）';
COMMENT ON COLUMN cost_budget.thresholds IS '告警阈值（占预算的百分比，升序）';
COMMENT ON COLUMN cost_budget.forecast IS '按当前速度预测月末超出预算时是否也通知';
COMMENT ON COLUMN cost_budget.notify_user_ids IS '通知对象（用户 ID，至多 20 个）';
CREATE UNIQUE INDEX uk_cost_budget_name ON cost_budget (name) WHERE delete_time IS NULL;

-- 已发过的预算告警：同一预算同一个月同一档只发一次（主键即门闩）。
CREATE TABLE cost_budget_alert (
    budget_id     uuid           NOT NULL,
    billing_month date           NOT NULL,
    kind          smallint       NOT NULL,
    threshold     integer        NOT NULL,
    amount        numeric(20, 6) NOT NULL,
    create_time   timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (budget_id, billing_month, kind, threshold)
);
COMMENT ON TABLE cost_budget_alert IS '成本管理：已发出的预算告警（去重门闩）';
COMMENT ON COLUMN cost_budget_alert.kind IS '1 实际金额越过阈值 / 2 预测月末超出预算（threshold 恒为 100）';

-- ---------------------------------------------------------------------------
-- CMDB：按外部标识查找资源（账单里的资源标识 → CMDB 资源）。既有索引以 model_code 打头，这里不知道类型。
-- ---------------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_cmdb_ci_external_id ON cmdb_ci (external_id) WHERE delete_time IS NULL AND external_id <> '';

-- ---------------------------------------------------------------------------
-- 通知：预算告警的缺省路由（发给预算上填的通知对象；绑定已有的邮件渠道，没有则为空、不发）与模板。
-- ---------------------------------------------------------------------------
INSERT INTO notify_route (id, biz_id, name, description, event_pattern, severity_min, priority, channel_ids, recipient_policy)
VALUES ('018f3e1a-0cb1-7000-8000-000000000163', 'default', '成本预算告警',
        '预算的实际金额越过阈值，或按当前速度预测月末超出预算：发给预算上填的通知对象', 'cost.budget.*', 1, 5,
        ARRAY(SELECT id FROM notify_channel
              WHERE biz_id = 'default' AND type = 'email' AND enabled AND delete_time IS NULL ORDER BY create_time),
        '{"subscription": true}')
ON CONFLICT (id) DO NOTHING;

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000163', 'default', 'cost.budget.exceeded', '*', 'text',
 '成本预算告警：{{.Payload.budget_name}} 已用 {{.Payload.percent}}%',
 '预算「{{.Payload.budget_name}}」（{{.Payload.scope_text}}）{{.Payload.month}} 的费用已达到预算的 {{.Payload.percent}}%，越过 {{.Payload.threshold}}% 阈值。
已发生：{{.Payload.amount}} {{.Payload.currency}}
预算：{{.Payload.budget_amount}} {{.Payload.currency}}
数据截至：{{.Payload.data_day}}'),
('018f3e1a-0cb3-7000-8000-000000000164', 'default', 'cost.budget.forecast', '*', 'text',
 '成本预算预警：{{.Payload.budget_name}} 预计月末超出预算',
 '预算「{{.Payload.budget_name}}」（{{.Payload.scope_text}}）{{.Payload.month}} 按当前速度预计月末达到 {{.Payload.forecast}} {{.Payload.currency}}，超出预算。
已发生：{{.Payload.amount}} {{.Payload.currency}}
预算：{{.Payload.budget_amount}} {{.Payload.currency}}
数据截至：{{.Payload.data_day}}')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- ---------------------------------------------------------------------------
-- 预置角色（0143）的页面与接口授权。
--
--   builtin_viewer / builtin_developer / builtin_oncall：成本概览、资源成本——只读，且只看得到本人所在或负责的
--   部门（含下级）名下的成本；没有分摊规则时所有成本都是未分摊，这几个角色什么都看不到。
--   builtin_ops：另含「查看全部成本」、预算、分摊规则、账单账号（新建 / 编辑 / 删除 / 测试 / 重拉 / 导入）。
--
-- 只动 0143 以固定主键写入、且编码未被改过的那几行角色；管理员自建的角色一律不动。直接授权（system_grant）与
-- 物化策略（system_permission）两张表一起写，已有的行跳过。
-- ---------------------------------------------------------------------------
CREATE TEMP TABLE cost_preset_role_grant ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('01a1b987-129c-7186-9a25-92bd159a7670'::uuid, 'builtin_viewer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7671'::uuid, 'builtin_ops', 3),
    ('01a1b987-129c-7186-9a25-92bd159a7672'::uuid, 'builtin_developer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7673'::uuid, 'builtin_oncall', 1)
) AS p(id, code, tier) ON p.id = r.id AND p.code = r.code AND r.delete_time IS NULL
JOIN (VALUES
    -- tier 1：成本概览、资源成本（只读；只看得到本人所在或负责的部门名下的成本）
    (1, 'menu', 'cost.overview'),
    (1, 'api', 'cost.report.get_overview'),
    (1, 'api', 'cost.report.query_trend'),
    (1, 'api', 'cost.report.query_breakdown'),
    (1, 'api', 'cost.report.list_filter_options'),
    (1, 'api', 'cost.report.get_cost_of_ci'),
    (1, 'menu', 'cost.resource'),
    (1, 'api', 'cost.report.list_resources'),
    -- tier 3：查看全部成本、预算、分摊规则、账单账号
    (3, 'element', 'cost.overview.view_all'),
    (3, 'api', 'cost.report.view_all'),
    (3, 'menu', 'cost.budget'),
    (3, 'api', 'cost.budget.list_budgets'),
    (3, 'element', 'cost.budget.manage'),
    (3, 'api', 'cost.budget.create_budget'),
    (3, 'api', 'cost.budget.update_budget'),
    (3, 'api', 'cost.budget.delete_budget'),
    (3, 'api', 'cost.account.list_accounts'),
    (3, 'api', 'system.dept.list_depts'),
    (3, 'api', 'system.dept.list_user_candidates'),
    (3, 'menu', 'cost.allocation'),
    (3, 'api', 'cost.allocation.list_rules'),
    (3, 'element', 'cost.allocation.manage'),
    (3, 'api', 'cost.allocation.create_rule'),
    (3, 'api', 'cost.allocation.update_rule'),
    (3, 'api', 'cost.allocation.delete_rule'),
    (3, 'api', 'cost.allocation.preview_rule'),
    (3, 'menu', 'cost.account'),
    (3, 'api', 'cost.account.get_account'),
    (3, 'api', 'cost.account.list_sync_tasks'),
    (3, 'api', 'cost.account.list_month_checks'),
    (3, 'element', 'cost.account.create'),
    (3, 'api', 'cost.account.create_account'),
    (3, 'element', 'cost.account.update'),
    (3, 'api', 'cost.account.update_account'),
    (3, 'element', 'cost.account.delete'),
    (3, 'api', 'cost.account.delete_account'),
    (3, 'element', 'cost.account.test'),
    (3, 'api', 'cost.account.test_account'),
    (3, 'element', 'cost.account.sync'),
    (3, 'api', 'cost.account.sync_account'),
    (3, 'element', 'cost.account.import'),
    (3, 'api', 'cost.account.import_bill')
) AS v(tier, kind, code) ON v.tier <= p.tier;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM cost_preset_role_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM cost_preset_role_grant WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;

DROP TABLE cost_preset_role_grant;
