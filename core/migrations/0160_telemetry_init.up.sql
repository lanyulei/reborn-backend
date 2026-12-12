-- 0160 日志与链路追踪（telemetry）域初始化。
--
-- 只新增：telemetry_* 表、两个 DB 组角色、内置脱敏规则、模块设置的单行，以及给 0143 预置角色补上新模块的页面与接口授权。
-- 不改任何已有表的结构与数据。
--
-- 读写分工（见文末 GRANT）：配置表由 core 读写；日志链路数据面（backend/telemetry）只读配置表、只写数据源健康状态；
-- 查询审计由 core 写入，分区的预建与按保留期删除由 core 的后台循环执行。
--
-- 风格同 monitor_datasource 等现有表：主键 UUIDv7（应用侧生成）、审计列 create_time / update_time / delete_time 与
-- create_user / update_user / delete_user、软删、乐观锁 version。

-- ---------------------------------------------------------------------------
-- 数据源
-- ---------------------------------------------------------------------------
CREATE TABLE telemetry_datasource (
    id             uuid         PRIMARY KEY,
    name           varchar(64)  NOT NULL,
    kind           varchar(32)  NOT NULL,
    signal         smallint     NOT NULL,
    spec           jsonb        NOT NULL DEFAULT '{}',
    secret         bytea        NULL,
    headers_secret bytea        NULL,
    enabled        boolean      NOT NULL DEFAULT true,
    description    varchar(255) NOT NULL DEFAULT '',
    version        integer      NOT NULL DEFAULT 1,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    delete_time    timestamptz  NULL,
    create_user    uuid         NULL,
    update_user    uuid         NULL,
    delete_user    uuid         NULL,
    CONSTRAINT ck_telemetry_datasource_kind CHECK (kind IN ('elasticsearch', 'loki', 'clickhouse', 'jaeger', 'tempo', 'link')),
    CONSTRAINT ck_telemetry_datasource_signal CHECK (signal IN (1, 2, 3)),
    CONSTRAINT ck_telemetry_datasource_spec CHECK (jsonb_typeof(spec) = 'object')
);
COMMENT ON TABLE telemetry_datasource IS '日志 / 链路数据源：Elasticsearch（含 OpenSearch）、Loki、ClickHouse、Jaeger、Tempo 的查询地址，或只做跳转的外链型；软删；core 写，数据面只读';
COMMENT ON COLUMN telemetry_datasource.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN telemetry_datasource.name IS '名称，未删除行内唯一';
COMMENT ON COLUMN telemetry_datasource.kind IS '类型：elasticsearch | loki | clickhouse（日志）；jaeger | tempo（链路）；link（外链）；新建后不可改';
COMMENT ON COLUMN telemetry_datasource.signal IS '信号类型（由 kind 决定）：1=日志 2=链路 3=外链';
COMMENT ON COLUMN telemetry_datasource.spec IS '配置（kit/telemetrycontract.DatasourceSpec）：连接、字段映射、限额、容器平台范围、各类型专属配置；不含任何凭据';
COMMENT ON COLUMN telemetry_datasource.secret IS 'Basic 密码或 Bearer 令牌密文（kit/secretbox）；只写不读，NULL=未配置';
COMMENT ON COLUMN telemetry_datasource.headers_secret IS '自定义请求头的密文：JSON {名称: 该请求头值的密文}（telemetrycontract.SealedHeaders，值逐个用 kit/secretbox 加密，编辑时可逐个沿用）；键名另存在 spec.connection.header_names';
COMMENT ON COLUMN telemetry_datasource.enabled IS '是否启用；停用后不能查询，也不再探活';
COMMENT ON COLUMN telemetry_datasource.description IS '说明';
COMMENT ON COLUMN telemetry_datasource.version IS '乐观锁版本号';
COMMENT ON COLUMN telemetry_datasource.create_time IS '创建时间';
COMMENT ON COLUMN telemetry_datasource.update_time IS '更新时间';
COMMENT ON COLUMN telemetry_datasource.delete_time IS '软删时间，NULL=未删除';
COMMENT ON COLUMN telemetry_datasource.create_user IS '创建人用户 ID';
COMMENT ON COLUMN telemetry_datasource.update_user IS '最近更新人用户 ID';
COMMENT ON COLUMN telemetry_datasource.delete_user IS '删除人用户 ID';
CREATE UNIQUE INDEX uk_telemetry_datasource_name ON telemetry_datasource (name) WHERE delete_time IS NULL;
CREATE INDEX idx_telemetry_datasource_signal ON telemetry_datasource (signal) WHERE delete_time IS NULL;

CREATE TABLE telemetry_datasource_health (
    datasource_id uuid         PRIMARY KEY,
    status        smallint     NOT NULL DEFAULT 0,
    error         varchar(512) NOT NULL DEFAULT '',
    latency_ms    integer      NOT NULL DEFAULT 0,
    check_time    timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_telemetry_datasource_health_status CHECK (status IN (0, 1, 2))
);
COMMENT ON TABLE telemetry_datasource_health IS '数据源健康状态：数据面每 60 秒探活一次并写入（数据面唯一写的表）；数据源删除后残留的行无害';
COMMENT ON COLUMN telemetry_datasource_health.datasource_id IS '数据源 ID（不设外键：数据源软删）';
COMMENT ON COLUMN telemetry_datasource_health.status IS '健康状态：0=未知 1=正常 2=异常';
COMMENT ON COLUMN telemetry_datasource_health.error IS '最近一次探活失败的原因（不含凭据）';
COMMENT ON COLUMN telemetry_datasource_health.latency_ms IS '最近一次探活耗时毫秒';
COMMENT ON COLUMN telemetry_datasource_health.check_time IS '最近一次探活时间（数据库时钟）';

-- ---------------------------------------------------------------------------
-- 数据范围规则
-- ---------------------------------------------------------------------------
CREATE TABLE telemetry_scope_rule (
    id            uuid         PRIMARY KEY,
    role_id       uuid         NOT NULL,
    datasource_id uuid         NULL,
    conditions    jsonb        NOT NULL DEFAULT '[]',
    description   varchar(255) NOT NULL DEFAULT '',
    enabled       boolean      NOT NULL DEFAULT true,
    version       integer      NOT NULL DEFAULT 1,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    update_time   timestamptz  NOT NULL DEFAULT now(),
    delete_time   timestamptz  NULL,
    create_user   uuid         NULL,
    update_user   uuid         NULL,
    delete_user   uuid         NULL,
    CONSTRAINT ck_telemetry_scope_rule_conditions CHECK (jsonb_typeof(conditions) = 'array')
);
COMMENT ON TABLE telemetry_scope_rule IS '数据范围规则：角色在某个（或全部）数据源上能查哪些数据；一条规则 = 一个授权（条件合取），用户的范围是其全部启用角色的规则的并集；软删';
COMMENT ON COLUMN telemetry_scope_rule.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN telemetry_scope_rule.role_id IS '角色 ID（不设外键：角色删除后规则无害，计算范围时按启用角色读取）';
COMMENT ON COLUMN telemetry_scope_rule.datasource_id IS '数据源 ID；NULL=全部数据源';
COMMENT ON COLUMN telemetry_scope_rule.conditions IS '条件数组 [{field, values}]（kit/telemetrycontract.Cond）：field 为 cluster|namespace|service|host|pod，含义 field IN values；空数组=该数据源不受限';
COMMENT ON COLUMN telemetry_scope_rule.description IS '说明';
COMMENT ON COLUMN telemetry_scope_rule.enabled IS '是否启用';
COMMENT ON COLUMN telemetry_scope_rule.version IS '乐观锁版本号';
COMMENT ON COLUMN telemetry_scope_rule.create_time IS '创建时间';
COMMENT ON COLUMN telemetry_scope_rule.update_time IS '更新时间';
COMMENT ON COLUMN telemetry_scope_rule.delete_time IS '软删时间，NULL=未删除';
COMMENT ON COLUMN telemetry_scope_rule.create_user IS '创建人用户 ID';
COMMENT ON COLUMN telemetry_scope_rule.update_user IS '最近更新人用户 ID';
COMMENT ON COLUMN telemetry_scope_rule.delete_user IS '删除人用户 ID';
CREATE INDEX idx_telemetry_scope_rule_role ON telemetry_scope_rule (role_id) WHERE delete_time IS NULL;
CREATE INDEX idx_telemetry_scope_rule_datasource ON telemetry_scope_rule (datasource_id) WHERE delete_time IS NULL;

-- ---------------------------------------------------------------------------
-- 关联规则（其它模块的对象 → 日志 / 链路查询）
-- ---------------------------------------------------------------------------
CREATE TABLE telemetry_link_rule (
    id            uuid         PRIMARY KEY,
    name          varchar(64)  NOT NULL,
    signal        smallint     NOT NULL,
    priority      integer      NOT NULL DEFAULT 0,
    match         jsonb        NOT NULL DEFAULT '[]',
    datasource_id uuid         NOT NULL,
    field_map     jsonb        NOT NULL DEFAULT '{}',
    enabled       boolean      NOT NULL DEFAULT true,
    version       integer      NOT NULL DEFAULT 1,
    create_time   timestamptz  NOT NULL DEFAULT now(),
    update_time   timestamptz  NOT NULL DEFAULT now(),
    delete_time   timestamptz  NULL,
    create_user   uuid         NULL,
    update_user   uuid         NULL,
    delete_user   uuid         NULL,
    CONSTRAINT ck_telemetry_link_rule_signal CHECK (signal IN (1, 2)),
    CONSTRAINT ck_telemetry_link_rule_match CHECK (jsonb_typeof(match) = 'array'),
    CONSTRAINT ck_telemetry_link_rule_field_map CHECK (jsonb_typeof(field_map) = 'object')
);
COMMENT ON TABLE telemetry_link_rule IS '关联规则：其它模块带着上下文（集群、命名空间、服务、主机…）跳转到日志 / 链路时，按上下文匹配到哪个数据源、上下文键怎样映射成过滤条件；软删';
COMMENT ON COLUMN telemetry_link_rule.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN telemetry_link_rule.name IS '名称，未删除行内唯一';
COMMENT ON COLUMN telemetry_link_rule.signal IS '跳转到的信号类型：1=日志 2=链路';
COMMENT ON COLUMN telemetry_link_rule.priority IS '优先级，数值大的先匹配';
COMMENT ON COLUMN telemetry_link_rule.match IS '匹配条件数组（kit/telemetrycontract.LinkMatch）：全部满足才命中；空数组=恒命中';
COMMENT ON COLUMN telemetry_link_rule.datasource_id IS '命中后使用的数据源（可以是外链型）';
COMMENT ON COLUMN telemetry_link_rule.field_map IS '上下文键 → 标准字段键的映射 {ctx 键: std 键}';
COMMENT ON COLUMN telemetry_link_rule.enabled IS '是否启用';
COMMENT ON COLUMN telemetry_link_rule.version IS '乐观锁版本号';
COMMENT ON COLUMN telemetry_link_rule.create_time IS '创建时间';
COMMENT ON COLUMN telemetry_link_rule.update_time IS '更新时间';
COMMENT ON COLUMN telemetry_link_rule.delete_time IS '软删时间，NULL=未删除';
COMMENT ON COLUMN telemetry_link_rule.create_user IS '创建人用户 ID';
COMMENT ON COLUMN telemetry_link_rule.update_user IS '最近更新人用户 ID';
COMMENT ON COLUMN telemetry_link_rule.delete_user IS '删除人用户 ID';
CREATE UNIQUE INDEX uk_telemetry_link_rule_name ON telemetry_link_rule (name) WHERE delete_time IS NULL;
CREATE INDEX idx_telemetry_link_rule_datasource ON telemetry_link_rule (datasource_id) WHERE delete_time IS NULL;

-- ---------------------------------------------------------------------------
-- 脱敏规则（物理删除；数据面按 builtin DESC, create_time, id 的顺序依次应用）
-- ---------------------------------------------------------------------------
CREATE TABLE telemetry_mask_rule (
    id             uuid         PRIMARY KEY,
    name           varchar(64)  NOT NULL,
    pattern        varchar(512) NOT NULL,
    mode           smallint     NOT NULL DEFAULT 1,
    keep_head      integer      NOT NULL DEFAULT 0,
    keep_tail      integer      NOT NULL DEFAULT 0,
    datasource_ids uuid[]       NOT NULL DEFAULT '{}',
    fields         text[]       NOT NULL DEFAULT '{}',
    enabled        boolean      NOT NULL DEFAULT true,
    builtin        boolean      NOT NULL DEFAULT false,
    version        integer      NOT NULL DEFAULT 1,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    create_user    uuid         NULL,
    update_user    uuid         NULL,
    CONSTRAINT uk_telemetry_mask_rule_name UNIQUE (name),
    CONSTRAINT ck_telemetry_mask_rule_mode CHECK (mode IN (1, 2)),
    CONSTRAINT ck_telemetry_mask_rule_keep CHECK (keep_head BETWEEN 0 AND 64 AND keep_tail BETWEEN 0 AND 64)
);
COMMENT ON TABLE telemetry_mask_rule IS '脱敏规则：查询结果返回前按正则替换敏感内容；物理删除；内置规则（builtin）不可删除，可停用';
COMMENT ON COLUMN telemetry_mask_rule.id IS '主键，UUIDv7，应用侧生成（内置规则为固定值）';
COMMENT ON COLUMN telemetry_mask_rule.name IS '名称，全局唯一';
COMMENT ON COLUMN telemetry_mask_rule.pattern IS '正则表达式（Go RE2 语法），不得匹配空串';
COMMENT ON COLUMN telemetry_mask_rule.mode IS '方式：1=整体替换为 *** 2=保留首尾（keep_head / keep_tail），中间以 * 代替';
COMMENT ON COLUMN telemetry_mask_rule.keep_head IS '保留开头的字符数（mode=2）';
COMMENT ON COLUMN telemetry_mask_rule.keep_tail IS '保留结尾的字符数（mode=2）';
COMMENT ON COLUMN telemetry_mask_rule.datasource_ids IS '生效的数据源；空数组=全部数据源';
COMMENT ON COLUMN telemetry_mask_rule.fields IS '生效的字段名；空数组=消息正文与全部字段值';
COMMENT ON COLUMN telemetry_mask_rule.enabled IS '是否启用';
COMMENT ON COLUMN telemetry_mask_rule.builtin IS '是否内置规则（迁移预置）';
COMMENT ON COLUMN telemetry_mask_rule.version IS '乐观锁版本号';
COMMENT ON COLUMN telemetry_mask_rule.create_time IS '创建时间（同为内置 / 非内置的规则按它排应用顺序）';
COMMENT ON COLUMN telemetry_mask_rule.update_time IS '更新时间';
COMMENT ON COLUMN telemetry_mask_rule.create_user IS '创建人用户 ID';
COMMENT ON COLUMN telemetry_mask_rule.update_user IS '最近更新人用户 ID';

-- ---------------------------------------------------------------------------
-- 保存的查询（物理删除；个人查询本人内唯一名，公共查询全局唯一名，口径同 monitor_alert_view）
-- ---------------------------------------------------------------------------
CREATE TABLE telemetry_saved_query (
    id            uuid         PRIMARY KEY,
    owner_id      uuid         NOT NULL,
    shared        boolean      NOT NULL DEFAULT false,
    signal        smallint     NOT NULL,
    name          varchar(64)  NOT NULL,
    datasource_id uuid         NULL,
    query         jsonb        NOT NULL DEFAULT '{}',
    create_time   timestamptz  NOT NULL DEFAULT now(),
    update_time   timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_telemetry_saved_query_signal CHECK (signal IN (1, 2)),
    CONSTRAINT ck_telemetry_saved_query_query CHECK (jsonb_typeof(query) = 'object')
);
COMMENT ON TABLE telemetry_saved_query IS '保存的查询：检索页的条件快照；个人查询只有本人可见，公共查询所有人可见、只有系统管理员可维护；物理删除';
COMMENT ON COLUMN telemetry_saved_query.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN telemetry_saved_query.owner_id IS '所有者（创建人）用户 ID';
COMMENT ON COLUMN telemetry_saved_query.shared IS '是否公共查询';
COMMENT ON COLUMN telemetry_saved_query.signal IS '信号类型：1=日志 2=链路；保存后不可改';
COMMENT ON COLUMN telemetry_saved_query.name IS '名称；个人查询在本人范围内唯一，公共查询全局唯一（按信号类型分别计）';
COMMENT ON COLUMN telemetry_saved_query.datasource_id IS '查询所用的数据源；NULL=不绑定（打开时用当前选中的数据源）';
COMMENT ON COLUMN telemetry_saved_query.query IS '检索条件（JSON 对象，至多 16KB）；内容由前端定义与解释';
COMMENT ON COLUMN telemetry_saved_query.create_time IS '创建时间';
COMMENT ON COLUMN telemetry_saved_query.update_time IS '更新时间';
CREATE UNIQUE INDEX uk_telemetry_saved_query_personal ON telemetry_saved_query (owner_id, signal, name) WHERE NOT shared;
CREATE UNIQUE INDEX uk_telemetry_saved_query_shared ON telemetry_saved_query (signal, name) WHERE shared;
CREATE INDEX idx_telemetry_saved_query_datasource ON telemetry_saved_query (datasource_id) WHERE datasource_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- 模块设置（单行，固定主键 = kit/telemetrycontract.SettingID）
-- ---------------------------------------------------------------------------
CREATE TABLE telemetry_setting (
    id          uuid        PRIMARY KEY,
    spec        jsonb       NOT NULL DEFAULT '{}',
    version     integer     NOT NULL DEFAULT 1,
    update_time timestamptz NOT NULL DEFAULT now(),
    update_user uuid        NULL,
    CONSTRAINT ck_telemetry_setting_spec CHECK (jsonb_typeof(spec) = 'object')
);
COMMENT ON TABLE telemetry_setting IS '模块设置：单行（固定主键），限额类设置';
COMMENT ON COLUMN telemetry_setting.id IS '固定主键（kit/telemetrycontract.SettingID）';
COMMENT ON COLUMN telemetry_setting.spec IS '设置（kit/telemetrycontract.Settings）；缺失的键取缺省值';
COMMENT ON COLUMN telemetry_setting.version IS '乐观锁版本号';
COMMENT ON COLUMN telemetry_setting.update_time IS '最近修改时间';
COMMENT ON COLUMN telemetry_setting.update_user IS '最近修改人用户 ID';

INSERT INTO telemetry_setting (id, spec) VALUES ('00000000-0000-7000-8000-000000000001', '{}')
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- 查询审计：只增不改；按月 RANGE 分区（time），按分区 DROP 清理。分区表唯一约束须含分区键，故主键为 (id, time)。
-- DEFAULT 分区兜底：分区维护失效时写入不被拒绝。
-- ---------------------------------------------------------------------------
CREATE TABLE telemetry_query_audit (
    id              uuid         NOT NULL,
    time            timestamptz  NOT NULL DEFAULT now(),
    user_id         uuid         NULL,
    username        varchar(64)  NOT NULL DEFAULT '',
    client_ip       varchar(64)  NOT NULL DEFAULT '',
    datasource_id   uuid         NULL,
    datasource_name varchar(64)  NOT NULL DEFAULT '',
    signal          smallint     NOT NULL DEFAULT 1,
    op              varchar(32)  NOT NULL DEFAULT '',
    query           jsonb        NOT NULL DEFAULT '{}',
    from_time       timestamptz  NULL,
    to_time         timestamptz  NULL,
    rows            integer      NOT NULL DEFAULT 0,
    dropped         integer      NOT NULL DEFAULT 0,
    duration_ms     integer      NOT NULL DEFAULT 0,
    status          smallint     NOT NULL DEFAULT 1,
    reason          varchar(64)  NOT NULL DEFAULT '',
    export          boolean      NOT NULL DEFAULT false,
    native          boolean      NOT NULL DEFAULT false,
    PRIMARY KEY (id, time),
    CONSTRAINT ck_telemetry_query_audit_signal CHECK (signal IN (1, 2)),
    CONSTRAINT ck_telemetry_query_audit_status CHECK (status IN (1, 2, 3))
) PARTITION BY RANGE (time);
COMMENT ON TABLE telemetry_query_audit IS '查询审计：每次日志 / 链路查询（成功、失败、拒绝）记一条；只增不改，按月分区，保留期见模块设置';
COMMENT ON COLUMN telemetry_query_audit.id IS '记录 ID，UUIDv7';
COMMENT ON COLUMN telemetry_query_audit.time IS '查询时间（分区键，数据库时钟）';
COMMENT ON COLUMN telemetry_query_audit.user_id IS '用户 ID';
COMMENT ON COLUMN telemetry_query_audit.username IS '用户名（冗余，用户删除后仍可读）';
COMMENT ON COLUMN telemetry_query_audit.client_ip IS '来源 IP';
COMMENT ON COLUMN telemetry_query_audit.datasource_id IS '数据源 ID';
COMMENT ON COLUMN telemetry_query_audit.datasource_name IS '数据源名称（查询当时的，冗余）';
COMMENT ON COLUMN telemetry_query_audit.signal IS '信号类型：1=日志 2=链路';
COMMENT ON COLUMN telemetry_query_audit.op IS '操作（kit/telemetrycontract.Op*，如 log.search）';
COMMENT ON COLUMN telemetry_query_audit.query IS '查询内容；超过 4KB 时只保留开头并带 truncated 标记';
COMMENT ON COLUMN telemetry_query_audit.from_time IS '查询的时间范围开始';
COMMENT ON COLUMN telemetry_query_audit.to_time IS '查询的时间范围结束';
COMMENT ON COLUMN telemetry_query_audit.rows IS '返回的行数（链路为条数 / span 数）';
COMMENT ON COLUMN telemetry_query_audit.dropped IS '因不在数据范围内被复核丢弃的行数';
COMMENT ON COLUMN telemetry_query_audit.duration_ms IS '耗时毫秒';
COMMENT ON COLUMN telemetry_query_audit.status IS '结果：1=成功 2=失败 3=拒绝';
COMMENT ON COLUMN telemetry_query_audit.reason IS '失败 / 拒绝的原因（错误码）';
COMMENT ON COLUMN telemetry_query_audit.export IS '是否导出';
COMMENT ON COLUMN telemetry_query_audit.native IS '是否原生查询';
CREATE INDEX idx_telemetry_query_audit_time ON telemetry_query_audit (time DESC);
CREATE INDEX idx_telemetry_query_audit_user ON telemetry_query_audit (user_id, time DESC);
CREATE INDEX idx_telemetry_query_audit_datasource ON telemetry_query_audit (datasource_id, time DESC);

CREATE TABLE telemetry_query_audit_default PARTITION OF telemetry_query_audit DEFAULT;
-- 预建当月与未来 2 个月的分区（UTC 月界；边界字面量带显式 +00）。命名 telemetry_query_audit_YYYY_MM，
-- 之后由 core 的后台循环接管（预建 / 按保留期 DROP）。
DO $$
DECLARE
    m date := date_trunc('month', now() AT TIME ZONE 'UTC')::date;
    i integer;
BEGIN
    FOR i IN 0..2 LOOP
        EXECUTE format(
            'CREATE TABLE telemetry_query_audit_%s PARTITION OF telemetry_query_audit FOR VALUES FROM (%L) TO (%L)',
            to_char(m + make_interval(months => i), 'YYYY_MM'),
            to_char(m + make_interval(months => i), 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(m + make_interval(months => i + 1), 'YYYY-MM-DD') || ' 00:00:00+00');
    END LOOP;
END
$$;

-- ---------------------------------------------------------------------------
-- 内置脱敏规则（固定主键；按主键顺序应用：令牌类在前，免得被后面的规则切碎）。已存在（主键或名称）则跳过。
-- ---------------------------------------------------------------------------
INSERT INTO telemetry_mask_rule (id, name, pattern, mode, keep_head, keep_tail, enabled, builtin) VALUES
    ('00000000-0000-7000-8000-000000000101', 'JWT 令牌',
     '\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}', 1, 0, 0, true, true),
    ('00000000-0000-7000-8000-000000000102', 'Bearer 令牌',
     '(?i)\bbearer\s+[A-Za-z0-9._~+/-]{8,}=*', 1, 0, 0, true, true),
    ('00000000-0000-7000-8000-000000000103', '密码 / 密钥（key=value 形态）',
     '(?i)\b(?:password|passwd|pwd|secret|token|api[_-]?key|access[_-]?key|secret[_-]?key)\b["'']?\s*[:=]\s*["'']?[^\s"'',;&]+', 1, 0, 0, true, true),
    ('00000000-0000-7000-8000-000000000104', '身份证号',
     '\b[1-9]\d{5}(?:19|20)\d{2}(?:0[1-9]|1[0-2])(?:0[1-9]|[12]\d|3[01])\d{3}[\dXx]\b', 2, 3, 4, true, true),
    ('00000000-0000-7000-8000-000000000105', '手机号',
     '\b1[3-9]\d{9}\b', 2, 3, 4, true, true),
    ('00000000-0000-7000-8000-000000000106', '邮箱',
     '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}', 2, 2, 0, true, true)
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------------------
-- 预置角色（0143）的页面与接口授权。只管页面可见与接口权限；能查到哪些数据仍由数据范围规则决定——没有范围规则的
-- 角色在任何数据源上都查不到数据，所以这里的授权不会让任何人立刻看到日志。
--
--   builtin_viewer / builtin_developer / builtin_oncall：日志检索、链路检索（后两者另含「保存查询」）。
--   builtin_ops：另含原生查询、导出、数据源、采集接入、设置（关联规则 / 脱敏规则 / 限额）。
-- 「查看未脱敏内容」、数据范围、查询审计属于授权与合规管理，不随任何预置角色下发。
--
-- 只动 0143 以固定主键写入、且编码未被改过的那几行角色；管理员自建的角色一律不动。直接授权（system_grant）与
-- 物化策略（system_permission）两张表一起写，已有的行跳过。
-- ---------------------------------------------------------------------------
CREATE TEMP TABLE telemetry_preset_role_grant ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('01a1b987-129c-7186-9a25-92bd159a7670'::uuid, 'builtin_viewer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7671'::uuid, 'builtin_ops', 3),
    ('01a1b987-129c-7186-9a25-92bd159a7672'::uuid, 'builtin_developer', 2),
    ('01a1b987-129c-7186-9a25-92bd159a7673'::uuid, 'builtin_oncall', 2)
) AS p(id, code, tier) ON p.id = r.id AND p.code = r.code AND r.delete_time IS NULL
JOIN (VALUES
    -- tier 1：日志 / 链路检索（只读）
    (1, 'menu', 'telemetry.log'),
    (1, 'menu', 'telemetry.trace'),
    (1, 'api', 'telemetry.datasource.list_datasource_options'),
    (1, 'api', 'telemetry.log.search_logs'),
    (1, 'api', 'telemetry.log.get_log_histogram'),
    (1, 'api', 'telemetry.log.list_log_fields'),
    (1, 'api', 'telemetry.log.list_log_field_values'),
    (1, 'api', 'telemetry.log.get_log_context'),
    (1, 'api', 'telemetry.trace.search_traces'),
    (1, 'api', 'telemetry.trace.get_trace'),
    (1, 'api', 'telemetry.trace.list_trace_services'),
    (1, 'api', 'telemetry.trace.list_trace_operations'),
    (1, 'api', 'telemetry.saved_query.list_saved_queries'),
    (1, 'api', 'telemetry.link.resolve_telemetry_link'),
    -- tier 2：保存查询
    (2, 'element', 'telemetry.log.save'),
    (2, 'element', 'telemetry.trace.save'),
    (2, 'api', 'telemetry.saved_query.create_saved_query'),
    (2, 'api', 'telemetry.saved_query.update_saved_query'),
    (2, 'api', 'telemetry.saved_query.delete_saved_query'),
    -- tier 3：原生查询、导出、数据源、采集接入、设置
    (3, 'element', 'telemetry.log.native'),
    (3, 'element', 'telemetry.log.export'),
    (3, 'api', 'telemetry.log.native'),
    (3, 'api', 'telemetry.log.export'),
    (3, 'menu', 'telemetry.datasource'),
    (3, 'element', 'telemetry.datasource.create'),
    (3, 'element', 'telemetry.datasource.update'),
    (3, 'element', 'telemetry.datasource.delete'),
    (3, 'element', 'telemetry.datasource.test'),
    (3, 'api', 'telemetry.datasource.list_datasources'),
    (3, 'api', 'telemetry.datasource.get_datasource'),
    (3, 'api', 'telemetry.datasource.create_datasource'),
    (3, 'api', 'telemetry.datasource.update_datasource'),
    (3, 'api', 'telemetry.datasource.delete_datasource'),
    (3, 'api', 'telemetry.datasource.test_datasource_config'),
    (3, 'api', 'telemetry.datasource.test_datasource'),
    (3, 'menu', 'telemetry.collect'),
    (3, 'element', 'telemetry.collect.render'),
    (3, 'api', 'telemetry.collect.list_collect_coverage'),
    (3, 'api', 'telemetry.collect.render_collect_manifest'),
    (3, 'menu', 'telemetry.setting'),
    (3, 'element', 'telemetry.setting.link'),
    (3, 'element', 'telemetry.setting.mask'),
    (3, 'element', 'telemetry.setting.limits'),
    (3, 'api', 'telemetry.link.list_link_rules'),
    (3, 'api', 'telemetry.link.create_link_rule'),
    (3, 'api', 'telemetry.link.update_link_rule'),
    (3, 'api', 'telemetry.link.delete_link_rule'),
    (3, 'api', 'telemetry.mask.list_mask_rules'),
    (3, 'api', 'telemetry.mask.create_mask_rule'),
    (3, 'api', 'telemetry.mask.update_mask_rule'),
    (3, 'api', 'telemetry.mask.delete_mask_rule'),
    (3, 'api', 'telemetry.mask.test_mask_rule'),
    (3, 'api', 'telemetry.setting.get_telemetry_settings'),
    (3, 'api', 'telemetry.setting.update_telemetry_settings')
) AS v(tier, kind, code) ON v.tier <= p.tier;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM telemetry_preset_role_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM telemetry_preset_role_grant WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;

DROP TABLE telemetry_preset_role_grant;

-- ---------------------------------------------------------------------------
-- DB 角色（NOLOGIN 组角色；部署时各服务登录账号 GRANT 为成员，本地开发沿用 postgres 账号）
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'telemetry_plane_role') THEN
        CREATE ROLE telemetry_plane_role NOLOGIN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'telemetry_core_role') THEN
        CREATE ROLE telemetry_core_role NOLOGIN;
    END IF;
END
$$;

-- 数据面：只读数据源与脱敏规则（查询要用的全部配置），只写健康状态；启动时的主密钥核对与实例心跳登记。
-- 范围规则、关联规则、保存的查询、设置、审计都不给：范围由 core 算好随请求下发，审计由 core 写。
GRANT SELECT ON telemetry_datasource, telemetry_mask_rule TO telemetry_plane_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON telemetry_datasource_health TO telemetry_plane_role;
GRANT SELECT ON system_key_check TO telemetry_plane_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON system_service_instance TO telemetry_plane_role;

-- core：配置表全权；健康状态只读（删除数据源时顺手清理）；审计可读可追加，并维护分区。
GRANT SELECT, INSERT, UPDATE, DELETE ON telemetry_datasource, telemetry_scope_rule, telemetry_link_rule, telemetry_mask_rule,
  telemetry_saved_query, telemetry_setting TO telemetry_core_role;
GRANT SELECT, DELETE ON telemetry_datasource_health TO telemetry_core_role;
GRANT SELECT, INSERT ON telemetry_query_audit TO telemetry_core_role;
-- 审计表的分区维护由 core 执行（做法同 0072 的 k8s 审计：建分区要 schema 的 CREATE，DROP 分区要属主）。
GRANT CREATE ON SCHEMA public TO telemetry_core_role;
ALTER TABLE telemetry_query_audit OWNER TO telemetry_core_role;
DO $$
DECLARE r record;
BEGIN
    FOR r IN SELECT inhrelid::regclass AS part FROM pg_inherits WHERE inhparent = 'telemetry_query_audit'::regclass LOOP
        EXECUTE format('ALTER TABLE %s OWNER TO telemetry_core_role', r.part);
    END LOOP;
END
$$;
