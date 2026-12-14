-- 0167 成本管理：异常检测、定期成本报告。
--
-- 只新增：异常检测的设置与条目（cost_anomaly_setting / cost_anomaly）、定期报告的计划（cost_report_plan）、两类通知的
-- 缺省路由与模板，以及给 0143 预置角色补上新页面的授权。不改任何已有表的结构与数据。三张表只由 core 读写。
--
-- 异常检测的数据流：后台每小时取「最近一个数据已齐的计费日」，按账号 / 产品 / 部门三个维度把当天金额与之前
-- 若干天的中位数比较，偏离超过阈值且差额超过最小金额的写入 cost_anomaly（同一天同一维度同一取值一行），
-- 一天一封提醒。定期报告按计划的周期（周 / 月）在周期结束、账单到齐后发一封汇总。

-- ---------------------------------------------------------------------------
-- 异常检测的设置：全局一份（主键恒为 true）。last_detect_day 是后台处理的水位，不随设置的版本走。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_anomaly_setting (
    id                boolean        PRIMARY KEY DEFAULT true,
    enabled           boolean        NOT NULL DEFAULT true,
    dims              integer[]      NOT NULL DEFAULT '{1,2,5}',
    baseline_days     integer        NOT NULL DEFAULT 28,
    threshold_percent integer        NOT NULL DEFAULT 30,
    min_amount        numeric(20, 6) NOT NULL DEFAULT 100,
    notify            boolean        NOT NULL DEFAULT true,
    notify_user_ids   uuid[]         NOT NULL DEFAULT '{}',
    last_detect_day   date           NULL,
    version           bigint         NOT NULL DEFAULT 1,
    update_user       uuid           NULL,
    update_time       timestamptz    NOT NULL DEFAULT now(),
    CONSTRAINT ck_cost_anomaly_setting_single CHECK (id),
    CONSTRAINT ck_cost_anomaly_setting_baseline CHECK (baseline_days BETWEEN 7 AND 90),
    CONSTRAINT ck_cost_anomaly_setting_threshold CHECK (threshold_percent BETWEEN 5 AND 1000),
    CONSTRAINT ck_cost_anomaly_setting_min CHECK (min_amount >= 0)
);
COMMENT ON TABLE cost_anomaly_setting IS '成本管理：异常检测的设置（全局一行）';
COMMENT ON COLUMN cost_anomaly_setting.dims IS '检测的维度：1 账单账号 / 2 产品 / 5 部门';
COMMENT ON COLUMN cost_anomaly_setting.baseline_days IS '基线：与之前多少天的日金额中位数比较（7-90）';
COMMENT ON COLUMN cost_anomaly_setting.threshold_percent IS '偏离基线超过这个百分比才算异常（5-1000）';
COMMENT ON COLUMN cost_anomaly_setting.min_amount IS '与基线的差额至少这么多才算异常（账单币种）';
COMMENT ON COLUMN cost_anomaly_setting.notify_user_ids IS '提醒的对象（用户 ID，至多 20 个）；为空时交给通知路由决定';
COMMENT ON COLUMN cost_anomaly_setting.last_detect_day IS '已经检测到的最后一个计费日（水位）';
INSERT INTO cost_anomaly_setting (id) VALUES (true);

-- ---------------------------------------------------------------------------
-- 异常条目：同一天、同一维度、同一取值、同一币种一行。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_anomaly (
    id                uuid           PRIMARY KEY,
    billing_day       date           NOT NULL,
    dim               smallint       NOT NULL,
    dim_key           varchar(128)   NOT NULL,
    dim_name          varchar(128)   NOT NULL DEFAULT '',
    currency          varchar(3)     NOT NULL,
    actual            numeric(20, 6) NOT NULL,
    expected          numeric(20, 6) NOT NULL,
    deviation_percent integer        NOT NULL,
    direction         smallint       NOT NULL,
    status            smallint       NOT NULL DEFAULT 1,
    detect_time       timestamptz    NOT NULL DEFAULT now(),
    handle_user       uuid           NULL,
    handle_time       timestamptz    NULL,
    handle_note       varchar(255)   NOT NULL DEFAULT '',
    CONSTRAINT ck_cost_anomaly_dim CHECK (dim IN (1, 2, 5)),
    CONSTRAINT ck_cost_anomaly_direction CHECK (direction IN (1, 2)),
    CONSTRAINT ck_cost_anomaly_status CHECK (status IN (1, 2))
);
COMMENT ON TABLE cost_anomaly IS '成本管理：日费用异常（同一天同一维度同一取值一行）';
COMMENT ON COLUMN cost_anomaly.dim IS '维度：1 账单账号 / 2 产品 / 5 部门';
COMMENT ON COLUMN cost_anomaly.dim_key IS '维度取值：账号 ID / 产品代码 / 部门 ID（全零 UUID = 未分摊）';
COMMENT ON COLUMN cost_anomaly.dim_name IS '检出时的展示名（只有产品维度有；账号与部门的名称实时取）';
COMMENT ON COLUMN cost_anomaly.actual IS '当天的应付金额';
COMMENT ON COLUMN cost_anomaly.expected IS '基线：之前若干天日金额的中位数';
COMMENT ON COLUMN cost_anomaly.deviation_percent IS '偏离基线的百分比（上升为正、下降为负；基线为 0 时为 0）';
COMMENT ON COLUMN cost_anomaly.direction IS '1 上升 / 2 下降';
COMMENT ON COLUMN cost_anomaly.status IS '1 待处理 / 2 已处理';
CREATE UNIQUE INDEX uk_cost_anomaly_key ON cost_anomaly (billing_day, dim, dim_key, currency);
CREATE INDEX idx_cost_anomaly_status ON cost_anomaly (status, billing_day DESC);

-- ---------------------------------------------------------------------------
-- 定期报告的计划：按周或按月，范围是全部成本或一个部门（含下级）。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_report_plan (
    id             uuid         PRIMARY KEY,
    name           varchar(64)  NOT NULL,
    period         smallint     NOT NULL,
    scope_kind     smallint     NOT NULL,
    scope_id       uuid         NULL,
    currency       varchar(3)   NOT NULL DEFAULT 'CNY',
    recipient_ids  uuid[]       NOT NULL DEFAULT '{}',
    enabled        boolean      NOT NULL DEFAULT true,
    description    varchar(255) NOT NULL DEFAULT '',
    last_period    date         NULL,
    last_send_time timestamptz  NULL,
    version        bigint       NOT NULL DEFAULT 1,
    create_user    uuid         NULL,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_user    uuid         NULL,
    update_time    timestamptz  NOT NULL DEFAULT now(),
    delete_time    timestamptz  NULL,
    CONSTRAINT ck_cost_report_plan_period CHECK (period IN (1, 2)),
    CONSTRAINT ck_cost_report_plan_scope CHECK (scope_kind IN (1, 2) AND ((scope_kind = 1) = (scope_id IS NULL)))
);
COMMENT ON TABLE cost_report_plan IS '成本管理：定期成本报告的计划';
COMMENT ON COLUMN cost_report_plan.period IS '周期：1 每周（周一到周日，周二发）/ 2 每月（上个月，7 日发）';
COMMENT ON COLUMN cost_report_plan.scope_kind IS '范围：1 全部成本 / 2 部门（含下级，scope_id 是部门 ID）';
COMMENT ON COLUMN cost_report_plan.recipient_ids IS '收件人（用户 ID，至多 20 个）；为空时交给通知路由决定';
COMMENT ON COLUMN cost_report_plan.last_period IS '最近一次已发出的周期的起始日（发送的门闩）';
CREATE UNIQUE INDEX uk_cost_report_plan_name ON cost_report_plan (name) WHERE delete_time IS NULL;

-- ---------------------------------------------------------------------------
-- 通知：异常提醒与定期报告的缺省路由（绑定已有的邮件渠道，没有则为空、不发）与模板。
-- ---------------------------------------------------------------------------
INSERT INTO notify_route (id, biz_id, name, description, event_pattern, severity_min, priority, channel_ids, recipient_policy)
VALUES ('018f3e1a-0cb1-7000-8000-000000000167', 'default', '成本异常提醒',
        '某一天的费用明显偏离之前的水平：每天至多一封，发给「成本异常」设置里填的提醒对象', 'cost.anomaly.*', 1, 5,
        ARRAY(SELECT id FROM notify_channel
              WHERE biz_id = 'default' AND type = 'email' AND enabled AND delete_time IS NULL ORDER BY create_time),
        '{"subscription": true}'),
       ('018f3e1a-0cb1-7000-8000-000000000168', 'default', '定期成本报告',
        '按计划的周期发出的成本汇总：发给计划里填的收件人', 'cost.report.*', 1, 5,
        ARRAY(SELECT id FROM notify_channel
              WHERE biz_id = 'default' AND type = 'email' AND enabled AND delete_time IS NULL ORDER BY create_time),
        '{"subscription": true}')
ON CONFLICT (id) DO NOTHING;

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000167', 'default', 'cost.anomaly.digest', '*', 'text',
 '{{.Payload.title}}',
 '{{.Payload.day}} 有 {{.Payload.count}} 项费用明显偏离之前 {{.Payload.baseline_days}} 天的水平：

{{.Payload.summary}}

请到成本管理的「成本异常」页查看并处理。'),
('018f3e1a-0cb3-7000-8000-000000000168', 'default', 'cost.report.digest', '*', 'text',
 '{{.Payload.title}}',
 '{{.Payload.scope_text}} {{.Payload.period_text}} 的成本汇总（{{.Payload.currency}}）：

{{.Payload.summary}}

详情见成本管理的「成本概览」页。')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- ---------------------------------------------------------------------------
-- 预置角色（0143）的页面与接口授权，口径与 0163 / 0164 一致：
--   builtin_viewer / builtin_developer / builtin_oncall：成本异常页，只读，只看得到本人部门维度的异常；
--   builtin_ops：另含处理 / 重新打开异常、修改异常检测设置，以及定期报告的管理页。
-- 只动 0143 以固定主键写入、且编码未被改过的那几行角色；已有的行跳过。
-- ---------------------------------------------------------------------------
CREATE TEMP TABLE cost_insight_role_grant ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('01a1b987-129c-7186-9a25-92bd159a7670'::uuid, 'builtin_viewer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7671'::uuid, 'builtin_ops', 3),
    ('01a1b987-129c-7186-9a25-92bd159a7672'::uuid, 'builtin_developer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7673'::uuid, 'builtin_oncall', 1)
) AS p(id, code, tier) ON p.id = r.id AND p.code = r.code AND r.delete_time IS NULL
JOIN (VALUES
    (1, 'api', 'cost.report.query_compare'),
    (1, 'menu', 'cost.anomaly'),
    (1, 'api', 'cost.anomaly.list_anomalies'),
    (1, 'api', 'cost.anomaly.get_setting'),
    (3, 'element', 'cost.anomaly.manage'),
    (3, 'api', 'cost.anomaly.handle_anomaly'),
    (3, 'api', 'cost.anomaly.reopen_anomaly'),
    (3, 'element', 'cost.anomaly.setting'),
    (3, 'api', 'cost.anomaly.update_setting'),
    (3, 'menu', 'cost.digest'),
    (3, 'api', 'cost.digest.list_plans'),
    (3, 'element', 'cost.digest.manage'),
    (3, 'api', 'cost.digest.create_plan'),
    (3, 'api', 'cost.digest.update_plan'),
    (3, 'api', 'cost.digest.delete_plan'),
    (3, 'api', 'cost.digest.send_plan'),
    (3, 'api', 'system.dept.list_depts'),
    (3, 'api', 'system.dept.list_user_candidates')
) AS v(tier, kind, code) ON v.tier <= p.tier;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM cost_insight_role_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM cost_insight_role_grant WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;

DROP TABLE cost_insight_role_grant;
