-- 0164 成本管理：到期提醒与闲置资源识别。
--
-- 只新增：两张表（cost_finding / cost_advisor_setting）、每日提醒的缺省通知路由与模板，以及给 0143 预置角色补上
-- 新页面的授权。不改任何已有表的结构与数据。两张表只由 core 读写（扫描是 core 的后台循环）。
--
-- 数据流：后台每小时把 CMDB 里的云上资源（云主机 / 云数据库 / 云硬盘 / 弹性公网 IP）过一遍 → 命中的写入
-- cost_finding（同一资源同一类型一行）→ 本轮没再命中的标为已解决。列表、汇总、提醒只读这张表。

-- ---------------------------------------------------------------------------
-- 设置：全局一份（主键恒为 true）。scan_seq / last_scan_time / last_digest_day 是后台处理的状态，不随设置的版本走。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_advisor_setting (
    id              boolean     PRIMARY KEY DEFAULT true,
    expire_days     integer[]   NOT NULL DEFAULT '{30,7,1}',
    idle_days       integer     NOT NULL DEFAULT 7,
    kinds           integer[]   NOT NULL DEFAULT '{1,2,3,4}',
    notify          boolean     NOT NULL DEFAULT true,
    notify_user_ids uuid[]      NOT NULL DEFAULT '{}',
    scan_seq        bigint      NOT NULL DEFAULT 0,
    last_scan_time  timestamptz NULL,
    last_digest_day date        NULL,
    version         bigint      NOT NULL DEFAULT 1,
    update_user     uuid        NULL,
    update_time     timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT ck_cost_advisor_setting_single CHECK (id),
    CONSTRAINT ck_cost_advisor_setting_idle CHECK (idle_days BETWEEN 0 AND 90)
);
COMMENT ON TABLE cost_advisor_setting IS '成本管理：到期与闲置的识别与提醒设置（全局一行）';
COMMENT ON COLUMN cost_advisor_setting.expire_days IS '到期提醒的提前天数（降序，1-90，至多 5 档）；最大的一档是列表的窗口';
COMMENT ON COLUMN cost_advisor_setting.idle_days IS '闲置的观察天数：连续闲置满这么多天才列出并提醒';
COMMENT ON COLUMN cost_advisor_setting.kinds IS '启用的类型：1 即将到期 / 2 未挂载的云硬盘 / 3 未绑定的弹性公网 IP / 4 已停机的云主机';
COMMENT ON COLUMN cost_advisor_setting.notify IS '是否发送每日提醒';
COMMENT ON COLUMN cost_advisor_setting.notify_user_ids IS '提醒的对象（用户 ID，至多 20 个）；为空时交给通知路由决定';
COMMENT ON COLUMN cost_advisor_setting.scan_seq IS '扫描序号：每轮扫描加一，条目上记着最后命中它的那一轮';
COMMENT ON COLUMN cost_advisor_setting.last_digest_day IS '最近一次发出每日提醒的日期（计费时区）：一天至多一封的门闩';
INSERT INTO cost_advisor_setting (id) VALUES (true);

-- ---------------------------------------------------------------------------
-- 条目：一个 CMDB 资源在一种类型下至多一行。资源的名称、状态等是最近一次命中时的快照（资源被删后仍能看明白）。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_finding (
    id              uuid           PRIMARY KEY,
    kind            smallint       NOT NULL,
    ci_id           uuid           NOT NULL,
    status          smallint       NOT NULL DEFAULT 1,
    ci_name         varchar(128)   NOT NULL DEFAULT '',
    model_code      varchar(64)    NOT NULL DEFAULT '',
    provider        varchar(32)    NOT NULL DEFAULT '',
    region          varchar(64)    NOT NULL DEFAULT '',
    external_id     varchar(128)   NOT NULL DEFAULT '',
    env             varchar(32)    NOT NULL DEFAULT '',
    owner           varchar(64)    NOT NULL DEFAULT '',
    state           varchar(64)    NOT NULL DEFAULT '',
    charge_type     varchar(16)    NOT NULL DEFAULT '',
    expire_at       timestamptz    NULL,
    resource_ref    uuid           NULL,
    monthly_cost    numeric(20, 6) NULL,
    currency        varchar(3)     NOT NULL DEFAULT '',
    first_seen_time timestamptz    NOT NULL DEFAULT now(),
    last_seen_time  timestamptz    NOT NULL DEFAULT now(),
    scan_seq        bigint         NOT NULL,
    resolved_time   timestamptz    NULL,
    notified_level  smallint       NOT NULL DEFAULT 0,
    ignore_reason   varchar(255)   NOT NULL DEFAULT '',
    ignore_user     uuid           NULL,
    ignore_time     timestamptz    NULL,
    CONSTRAINT ck_cost_finding_kind CHECK (kind IN (1, 2, 3, 4)),
    CONSTRAINT ck_cost_finding_status CHECK (status IN (1, 2, 3)),
    CONSTRAINT ck_cost_finding_expire CHECK (kind <> 1 OR expire_at IS NOT NULL)
);
COMMENT ON TABLE cost_finding IS '成本管理：到期或闲置的资源（同一资源同一类型一行）';
COMMENT ON COLUMN cost_finding.kind IS '1 即将到期 / 2 未挂载的云硬盘 / 3 未绑定的弹性公网 IP / 4 已停机的云主机';
COMMENT ON COLUMN cost_finding.ci_id IS 'CMDB 资源 ID（不建外键：跨域，且资源删除后条目由下一轮扫描标为已解决）';
COMMENT ON COLUMN cost_finding.status IS '1 待处理 / 2 已忽略 / 3 已解决（资源不再命中；保留 90 天后清掉）';
COMMENT ON COLUMN cost_finding.state IS '云厂商返回的状态原文';
COMMENT ON COLUMN cost_finding.expire_at IS '到期时间（只有 kind = 1 有）';
COMMENT ON COLUMN cost_finding.resource_ref IS '账单里对应的资源（cost_resource.id，费用最高的那条；账单里没有时为空）。归属部门从它实时取';
COMMENT ON COLUMN cost_finding.monthly_cost IS '账单里这个资源最近 30 个计费日的应付金额（账单里没有时为空）';
COMMENT ON COLUMN cost_finding.first_seen_time IS '这一次连续命中的开始时间（闲置天数从它算起；解决后再次命中时重置）';
COMMENT ON COLUMN cost_finding.scan_seq IS '最后命中它的扫描序号：一轮扫完后序号落后的标为已解决';
COMMENT ON COLUMN cost_finding.notified_level IS '已经提醒到第几档：到期类是越过的提前天数档数（已过期再加一），闲置类满观察期后为 1';
CREATE UNIQUE INDEX uk_cost_finding_kind_ci ON cost_finding (kind, ci_id);
CREATE INDEX idx_cost_finding_status ON cost_finding (status, kind);

-- ---------------------------------------------------------------------------
-- 通知：每日提醒的缺省路由（发给设置里填的提醒对象；绑定已有的邮件渠道，没有则为空、不发）与模板。
-- ---------------------------------------------------------------------------
INSERT INTO notify_route (id, biz_id, name, description, event_pattern, severity_min, priority, channel_ids, recipient_policy)
VALUES ('018f3e1a-0cb1-7000-8000-000000000164', 'default', '到期与闲置提醒',
        '云上资源即将到期，或被识别为闲置：每天至多一封，发给「到期与闲置」设置里填的提醒对象', 'cost.advisor.*', 1, 5,
        ARRAY(SELECT id FROM notify_channel
              WHERE biz_id = 'default' AND type = 'email' AND enabled AND delete_time IS NULL ORDER BY create_time),
        '{"subscription": true}')
ON CONFLICT (id) DO NOTHING;

INSERT INTO notify_template (id, biz_id, event_type, channel_type, format, subject, body) VALUES
('018f3e1a-0cb3-7000-8000-000000000165', 'default', 'cost.advisor.digest', '*', 'text',
 '{{.Payload.title}}',
 '{{.Payload.day}} 新增需要关注的资源：即将到期 {{.Payload.expiring_count}} 个，已到期 {{.Payload.expired_count}} 个，闲置 {{.Payload.idle_count}} 个。

{{.Payload.summary}}

完整清单见成本管理的「到期与闲置」页。')
ON CONFLICT (biz_id, event_type, channel_type) WHERE delete_time IS NULL DO NOTHING;

-- ---------------------------------------------------------------------------
-- 预置角色（0143）的页面与接口授权，口径与 0163 一致：
--   builtin_viewer / builtin_developer / builtin_oncall：到期与闲置页，只读，只看得到归属在本人部门名下的资源；
--   builtin_ops：另含忽略 / 取消忽略、修改设置。
-- 只动 0143 以固定主键写入、且编码未被改过的那几行角色；已有的行跳过。
-- ---------------------------------------------------------------------------
CREATE TEMP TABLE cost_advisor_role_grant ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('01a1b987-129c-7186-9a25-92bd159a7670'::uuid, 'builtin_viewer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7671'::uuid, 'builtin_ops', 3),
    ('01a1b987-129c-7186-9a25-92bd159a7672'::uuid, 'builtin_developer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7673'::uuid, 'builtin_oncall', 1)
) AS p(id, code, tier) ON p.id = r.id AND p.code = r.code AND r.delete_time IS NULL
JOIN (VALUES
    (1, 'menu', 'cost.advisor'),
    (1, 'api', 'cost.advisor.list_findings'),
    (1, 'api', 'cost.advisor.get_summary'),
    (1, 'api', 'cost.advisor.get_setting'),
    (3, 'element', 'cost.advisor.manage'),
    (3, 'api', 'cost.advisor.ignore_finding'),
    (3, 'api', 'cost.advisor.restore_finding'),
    (3, 'element', 'cost.advisor.setting'),
    (3, 'api', 'cost.advisor.update_setting'),
    (3, 'api', 'system.dept.list_user_candidates')
) AS v(tier, kind, code) ON v.tier <= p.tier;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM cost_advisor_role_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM cost_advisor_role_grant WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;

DROP TABLE cost_advisor_role_grant;
