-- 0165 成本管理：按天入库记录（缺口检测与自动补拉）、账期锁定、资源成本导出的授权。
--
-- 只新增：三张 cost_* 表、拉取任务来由多一个取值（5 补缺）、给 0143 预置角色补上新接口的授权。不改已有数据。

-- ---------------------------------------------------------------------------
-- 按天入库记录：一个账号一个计费日成功入库过就有一行（当天没有任何费用也算——空账单也是一次有效的入库）。
-- 与明细在同一事务里写入。「应该有而没有」的日子就是缺口：调度时自动补拉，概览与账号列表里提示。
-- 明细表回答不了这个问题：没有费用的日子在明细里本来就没有行。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_day_state (
    account_id  uuid        NOT NULL REFERENCES cost_account (id),
    billing_day date        NOT NULL,
    line_count  integer     NOT NULL DEFAULT 0,
    sync_time   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, billing_day)
);
COMMENT ON TABLE cost_day_state IS '成本管理：按天入库记录（一个账号一个计费日成功入库过就有一行）';
COMMENT ON COLUMN cost_day_state.line_count IS '最近一次入库的明细行数（0 = 当天没有费用）';
COMMENT ON COLUMN cost_day_state.sync_time IS '最近一次入库的时间';

-- 已有数据：有明细的日子，以及拉取任务完成过的日子（含当天没有费用的）。
INSERT INTO cost_day_state (account_id, billing_day, line_count)
SELECT l.account_id, l.billing_day, count(*)::int
FROM cost_line l JOIN cost_account a ON a.id = l.account_id
GROUP BY l.account_id, l.billing_day
ON CONFLICT (account_id, billing_day) DO NOTHING;

INSERT INTO cost_day_state (account_id, billing_day, line_count, sync_time)
SELECT t.account_id, t.billing_day, 0, max(t.done_time)
FROM cost_sync_task t
WHERE t.status = 2 AND t.done_time IS NOT NULL
GROUP BY t.account_id, t.billing_day
ON CONFLICT (account_id, billing_day) DO NOTHING;

-- 拉取任务的来由多一个「补缺」。
ALTER TABLE cost_sync_task DROP CONSTRAINT ck_cost_sync_task_reason;
ALTER TABLE cost_sync_task ADD CONSTRAINT ck_cost_sync_task_reason CHECK (reason IN (1, 2, 3, 4, 5));
COMMENT ON COLUMN cost_sync_task.reason IS '来由：1 例行 / 2 月结重拉 / 3 首次回填 / 4 手动重拉 / 5 补缺（自动补拉缺口）';
-- 补缺时按（账号, 计费日）查最近有没有失败过。
CREATE INDEX idx_cost_sync_task_day ON cost_sync_task (account_id, billing_day);

-- ---------------------------------------------------------------------------
-- 账期锁定：锁定的月份数字定格——不再接受重拉与导入，分摊规则或 CMDB 属性之后的变化也不再改它的部门归属。
-- 全局一把（不分账号）：部门结算看的是全部账号的合计。
-- ---------------------------------------------------------------------------
CREATE TABLE cost_period_lock (
    billing_month date         PRIMARY KEY,
    note          varchar(255) NOT NULL DEFAULT '',
    lock_user     uuid         NULL,
    lock_time     timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_cost_period_lock_month CHECK (billing_month = date_trunc('month', billing_month)::date)
);
COMMENT ON TABLE cost_period_lock IS '成本管理：已锁定的账期（月份）';
COMMENT ON COLUMN cost_period_lock.billing_month IS '月份（当月 1 日）';
COMMENT ON COLUMN cost_period_lock.note IS '锁定说明';

-- 锁定时各资源的归属快照：按天汇总不再重建即已定格，这张表让按资源看的报表（资源成本、CMDB 资源的成本卡片）
-- 在锁定的月份里也用当时的归属，与部门合计对得上。解锁时删除。
CREATE TABLE cost_period_alloc (
    billing_month date NOT NULL REFERENCES cost_period_lock (billing_month) ON DELETE CASCADE,
    resource_ref  uuid NOT NULL,
    dept_id       uuid NULL,
    rule_id       uuid NULL,
    PRIMARY KEY (billing_month, resource_ref)
);
COMMENT ON TABLE cost_period_alloc IS '成本管理：账期锁定时各资源的归属快照';
COMMENT ON COLUMN cost_period_alloc.resource_ref IS 'cost_resource.id（当月有费用的资源）';
COMMENT ON COLUMN cost_period_alloc.dept_id IS '锁定时的归属部门；NULL = 未分摊';
COMMENT ON COLUMN cost_period_alloc.rule_id IS '锁定时命中的分摊规则';
CREATE INDEX idx_cost_period_alloc_resource ON cost_period_alloc (resource_ref, billing_month);

-- ---------------------------------------------------------------------------
-- 预置角色（0143）的授权，口径与 0163 一致：
--   builtin_viewer / builtin_developer / builtin_oncall：导出资源成本（只导得出本人部门范围内的）；
--   builtin_ops：另含查看账期、锁定与解锁账期。
-- 只动 0143 以固定主键写入、且编码未被改过的那几行角色；已有的行跳过。
-- ---------------------------------------------------------------------------
CREATE TEMP TABLE cost_period_role_grant ON COMMIT DROP AS
SELECT r.id AS role_id, v.kind, v.code
FROM system_role r
JOIN (VALUES
    ('01a1b987-129c-7186-9a25-92bd159a7670'::uuid, 'builtin_viewer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7671'::uuid, 'builtin_ops', 3),
    ('01a1b987-129c-7186-9a25-92bd159a7672'::uuid, 'builtin_developer', 1),
    ('01a1b987-129c-7186-9a25-92bd159a7673'::uuid, 'builtin_oncall', 1)
) AS p(id, code, tier) ON p.id = r.id AND p.code = r.code AND r.delete_time IS NULL
JOIN (VALUES
    (1, 'element', 'cost.resource.export'),
    (1, 'api', 'cost.report.export_resources'),
    (3, 'api', 'cost.allocation.list_periods'),
    (3, 'element', 'cost.allocation.lock'),
    (3, 'api', 'cost.allocation.lock_period'),
    (3, 'element', 'cost.allocation.unlock'),
    (3, 'api', 'cost.allocation.unlock_period')
) AS v(tier, kind, code) ON v.tier <= p.tier;

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, kind, code FROM cost_period_role_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM cost_period_role_grant WHERE kind = 'api'
ON CONFLICT (role_id, operation) DO NOTHING;

DROP TABLE cost_period_role_grant;
