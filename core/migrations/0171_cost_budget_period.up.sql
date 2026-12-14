-- 0171 成本管理：预算周期（按月 / 季度 / 年）、未分摊分析的接口授权、预算通知模板按周期措辞。
--
-- 预算：新增 period 列（1 按月 / 2 按季度 / 3 按年），已有预算都是按月（缺省 1，行为不变）。告警门闩表
-- cost_budget_alert.billing_month 对季度 / 年度预算存的是本期的起始月份，主键不变。
ALTER TABLE cost_budget ADD COLUMN period smallint NOT NULL DEFAULT 1;
ALTER TABLE cost_budget ADD CONSTRAINT ck_cost_budget_period CHECK (period IN (1, 2, 3));
COMMENT ON TABLE cost_budget IS '成本管理：预算（按月 / 季度 / 年）';
COMMENT ON COLUMN cost_budget.period IS '预算周期：1 按月 / 2 按季度（自然季度）/ 3 按年（自然年）；额度按周期计';
COMMENT ON COLUMN cost_budget.amount IS '一个周期的额度';
COMMENT ON COLUMN cost_budget_alert.billing_month IS '本期的起始月份（按月预算就是那个月）';
COMMENT ON COLUMN cost_budget_alert.kind IS '1 实际金额越过阈值 / 2 预测期末超出预算（threshold 恒为 100）';

-- 预算通知模板：载荷新增 period_text（2026-05 / 2026 年第 2 季度 / 2026 年），模板改用它、「月末」改成「期末」。
-- 只改仍是 0163 预置原文的模板；管理员改过的不动。
UPDATE notify_template SET
  body = '预算「{{.Payload.budget_name}}」（{{.Payload.scope_text}}）{{.Payload.period_text}} 的费用已达到预算的 {{.Payload.percent}}%，越过 {{.Payload.threshold}}% 阈值。
已发生：{{.Payload.amount}} {{.Payload.currency}}
预算：{{.Payload.budget_amount}} {{.Payload.currency}}
数据截至：{{.Payload.data_day}}'
WHERE id = '018f3e1a-0cb3-7000-8000-000000000163' AND delete_time IS NULL
  AND body = '预算「{{.Payload.budget_name}}」（{{.Payload.scope_text}}）{{.Payload.month}} 的费用已达到预算的 {{.Payload.percent}}%，越过 {{.Payload.threshold}}% 阈值。
已发生：{{.Payload.amount}} {{.Payload.currency}}
预算：{{.Payload.budget_amount}} {{.Payload.currency}}
数据截至：{{.Payload.data_day}}';

UPDATE notify_template SET
  subject = '成本预算预警：{{.Payload.budget_name}} 预计期末超出预算',
  body = '预算「{{.Payload.budget_name}}」（{{.Payload.scope_text}}）{{.Payload.period_text}} 按当前速度预计到 {{.Payload.period_end}} 达到 {{.Payload.forecast}} {{.Payload.currency}}，超出预算。
已发生：{{.Payload.amount}} {{.Payload.currency}}
预算：{{.Payload.budget_amount}} {{.Payload.currency}}
数据截至：{{.Payload.data_day}}'
WHERE id = '018f3e1a-0cb3-7000-8000-000000000164' AND delete_time IS NULL
  AND subject = '成本预算预警：{{.Payload.budget_name}} 预计月末超出预算'
  AND body = '预算「{{.Payload.budget_name}}」（{{.Payload.scope_text}}）{{.Payload.month}} 按当前速度预计月末达到 {{.Payload.forecast}} {{.Payload.currency}}，超出预算。
已发生：{{.Payload.amount}} {{.Payload.currency}}
预算：{{.Payload.budget_amount}} {{.Payload.currency}}
数据截至：{{.Payload.data_day}}';

UPDATE notify_route SET description = '预算的实际金额越过阈值，或按当前速度预测期末超出预算：发给预算上填的通知对象'
WHERE id = '018f3e1a-0cb1-7000-8000-000000000163' AND delete_time IS NULL
  AND description = '预算的实际金额越过阈值，或按当前速度预测月末超出预算：发给预算上填的通知对象';

-- ---------------------------------------------------------------------------
-- 未分摊分析（cost.report.query_unallocated）：分摊规则页的默认接口之一。持有分摊规则菜单的角色补上这个接口，
-- 升级后页面照常；数据本身仍要「查看全部成本」才查得到（后端判定）。直接授权与物化策略两张表一起写，已有的行跳过。
-- ---------------------------------------------------------------------------
CREATE TEMP TABLE cost_unallocated_grant ON COMMIT DROP AS
SELECT DISTINCT g.role_id
FROM system_grant g
JOIN system_role r ON r.id = g.role_id AND r.delete_time IS NULL
WHERE g.resource_type = 'menu' AND g.resource_code = 'cost.allocation';

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, 'api', 'cost.report.query_unallocated' FROM cost_unallocated_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, 'cost.report.query_unallocated' FROM cost_unallocated_grant
ON CONFLICT (role_id, operation) DO NOTHING;

DROP TABLE cost_unallocated_grant;
