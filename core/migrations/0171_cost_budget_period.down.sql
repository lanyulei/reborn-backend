-- 0171 回滚：去掉预算周期列（季度 / 年度预算回退成按月，额度不变）、收回未分摊分析接口的授权；模板不回退。
DELETE FROM system_permission WHERE operation = 'cost.report.query_unallocated';
DELETE FROM system_grant WHERE resource_type = 'api' AND resource_code = 'cost.report.query_unallocated';
ALTER TABLE cost_budget DROP CONSTRAINT IF EXISTS ck_cost_budget_period;
ALTER TABLE cost_budget DROP COLUMN IF EXISTS period;
COMMENT ON TABLE cost_budget IS '成本管理：月度预算';
