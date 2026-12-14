-- 0163 回滚：删成本管理域全部表、预置的通知路由与模板，以及各角色上本模块的页面 / 接口授权（模块不在了，这些码
-- 不再有意义）。账单数据随表一起删除，不可恢复。
DELETE FROM system_grant WHERE resource_code LIKE 'cost.%';
DELETE FROM system_permission WHERE operation LIKE 'cost.%';

DELETE FROM notify_template WHERE id IN ('018f3e1a-0cb3-7000-8000-000000000163', '018f3e1a-0cb3-7000-8000-000000000164');
DELETE FROM notify_route WHERE id = '018f3e1a-0cb1-7000-8000-000000000163';

DROP INDEX IF EXISTS idx_cmdb_ci_external_id;

DROP TABLE IF EXISTS cost_budget_alert;
DROP TABLE IF EXISTS cost_budget;
DROP TABLE IF EXISTS cost_alloc_state;
DROP TABLE IF EXISTS cost_alloc_rule;
DROP TABLE IF EXISTS cost_month_check;
DROP TABLE IF EXISTS cost_daily;
DROP TABLE IF EXISTS cost_line;
DROP TABLE IF EXISTS cost_resource;
DROP TABLE IF EXISTS cost_sync_task;
DROP TABLE IF EXISTS cost_account;
