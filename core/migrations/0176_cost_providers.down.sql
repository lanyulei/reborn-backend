-- 回退前先把这两家的账号删掉（含其资源、明细、汇总与任务），否则约束加不回去。
DELETE FROM cost_period_alloc WHERE resource_ref IN (SELECT r.id FROM cost_resource r JOIN cost_account a ON a.id = r.account_id WHERE a.provider IN ('aws', 'huawei'));
DELETE FROM cost_finding WHERE resource_ref IN (SELECT r.id FROM cost_resource r JOIN cost_account a ON a.id = r.account_id WHERE a.provider IN ('aws', 'huawei'));
DELETE FROM cost_line WHERE account_id IN (SELECT id FROM cost_account WHERE provider IN ('aws', 'huawei'));
DELETE FROM cost_daily WHERE account_id IN (SELECT id FROM cost_account WHERE provider IN ('aws', 'huawei'));
DELETE FROM cost_resource WHERE account_id IN (SELECT id FROM cost_account WHERE provider IN ('aws', 'huawei'));
DELETE FROM cost_sync_task WHERE account_id IN (SELECT id FROM cost_account WHERE provider IN ('aws', 'huawei'));
DELETE FROM cost_month_check WHERE account_id IN (SELECT id FROM cost_account WHERE provider IN ('aws', 'huawei'));
DELETE FROM cost_day_state WHERE account_id IN (SELECT id FROM cost_account WHERE provider IN ('aws', 'huawei'));
DELETE FROM cost_budget_alert WHERE budget_id IN (SELECT id FROM cost_budget WHERE scope_kind = 2 AND scope_id IN (SELECT id FROM cost_account WHERE provider IN ('aws', 'huawei')));
DELETE FROM cost_budget WHERE scope_kind = 2 AND scope_id IN (SELECT id FROM cost_account WHERE provider IN ('aws', 'huawei'));
DELETE FROM cost_account WHERE provider IN ('aws', 'huawei');
ALTER TABLE cost_account
    DROP CONSTRAINT ck_cost_account_provider,
    ADD CONSTRAINT ck_cost_account_provider CHECK (provider IN ('aliyun', 'tencent', 'file'));
COMMENT ON COLUMN cost_account.provider IS 'aliyun / tencent：按接口拉取；file：只接受账单文件导入';
