-- 0172 回滚：删除共享规则（它们名下的资源变成未分摊，并让后台重算归属 / 重建汇总），去掉相关列。
UPDATE cost_resource SET rule_id = NULL, alloc_version = 0
WHERE rule_id IN (SELECT id FROM cost_alloc_rule WHERE share_mode <> 0);
UPDATE cost_account SET alloc_seq = alloc_seq + 1
WHERE id IN (SELECT DISTINCT account_id FROM cost_resource WHERE alloc_version = 0);
DELETE FROM cost_alloc_rule WHERE share_mode <> 0;
UPDATE cost_alloc_state SET version = version + 1 WHERE id = 1;
ALTER TABLE cost_period_alloc DROP COLUMN IF EXISTS shares;
ALTER TABLE cost_alloc_rule DROP CONSTRAINT IF EXISTS ck_cost_alloc_rule_share;
ALTER TABLE cost_alloc_rule DROP COLUMN IF EXISTS shares;
ALTER TABLE cost_alloc_rule DROP COLUMN IF EXISTS share_mode;
ALTER TABLE cost_alloc_rule ALTER COLUMN dept_id SET NOT NULL;
COMMENT ON COLUMN cost_alloc_rule.dept_id IS '命中后归到的部门（system_dept.id）';
COMMENT ON COLUMN cost_resource.dept_id IS '分摊到的部门；NULL = 未分摊';
