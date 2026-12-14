-- 0172 成本管理：共享成本按比例分摊。
--
-- 分摊规则新增 share_mode：0 单一部门（原有行为，dept_id 必填）；1 固定比例（shares 里各部门带权重，按权重归一化）；
-- 2 按直接成本比例（shares 里列候选部门，按它们在同一账号、同一账单月份里单一归属资源的费用比例分，都没有时平均分）。
-- 共享规则命中的资源 dept_id 为空、rule_id 指向规则（未分摊 = 两者都为空）；按天汇总 / 资源成本把它的费用按占比
-- 拆给各部门。账期锁定时把解析出来的占比一并快照（cost_period_alloc.shares），锁定月份不随规则改动。
ALTER TABLE cost_alloc_rule ALTER COLUMN dept_id DROP NOT NULL;
ALTER TABLE cost_alloc_rule ADD COLUMN share_mode smallint NOT NULL DEFAULT 0;
ALTER TABLE cost_alloc_rule ADD COLUMN shares jsonb NOT NULL DEFAULT '[]';
ALTER TABLE cost_alloc_rule ADD CONSTRAINT ck_cost_alloc_rule_share
    CHECK ((share_mode = 0 AND dept_id IS NOT NULL) OR (share_mode IN (1, 2) AND dept_id IS NULL));
COMMENT ON COLUMN cost_alloc_rule.dept_id IS '命中后归到的部门（system_dept.id）；共享规则（share_mode <> 0）为空';
COMMENT ON COLUMN cost_alloc_rule.share_mode IS '0 单一部门 / 1 固定比例 / 2 按直接成本比例';
COMMENT ON COLUMN cost_alloc_rule.shares IS '[{dept_id, weight}]：固定比例的部门与权重；按比例时只用 dept_id（候选部门）';
COMMENT ON COLUMN cost_resource.dept_id IS '分摊到的部门；NULL 且 rule_id 为空 = 未分摊；NULL 且 rule_id 非空 = 共享（按规则拆给多个部门）';

ALTER TABLE cost_period_alloc ADD COLUMN shares jsonb NULL;
COMMENT ON COLUMN cost_period_alloc.shares IS '共享资源锁定时解析出的占比 [{dept_id, frac}]；非共享资源为 NULL';
