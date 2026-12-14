-- 0170 回滚：cost_line 恢复为普通表（数据原样搬回，分区连同 DEFAULT 分区一起删除）。

ALTER TABLE cost_line RENAME TO cost_line_part;
-- 主键约束的名字腾给新表（表改名不会改约束名）。
ALTER TABLE cost_line_part RENAME CONSTRAINT cost_line_pkey TO cost_line_part_pkey;
ALTER INDEX idx_cost_line_day RENAME TO idx_cost_line_part_day;
ALTER INDEX idx_cost_line_resource RENAME TO idx_cost_line_part_resource;

CREATE TABLE cost_line (
    account_id       uuid           NOT NULL,
    billing_day      date           NOT NULL,
    resource_ref     uuid           NOT NULL,
    charge_category  smallint       NOT NULL,
    pricing_category smallint       NOT NULL,
    billed_cost      numeric(20, 6) NOT NULL,
    list_cost        numeric(20, 6) NOT NULL,
    item_count       integer        NOT NULL DEFAULT 1,
    PRIMARY KEY (account_id, billing_day, resource_ref, charge_category, pricing_category)
);
COMMENT ON TABLE cost_line IS '成本管理：账单明细（按天、按资源、按费用类别归并）';
COMMENT ON COLUMN cost_line.resource_ref IS 'cost_resource.id';
COMMENT ON COLUMN cost_line.charge_category IS '费用类别：1 用量 / 2 购买（包年包月订单）/ 3 退款 / 4 调账 / 5 税 / 6 其它';
COMMENT ON COLUMN cost_line.pricing_category IS '计费方式：1 按量 / 2 包年包月 / 3 其它';
COMMENT ON COLUMN cost_line.billed_cost IS '应付金额（折扣后、抵扣前）';
COMMENT ON COLUMN cost_line.list_cost IS '目录价金额（折扣前）';
COMMENT ON COLUMN cost_line.item_count IS '归并进来的原始计费项条数';

INSERT INTO cost_line (account_id, billing_day, resource_ref, charge_category, pricing_category, billed_cost, list_cost, item_count)
SELECT account_id, billing_day, resource_ref, charge_category, pricing_category, billed_cost, list_cost, item_count
FROM cost_line_part;

-- 删父表会连带删除所有分区（含 DEFAULT 分区与后台循环建出的未来分区）。
DROP TABLE cost_line_part;

CREATE INDEX idx_cost_line_day ON cost_line (billing_day, account_id);
CREATE INDEX idx_cost_line_resource ON cost_line (resource_ref, billing_day);
