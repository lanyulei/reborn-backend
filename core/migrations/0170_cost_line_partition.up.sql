-- 0170 成本管理：账单明细表 cost_line 改为按计费日按月分区。
--
-- 明细是成本域最大的一张表（每账号每天每资源每费用类别一行，一年轻易上千万行）。改成 RANGE (billing_day) 分区之后：
--  - 资源成本 / 导出 / 异常检测等只看一段日期的查询按分区裁剪，不再全表扫索引；
--  - 保留期（core 配置 cost.line_retention）到期的月份整分区 DROP，不产生死元组、不触发大 VACUUM；
--  - 当月与未来两个月的分区由 core 后台循环 cost-line-maintain 预建（kit/dbx.Partitioner），落不进任何月份的行进
--    DEFAULT 分区（cost_line_default），分区建出来时再搬回去。
--
-- 做法：旧表改名 → 建分区父表（结构、主键、注释不变；主键含分区键 billing_day）→ 建 DEFAULT 分区与从最早计费日
-- 所在月到当前月之后两个月的分区 → 搬数据 → 删旧表 → 建索引。整个迁移一个事务，期间明细不可写（账单拉取是后台任务，
-- 升级窗口内重试即可）。分区命名 cost_line_YYYY_MM 与 kit/dbx.Partitioner 一致。

ALTER TABLE cost_line RENAME TO cost_line_old;
-- 主键约束按实际名字改名（通常是 cost_line_pkey），把名字腾给新表。
DO $$
DECLARE
    pk text;
BEGIN
    SELECT conname INTO pk FROM pg_constraint WHERE conrelid = 'cost_line_old'::regclass AND contype = 'p';
    IF pk IS NOT NULL AND pk <> 'cost_line_old_pkey' THEN
        EXECUTE format('ALTER TABLE cost_line_old RENAME CONSTRAINT %I TO cost_line_old_pkey', pk);
    END IF;
END $$;
ALTER INDEX idx_cost_line_day RENAME TO idx_cost_line_old_day;
ALTER INDEX idx_cost_line_resource RENAME TO idx_cost_line_old_resource;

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
) PARTITION BY RANGE (billing_day);
COMMENT ON TABLE cost_line IS '成本管理：账单明细（按天、按资源、按费用类别归并；按计费日按月分区，分区由 core 后台维护）';
COMMENT ON COLUMN cost_line.resource_ref IS 'cost_resource.id';
COMMENT ON COLUMN cost_line.charge_category IS '费用类别：1 用量 / 2 购买（包年包月订单）/ 3 退款 / 4 调账 / 5 税 / 6 其它';
COMMENT ON COLUMN cost_line.pricing_category IS '计费方式：1 按量 / 2 包年包月 / 3 其它';
COMMENT ON COLUMN cost_line.billed_cost IS '应付金额（折扣后、抵扣前）';
COMMENT ON COLUMN cost_line.list_cost IS '目录价金额（折扣前）';
COMMENT ON COLUMN cost_line.item_count IS '归并进来的原始计费项条数';
CREATE INDEX idx_cost_line_day ON cost_line (billing_day, account_id);
CREATE INDEX idx_cost_line_resource ON cost_line (resource_ref, billing_day);

CREATE TABLE cost_line_default PARTITION OF cost_line DEFAULT;
COMMENT ON TABLE cost_line_default IS '成本管理：账单明细的 DEFAULT 分区（分区尚未建出时的落点，分区建出后行被搬走）';

-- 从已有明细的最早月份（没有明细则从当月）到当前月之后两个月，逐月建分区。月份按 UTC 取：与 kit/dbx.Partitioner 一致。
DO $$
DECLARE
    cur  date := date_trunc('month', now() AT TIME ZONE 'UTC')::date;
    d    date;
    stop date := (date_trunc('month', now() AT TIME ZONE 'UTC') + interval '3 month')::date;
BEGIN
    SELECT date_trunc('month', min(billing_day))::date INTO d FROM cost_line_old;
    IF d IS NULL OR d > cur THEN
        d := cur;
    END IF;
    WHILE d < stop LOOP
        EXECUTE format('CREATE TABLE %I PARTITION OF cost_line FOR VALUES FROM (%L) TO (%L)',
                       'cost_line_' || to_char(d, 'YYYY_MM'), d, (d + interval '1 month')::date);
        d := (d + interval '1 month')::date;
    END LOOP;
END $$;

INSERT INTO cost_line (account_id, billing_day, resource_ref, charge_category, pricing_category, billed_cost, list_cost, item_count)
SELECT account_id, billing_day, resource_ref, charge_category, pricing_category, billed_cost, list_cost, item_count
FROM cost_line_old;

DROP TABLE cost_line_old;
