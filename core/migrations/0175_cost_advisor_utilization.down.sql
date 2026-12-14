DELETE FROM cost_finding WHERE kind = 5;
ALTER TABLE cost_finding
    DROP COLUMN util_percent,
    DROP CONSTRAINT ck_cost_finding_kind,
    ADD CONSTRAINT ck_cost_finding_kind CHECK (kind IN (1, 2, 3, 4));
UPDATE cost_advisor_setting SET kinds = array_remove(kinds, 5);
ALTER TABLE cost_advisor_setting
    DROP CONSTRAINT ck_cost_advisor_setting_util,
    DROP COLUMN util_datasource_id,
    DROP COLUMN util_cpu_percent,
    DROP COLUMN util_days,
    DROP COLUMN util_expr,
    DROP COLUMN util_label;
COMMENT ON COLUMN cost_advisor_setting.kinds IS '启用的类型：1 即将到期 / 2 未挂载的云硬盘 / 3 未绑定的弹性公网 IP / 4 已停机的云主机';
