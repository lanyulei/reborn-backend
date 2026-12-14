-- 成本管理：到期与闲置 → 识别低利用率的云主机（类型 5）。
--
-- 判断依据来自监控数据源（Prometheus 兼容）：设置里选一个数据源，平台每轮扫描跑一次 PromQL，按序列标签里的主机地址
-- 对上 CMDB 云主机的内网 / 公网 IP，近 N 天 CPU 平均使用率低于阈值的、处于运行状态的云主机列为低利用率。
-- 缺省不选数据源：不识别，行为与升级前一致。

ALTER TABLE cost_advisor_setting
    ADD COLUMN util_datasource_id uuid         NULL,
    ADD COLUMN util_cpu_percent   integer      NOT NULL DEFAULT 10,
    ADD COLUMN util_days          integer      NOT NULL DEFAULT 7,
    ADD COLUMN util_expr          text         NOT NULL DEFAULT '',
    ADD COLUMN util_label         varchar(64)  NOT NULL DEFAULT 'instance',
    ADD CONSTRAINT ck_cost_advisor_setting_util CHECK (util_cpu_percent BETWEEN 1 AND 100 AND util_days BETWEEN 1 AND 30);
COMMENT ON COLUMN cost_advisor_setting.util_datasource_id IS '低利用率识别用的监控数据源；为空 = 不识别';
COMMENT ON COLUMN cost_advisor_setting.util_cpu_percent IS '低利用率的阈值：近 util_days 天 CPU 平均使用率低于这个百分比（1-100）';
COMMENT ON COLUMN cost_advisor_setting.util_days IS '低利用率看最近多少天的平均（1-30）';
COMMENT ON COLUMN cost_advisor_setting.util_expr IS '取各主机 CPU 使用率的 PromQL（{days} 占位为天数）；为空用内置表达式';
COMMENT ON COLUMN cost_advisor_setting.util_label IS '序列里标明主机地址的标签名（取值形如 ip 或 ip:port）';
COMMENT ON COLUMN cost_advisor_setting.kinds IS '启用的类型：1 即将到期 / 2 未挂载的云硬盘 / 3 未绑定的弹性公网 IP / 4 已停机的云主机 / 5 低利用率的云主机';

ALTER TABLE cost_finding
    DROP CONSTRAINT ck_cost_finding_kind,
    ADD CONSTRAINT ck_cost_finding_kind CHECK (kind IN (1, 2, 3, 4, 5)),
    ADD COLUMN util_percent numeric(5, 2) NULL;
COMMENT ON COLUMN cost_finding.util_percent IS '低利用率：最近一次命中时的 CPU 平均使用率（百分比）；其它类型为空';
