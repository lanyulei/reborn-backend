-- 0099 工单表单的平台数据字段（type = ref：资源 / 角色 / 容器集群 / 值班表）。
-- 取值（对象标识）存在 ticket_order.data 里；对象当时的名称另存一份快照，对象之后改名、删除，工单上显示的
-- 仍是提单 / 改表单时的名称。
-- 只加列且带缺省值：滚动发布期间旧版本实例照常读写（PG 11+ 常量缺省值不改写存量行）；存量工单的快照为空对象。
ALTER TABLE ticket_order ADD COLUMN ref_labels jsonb NOT NULL DEFAULT '{}';
COMMENT ON COLUMN ticket_order.ref_labels IS '平台数据字段取值的名称快照：{对象标识: 当时的名称}';
