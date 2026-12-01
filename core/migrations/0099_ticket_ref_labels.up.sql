-- 0099 工单表单的平台数据字段（type = ref：资源 / 角色 / 容器集群 / 值班表）。
-- 取值（对象标识）存在 ticket_order.data 里；对象当时的名称另存一份快照，对象之后改名、删除，工单上显示的
-- 仍是提单 / 改表单时的名称。
-- 只加列且带缺省值：滚动发布期间旧版本实例照常读写（PG 11+ 常量缺省值不改写存量行）；存量工单的快照为空对象。
ALTER TABLE ticket_order ADD COLUMN ref_labels jsonb NOT NULL DEFAULT '{}';
COMMENT ON COLUMN ticket_order.ref_labels IS '平台数据字段取值的名称快照：{对象标识: 当时的名称}';

-- 接口权限：接口权限在保存授权时逐条物化，新增的接口不会自动获得——给已有相关权限的角色补授。
-- 两张表里存的都是接口的操作码（full method 的 md5，见 biz/system.OperationCode），直接授权（system_grant 的
-- api 行）与物化策略（system_permission）要一起补。
--   候选项（提单、处理人改表单都要用）：已能提单或改表单的角色；
--   数据来源（模板设计器用）：已能新建或修改工单模板的角色。
CREATE TEMP TABLE ticket_ref_grant ON COMMIT DROP AS
SELECT DISTINCT p.role_id, md5(n.op) AS code
FROM system_permission p
JOIN (VALUES
    ('/ticket.v1.TicketService/ListFieldOptions', '/ticket.v1.TicketService/CreateTicket'),
    ('/ticket.v1.TicketService/ListFieldOptions', '/ticket.v1.TicketService/UpdateTicketForm'),
    ('/ticket.v1.TicketCatalogService/ListFieldSources', '/ticket.v1.TicketCatalogService/CreateTemplate'),
    ('/ticket.v1.TicketCatalogService/ListFieldSources', '/ticket.v1.TicketCatalogService/UpdateTemplate')
) AS n(op, held) ON p.operation = md5(n.held);

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), role_id, 'api', code FROM ticket_ref_grant
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), role_id, code FROM ticket_ref_grant
ON CONFLICT (role_id, operation) DO NOTHING;
