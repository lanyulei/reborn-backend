-- 0100 工单模板的处理部门，与流程通过后的自动动作。
--
-- 处理部门（ticket_template.handler_dept_id）：模板上固定「这类工单归哪个部门办理」，提单时由系统带进流程
-- （流程变量 _handler_dept），流程里用「处理部门的负责人」规则找人。提单人看不到也改不了。
--
-- 自动动作（complete_action）：流程以「已完成」结束后自动执行的动作（目前只有给人绑定角色）。配置在模板上，
-- 提单时存一份快照到工单；流程结束的事务里只登记一条待执行的动作（ticket_action），后台循环领取后执行，
-- 结果落回动作并以系统评论写在工单上。
--
-- 只加列（带缺省值）和新表：滚动发布期间旧版本实例照常读写；存量模板与工单没有处理部门、没有动作，行为不变。
ALTER TABLE ticket_template ADD COLUMN handler_dept_id uuid NULL;
ALTER TABLE ticket_template ADD COLUMN complete_action jsonb NOT NULL DEFAULT '{}';
COMMENT ON COLUMN ticket_template.handler_dept_id IS '处理部门（system_dept.id，不设外键）；空 = 没有配置';
COMMENT ON COLUMN ticket_template.complete_action IS '流程通过后的自动动作：{kind, roleField, userField}；{} = 没有动作';

ALTER TABLE ticket_order ADD COLUMN complete_action jsonb NOT NULL DEFAULT '{}';
COMMENT ON COLUMN ticket_order.complete_action IS '提单时模板的自动动作配置快照；{} = 没有动作';

CREATE TABLE ticket_action (
    id          uuid         PRIMARY KEY,
    ticket_id   uuid         NOT NULL REFERENCES ticket_order (id),
    kind        varchar(32)  NOT NULL,
    status      smallint     NOT NULL DEFAULT 1,
    attempts    integer      NOT NULL DEFAULT 0,
    message     varchar(512) NOT NULL DEFAULT '',
    next_time   timestamptz  NOT NULL DEFAULT now(),
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT uk_ticket_action_ticket UNIQUE (ticket_id)
);
COMMENT ON TABLE ticket_action IS '工单流程通过后的自动动作：每张工单至多一条，由后台循环领取执行';
COMMENT ON COLUMN ticket_action.kind IS '动作类型：bind_role = 给人绑定平台角色';
COMMENT ON COLUMN ticket_action.status IS '1 待执行 / 2 已完成 / 3 失败（重试用完或不可能成功，等人处理）';
COMMENT ON COLUMN ticket_action.attempts IS '已领取的次数';
COMMENT ON COLUMN ticket_action.message IS '结果说明：成功时是做了什么，失败时是原因';
COMMENT ON COLUMN ticket_action.next_time IS '下一次可以被领取的时刻（领取时推后一个租约）';
-- 领取只扫待执行的行。
CREATE INDEX idx_ticket_action_pending ON ticket_action (next_time) WHERE status = 1;
