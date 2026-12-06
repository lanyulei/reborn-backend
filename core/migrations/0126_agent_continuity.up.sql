-- 0126 智能体的持续性：跨运行的跟进事项、Agent 之间的接力、结论写回关联对象、模型层与护栏的轮次度量、强档预算。
--
-- 1) agent_followup：一次运行结束时登记的「到点再看一眼」。到点后由 core 的 agent-followup 循环入队一次新运行，把上次的
--    结论与跟进事项作为输入。防自我续命的硬约束都在库里：同一条跟进链（root_run_id）同一时刻至多一条待触发的跟进
--    （部分唯一索引）；链上第几次跟进记在 seq，上限来自 Agent 定义的 max_followups（缺省 0 = 不允许跟进）。
-- 2) agent_run.root_run_id / followup_seq：这次运行属于哪条跟进链、是第几次跟进（0 = 原始运行）。
--    agent_run.chain_depth / source_run_id：由别的 Agent 的结论触发的运行记下上游与接力深度（深度到上限的运行不再触发下游）。
--    agent_run.anchor_posted：结论已写回关联对象（故障时间线）。运行的 kind 放开 agent（接力）与 followup（跟进）。
-- 3) agent_trigger.kind 放开 agent：上游 Agent 的运行成功且结构化结论满足条件时触发（过滤条件在 filter 里）。
-- 4) agent_definition.max_followups / post_result / strong_steps：一条跟进链最多跟进几次；是否把结论写回关联对象；
--    一次运行里强档模型的步数预算（0 = 取数据面配置，负数 = 不升级）。
-- 5) assistant_turn 的模型层与护栏度量：强档步数、备用接入点步数、被护栏拦下的调用数、自动放行的写操作数、结论核验结果。

CREATE TABLE agent_followup (
    id           uuid          PRIMARY KEY,
    agent_id     uuid          NOT NULL,
    run_id       uuid          NOT NULL,
    root_run_id  uuid          NOT NULL,
    seq          integer       NOT NULL,
    anchor_type  varchar(32)   NOT NULL DEFAULT '',
    anchor_id    varchar(128)  NOT NULL DEFAULT '',
    note         varchar(2000) NOT NULL,
    due_time     timestamptz   NOT NULL,
    status       varchar(16)   NOT NULL DEFAULT 'pending',
    fired_run_id uuid          NULL,
    close_reason varchar(255)  NOT NULL DEFAULT '',
    create_time  timestamptz   NOT NULL DEFAULT now(),
    update_time  timestamptz   NOT NULL DEFAULT now(),
    CONSTRAINT ck_agent_followup_status CHECK (status IN ('pending', 'fired', 'cancelled', 'expired')),
    CONSTRAINT ck_agent_followup_seq CHECK (seq BETWEEN 1 AND 10)
);
COMMENT ON TABLE agent_followup IS '智能体的跟进事项：运行结束时登记，到点由 core 入队一次新运行（数据面只插入，core 触发 / 取消）';
COMMENT ON COLUMN agent_followup.id IS '主键，UUIDv7，数据面生成';
COMMENT ON COLUMN agent_followup.agent_id IS '所属 Agent（不设外键：登记时取自来源运行，Agent 停用 / 删除时同事务取消其待触发的跟进）';
COMMENT ON COLUMN agent_followup.run_id IS '登记这条跟进的运行';
COMMENT ON COLUMN agent_followup.root_run_id IS '跟进链的起点运行（原始运行）：一条链同一时刻至多一条待触发的跟进';
COMMENT ON COLUMN agent_followup.seq IS '这是链上第几次跟进（1 起）；上限由 Agent 定义的 max_followups 决定';
COMMENT ON COLUMN agent_followup.anchor_type IS '围绕的对象类型（沿用原始运行的锚点；空 = 无）';
COMMENT ON COLUMN agent_followup.anchor_id IS '围绕的对象 ID';
COMMENT ON COLUMN agent_followup.note IS '到点要看什么（模型写的，进入跟进运行的提示时按数据对待）';
COMMENT ON COLUMN agent_followup.due_time IS '到点时间';
COMMENT ON COLUMN agent_followup.status IS 'pending 待触发 / fired 已入队运行 / cancelled 已取消（人工、Agent 停用或删除）/ expired 过期未触发';
COMMENT ON COLUMN agent_followup.fired_run_id IS '触发出来的运行';
COMMENT ON COLUMN agent_followup.close_reason IS '取消 / 过期的原因';
CREATE UNIQUE INDEX uk_agent_followup_pending ON agent_followup (root_run_id) WHERE status = 'pending';
CREATE INDEX idx_agent_followup_due ON agent_followup (due_time, id) WHERE status = 'pending';
CREATE INDEX idx_agent_followup_agent ON agent_followup (agent_id, create_time DESC);
GRANT SELECT, INSERT ON agent_followup TO ai_plane_role;

ALTER TABLE agent_run
    ADD COLUMN root_run_id   uuid    NULL,
    ADD COLUMN followup_seq  integer NOT NULL DEFAULT 0,
    ADD COLUMN chain_depth   integer NOT NULL DEFAULT 0,
    ADD COLUMN source_run_id uuid    NULL,
    ADD COLUMN input_tainted boolean NOT NULL DEFAULT false,
    ADD COLUMN anchor_posted boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN agent_run.root_run_id IS '跟进链的起点运行；NULL = 本身就是起点';
COMMENT ON COLUMN agent_run.followup_seq IS '第几次跟进（0 = 原始运行）';
COMMENT ON COLUMN agent_run.chain_depth IS '接力深度：0 = 不是由别的 Agent 触发；到上限的运行不再触发下游';
COMMENT ON COLUMN agent_run.source_run_id IS '触发本次运行的上游运行（Agent 接力）';
COMMENT ON COLUMN agent_run.input_tainted IS '任务输入里带有不可信来源的内容（上游运行读过外部数据）：数据面开局即按读过外部数据对待';
COMMENT ON COLUMN agent_run.anchor_posted IS '结论已写回关联对象（如故障时间线）';
-- 存量运行不补写。
UPDATE agent_run SET anchor_posted = true WHERE status = 'succeeded';
CREATE INDEX idx_agent_run_anchor_post ON agent_run (finish_time) WHERE status = 'succeeded' AND anchor_type <> '' AND NOT anchor_posted;
ALTER TABLE agent_run DROP CONSTRAINT ck_agent_run_kind;
ALTER TABLE agent_run ADD CONSTRAINT ck_agent_run_kind CHECK (kind IN ('manual', 'schedule', 'incident', 'alert', 'ticket', 'agent', 'followup'));

ALTER TABLE agent_trigger DROP CONSTRAINT ck_agent_trigger_kind;
ALTER TABLE agent_trigger ADD CONSTRAINT ck_agent_trigger_kind CHECK (kind IN ('manual', 'schedule', 'incident', 'alert', 'ticket', 'agent'));
COMMENT ON COLUMN agent_trigger.kind IS '触发方式：manual 手动 / schedule 定时 / incident 故障开启 / alert 告警触发 / ticket 工单创建 / agent 上游 Agent 的结论';
DROP INDEX idx_agent_trigger_feed;
CREATE INDEX idx_agent_trigger_feed ON agent_trigger (kind, id) WHERE enabled AND kind IN ('alert', 'ticket', 'agent');

ALTER TABLE agent_definition
    ADD COLUMN max_followups integer NOT NULL DEFAULT 0,
    ADD COLUMN post_result   boolean NOT NULL DEFAULT false,
    ADD COLUMN strong_steps  integer NOT NULL DEFAULT 0,
    ADD CONSTRAINT ck_agent_definition_followups CHECK (max_followups BETWEEN 0 AND 10),
    ADD CONSTRAINT ck_agent_definition_strong CHECK (strong_steps BETWEEN -1 AND 100);
COMMENT ON COLUMN agent_definition.max_followups IS '一条跟进链最多跟进几次（0 = 不允许登记跟进）';
COMMENT ON COLUMN agent_definition.post_result IS '运行成功后把结论写回关联对象（目前：故障时间线）';
COMMENT ON COLUMN agent_definition.strong_steps IS '一次运行里强档模型的步数预算：0 = 取数据面配置，-1 = 不升级';

ALTER TABLE assistant_turn
    ADD COLUMN strong_steps   integer     NOT NULL DEFAULT 0,
    ADD COLUMN fallback_steps integer     NOT NULL DEFAULT 0,
    ADD COLUMN guard_blocks   integer     NOT NULL DEFAULT 0,
    ADD COLUMN auto_approved  integer     NOT NULL DEFAULT 0,
    ADD COLUMN verify_status  varchar(16) NOT NULL DEFAULT '';
COMMENT ON COLUMN assistant_turn.strong_steps IS '本轮走强档模型的步数（0 = 没有升级）';
COMMENT ON COLUMN assistant_turn.fallback_steps IS '本轮改走备用模型接入点的步数';
COMMENT ON COLUMN assistant_turn.guard_blocks IS '本轮被参数前置校验 / 重复调用检测拦下的调用数';
COMMENT ON COLUMN assistant_turn.auto_approved IS '本轮自动放行的写操作数';
COMMENT ON COLUMN assistant_turn.verify_status IS '结论核验：verified / unverified / skipped；空 = 没有核验';
