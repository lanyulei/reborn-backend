-- 0114 智能体（agent）域第三期：自主运行——Agent 定义、触发器、运行队列。
--
-- agent_definition：一个 Agent = 以某个机器账号（system_user）的身份、按白名单收窄的工具 / 技能 / MCP、任务说明、
--   写操作策略（propose = 挂起等人裁决 / deny = 只读）、预算与时限。权限来自机器账号的角色，不另造一套。
-- agent_trigger：怎么触发（manual 手动 / schedule 定时 cron / incident 故障开启）、任务提示模板、过滤与冷却。
-- agent_run：运行队列（kit/dbx.LeaseQueue 语义：pending + attempts + next_time + last_error + finish_time）。core 写入（触发）与
--   管理（裁决 / 取消 / 查询）；AI 数据面的 worker 领取执行、写状态与结果（SELECT/UPDATE）。写操作挂起时 status=waiting，
--   人经 DecideRun 裁决后回到 pending 续跑。处理中的行仍是 pending（领取只把 next_time 推后一个租约）。

CREATE TABLE agent_definition (
    id                  uuid         PRIMARY KEY,
    name                varchar(64)  NOT NULL,
    title               varchar(64)  NOT NULL,
    description         varchar(255) NOT NULL DEFAULT '',
    instructions        text         NOT NULL DEFAULT '',
    user_id             uuid         NOT NULL,
    tools               jsonb        NOT NULL DEFAULT '[]',
    skills              jsonb        NULL,
    mcp_servers         jsonb        NOT NULL DEFAULT '[]',
    write_policy        varchar(16)  NOT NULL DEFAULT 'propose',
    max_steps           integer      NOT NULL DEFAULT 20,
    run_timeout_seconds integer      NOT NULL DEFAULT 600,
    daily_token_budget  bigint       NOT NULL DEFAULT 0,
    enabled             boolean      NOT NULL DEFAULT false,
    create_user         uuid         NULL,
    update_user         uuid         NULL,
    create_time         timestamptz  NOT NULL DEFAULT now(),
    update_time         timestamptz  NOT NULL DEFAULT now(),
    delete_time         timestamptz  NULL,
    CONSTRAINT ck_agent_definition_name CHECK (name ~ '^[a-z][a-z0-9_-]{1,63}$'),
    CONSTRAINT ck_agent_definition_policy CHECK (write_policy IN ('propose', 'deny')),
    CONSTRAINT ck_agent_definition_steps CHECK (max_steps BETWEEN 1 AND 100),
    CONSTRAINT ck_agent_definition_timeout CHECK (run_timeout_seconds BETWEEN 30 AND 3600),
    CONSTRAINT ck_agent_definition_tools CHECK (jsonb_typeof(tools) = 'array'),
    CONSTRAINT ck_agent_definition_skills CHECK (skills IS NULL OR jsonb_typeof(skills) = 'array'),
    CONSTRAINT ck_agent_definition_mcp CHECK (jsonb_typeof(mcp_servers) = 'array')
);

COMMENT ON TABLE agent_definition IS 'Agent 定义：以机器账号身份自主运行的助手配置（工具 / 技能 / MCP 白名单只收窄账号权限，不放大）';
COMMENT ON COLUMN agent_definition.instructions IS '追加到系统提示的任务说明（≤ 16K 字符）';
COMMENT ON COLUMN agent_definition.user_id IS '机器账号（system_user）：运行以它的身份回环 core，权限来自它的角色';
COMMENT ON COLUMN agent_definition.tools IS '工具白名单（模型侧工具名）；空 = 账号能用的全部';
COMMENT ON COLUMN agent_definition.skills IS '技能白名单（技能名）；NULL = 全部启用的技能，[] = 不提供';
COMMENT ON COLUMN agent_definition.mcp_servers IS 'MCP 服务白名单（服务名）；空 = 不提供 MCP 工具（自主运行缺省不接外部数据）';
COMMENT ON COLUMN agent_definition.write_policy IS 'propose = 写操作挂起等人裁决；deny = 只读';
COMMENT ON COLUMN agent_definition.daily_token_budget IS '日令牌预算（prompt + completion）；0 = 不限；超出的运行放弃';
COMMENT ON COLUMN agent_definition.enabled IS '停用后触发器不再产生运行，已排队的运行放弃';

CREATE UNIQUE INDEX uk_agent_definition_name ON agent_definition (name) WHERE delete_time IS NULL;

CREATE TABLE agent_trigger (
    id               uuid         PRIMARY KEY,
    agent_id         uuid         NOT NULL REFERENCES agent_definition (id),
    name             varchar(64)  NOT NULL,
    kind             varchar(16)  NOT NULL,
    prompt           text         NOT NULL,
    cron             varchar(64)  NOT NULL DEFAULT '',
    timezone         varchar(64)  NOT NULL DEFAULT '',
    next_time        timestamptz  NULL,
    filter           jsonb        NOT NULL DEFAULT '{}',
    cooldown_seconds integer      NOT NULL DEFAULT 0,
    last_fire_time   timestamptz  NULL,
    enabled          boolean      NOT NULL DEFAULT true,
    create_user      uuid         NULL,
    update_user      uuid         NULL,
    create_time      timestamptz  NOT NULL DEFAULT now(),
    update_time      timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_agent_trigger_kind CHECK (kind IN ('manual', 'schedule', 'incident')),
    CONSTRAINT ck_agent_trigger_filter CHECK (jsonb_typeof(filter) = 'object'),
    CONSTRAINT ck_agent_trigger_cooldown CHECK (cooldown_seconds BETWEEN 0 AND 86400)
);

COMMENT ON TABLE agent_trigger IS 'Agent 触发器：manual 手动（界面发起，prompt 为缺省提示）/ schedule 定时（cron）/ incident 故障开启（按 filter 匹配，prompt 是模板）';
COMMENT ON COLUMN agent_trigger.prompt IS '任务提示（incident 为 text/template 模板，可用 .Number .Title .Severity .BusinessID .ID .URL）';
COMMENT ON COLUMN agent_trigger.cron IS 'schedule 的 cron 表达式（五段）';
COMMENT ON COLUMN agent_trigger.next_time IS 'schedule 的下次触发时间（循环按它领取并推进；条件更新保证多实例只触发一次）';
COMMENT ON COLUMN agent_trigger.filter IS 'incident 的过滤：{"severities":[1,2],"business_ids":[…]}；空对象 = 全部';
COMMENT ON COLUMN agent_trigger.cooldown_seconds IS '两次触发的最小间隔（incident）；0 = 不限';
COMMENT ON COLUMN agent_trigger.last_fire_time IS '最近一次触发时间（条件更新实现冷却）';

CREATE INDEX idx_agent_trigger_agent ON agent_trigger (agent_id);
CREATE INDEX idx_agent_trigger_due ON agent_trigger (next_time) WHERE enabled AND kind = 'schedule' AND next_time IS NOT NULL;
CREATE INDEX idx_agent_trigger_incident ON agent_trigger (agent_id) WHERE enabled AND kind = 'incident';

CREATE TABLE agent_run (
    id                uuid         PRIMARY KEY,
    agent_id          uuid         NOT NULL REFERENCES agent_definition (id),
    trigger_id        uuid         NULL,
    kind              varchar(16)  NOT NULL,
    status            varchar(16)  NOT NULL DEFAULT 'pending',
    prompt            text         NOT NULL,
    anchor_type       varchar(32)  NOT NULL DEFAULT '',
    anchor_id         varchar(64)  NOT NULL DEFAULT '',
    dedup_key         varchar(128) NOT NULL DEFAULT '',
    conversation_id   uuid         NULL,
    pending_tool      jsonb        NULL,
    decision          jsonb        NULL,
    result            text         NOT NULL DEFAULT '',
    last_error        varchar(500) NOT NULL DEFAULT '',
    attempts          integer      NOT NULL DEFAULT 0,
    next_time         timestamptz  NOT NULL DEFAULT now(),
    steps             integer      NOT NULL DEFAULT 0,
    prompt_tokens     bigint       NOT NULL DEFAULT 0,
    completion_tokens bigint       NOT NULL DEFAULT 0,
    requested_by      uuid         NULL,
    decided_by        uuid         NULL,
    decide_time       timestamptz  NULL,
    create_time       timestamptz  NOT NULL DEFAULT now(),
    update_time       timestamptz  NOT NULL DEFAULT now(),
    finish_time       timestamptz  NULL,
    CONSTRAINT ck_agent_run_kind CHECK (kind IN ('manual', 'schedule', 'incident')),
    CONSTRAINT ck_agent_run_status CHECK (status IN ('pending', 'waiting', 'succeeded', 'failed', 'cancelled'))
);

COMMENT ON TABLE agent_run IS 'Agent 运行队列（租约语义）：core 写入与管理，AI 数据面 worker 领取执行；status pending 待领取或处理中（next_time > now 即被某实例持有）/ waiting 写操作挂起等人裁决 / succeeded / failed / cancelled';
COMMENT ON COLUMN agent_run.prompt IS '任务提示（首轮用户消息）';
COMMENT ON COLUMN agent_run.anchor_type IS '锚点对象类型（incident …；结论写回的目标）；空 = 无';
COMMENT ON COLUMN agent_run.dedup_key IS '去重键：同一 Agent 下未结束的运行里唯一（如 incident:<id>:<trigger>、schedule:<trigger>:<时刻>）';
COMMENT ON COLUMN agent_run.conversation_id IS '承载运行的助手会话（机器账号名下），人可打开查看全过程';
COMMENT ON COLUMN agent_run.pending_tool IS 'waiting 时挂起的写操作 {id, tool, title, input}';
COMMENT ON COLUMN agent_run.decision IS '待执行的人工裁决 {toolCallId, approved}（DecideRun 写入，worker 续跑时消费）';
COMMENT ON COLUMN agent_run.result IS '最终结论（最后一条助手文本）';
COMMENT ON COLUMN agent_run.attempts IS '领取次数（kit/dbx.LeaseQueue）';
COMMENT ON COLUMN agent_run.next_time IS '下次可领取时间（领取推后一个租约；裁决后拉回现在）';

CREATE UNIQUE INDEX uk_agent_run_dedup ON agent_run (agent_id, dedup_key) WHERE dedup_key <> '' AND status IN ('pending', 'waiting');
CREATE INDEX idx_agent_run_pending ON agent_run (next_time, id) WHERE status = 'pending';
CREATE INDEX idx_agent_run_agent_time ON agent_run (agent_id, create_time DESC);
CREATE INDEX idx_agent_run_status_time ON agent_run (status, create_time DESC);

-- AI 数据面：只读定义与触发器；领取 / 更新运行；运行的用量计入 assistant_usage（已有 scope CHECK 放宽）。
GRANT SELECT ON agent_definition, agent_trigger TO ai_plane_role;
GRANT SELECT, UPDATE ON agent_run TO ai_plane_role;
ALTER TABLE assistant_usage DROP CONSTRAINT IF EXISTS ck_assistant_usage_scope;
ALTER TABLE assistant_usage ADD CONSTRAINT ck_assistant_usage_scope CHECK (scope IN ('complete', 'agent'));
COMMENT ON TABLE assistant_usage IS 'AI 数据面的用量计数：scope=complete 时 key 为调用方服务名、period 为 d:<日>（一次性补全日预算）；scope=agent 时 key 为 Agent ID（自主运行日预算）';
