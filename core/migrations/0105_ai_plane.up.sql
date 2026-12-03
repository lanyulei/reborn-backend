-- 0105 AI 数据面（backend/ai）：数据库角色、发件箱与消费门闩、一次性补全的预算范围。
-- 助手 / 智能体的 8 张表（assistant_* / agent_*）改归 AI 服务读写；core 只读 agent_profile（机器令牌的签发条件）。
-- 设计见 docs/ai-plane-and-event-bus-design.md 第一部分 1.6 与第五节 5.6。

-- ---------------------------------------------------------------------------
-- DB 角色（NOLOGIN 组角色；部署时 AI 服务的登录账号 GRANT 为成员，本地开发沿用 postgres 账号）
-- ---------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ai_plane_role') THEN
        CREATE ROLE ai_plane_role NOLOGIN;
    END IF;
END
$$;

-- AI 服务的发件箱（平台自监控事件 ai.runner.alert）与消费门闩（core 的 incident.opened / incident.postmortem）。
CREATE TABLE agent_event_outbox (
    id           uuid         PRIMARY KEY,
    producer     varchar(32)  NOT NULL,
    topic        varchar(128) NOT NULL,
    key          varchar(128) NOT NULL DEFAULT '',
    trace_id     varchar(64)  NOT NULL DEFAULT '',
    payload      jsonb        NOT NULL DEFAULT '{}',
    event_time   timestamptz  NOT NULL DEFAULT now(),
    status       smallint     NOT NULL DEFAULT 1,
    attempts     integer      NOT NULL DEFAULT 0,
    next_time    timestamptz  NOT NULL DEFAULT now(),
    last_error   varchar(512) NOT NULL DEFAULT '',
    publish_time timestamptz  NULL,
    CONSTRAINT ck_agent_event_outbox_status CHECK (status IN (1, 2, 3))
);
COMMENT ON TABLE agent_event_outbox IS '事件发件箱（AI 服务发布）：运行器的平台自监控事件写一行，relay 发到 NATS 后置已发布；status 1 待发布 2 已发布 3 已放弃';
CREATE INDEX idx_agent_event_outbox_pending ON agent_event_outbox (next_time) WHERE status = 1;
CREATE INDEX idx_agent_event_outbox_published ON agent_event_outbox (publish_time) WHERE status <> 1;

CREATE TABLE agent_event_consumed (
    consumer     varchar(64) NOT NULL,
    event_id     uuid        NOT NULL,
    consume_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
COMMENT ON TABLE agent_event_consumed IS '事件消费门闩（AI 服务消费）：处理器在业务事务里先插一行，插不进去即重复投递；按保留期清理';
CREATE INDEX idx_agent_event_consumed_time ON agent_event_consumed (consume_time);

-- 一次性补全（供 core 的监控 / 故障 AI 摘要调用）的用量：按调用方服务名计日预算与审计，与智能体的 agent_budget
-- 同一口径（调用次数、prompt / completion token）但分表，不污染 Profile 维度的预算。
CREATE TABLE agent_usage (
    scope             varchar(16) NOT NULL,
    key               varchar(64) NOT NULL,
    period            varchar(24) NOT NULL,
    calls             integer     NOT NULL DEFAULT 0,
    prompt_tokens     bigint      NOT NULL DEFAULT 0,
    completion_tokens bigint      NOT NULL DEFAULT 0,
    update_time       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, key, period),
    CONSTRAINT ck_agent_usage_scope CHECK (scope IN ('complete'))
);
COMMENT ON TABLE agent_usage IS 'AI 数据面的用量计数（非 Profile 维度）：scope=complete 时 key 为调用方服务名（core …），period 为 d:<日>；日预算据此封顶';
CREATE INDEX idx_agent_usage_period ON agent_usage (period);

-- 机器令牌签发记录（core 写）：数据面为智能体的代理机器账号申请短期令牌时每次一行——既是审计（谁、为哪个
-- Profile / 任务、签了多久），也是多副本一致的限频（同一账号一分钟内的条数）与防重放（request_id 唯一）依据。
CREATE TABLE system_machine_token (
    id          uuid        PRIMARY KEY,
    user_id     uuid        NOT NULL,
    request_id  varchar(64) NOT NULL,
    caller      varchar(32) NOT NULL DEFAULT '',
    profile_id  varchar(64) NOT NULL DEFAULT '',
    task_id     varchar(64) NOT NULL DEFAULT '',
    ttl_seconds integer     NOT NULL,
    create_time timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE system_machine_token IS '机器令牌签发审计：数据面经 /internal/v1/plane/machine-token 为智能体代理账号申请的每枚令牌；按账号限频、按 request_id 防重放；按保留期清理';
CREATE UNIQUE INDEX uk_system_machine_token_request ON system_machine_token (request_id);
CREATE INDEX idx_system_machine_token_user_time ON system_machine_token (user_id, create_time DESC);

-- ---------------------------------------------------------------------------
-- 授权：AI 服务读写 8 张 AI 表与自己的总线表；core 的登录账号是表的属主（迁移执行者），无需另授。
-- ---------------------------------------------------------------------------
GRANT SELECT, INSERT, UPDATE, DELETE ON assistant_conversation, assistant_message, assistant_tool_call TO ai_plane_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON agent_profile, agent_profile_history, agent_task, agent_run, agent_budget, agent_usage TO ai_plane_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON agent_event_outbox, agent_event_consumed TO ai_plane_role;
-- 共享密钥指纹核对（kit/keycheck）只读。
GRANT SELECT ON system_key_check TO ai_plane_role;
