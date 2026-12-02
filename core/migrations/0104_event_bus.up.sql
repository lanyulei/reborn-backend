-- 0104 事件总线（kit/eventbus）：发件箱与消费门闩表；监控自监控事件表接入 relay。
-- 设计见 docs/ai-plane-and-event-bus-design.md 第二部分。

-- core 的发件箱与消费门闩（core 自己的角色读写）。
CREATE TABLE system_event_outbox (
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
    CONSTRAINT ck_system_event_outbox_status CHECK (status IN (1, 2, 3))
);
COMMENT ON TABLE system_event_outbox IS '事件发件箱（core 发布）：业务事务写一行，relay 发到 NATS 后置已发布；status 1 待发布 2 已发布 3 已放弃';
CREATE INDEX idx_system_event_outbox_pending ON system_event_outbox (next_time) WHERE status = 1;
CREATE INDEX idx_system_event_outbox_published ON system_event_outbox (publish_time) WHERE status <> 1;

CREATE TABLE system_event_consumed (
    consumer     varchar(64) NOT NULL,
    event_id     uuid        NOT NULL,
    consume_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
COMMENT ON TABLE system_event_consumed IS '事件消费门闩（core 消费）：处理器在业务事务里先插一行，插不进去即重复投递；按保留期清理';
CREATE INDEX idx_system_event_consumed_time ON system_event_consumed (consume_time);

-- 作业引擎的发件箱（job_engine_role 读写；core 不读）。
CREATE TABLE job_event_outbox (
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
    CONSTRAINT ck_job_event_outbox_status CHECK (status IN (1, 2, 3))
);
COMMENT ON TABLE job_event_outbox IS '事件发件箱（作业引擎发布）：执行到达终态时在同一事务写一行（结果未知延后 5 分钟发布）；relay 发到 NATS';
CREATE INDEX idx_job_event_outbox_pending ON job_event_outbox (next_time) WHERE status = 1;
CREATE INDEX idx_job_event_outbox_key ON job_event_outbox (topic, key) WHERE status = 1;
CREATE INDEX idx_job_event_outbox_published ON job_event_outbox (publish_time) WHERE status <> 1;
GRANT SELECT, INSERT, UPDATE, DELETE ON job_event_outbox TO job_engine_role;

-- 监控自监控事件表兼作引擎的发件箱：relay（监控引擎）领取待派发行发到 NATS 后置为 4=已发布；
-- core 的消费者处理后置为 2 / 3。core 未接入总线时它的轮询循环同时领取 1 与 4。
ALTER TABLE monitor_engine_event ADD COLUMN next_time timestamptz NOT NULL DEFAULT now();
COMMENT ON COLUMN monitor_engine_event.next_time IS 'relay 下次可领取时间（领取推后一个租约，发布失败按退避推后）';
ALTER TABLE monitor_engine_event DROP CONSTRAINT ck_monitor_engine_event_status;
ALTER TABLE monitor_engine_event ADD CONSTRAINT ck_monitor_engine_event_status CHECK (status IN (1, 2, 3, 4));
COMMENT ON COLUMN monitor_engine_event.status IS '状态：1=待派发 2=已派发 3=已丢弃 4=已发布到总线（待 core 消费）';
CREATE INDEX idx_monitor_engine_event_relay ON monitor_engine_event (next_time) WHERE status = 1;
GRANT UPDATE (status, attempts, next_time, last_error, done_time) ON monitor_engine_event TO monitor_engine_role;
