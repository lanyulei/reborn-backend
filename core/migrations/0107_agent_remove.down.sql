-- 0107 回滚：恢复运维 Agent 域的表结构、其它域为它加的列、内置角色「运维 Agent」及其授权（结构与 0082 / 0086 / 0105 / 0106
-- 一致）。up 删除的数据（Agent 任务 / 运行 / 技能 / 评估、机器令牌审计、Agent 会话与时间线记录、机器账号的归档状态、
-- 其它角色上的授权）不可恢复。

-- ---------------------------------------------------------------------------
-- system：账号类型列、内置角色与授权
-- ---------------------------------------------------------------------------
ALTER TABLE "system_user" ADD COLUMN IF NOT EXISTS kind smallint NOT NULL DEFAULT 1;
ALTER TABLE "system_user" DROP CONSTRAINT IF EXISTS ck_system_user_kind;
ALTER TABLE "system_user" ADD CONSTRAINT ck_system_user_kind CHECK (kind IN (1, 2));
COMMENT ON COLUMN "system_user".kind IS '账号类型：1=人 2=机器（没有可用口令、不能登录、没有刷新令牌，只能被签发短期访问令牌；运维 Agent 用）';

INSERT INTO system_role (id, name, code, status) VALUES (
    '01a1b987-129c-7186-9a25-92bd159a7661', '运维 Agent', 'ops-agent', 1
) ON CONFLICT (code) WHERE delete_time IS NULL DO NOTHING;

INSERT INTO system_permission (id, role_id, operation)
SELECT gen_random_uuid(), r.id, md5(op.name)
FROM system_role r
CROSS JOIN (VALUES
    ('/incident.v1.IncidentService/ListIncidents'),
    ('/incident.v1.IncidentService/GetIncident'),
    ('/incident.v1.IncidentService/SearchIncidents'),
    ('/incident.v1.IncidentService/ListTimeline'),
    ('/incident.v1.IncidentService/ListIncidentAlerts'),
    ('/incident.v1.IncidentService/GetImpact'),
    ('/incident.v1.IncidentService/ListChanges'),
    ('/incident.v1.IncidentService/GetIncidentContext'),
    ('/incident.v1.IncidentService/AddFinding'),
    ('/incident.v1.IncidentService/AddComment'),
    ('/incident.v1.IncidentService/MarkChange'),
    ('/incident.v1.IncidentService/AttachAlerts'),
    ('/incident.v1.IncidentService/AcquireAgentLease'),
    ('/incident.v1.IncidentService/ReleaseAgentLease'),
    ('/incident.v1.IncidentProposalService/ListProposals'),
    ('/incident.v1.IncidentProposalService/CreateProposal'),
    ('/incident.v1.IncidentPostmortemService/GetPostmortem'),
    ('/incident.v1.IncidentPostmortemService/ListPostmortemVersions'),
    ('/incident.v1.IncidentConfigService/ListPlaybooks'),
    ('/incident.v1.IncidentConfigService/GetPlaybook'),
    ('/monitor.v1.MonitorAlertService/ListAlerts'),
    ('/monitor.v1.MonitorAlertService/GetAlert'),
    ('/monitor.v1.MonitorDatasourceService/ListDatasources'),
    ('/monitor.v1.MonitorDatasourceService/QueryDatasource'),
    ('/monitor.v1.MonitorDatasourceService/QueryDatasourceRange'),
    ('/cmdb.v1.CmdbCIService/ListCIs'),
    ('/cmdb.v1.CmdbCIService/GetCI'),
    ('/cmdb.v1.CmdbCIService/SearchCIs'),
    ('/cmdb.v1.CmdbCIService/ListCIHistory'),
    ('/cmdb.v1.CmdbRelationService/ListRelated'),
    ('/cmdb.v1.CmdbRelationService/Neighbors'),
    ('/k8s.v1.K8sInsightService/GetOverview'),
    ('/k8s.v1.K8sInsightService/ListEvents'),
    ('/k8s.v1.K8sInsightService/QueryMetrics'),
    ('/k8s.v1.K8sInsightService/GetRelations'),
    ('/k8s.v1.K8sInsightService/DiagnosePod'),
    ('/k8s.v1.K8sInsightService/DiagnoseWorkload'),
    ('/k8s.v1.K8sResourceService/ListResources'),
    ('/k8s.v1.K8sResourceService/GetObject'),
    ('/k8s.v1.K8sResourceService/ListObjectEvents'),
    ('/job.v1.JobExecutionService/ListJobExecutions'),
    ('/job.v1.JobExecutionService/GetJobExecution'),
    ('/job.v1.JobExecutionService/GetJobExecutionLog'),
    ('/workflow.v1.WorkflowInstanceService/GetInstance'),
    ('/knowledge.v1.KnowledgeService/Search'),
    ('/knowledge.v1.KnowledgeService/GetDocument'),
    ('/knowledge.v1.KnowledgeService/ListRelated'),
    ('/knowledge.v1.KnowledgeService/ListDocuments'),
    ('/knowledge.v1.KnowledgeSpaceService/ListSpaces'),
    ('/knowledge.v1.KnowledgeSpaceService/GetSpace'),
    ('/knowledge.v1.KnowledgeService/CreateDocument')
) AS op(name)
WHERE r.code = 'ops-agent' AND r.delete_time IS NULL
  AND NOT EXISTS (SELECT 1 FROM system_permission p WHERE p.role_id = r.id AND p.operation = md5(op.name));

INSERT INTO system_grant (id, role_id, resource_type, resource_code)
SELECT gen_random_uuid(), p.role_id, 'api', p.operation
FROM system_permission p JOIN system_role r ON r.id = p.role_id
WHERE r.code = 'ops-agent' AND r.delete_time IS NULL
ON CONFLICT (role_id, resource_type, resource_code) DO NOTHING;

-- ---------------------------------------------------------------------------
-- assistant / incident：只增列
-- ---------------------------------------------------------------------------
ALTER TABLE assistant_conversation ADD COLUMN IF NOT EXISTS kind smallint NOT NULL DEFAULT 1;
COMMENT ON COLUMN assistant_conversation.kind IS '会话类型：1=用户对话（本人会话列表可见） 2=运维 Agent 运行（归机器账号，只经 Agent 运行详情回放）';
COMMENT ON COLUMN assistant_tool_call.status IS 'pending / approved / rejected / denied / succeeded / failed / cancelled / captured（无人值守干跑：写操作未执行，只记录拟调用参数）';

ALTER TABLE incident_proposal ADD COLUMN IF NOT EXISTS auto_eligible boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN incident_proposal.auto_eligible IS 'Agent 提出时申请自动通过（Agent 侧条件已满足；只有持租约的机器账号可写）；是否真的自动仍见 auto';
ALTER TABLE incident_record
    ADD COLUMN IF NOT EXISTS agent_owner uuid NULL,
    ADD COLUMN IF NOT EXISTS agent_lease_until timestamptz NULL,
    ADD COLUMN IF NOT EXISTS agent_finding_count integer NOT NULL DEFAULT 0;
COMMENT ON COLUMN incident_record.agent_owner IS 'Agent 租约持有者（用户）；同一时刻至多一个 Agent 任务';
COMMENT ON TABLE incident_record IS '故障：唯一事实源。status 1=待响应 2=处理中 3=已缓解 4=已恢复 5=已关闭 6=已合并；review_status 0=不需要 1=待复盘 2=复盘中 3=已完成；source 1=手动 2=触发规则 3=开放接口 4=Agent';
COMMENT ON TABLE incident_event IS '故障时间线（append-only；只有 pinned 允许更新）：开启 / 等级 / 状态 / 角色 / 备注 / 告警关联 / 变更关联 / 公告 / 动作建议 / 预案执行 / AI 产出 / Agent 发现 / 合并 / 复盘…；actor_type 1=用户 2=系统 3=Agent';
COMMENT ON TABLE incident_alert IS '故障 ↔ 告警事件：method 1=触发规则 2=手动 3=Agent 4=合并迁入；released=true 表示故障已关闭 / 合并、告警可被别的故障关联。rule_name / severity / ci_id / first_fire_time 为关联时的快照，当前状态经监控域读取';
COMMENT ON TABLE incident_proposal IS '动作建议：人 / AI / Agent 提出的「建议执行某个预案步骤 / 作业 / 流程」。status 1=待审批 2=已批准 3=已拒绝 4=执行中 5=成功 6=失败 7=已过期 8=已取消；proposer_type 1=用户 2=系统 3=Agent；action {"kind":"job|workflow","ref","params","ci_ids"}';
COMMENT ON TABLE incident_webhook IS 'Webhook 订阅（Agent / 外部系统感知故障）：领域事件经出站箱投递到 url，带 HMAC-SHA256 签名（secret 为 AES-256-GCM 密文）；events 为订阅的事件类型，空=全部';

-- ---------------------------------------------------------------------------
-- agent：域表（0082）
-- ---------------------------------------------------------------------------
CREATE TABLE agent_profile (
    id             uuid         PRIMARY KEY,
    name           varchar(64)  NOT NULL,
    kind           varchar(16)  NOT NULL DEFAULT 'diagnose',
    agent_user_id  uuid         NOT NULL,
    priority       integer      NOT NULL DEFAULT 100,
    enabled        boolean      NOT NULL DEFAULT true,
    spec           jsonb        NOT NULL,
    breaker_open   boolean      NOT NULL DEFAULT false,
    breaker_reason varchar(255) NOT NULL DEFAULT '',
    version        integer      NOT NULL DEFAULT 1,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    create_user    uuid         NULL,
    update_user    uuid         NULL,
    delete_time    timestamptz  NULL,
    CONSTRAINT ck_agent_profile_kind CHECK (kind IN ('diagnose', 'postmortem', 'inspection')),
    CONSTRAINT ck_agent_profile_spec CHECK (jsonb_typeof(spec) = 'object')
);
CREATE UNIQUE INDEX uk_agent_profile_name ON agent_profile (name) WHERE delete_time IS NULL;
CREATE INDEX idx_agent_profile_pick ON agent_profile (kind, priority, create_time) WHERE delete_time IS NULL AND enabled;

CREATE TABLE agent_profile_history (
    id          uuid         PRIMARY KEY,
    profile_id  uuid         NOT NULL REFERENCES agent_profile (id),
    version     integer      NOT NULL,
    actor_id    uuid         NULL,
    before      jsonb        NULL,
    after       jsonb        NOT NULL,
    note        varchar(255) NOT NULL DEFAULT '',
    create_time timestamptz  NOT NULL DEFAULT now()
);
CREATE INDEX idx_agent_profile_history_profile ON agent_profile_history (profile_id, create_time DESC);

CREATE TABLE agent_task (
    id              uuid         PRIMARY KEY,
    profile_id      uuid         NULL,
    kind            varchar(16)  NOT NULL DEFAULT 'diagnose',
    source          smallint     NOT NULL,
    dry_run         boolean      NOT NULL DEFAULT false,
    incident_id     uuid         NOT NULL,
    incident_number varchar(32)  NOT NULL DEFAULT '',
    incident_title  varchar(255) NOT NULL DEFAULT '',
    severity        smallint     NOT NULL DEFAULT 4,
    business_id     uuid         NULL,
    rule_id         uuid         NULL,
    reason          varchar(64)  NOT NULL DEFAULT '',
    period_key      varchar(64)  NOT NULL DEFAULT '',
    status          varchar(16)  NOT NULL DEFAULT 'queued',
    attempts        integer      NOT NULL DEFAULT 0,
    next_time       timestamptz  NOT NULL DEFAULT now(),
    lock_token      uuid         NULL,
    locked_until    timestamptz  NULL,
    requester_id    uuid         NULL,
    input           text         NOT NULL DEFAULT '',
    result          varchar(255) NOT NULL DEFAULT '',
    run_id          uuid         NULL,
    queued_time     timestamptz  NOT NULL DEFAULT now(),
    start_time      timestamptz  NULL,
    end_time        timestamptz  NULL,
    update_time     timestamptz  NOT NULL DEFAULT now(),
    parent_run_id   uuid         NULL,
    CONSTRAINT ck_agent_task_source CHECK (source BETWEEN 1 AND 5),
    CONSTRAINT ck_agent_task_severity CHECK (severity BETWEEN 1 AND 4),
    CONSTRAINT ck_agent_task_status CHECK (status IN ('queued', 'running', 'succeeded', 'no_finding', 'failed', 'cancelled', 'skipped', 'expired'))
);
CREATE UNIQUE INDEX uk_agent_task_incident_active ON agent_task (incident_id) WHERE kind = 'diagnose' AND NOT dry_run AND status IN ('queued', 'running');
CREATE INDEX idx_agent_task_queue ON agent_task (severity, queued_time) WHERE status = 'queued';
CREATE INDEX idx_agent_task_running ON agent_task (locked_until) WHERE status = 'running';
CREATE INDEX idx_agent_task_incident ON agent_task (incident_id, queued_time DESC);
CREATE INDEX idx_agent_task_profile ON agent_task (profile_id, queued_time DESC);
CREATE INDEX idx_agent_task_status_time ON agent_task (status, queued_time DESC);
CREATE INDEX idx_agent_task_parent_run ON agent_task (parent_run_id) WHERE parent_run_id IS NOT NULL;

CREATE TABLE agent_run (
    id               uuid         PRIMARY KEY,
    task_id          uuid         NOT NULL,
    profile_id       uuid         NOT NULL,
    incident_id      uuid         NOT NULL,
    agent_user_id    uuid         NOT NULL,
    conversation_id  uuid         NOT NULL,
    status           varchar(16)  NOT NULL DEFAULT 'running',
    dry_run          boolean      NOT NULL DEFAULT false,
    stages           jsonb        NOT NULL DEFAULT '[]',
    prompt_tokens    bigint       NOT NULL DEFAULT 0,
    completion_tokens bigint      NOT NULL DEFAULT 0,
    tokens_estimated boolean      NOT NULL DEFAULT false,
    finding          jsonb        NULL,
    finding_event_id uuid         NULL,
    proposals        jsonb        NOT NULL DEFAULT '[]',
    denied           jsonb        NOT NULL DEFAULT '[]',
    captured         jsonb        NOT NULL DEFAULT '[]',
    end_reason       varchar(64)  NOT NULL DEFAULT '',
    feedback         smallint     NOT NULL DEFAULT 0,
    feedback_user    uuid         NULL,
    feedback_time    timestamptz  NULL,
    feedback_note    varchar(500) NOT NULL DEFAULT '',
    start_time       timestamptz  NOT NULL DEFAULT now(),
    end_time         timestamptz  NULL,
    create_time      timestamptz  NOT NULL DEFAULT now(),
    progress         jsonb        NULL,
    auto_decision    jsonb        NULL,
    queries          jsonb        NOT NULL DEFAULT '[]',
    skills           jsonb        NOT NULL DEFAULT '[]',
    followups        jsonb        NOT NULL DEFAULT '[]',
    CONSTRAINT ck_agent_run_status CHECK (status IN ('running', 'succeeded', 'no_finding', 'failed', 'cancelled')),
    CONSTRAINT ck_agent_run_feedback CHECK (feedback BETWEEN 0 AND 2),
    CONSTRAINT ck_agent_run_stages CHECK (jsonb_typeof(stages) = 'array'),
    CONSTRAINT ck_agent_run_queries CHECK (jsonb_typeof(queries) = 'array'),
    CONSTRAINT ck_agent_run_skills CHECK (jsonb_typeof(skills) = 'array'),
    CONSTRAINT ck_agent_run_followups CHECK (jsonb_typeof(followups) = 'array')
);
CREATE INDEX idx_agent_run_incident ON agent_run (incident_id, start_time DESC);
CREATE INDEX idx_agent_run_profile ON agent_run (profile_id, start_time DESC);
CREATE INDEX idx_agent_run_time ON agent_run (start_time DESC);
CREATE INDEX idx_agent_run_task ON agent_run (task_id);
CREATE INDEX idx_agent_run_end ON agent_run (end_time) WHERE end_time IS NOT NULL;

CREATE TABLE agent_budget (
    profile_id        uuid        NOT NULL,
    period            varchar(24) NOT NULL,
    tasks             integer     NOT NULL DEFAULT 0,
    prompt_tokens     bigint      NOT NULL DEFAULT 0,
    completion_tokens bigint      NOT NULL DEFAULT 0,
    update_time       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (profile_id, period)
);
CREATE INDEX idx_agent_budget_period ON agent_budget (period);

-- ---------------------------------------------------------------------------
-- agent：技能与评估（0106）
-- ---------------------------------------------------------------------------
CREATE TABLE agent_skill (
    id          uuid         PRIMARY KEY,
    name        varchar(64)  NOT NULL,
    enabled     boolean      NOT NULL DEFAULT true,
    priority    integer      NOT NULL DEFAULT 100,
    spec        jsonb        NOT NULL,
    version     integer      NOT NULL DEFAULT 1,
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    create_user uuid         NULL,
    update_user uuid         NULL,
    delete_time timestamptz  NULL
);
CREATE UNIQUE INDEX uk_agent_skill_name ON agent_skill (name) WHERE delete_time IS NULL;
CREATE INDEX idx_agent_skill_pick ON agent_skill (priority, create_time) WHERE delete_time IS NULL AND enabled;

CREATE TABLE agent_skill_history (
    id          uuid         PRIMARY KEY,
    skill_id    uuid         NOT NULL REFERENCES agent_skill (id),
    version     integer      NOT NULL,
    actor_id    uuid         NULL,
    before      jsonb        NULL,
    after       jsonb        NOT NULL,
    note        varchar(255) NOT NULL DEFAULT '',
    create_time timestamptz  NOT NULL DEFAULT now()
);
CREATE INDEX idx_agent_skill_history_skill ON agent_skill_history (skill_id, create_time DESC);

CREATE TABLE agent_eval_case (
    id          uuid         PRIMARY KEY,
    incident_id uuid         NOT NULL,
    expected    varchar(2000) NOT NULL DEFAULT '',
    keywords    jsonb        NOT NULL DEFAULT '[]',
    note        varchar(500) NOT NULL DEFAULT '',
    enabled     boolean      NOT NULL DEFAULT true,
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    create_user uuid         NULL,
    update_user uuid         NULL,
    CONSTRAINT ck_agent_eval_case_keywords CHECK (jsonb_typeof(keywords) = 'array')
);
CREATE UNIQUE INDEX uk_agent_eval_case_incident ON agent_eval_case (incident_id);

CREATE TABLE agent_eval_run (
    id          uuid         PRIMARY KEY,
    profile_id  uuid         NOT NULL,
    name        varchar(64)  NOT NULL DEFAULT '',
    case_count  integer      NOT NULL DEFAULT 0,
    create_user uuid         NULL,
    create_time timestamptz  NOT NULL DEFAULT now()
);
CREATE INDEX idx_agent_eval_run_profile ON agent_eval_run (profile_id, create_time DESC);

CREATE TABLE agent_eval_item (
    id          uuid PRIMARY KEY,
    eval_id     uuid NOT NULL REFERENCES agent_eval_run (id) ON DELETE CASCADE,
    case_id     uuid NOT NULL,
    incident_id uuid NOT NULL,
    task_id     uuid NOT NULL,
    CONSTRAINT uk_agent_eval_item UNIQUE (eval_id, case_id)
);
CREATE INDEX idx_agent_eval_item_task ON agent_eval_item (task_id);

-- ---------------------------------------------------------------------------
-- AI 服务的总线表、机器令牌审计、用量表名（0105）
-- ---------------------------------------------------------------------------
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
CREATE INDEX idx_agent_event_outbox_pending ON agent_event_outbox (next_time) WHERE status = 1;
CREATE INDEX idx_agent_event_outbox_published ON agent_event_outbox (publish_time) WHERE status <> 1;

CREATE TABLE agent_event_consumed (
    consumer     varchar(64) NOT NULL,
    event_id     uuid        NOT NULL,
    consume_time timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer, event_id)
);
CREATE INDEX idx_agent_event_consumed_time ON agent_event_consumed (consume_time);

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
CREATE UNIQUE INDEX uk_system_machine_token_request ON system_machine_token (request_id);
CREATE INDEX idx_system_machine_token_user_time ON system_machine_token (user_id, create_time DESC);

ALTER TABLE assistant_usage RENAME TO agent_usage;
ALTER TABLE agent_usage RENAME CONSTRAINT ck_assistant_usage_scope TO ck_agent_usage_scope;
ALTER INDEX idx_assistant_usage_period RENAME TO idx_agent_usage_period;
COMMENT ON TABLE agent_usage IS 'AI 数据面的用量计数（非 Profile 维度）：scope=complete 时 key 为调用方服务名（core …），period 为 d:<日>；日预算据此封顶';

GRANT SELECT, INSERT, UPDATE, DELETE ON agent_profile, agent_profile_history, agent_task, agent_run, agent_budget TO ai_plane_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON agent_event_outbox, agent_event_consumed TO ai_plane_role;
GRANT SELECT, INSERT, UPDATE, DELETE ON agent_skill, agent_skill_history, agent_eval_case, agent_eval_run, agent_eval_item TO ai_plane_role;
