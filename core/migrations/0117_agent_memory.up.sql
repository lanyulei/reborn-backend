-- 0117 智能体（agent）域第四期：记忆。
--
-- agent_memory：助手沉淀的长期事实（偏好、对象的已知情况、运维经验），按作用域存：user（某个用户的偏好）/ object（某个对象，
-- 如 incident:<id>、cluster:<id>）/ agent（某个 Agent 的经验）。写入经内置工具 remember：交互式对话里由用户当场确认后生效
-- （active）；自主运行里只能提「待确认」（pending），管理员复核后生效；读过外部数据的运行不能写记忆（防注入持久化）。
-- 读取时按作用域取最近的若干条拼进系统提示（是资料不是指令）。core 管理（复核 / 删除），AI 数据面读与写。

CREATE TABLE agent_memory (
    id              uuid         PRIMARY KEY,
    scope           varchar(16)  NOT NULL,
    scope_key       varchar(128) NOT NULL,
    content         varchar(2000) NOT NULL,
    status          varchar(16)  NOT NULL DEFAULT 'pending',
    source_user_id  uuid         NULL,
    source_agent_id uuid         NULL,
    conversation_id uuid         NULL,
    reviewed_by     uuid         NULL,
    review_time     timestamptz  NULL,
    expire_time     timestamptz  NULL,
    create_time     timestamptz  NOT NULL DEFAULT now(),
    update_time     timestamptz  NOT NULL DEFAULT now(),
    delete_time     timestamptz  NULL,
    CONSTRAINT ck_agent_memory_scope CHECK (scope IN ('user', 'object', 'agent')),
    CONSTRAINT ck_agent_memory_status CHECK (status IN ('pending', 'active', 'rejected'))
);

COMMENT ON TABLE agent_memory IS '助手记忆：按作用域（user / object / agent）存的长期事实；pending 待复核、active 生效、rejected 已驳回';
COMMENT ON COLUMN agent_memory.scope_key IS 'user = 用户 ID；object = <类型>:<ID>；agent = Agent ID';
COMMENT ON COLUMN agent_memory.content IS '一条事实（≤ 2000 字符，纯文本）';
COMMENT ON COLUMN agent_memory.source_user_id IS '写入时的操作者（交互式 = 用户本人；自主运行 = 机器账号）';
COMMENT ON COLUMN agent_memory.source_agent_id IS '自主运行写入时所属的 Agent';
COMMENT ON COLUMN agent_memory.conversation_id IS '写入时所在的助手会话（可追溯）';
COMMENT ON COLUMN agent_memory.expire_time IS '过期时间；NULL = 不过期';

CREATE INDEX idx_agent_memory_lookup ON agent_memory (scope, scope_key, create_time DESC) WHERE delete_time IS NULL AND status = 'active';
CREATE INDEX idx_agent_memory_review ON agent_memory (create_time DESC) WHERE delete_time IS NULL AND status = 'pending';

-- AI 数据面读与写（复核 / 删除只经 core）。
GRANT SELECT, INSERT ON agent_memory TO ai_plane_role;
