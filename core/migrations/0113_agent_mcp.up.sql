-- 0113 智能体（agent）域第二期：远程 MCP 服务登记与工具快照。
--
-- agent_mcp_server：一行一个 MCP 服务（Streamable HTTP 端点）。core 管理；AI 数据面只读（含凭据密文——数据面用同一把
-- 主密钥解密后连接，凭据不经接口传递）。缺省停用；凭据只写不读。
-- agent_mcp_tool：服务声明的工具快照（数据面连上服务发现后由 core 登记）。每个工具要管理员批准（approved）并标注是读
-- 还是写（read_only，缺省按写）；哈希（名字 + 描述 + 入参结构）变化即撤销批准（防描述投毒）。模型侧工具名 tool_name 由
-- kit/aicontract.MCPToolName 派生，全局唯一。

CREATE TABLE agent_mcp_server (
    id           uuid         PRIMARY KEY,
    name         varchar(32)  NOT NULL,
    title        varchar(64)  NOT NULL,
    description  varchar(255) NOT NULL DEFAULT '',
    url          varchar(512) NOT NULL,
    auth_type    varchar(16)  NOT NULL DEFAULT 'none',
    auth_header  varchar(64)  NOT NULL DEFAULT '',
    secret       bytea        NULL,
    role_ids     jsonb        NOT NULL DEFAULT '[]',
    enabled      boolean      NOT NULL DEFAULT false,
    sync_status  varchar(16)  NOT NULL DEFAULT 'never',
    sync_error   varchar(500) NOT NULL DEFAULT '',
    sync_time    timestamptz  NULL,
    create_user  uuid         NULL,
    update_user  uuid         NULL,
    create_time  timestamptz  NOT NULL DEFAULT now(),
    update_time  timestamptz  NOT NULL DEFAULT now(),
    delete_time  timestamptz  NULL,
    CONSTRAINT ck_agent_mcp_server_name CHECK (name ~ '^[a-z][a-z0-9_-]{1,31}$'),
    CONSTRAINT ck_agent_mcp_server_auth CHECK (auth_type IN ('none', 'bearer', 'header')),
    CONSTRAINT ck_agent_mcp_server_sync CHECK (sync_status IN ('never', 'ok', 'changed', 'failed')),
    CONSTRAINT ck_agent_mcp_server_roles CHECK (jsonb_typeof(role_ids) = 'array')
);

COMMENT ON TABLE agent_mcp_server IS '远程 MCP 服务登记（Streamable HTTP）：core 管理，AI 数据面只读并自行解密凭据后连接；缺省停用';
COMMENT ON COLUMN agent_mcp_server.name IS '服务名：小写字母开头、≤ 32 字符；未删除的里全局唯一；模型侧工具名前缀 mcp__<name>__';
COMMENT ON COLUMN agent_mcp_server.url IS 'Streamable HTTP 端点地址（http / https；保存时过出站地址策略）';
COMMENT ON COLUMN agent_mcp_server.auth_type IS '认证方式：none / bearer（Authorization: Bearer <secret>）/ header（<auth_header>: <secret>）';
COMMENT ON COLUMN agent_mcp_server.secret IS '凭据密文（kit/secretbox，主密钥 notify.master.key）；只写不读';
COMMENT ON COLUMN agent_mcp_server.role_ids IS '允许使用的角色 ID 数组；空 = 所有能用助手的用户';
COMMENT ON COLUMN agent_mcp_server.enabled IS '是否启用；没有已批准工具的服务不能启用';
COMMENT ON COLUMN agent_mcp_server.sync_status IS '最近一次工具同步：never 未同步 / ok 一致 / changed 有工具变化（批准已撤销）/ failed 失败';
COMMENT ON COLUMN agent_mcp_server.sync_error IS '同步失败原因（成功时清空）';
COMMENT ON COLUMN agent_mcp_server.delete_time IS '软删时间；NULL 表示未删除';

CREATE UNIQUE INDEX uk_agent_mcp_server_name ON agent_mcp_server (name) WHERE delete_time IS NULL;
CREATE INDEX idx_agent_mcp_server_enabled ON agent_mcp_server (name) WHERE delete_time IS NULL AND enabled;

CREATE TABLE agent_mcp_tool (
    server_id      uuid         NOT NULL REFERENCES agent_mcp_server (id) ON DELETE CASCADE,
    name           varchar(128) NOT NULL,
    tool_name      varchar(64)  NOT NULL,
    title          varchar(128) NOT NULL DEFAULT '',
    description    text         NOT NULL DEFAULT '',
    input_schema   jsonb        NOT NULL DEFAULT '{"type":"object"}',
    read_only_hint boolean      NOT NULL DEFAULT false,
    read_only      boolean      NOT NULL DEFAULT false,
    approved       boolean      NOT NULL DEFAULT false,
    changed        boolean      NOT NULL DEFAULT false,
    hash           char(64)     NOT NULL,
    create_time    timestamptz  NOT NULL DEFAULT now(),
    update_time    timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (server_id, name)
);

COMMENT ON TABLE agent_mcp_tool IS 'MCP 服务声明的工具快照：管理员逐个批准并标注读写；描述 / 入参结构变化即撤销批准';
COMMENT ON COLUMN agent_mcp_tool.name IS '服务声明的工具名（原样）';
COMMENT ON COLUMN agent_mcp_tool.tool_name IS '模型侧工具名 mcp__<服务名>__<规整后的工具名>（kit/aicontract.MCPToolName），全局唯一';
COMMENT ON COLUMN agent_mcp_tool.input_schema IS '入参 JSON Schema（服务声明原样）';
COMMENT ON COLUMN agent_mcp_tool.read_only_hint IS '服务给的 readOnlyHint（不可信，仅供参考）';
COMMENT ON COLUMN agent_mcp_tool.read_only IS '管理员标注：只读（不需确认）；false = 写操作（执行前须人确认）';
COMMENT ON COLUMN agent_mcp_tool.approved IS '管理员已批准；未批准的不提供给模型';
COMMENT ON COLUMN agent_mcp_tool.changed IS '最近一次同步时描述 / 入参结构变了（批准已撤销，待复核）';
COMMENT ON COLUMN agent_mcp_tool.hash IS 'sha256(name + description + input_schema)，判定是否变化';

CREATE UNIQUE INDEX uk_agent_mcp_tool_name ON agent_mcp_tool (tool_name);

-- AI 数据面只读两表（含凭据密文：数据面持同一把主密钥，自行解密后连接）。
GRANT SELECT ON agent_mcp_server, agent_mcp_tool TO ai_plane_role;
