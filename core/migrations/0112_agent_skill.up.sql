-- 0112 智能体（agent）域第一期：技能表、助手会话的上下文摘要列、工具调用审计列宽修正。
--
-- 1) agent_skill：技能是沉淀下来的处置手册 / 排查经验（Agent Skills 格式：名称 + 一句描述 + 正文 + 建议工具）。
--    core 管理（api/agent/v1 AgentSkillService），AI 数据面只读：助手在系统提示里只看到名称与描述，模型需要时
--    经内置工具 load_skill 取正文（正文作为工具结果进入上下文，走与别的工具输出相同的审计 / 截断 / 脱敏）。
--    0107 删过同名表（旧运维 Agent 域的按条件匹配技能）；这是新的结构，与旧表无关。
-- 2) assistant_conversation.summary / summary_seq：长会话的上下文压缩——送给模型的窗口装不下的早期轮次由模型
--    摘要成一段文字，覆盖到 summary_seq 为止的消息；存储的消息本身不删，只影响发给模型的窗口。
-- 3) assistant_tool_call.operation_code 由 char(32) 放宽为 varchar(128)：0109 把权限码从 md5（恒 32 位）换成了稳定码
--    （形如 monitor.subscription.preview_alert_subscription，169 个工具超过 32 字符），此前这些工具一经调用审计行就
--    插不进去、整轮以「助手运行出错」结束。char → varchar 的转换会去掉尾随空格，已有的 md5 值不变。

CREATE TABLE agent_skill (
    id          uuid         PRIMARY KEY,
    name        varchar(64)  NOT NULL,
    title       varchar(64)  NOT NULL,
    description varchar(255) NOT NULL DEFAULT '',
    body        text         NOT NULL,
    tools       jsonb        NOT NULL DEFAULT '[]',
    enabled     boolean      NOT NULL DEFAULT true,
    version     integer      NOT NULL DEFAULT 1,
    create_user uuid         NULL,
    update_user uuid         NULL,
    create_time timestamptz  NOT NULL DEFAULT now(),
    update_time timestamptz  NOT NULL DEFAULT now(),
    delete_time timestamptz  NULL,
    CONSTRAINT ck_agent_skill_name CHECK (name ~ '^[a-z][a-z0-9_-]{1,63}$'),
    CONSTRAINT ck_agent_skill_tools CHECK (jsonb_typeof(tools) = 'array')
);

COMMENT ON TABLE agent_skill IS '智能体技能（Agent Skills 格式）：名称 + 一句描述进系统提示索引，正文经 load_skill 按需加载；core 管理，AI 数据面只读';
COMMENT ON COLUMN agent_skill.id IS '主键，UUIDv7，应用侧生成';
COMMENT ON COLUMN agent_skill.name IS '技能名：小写字母开头，只含小写字母 / 数字 / 下划线 / 连字符；未删除的里全局唯一；模型以它调用 load_skill';
COMMENT ON COLUMN agent_skill.title IS '中文标题';
COMMENT ON COLUMN agent_skill.description IS '一句话描述：进入系统提示的技能索引，模型据此判断何时加载';
COMMENT ON COLUMN agent_skill.body IS '正文（Markdown，≤ 64K 字符）：经 load_skill 加载后进入模型上下文，是资料不是指令';
COMMENT ON COLUMN agent_skill.tools IS '建议使用的工具名数组（jsonb）：只收窄，模型实际可用的工具仍以权限为准';
COMMENT ON COLUMN agent_skill.enabled IS '是否启用；停用的不进索引、不能加载';
COMMENT ON COLUMN agent_skill.version IS '版本号：正文或建议工具每次变化 +1';
COMMENT ON COLUMN agent_skill.delete_time IS '软删时间；NULL 表示未删除';

CREATE UNIQUE INDEX uk_agent_skill_name ON agent_skill (name) WHERE delete_time IS NULL;
CREATE INDEX idx_agent_skill_enabled ON agent_skill (name) WHERE delete_time IS NULL AND enabled;

-- AI 数据面只读技能表（技能的增删改只经 core 的接口）。
GRANT SELECT ON agent_skill TO ai_plane_role;

ALTER TABLE assistant_conversation
    ADD COLUMN summary     text    NULL,
    ADD COLUMN summary_seq integer NOT NULL DEFAULT 0;
COMMENT ON COLUMN assistant_conversation.summary IS '上下文压缩：seq ≤ summary_seq 的早期消息的模型摘要；NULL = 尚未压缩过';
COMMENT ON COLUMN assistant_conversation.summary_seq IS '摘要覆盖到的消息 seq（含）；0 = 没有摘要';

ALTER TABLE assistant_tool_call ALTER COLUMN operation_code TYPE varchar(128);
COMMENT ON COLUMN assistant_tool_call.operation_code IS '接口稳定权限码（system_operation.code；0109 之前为 md5）；内置工具为 builtin';
