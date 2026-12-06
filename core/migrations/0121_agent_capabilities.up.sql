-- 0121 智能体能力升级（第一批）：可度量、规划、执行说明、结构化结论、大结果外置、语义记忆、技能来源。
--   1) assistant_turn：每一轮对话 / 自主运行的度量记录（模型、步数、用量、耗时、工具与写操作计数、用户反馈），
--      数据面写入与更新反馈；core 只读聚合（工具统计 / 反馈看板）。
--   2) assistant_conversation.plan：模型维护的计划清单（update_plan 内置工具），跨轮保留、不随摘要压缩丢失，续跑即检查点。
--   3) assistant_tool_call.intent：写操作挂起确认前由模型给出的一句执行说明（审批人看到依据而不是裸参数）；
--      assistant_tool_call.output_full：超过回灌上限的完整工具输出（模型经 read_result 分页读取；随会话一起清理）。
--   4) agent_skill.output_schema / modules / source / origin_run_id：技能可声明结构化结论 schema 与预加载的工具模块；
--      来源区分手工与从运行轨迹蒸馏（蒸馏的先停用，复核后启用）。
--   5) agent_run.result_json：按技能 schema 校验过的结构化结论。
--   6) agent_memory：语义检索（halfvec 条件 DDL，同 0081）与命中统计（置信度 / 最近命中），长期不命中的可过期。
-- 约定同 0001：只增不改；时间列 timestamptz。

CREATE TABLE assistant_turn (
    id                uuid         PRIMARY KEY,
    conversation_id   uuid         NOT NULL,
    user_id           uuid         NOT NULL,
    agent_id          uuid         NULL,
    run_id            uuid         NULL,
    kind              varchar(16)  NOT NULL,
    model             varchar(64)  NOT NULL DEFAULT '',
    status            varchar(16)  NOT NULL,
    steps             integer      NOT NULL DEFAULT 0,
    prompt_tokens     bigint       NOT NULL DEFAULT 0,
    completion_tokens bigint       NOT NULL DEFAULT 0,
    duration_ms       integer      NOT NULL DEFAULT 0,
    tool_calls        integer      NOT NULL DEFAULT 0,
    tool_failures     integer      NOT NULL DEFAULT 0,
    writes_approved   integer      NOT NULL DEFAULT 0,
    writes_rejected   integer      NOT NULL DEFAULT 0,
    compacted         boolean      NOT NULL DEFAULT false,
    feedback          smallint     NULL,
    feedback_note     varchar(500) NOT NULL DEFAULT '',
    feedback_time     timestamptz  NULL,
    create_time       timestamptz  NOT NULL DEFAULT now(),
    CONSTRAINT ck_assistant_turn_kind CHECK (kind IN ('chat', 'confirm', 'agent', 'subagent')),
    CONSTRAINT ck_assistant_turn_status CHECK (status IN ('completed', 'awaiting_confirmation', 'cancelled', 'failed')),
    CONSTRAINT ck_assistant_turn_feedback CHECK (feedback IS NULL OR feedback IN (-1, 1))
);
COMMENT ON TABLE assistant_turn IS '助手轮次度量：每轮对话 / 自主运行一行，含模型、步数、用量、耗时、工具与写操作计数、用户反馈';
COMMENT ON COLUMN assistant_turn.kind IS 'chat 用户消息 / confirm 用户裁决 / agent 自主运行 / subagent 子代理';
COMMENT ON COLUMN assistant_turn.feedback IS '用户反馈：1 有帮助 / -1 没帮助 / NULL 未评价';
CREATE INDEX idx_assistant_turn_conv ON assistant_turn (conversation_id, create_time DESC);
CREATE INDEX idx_assistant_turn_time ON assistant_turn (create_time DESC);
CREATE INDEX idx_assistant_turn_agent ON assistant_turn (agent_id, create_time DESC) WHERE agent_id IS NOT NULL;
GRANT SELECT, INSERT, UPDATE ON assistant_turn TO ai_plane_role;

ALTER TABLE assistant_conversation ADD COLUMN plan jsonb NULL;
COMMENT ON COLUMN assistant_conversation.plan IS '模型维护的计划清单（update_plan）：[{title,status}]；NULL = 没有计划';

ALTER TABLE assistant_tool_call
    ADD COLUMN intent      varchar(500) NOT NULL DEFAULT '',
    ADD COLUMN output_full text         NULL;
COMMENT ON COLUMN assistant_tool_call.intent IS '写操作挂起前模型给出的一句执行说明（对象 / 动作 / 依据）';
COMMENT ON COLUMN assistant_tool_call.output_full IS '超过回灌上限的完整输出（已脱敏；模型经 read_result 分页读取）';

ALTER TABLE agent_skill
    ADD COLUMN output_schema  jsonb        NULL,
    ADD COLUMN modules        jsonb        NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN source         varchar(16)  NOT NULL DEFAULT 'manual',
    ADD COLUMN origin_run_id  uuid         NULL,
    ADD CONSTRAINT ck_agent_skill_modules CHECK (jsonb_typeof(modules) = 'array'),
    ADD CONSTRAINT ck_agent_skill_source CHECK (source IN ('manual', 'distilled'));
COMMENT ON COLUMN agent_skill.output_schema IS '自主运行加载该技能后，结论须符合的 JSON Schema（NULL = 自由文本）';
COMMENT ON COLUMN agent_skill.modules IS '加载技能时顺带加载的工具模块';
COMMENT ON COLUMN agent_skill.source IS 'manual 手工编写 / distilled 从运行轨迹蒸馏（先停用，复核后启用）';

ALTER TABLE agent_run ADD COLUMN result_json jsonb NULL;
COMMENT ON COLUMN agent_run.result_json IS '按技能 output_schema 校验通过的结构化结论';

ALTER TABLE agent_memory
    ADD COLUMN hit_count     integer     NOT NULL DEFAULT 0,
    ADD COLUMN last_hit_time timestamptz NULL;
COMMENT ON COLUMN agent_memory.hit_count IS '被召回进系统提示的次数（长期为 0 的可由复核页清理）';

-- 语义检索向量：条件 DDL（扩展可用且 ≥ 0.7.0、有权安装）；不可用时记忆按时间召回，其余迁移照常。
DO $$
DECLARE
    ver text;
BEGIN
    SELECT default_version INTO ver FROM pg_available_extensions WHERE name = 'vector';
    IF ver IS NULL THEN
        RAISE NOTICE 'agent memory: pgvector not available, semantic recall disabled';
        RETURN;
    END IF;
    IF string_to_array(split_part(ver, '-', 1), '.')::int[] < ARRAY[0, 7, 0] THEN
        RAISE NOTICE 'agent memory: pgvector % too old (need >= 0.7.0 for halfvec), semantic recall disabled', ver;
        RETURN;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector')
       AND NOT has_database_privilege(current_database(), 'CREATE')
       AND NOT (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) THEN
        RAISE NOTICE 'agent memory: no privilege to CREATE EXTENSION vector, semantic recall disabled';
        RETURN;
    END IF;
    CREATE EXTENSION IF NOT EXISTS vector;
    ALTER TABLE agent_memory ADD COLUMN IF NOT EXISTS embedding halfvec(1024) NULL;
    CREATE INDEX IF NOT EXISTS idx_agent_memory_embedding ON agent_memory
        USING hnsw (embedding halfvec_cosine_ops) WITH (m = 16, ef_construction = 64);
END
$$;
