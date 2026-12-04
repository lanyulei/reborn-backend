-- 0106 运维 Agent：可信度闸门与可观察性（运行记录新增进度 / 自动通过判定 / 可复现查询 / 使用的技能 / 追问）、
-- 技能（agent_skill：按条件匹配、注入阶段提示的排查经验）、追问任务（agent_task.parent_run_id）、
-- 黄金集评估（agent_eval_case / agent_eval_run / agent_eval_item）。设计见 docs/ops-agent-functional-design.md §17。

-- ---------------------------------------------------------------------------
-- agent_run：运行期进度、自动通过判定、可复现查询、技能引用、追问
-- ---------------------------------------------------------------------------
ALTER TABLE agent_run
    ADD COLUMN progress      jsonb NULL,
    ADD COLUMN auto_decision jsonb NULL,
    ADD COLUMN queries       jsonb NOT NULL DEFAULT '[]',
    ADD COLUMN skills        jsonb NOT NULL DEFAULT '[]',
    ADD COLUMN followups     jsonb NOT NULL DEFAULT '[]',
    ADD CONSTRAINT ck_agent_run_queries CHECK (jsonb_typeof(queries) = 'array'),
    ADD CONSTRAINT ck_agent_run_skills CHECK (jsonb_typeof(skills) = 'array'),
    ADD CONSTRAINT ck_agent_run_followups CHECK (jsonb_typeof(followups) = 'array');
COMMENT ON COLUMN agent_run.progress IS '运行期进度（biz/agent.RunProgress：stage / step / tool / update_time），每次工具调用成功后更新；结束后保留最后一次';
COMMENT ON COLUMN agent_run.auto_decision IS 'Agent 侧自动通过判定（biz/agent.AutoDecision：requested / reasons），结论阶段结束时写入；无发现为 NULL';
COMMENT ON COLUMN agent_run.queries IS '可复现的查询（biz/agent.QueryRef 数组：指标 / 诊断类工具的入参摘要），供运行详情里一键跳转复现';
COMMENT ON COLUMN agent_run.skills IS '本次运行注入过的技能引用数组 [{id, name, version}]（评估「加了这条技能命中率有没有变」的依据）';
COMMENT ON COLUMN agent_run.followups IS '追问数组（biz/agent.Followup：question / answer / user_id / status / tokens），同一会话上续问';

-- ---------------------------------------------------------------------------
-- agent_task：追问任务引用父运行
-- ---------------------------------------------------------------------------
ALTER TABLE agent_task ADD COLUMN parent_run_id uuid NULL;
COMMENT ON COLUMN agent_task.parent_run_id IS '追问任务（kind=followup）所属的运行：在该运行的会话上续问，答复写回其 followups';
CREATE INDEX idx_agent_task_parent_run ON agent_task (parent_run_id) WHERE parent_run_id IS NOT NULL;

-- ---------------------------------------------------------------------------
-- agent_skill：排查技能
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
COMMENT ON TABLE agent_skill IS '运维 Agent 技能：按条件（等级 / 业务 / 告警规则 / 标题关键字 / CI 模型 / 告警标签）匹配故障，把排查指引与推荐查询注入对应阶段的提示（biz/agent.SkillSpec）';
COMMENT ON COLUMN agent_skill.spec IS '技能内容 jsonb（biz/agent.SkillSpec：match / guidance / probes / playbook_ids / doc_ids / stages）';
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
COMMENT ON TABLE agent_skill_history IS '技能变更历史：每次新建 / 编辑 / 删除一条，before / after 为变更前后的 spec';
CREATE INDEX idx_agent_skill_history_skill ON agent_skill_history (skill_id, create_time DESC);

-- ---------------------------------------------------------------------------
-- 黄金集评估：样本故障（带人工标注的根因）、一次评估、评估里每个样本对应的干跑任务
-- ---------------------------------------------------------------------------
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
COMMENT ON TABLE agent_eval_case IS '黄金集样本：一条历史故障 + 人工标注的根因与命中关键字；评估时对每条样本干跑一次并对比';
COMMENT ON COLUMN agent_eval_case.keywords IS '命中关键字数组：发现的标题 / 结论包含任一关键字即算「根因命中」';
CREATE UNIQUE INDEX uk_agent_eval_case_incident ON agent_eval_case (incident_id);

CREATE TABLE agent_eval_run (
    id          uuid         PRIMARY KEY,
    profile_id  uuid         NOT NULL,
    name        varchar(64)  NOT NULL DEFAULT '',
    case_count  integer      NOT NULL DEFAULT 0,
    create_user uuid         NULL,
    create_time timestamptz  NOT NULL DEFAULT now()
);
COMMENT ON TABLE agent_eval_run IS '一次评估：对一个 Profile 把全部启用样本各干跑一次；结果按样本对应的任务 / 运行在读取时汇总';
CREATE INDEX idx_agent_eval_run_profile ON agent_eval_run (profile_id, create_time DESC);

CREATE TABLE agent_eval_item (
    id          uuid PRIMARY KEY,
    eval_id     uuid NOT NULL REFERENCES agent_eval_run (id) ON DELETE CASCADE,
    case_id     uuid NOT NULL,
    incident_id uuid NOT NULL,
    task_id     uuid NOT NULL,
    CONSTRAINT uk_agent_eval_item UNIQUE (eval_id, case_id)
);
COMMENT ON TABLE agent_eval_item IS '评估里一个样本对应的干跑任务；结果（是否产出发现、证据核实率、关键字命中、用量、耗时）在读取时从任务与运行算出';
CREATE INDEX idx_agent_eval_item_task ON agent_eval_item (task_id);

GRANT SELECT, INSERT, UPDATE, DELETE ON agent_skill, agent_skill_history, agent_eval_case, agent_eval_run, agent_eval_item TO ai_plane_role;
