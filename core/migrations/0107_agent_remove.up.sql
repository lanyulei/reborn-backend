-- 0107 移除运维 Agent 域：删 agent_* 表、删其它域为它加的列与枚举值、删内置角色「运维 Agent」及所有角色上对已下线
-- 接口 / 菜单 / 元素的授权、归档机器账号、清掉 Agent 运行留下的助手会话与故障时间线记录。
-- AI 数据面保留对话助手与一次性补全：补全的用量表由 agent_usage 改名为 assistant_usage（授权随表名保留）；
-- AI 服务只为 Agent 接入过事件总线，其发件箱 / 消费门闩表一并删除；机器令牌签发审计表（system_machine_token）删除。
-- 回滚（down）只恢复表结构、角色与授权，已删除的数据不可恢复。

-- ---------------------------------------------------------------------------
-- agent：域表
-- ---------------------------------------------------------------------------
DROP TABLE IF EXISTS agent_eval_item;
DROP TABLE IF EXISTS agent_eval_run;
DROP TABLE IF EXISTS agent_eval_case;
DROP TABLE IF EXISTS agent_skill_history;
DROP TABLE IF EXISTS agent_skill;
DROP TABLE IF EXISTS agent_budget;
DROP TABLE IF EXISTS agent_run;
DROP TABLE IF EXISTS agent_task;
DROP TABLE IF EXISTS agent_profile_history;
DROP TABLE IF EXISTS agent_profile;
DROP TABLE IF EXISTS agent_event_consumed;
DROP TABLE IF EXISTS agent_event_outbox;
DROP TABLE IF EXISTS system_machine_token;

-- 一次性补全的用量表归到 assistant 域（AI 数据面唯一保留的用量计数）。
ALTER TABLE agent_usage RENAME TO assistant_usage;
ALTER TABLE assistant_usage RENAME CONSTRAINT ck_agent_usage_scope TO ck_assistant_usage_scope;
ALTER INDEX idx_agent_usage_period RENAME TO idx_assistant_usage_period;
COMMENT ON TABLE assistant_usage IS 'AI 数据面的用量计数：scope=complete 时 key 为调用方服务名（core …），period 为 d:<日>；一次性补全的日预算据此封顶';

-- ---------------------------------------------------------------------------
-- incident：Agent 租约 / 发现 / 申请自动通过；时间线与建议里的 Agent 记录
-- ---------------------------------------------------------------------------
DELETE FROM incident_event WHERE type IN ('agent_finding', 'agent_lease');
-- 机器账号以 Agent 身份写入的评论 / 建议等记录保留，操作者类型回到「用户」（操作者仍是该账号）。
UPDATE incident_event SET actor_type = 1 WHERE actor_type = 3;
UPDATE incident_proposal SET proposer_type = 1 WHERE proposer_type = 3;

ALTER TABLE incident_record
    DROP COLUMN IF EXISTS agent_owner,
    DROP COLUMN IF EXISTS agent_lease_until,
    DROP COLUMN IF EXISTS agent_finding_count;
ALTER TABLE incident_proposal DROP COLUMN IF EXISTS auto_eligible;
COMMENT ON TABLE incident_record IS '故障：唯一事实源。status 1=待响应 2=处理中 3=已缓解 4=已恢复 5=已关闭 6=已合并；review_status 0=不需要 1=待复盘 2=复盘中 3=已完成；source 1=手动 2=触发规则 3=开放接口';
COMMENT ON TABLE incident_event IS '故障时间线（append-only；只有 pinned 允许更新）：开启 / 等级 / 状态 / 角色 / 备注 / 告警关联 / 变更关联 / 公告 / 动作建议 / 预案执行 / AI 产出 / 合并 / 复盘…；actor_type 1=用户 2=系统';
COMMENT ON TABLE incident_alert IS '故障 ↔ 告警事件：method 1=触发规则 2=手动 4=合并迁入；released=true 表示故障已关闭 / 合并、告警可被别的故障关联。rule_name / severity / ci_id / first_fire_time 为关联时的快照，当前状态经监控域读取';
COMMENT ON TABLE incident_proposal IS '动作建议：人 / AI 提出的「建议执行某个预案步骤 / 作业 / 流程」。status 1=待审批 2=已批准 3=已拒绝 4=执行中 5=成功 6=失败 7=已过期 8=已取消；proposer_type 1=用户 2=系统；action {"kind":"job|workflow","ref","params","ci_ids"}';
COMMENT ON TABLE incident_webhook IS 'Webhook 订阅（外部系统感知故障）：领域事件经出站箱投递到 url，带 HMAC-SHA256 签名（secret 为 AES-256-GCM 密文）；events 为订阅的事件类型，空=全部';

-- ---------------------------------------------------------------------------
-- assistant：Agent 运行的会话（kind=2）连同消息与工具调用记录一起删除，再删 kind 列
-- ---------------------------------------------------------------------------
DELETE FROM assistant_tool_call WHERE conversation_id IN (SELECT id FROM assistant_conversation WHERE kind = 2);
DELETE FROM assistant_message WHERE conversation_id IN (SELECT id FROM assistant_conversation WHERE kind = 2);
DELETE FROM assistant_conversation WHERE kind = 2;
ALTER TABLE assistant_conversation DROP COLUMN IF EXISTS kind;
COMMENT ON COLUMN assistant_tool_call.status IS 'pending / approved / rejected / denied / succeeded / failed / cancelled';

-- ---------------------------------------------------------------------------
-- system：内置角色「运维 Agent」、已下线接口 / 菜单 / 元素的授权、机器账号
-- ---------------------------------------------------------------------------
DELETE FROM system_grant WHERE role_id IN (SELECT id FROM system_role WHERE code = 'ops-agent');
DELETE FROM system_permission WHERE role_id IN (SELECT id FROM system_role WHERE code = 'ops-agent');
DELETE FROM system_user_role WHERE role_id IN (SELECT id FROM system_role WHERE code = 'ops-agent');
DELETE FROM system_role WHERE code = 'ops-agent';

-- 其它角色上对已下线接口的授权（物化策略与直接授权两张表）。
WITH removed(name) AS (VALUES
    ('/agent.v1.AgentProfileService/ListProfiles'),
    ('/agent.v1.AgentProfileService/GetProfile'),
    ('/agent.v1.AgentProfileService/CreateProfile'),
    ('/agent.v1.AgentProfileService/UpdateProfile'),
    ('/agent.v1.AgentProfileService/DeleteProfile'),
    ('/agent.v1.AgentProfileService/TestProfile'),
    ('/agent.v1.AgentProfileService/ListProfileHistory'),
    ('/agent.v1.AgentProfileService/ListProfileTools'),
    ('/agent.v1.AgentTaskService/ListTasks'),
    ('/agent.v1.AgentTaskService/GetTask'),
    ('/agent.v1.AgentTaskService/RunForIncident'),
    ('/agent.v1.AgentTaskService/CancelTask'),
    ('/agent.v1.AgentTaskService/GetRun'),
    ('/agent.v1.AgentTaskService/ListIncidentRuns'),
    ('/agent.v1.AgentTaskService/RateRun'),
    ('/agent.v1.AgentTaskService/AskRun'),
    ('/agent.v1.AgentTaskService/GetDiagnosis'),
    ('/agent.v1.AgentTriageService/ListTriages'),
    ('/agent.v1.AgentSkillService/ListSkills'),
    ('/agent.v1.AgentSkillService/GetSkill'),
    ('/agent.v1.AgentSkillService/CreateSkill'),
    ('/agent.v1.AgentSkillService/UpdateSkill'),
    ('/agent.v1.AgentSkillService/DeleteSkill'),
    ('/agent.v1.AgentSkillService/ListSkillHistory'),
    ('/agent.v1.AgentEvalService/ListEvalCases'),
    ('/agent.v1.AgentEvalService/CreateEvalCase'),
    ('/agent.v1.AgentEvalService/UpdateEvalCase'),
    ('/agent.v1.AgentEvalService/DeleteEvalCase'),
    ('/agent.v1.AgentEvalService/StartEval'),
    ('/agent.v1.AgentEvalService/ListEvals'),
    ('/agent.v1.AgentEvalService/GetEval'),
    ('/agent.v1.AgentStatsService/GetAgentOverview'),
    ('/incident.v1.IncidentService/AcquireAgentLease'),
    ('/incident.v1.IncidentService/ReleaseAgentLease'),
    ('/incident.v1.IncidentService/AddFinding'),
    ('/system.v1.UserService/CreateMachineUser'),
    ('/k8s.v1.K8sWorkloadService/GetPodLog')
), codes AS (SELECT md5(name) AS code FROM removed)
DELETE FROM system_permission WHERE operation IN (SELECT code FROM codes);
WITH removed(name) AS (VALUES
    ('/agent.v1.AgentProfileService/ListProfiles'),
    ('/agent.v1.AgentProfileService/GetProfile'),
    ('/agent.v1.AgentProfileService/CreateProfile'),
    ('/agent.v1.AgentProfileService/UpdateProfile'),
    ('/agent.v1.AgentProfileService/DeleteProfile'),
    ('/agent.v1.AgentProfileService/TestProfile'),
    ('/agent.v1.AgentProfileService/ListProfileHistory'),
    ('/agent.v1.AgentProfileService/ListProfileTools'),
    ('/agent.v1.AgentTaskService/ListTasks'),
    ('/agent.v1.AgentTaskService/GetTask'),
    ('/agent.v1.AgentTaskService/RunForIncident'),
    ('/agent.v1.AgentTaskService/CancelTask'),
    ('/agent.v1.AgentTaskService/GetRun'),
    ('/agent.v1.AgentTaskService/ListIncidentRuns'),
    ('/agent.v1.AgentTaskService/RateRun'),
    ('/agent.v1.AgentTaskService/AskRun'),
    ('/agent.v1.AgentTaskService/GetDiagnosis'),
    ('/agent.v1.AgentTriageService/ListTriages'),
    ('/agent.v1.AgentSkillService/ListSkills'),
    ('/agent.v1.AgentSkillService/GetSkill'),
    ('/agent.v1.AgentSkillService/CreateSkill'),
    ('/agent.v1.AgentSkillService/UpdateSkill'),
    ('/agent.v1.AgentSkillService/DeleteSkill'),
    ('/agent.v1.AgentSkillService/ListSkillHistory'),
    ('/agent.v1.AgentEvalService/ListEvalCases'),
    ('/agent.v1.AgentEvalService/CreateEvalCase'),
    ('/agent.v1.AgentEvalService/UpdateEvalCase'),
    ('/agent.v1.AgentEvalService/DeleteEvalCase'),
    ('/agent.v1.AgentEvalService/StartEval'),
    ('/agent.v1.AgentEvalService/ListEvals'),
    ('/agent.v1.AgentEvalService/GetEval'),
    ('/agent.v1.AgentStatsService/GetAgentOverview'),
    ('/incident.v1.IncidentService/AcquireAgentLease'),
    ('/incident.v1.IncidentService/ReleaseAgentLease'),
    ('/incident.v1.IncidentService/AddFinding'),
    ('/system.v1.UserService/CreateMachineUser'),
    ('/k8s.v1.K8sWorkloadService/GetPodLog')
), codes AS (SELECT md5(name) AS code FROM removed)
DELETE FROM system_grant WHERE resource_type = 'api' AND resource_code IN (SELECT code FROM codes);
-- 已下线的菜单与页面元素。
DELETE FROM system_grant WHERE resource_type IN ('menu', 'element') AND resource_code IN (
    'agent.task', 'agent.profile', 'agent.stats',
    'agent.task.run', 'agent.task.rate', 'agent.task.ask',
    'agent.profile.create', 'agent.profile.update', 'agent.profile.delete', 'agent.profile.test', 'agent.profile.skill', 'agent.profile.eval',
    'incident.list.agent', 'incident.list.diagnose', 'system.user.machine'
);

-- 机器账号归档（软删，保留历史记录里对它的引用），再删账号类型列。
UPDATE "system_user" SET delete_time = now(), update_time = now() WHERE kind = 2 AND delete_time IS NULL;
ALTER TABLE "system_user" DROP CONSTRAINT IF EXISTS ck_system_user_kind;
ALTER TABLE "system_user" DROP COLUMN IF EXISTS kind;
