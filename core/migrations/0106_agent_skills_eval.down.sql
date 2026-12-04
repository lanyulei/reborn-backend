REVOKE ALL ON agent_skill, agent_skill_history, agent_eval_case, agent_eval_run, agent_eval_item FROM ai_plane_role;
DROP TABLE IF EXISTS agent_eval_item;
DROP TABLE IF EXISTS agent_eval_run;
DROP TABLE IF EXISTS agent_eval_case;
DROP TABLE IF EXISTS agent_skill_history;
DROP TABLE IF EXISTS agent_skill;
DROP INDEX IF EXISTS idx_agent_task_parent_run;
ALTER TABLE agent_task DROP COLUMN IF EXISTS parent_run_id;
ALTER TABLE agent_run
    DROP CONSTRAINT IF EXISTS ck_agent_run_followups,
    DROP CONSTRAINT IF EXISTS ck_agent_run_skills,
    DROP CONSTRAINT IF EXISTS ck_agent_run_queries,
    DROP COLUMN IF EXISTS followups,
    DROP COLUMN IF EXISTS skills,
    DROP COLUMN IF EXISTS queries,
    DROP COLUMN IF EXISTS auto_decision,
    DROP COLUMN IF EXISTS progress;
