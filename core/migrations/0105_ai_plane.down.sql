REVOKE ALL ON assistant_conversation, assistant_message, assistant_tool_call FROM ai_plane_role;
REVOKE ALL ON agent_profile, agent_profile_history, agent_task, agent_run, agent_budget, agent_usage FROM ai_plane_role;
REVOKE ALL ON agent_event_outbox, agent_event_consumed FROM ai_plane_role;
REVOKE ALL ON system_key_check FROM ai_plane_role;
DROP TABLE IF EXISTS system_machine_token;
DROP TABLE IF EXISTS agent_usage;
DROP TABLE IF EXISTS agent_event_consumed;
DROP TABLE IF EXISTS agent_event_outbox;
