ALTER TABLE assistant_turn ADD COLUMN IF NOT EXISTS run_id uuid NULL;
-- 新版写入的行只有 origin_id：抄回 agent_id，旧版的评测候选才关联得到智能体。
UPDATE assistant_turn SET agent_id = origin_id WHERE origin_id IS NOT NULL AND agent_id IS NULL;
CREATE INDEX IF NOT EXISTS idx_assistant_turn_agent ON assistant_turn (agent_id, create_time DESC) WHERE agent_id IS NOT NULL;
COMMENT ON COLUMN assistant_turn.agent_id IS NULL;
ALTER TABLE assistant_turn DROP COLUMN IF EXISTS origin_id;
