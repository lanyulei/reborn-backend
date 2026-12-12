-- 0158 助手轮次度量：去掉会话运行时的表里对「智能体」的直接认识。
--
-- 背景：assistant_turn 是会话运行时（assistant 域）的表，却带着 agent_id / run_id 两列——运行时的表认识了上层的
-- 编排概念（agent 域的定义与运行）。按域隔离后，运行时只记一个不带语义的来源标识 origin_id：谁发起的这一轮由发起方
-- 自己解释（自主运行填它的 Agent 定义 ID；交互对话为 NULL），运行时不解释、不关联。
--
-- 做法（只增不破坏，新旧版本可以短暂并存）：
--   1) 新增 origin_id，把存量的 agent_id 抄过去；新版数据面只写 origin_id，新版 core 只读 origin_id。
--   2) agent_id 保留但停用：升级窗口里旧版数据面仍会写它（删掉这一列旧版就写不进轮次度量）。下一个版本再删。
--      窗口里旧版写入的少量行没有 origin_id，只影响「评测候选」里那几行不显示智能体名称。
--   3) run_id 从建表（0121）起没有任何版本读写过，直接删。轮次属于哪次运行由 agent 域按会话关联（一次运行一个会话）。
--   4) idx_assistant_turn_agent 没有查询用到（聚合都按 create_time），随 agent_id 停用一并删除。
ALTER TABLE assistant_turn ADD COLUMN IF NOT EXISTS origin_id uuid NULL;
COMMENT ON COLUMN assistant_turn.origin_id IS '发起方标识（不带语义，由发起方解释）：自主运行为其 Agent 定义 ID；交互对话为 NULL';
UPDATE assistant_turn SET origin_id = agent_id WHERE agent_id IS NOT NULL AND origin_id IS NULL;

COMMENT ON COLUMN assistant_turn.agent_id IS '已停用（0158）：由 origin_id 取代，新版本不再读写；保留到下一个版本删除，供升级窗口里的旧版数据面写入';

DROP INDEX IF EXISTS idx_assistant_turn_agent;
ALTER TABLE assistant_turn DROP COLUMN IF EXISTS run_id;
