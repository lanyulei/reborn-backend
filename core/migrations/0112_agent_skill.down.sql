-- 0112 回滚：删技能表，去掉会话摘要列。operation_code 不改回 char(32)：已写入的长权限码改回去会截断失败。
ALTER TABLE assistant_conversation
    DROP COLUMN IF EXISTS summary,
    DROP COLUMN IF EXISTS summary_seq;
DROP TABLE IF EXISTS agent_skill;
