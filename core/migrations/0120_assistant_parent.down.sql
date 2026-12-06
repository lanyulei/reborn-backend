-- 0120 回滚：去掉会话父子关系（时区补值不回退）。
DROP INDEX IF EXISTS idx_assistant_conversation_parent;
ALTER TABLE assistant_conversation DROP COLUMN IF EXISTS parent_id;
