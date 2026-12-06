-- 0120 助手会话的父子关系 + 存量定时触发器时区：
--   1) assistant_conversation.parent_id：子代理的会话指向派生它的父会话。父会话被用户删除、或 core 清理自主运行时软删会话，
--      都按 parent_id 一并处理，机器账号名下不再留下无人认领的子会话。
--   2) agent_trigger.timezone 现在必填：存量的空时区定时触发器补成 Asia/Shanghai（此前按进程本地时区解释；开发库口径）。
ALTER TABLE assistant_conversation ADD COLUMN parent_id uuid NULL;
COMMENT ON COLUMN assistant_conversation.parent_id IS '派生本会话的父会话（子代理）；NULL = 顶层会话';
CREATE INDEX idx_assistant_conversation_parent ON assistant_conversation (parent_id) WHERE parent_id IS NOT NULL;
UPDATE agent_trigger SET timezone = 'Asia/Shanghai', update_time = now() WHERE kind = 'schedule' AND timezone = '';
