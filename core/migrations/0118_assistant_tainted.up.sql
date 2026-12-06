-- 0118 助手会话的污染标记：会话读过外部数据（MCP 等外部来源的工具结果）后置位；之后的写操作一律交给人、不能写记忆。
-- 此前靠工具消息的内容前缀识别，输出截断 / 摘要压缩 / 历史窗口都会让前缀丢失；改为会话级持久化。
ALTER TABLE assistant_conversation ADD COLUMN tainted boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN assistant_conversation.tainted IS '会话读过外部数据：之后的写操作强制人工确认、不能写记忆（防注入持久化）';
