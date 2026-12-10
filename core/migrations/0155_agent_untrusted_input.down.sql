-- 0155 回滚：删掉「输入 / 读到的数据带用户内容」的两个标记列。
ALTER TABLE assistant_conversation DROP COLUMN IF EXISTS untrusted;
ALTER TABLE agent_run DROP COLUMN IF EXISTS input_untrusted;
