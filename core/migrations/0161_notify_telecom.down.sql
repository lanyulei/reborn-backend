-- 0161 回滚：删短信 / 语音渠道的运行表与任务上的用户列。回滚前须先删除 sms / voice 类型的渠道（旧版本不认识这两种类型）。
DROP TABLE IF EXISTS notify_call_ref;
DROP TABLE IF EXISTS notify_recall;
DROP TABLE IF EXISTS notify_receipt;
DROP TABLE IF EXISTS notify_channel_usage;
DROP TABLE IF EXISTS notify_recipient_gate;
ALTER TABLE notify_dispatch DROP COLUMN IF EXISTS user_id;
COMMENT ON COLUMN notify_dispatch.status IS '状态：1 pending / 2 sending / 3 sent / 4 failed / 5 dead';
COMMENT ON COLUMN notify_dispatch.recipient IS '收件目标：邮箱/群标识/webhook url/用户ID';
