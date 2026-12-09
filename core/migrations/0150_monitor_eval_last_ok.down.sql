-- 0150 回滚：删掉评估任务的最近完成评估时刻。
ALTER TABLE monitor_eval_task DROP COLUMN IF EXISTS last_ok_time;
