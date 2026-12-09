-- 监控：评估任务记录最近一次完成的评估（查询全部成功的一轮）的时刻。
-- 待触发 / 留观的计时此前只要中间有一轮查询错误就从头起算；多实例时个别实例连不上数据源，
-- 评估任务在实例间轮转，持续时长会被反复清零、告警迟迟不触发。引擎据此列容忍少数几轮连续的查询错误。
ALTER TABLE monitor_eval_task ADD COLUMN IF NOT EXISTS last_ok_time timestamptz NULL;
COMMENT ON COLUMN monitor_eval_task.last_ok_time IS '最近一次完成的评估（不是查询错误）的时刻；查询错误的轮次保持原值，不在生效时间的轮次清空';
