-- 0108 后台循环的重试状态入表（此前有三处只在进程内记、或根本没记）：
--   1) 工单 SLA 巡检：处理失败的工单此前只在进程内暂缓（多实例各失败一遍、重启清零）。加失败次数 / 下次可领取时间 /
--      最近一次失败原因，领取语句按 sla_next_time 绕开，次数用尽即按「已通知」放弃（原因留在列里）。
--   2) 值班上班提醒：失败的班次此前没有次数、每轮重试且一行失败拖整轮退避。加失败次数 / 下次可领取时间，
--      次数用尽即把到点的提醒位标为已发（放弃）。
--   3) 容器平台「申请权限」变更单的执行队列：改为租约批处理（kit/workq.Runner），领取按 approve_time 取到期的
--      已批准 / 租约已过期的执行中行，建对应的部分索引（原 idx_k8s_change_runnable 以 cluster_id 打头，领取不按集群）。

ALTER TABLE ticket_order
    ADD COLUMN sla_attempts  smallint     NOT NULL DEFAULT 0,
    ADD COLUMN sla_next_time timestamptz  NULL,
    ADD COLUMN sla_error     varchar(500) NOT NULL DEFAULT '';
COMMENT ON COLUMN ticket_order.sla_attempts IS 'SLA 超时通知的失败次数（成功或放弃后清零）';
COMMENT ON COLUMN ticket_order.sla_next_time IS 'SLA 巡检下次可领取该工单的时间；NULL=随时';
COMMENT ON COLUMN ticket_order.sla_error IS 'SLA 超时通知最近一次失败的原因（放弃后保留）';

ALTER TABLE oncall_shift
    ADD COLUMN remind_attempts  smallint    NOT NULL DEFAULT 0,
    ADD COLUMN remind_next_time timestamptz NULL;
COMMENT ON COLUMN oncall_shift.remind_attempts IS '上班提醒的失败次数（成功或放弃后清零）';
COMMENT ON COLUMN oncall_shift.remind_next_time IS '提醒循环下次可领取该班次的时间；NULL=随时';

-- 「申请权限」变更单的执行队列：已批准（2）与执行中（3，租约到期可重领）的行按批准时间领取。
CREATE INDEX idx_k8s_change_permission_due ON k8s_change (approve_time, id) WHERE kind = 3 AND status IN (2, 3);
