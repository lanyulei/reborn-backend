package data

import basedata "github.com/lanyulei/reborn/backend/core/internal/data"

// Backlogs 作业中心域出队循环的积压自报：流程信号回发（job-signal）、执行结束通知（job-notify）、定时作业触发
// （job-schedule）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(fires *fireRepo, stats *statsRepo, schedules *scheduleRepo) Backlogs {
	return Backlogs{Sources: []basedata.BacklogSource{fires.Backlog(), stats.Backlog(), schedules.Backlog()}}
}

// Backlog 待回发的流程信号（走 idx_job_trigger_fire_signal）。
func (r *fireRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "job-signal", SQL: "SELECT count(*), min(create_time) FROM job_trigger_fire WHERE signal_state = 1"}
}

// Backlog 已结束、尚未通知的执行（与 ClaimTx 同一谓词，走 idx_job_execution_notify；结果未知的过了 5 分钟宽限才算）。
func (r *statsRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "job-notify", SQL: `SELECT count(*), min(finish_time) FROM job_execution
	 WHERE notify_time IS NULL AND status NOT IN (` + sqlActiveStatuses + `) AND (status <> ` + sqlStatusUnknown + ` OR finish_time < now() - interval '5 minutes')`}
}

// Backlog 到期未触发的定时作业（与 Due 同一谓词，走 idx_job_schedule_due）。
func (r *scheduleRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "job-schedule", SQL: "SELECT count(*), min(next_time) FROM job_schedule WHERE enabled AND delete_time IS NULL AND next_time <= now()"}
}
