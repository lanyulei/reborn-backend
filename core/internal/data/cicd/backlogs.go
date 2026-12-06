package data

import basedata "github.com/lanyulei/reborn/backend/core/internal/data"

// Backlogs 持续交付域出队循环的积压自报：平台作业（cicd-platform）、结束处理（cicd-notify）、暂缓准入（cicd-admit）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(*platformJobRepo, *runRepo) Backlogs {
	return Backlogs{Sources: []basedata.BacklogSource{
		basedata.Backlog{Name: "cicd-platform", SQL: "SELECT count(*), min(create_time) FROM cicd_run_job WHERE kind = 2 AND status IN (2, 4) AND next_time <= now()"},
		basedata.Backlog{Name: "cicd-notify", SQL: "SELECT count(*), min(finish_time) FROM cicd_run WHERE notify_time IS NULL AND status >= 4"},
		basedata.Backlog{Name: "cicd-admit", SQL: "SELECT count(*), min(create_time) FROM cicd_run WHERE held AND status IN (1, 2, 3)"},
	}}
}
