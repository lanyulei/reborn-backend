package data

import basedata "github.com/lanyulei/reborn/backend/core/internal/data"

// Backlogs 成本管理域出队循环的积压自报：账单拉取任务（cost-sync）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(*syncRepo) Backlogs {
	return Backlogs{Sources: []basedata.BacklogSource{
		basedata.Backlog{Name: "cost-sync", SQL: SyncQueue.BacklogSQL("")},
	}}
}
