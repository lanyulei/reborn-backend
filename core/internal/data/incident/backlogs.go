package data

import basedata "github.com/lanyulei/reborn/backend/core/internal/data"

// Backlogs 故障域出队循环的积压自报：故障动作（incident-action）与 Webhook 出站（incident-webhook）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(actions *actionRepo, outbox *outboxRepo) Backlogs {
	return Backlogs{Sources: []basedata.BacklogSource{actions.Backlog(), outbox.Backlog()}}
}

// Backlog 故障动作表的积压自报。
func (r *actionRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "incident-action", SQL: actionQueue.BacklogSQL("")}
}

// Backlog Webhook 出站表的积压自报。
func (r *outboxRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "incident-webhook", SQL: outboxQueue.BacklogSQL("")}
}
