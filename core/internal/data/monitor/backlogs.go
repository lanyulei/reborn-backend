package data

import (
	"fmt"

	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// Backlogs 监控域出队循环的积压自报：动作两条车道（monitor-action / monitor-action-ai）、通知发件箱（monitor-notify）、
// 引擎自监控事件（monitor-engine-notify）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(actions *actionRepo, outbox *outboxRepo, events *engineEventRepo) Backlogs {
	return Backlogs{Sources: append(actions.Backlogs(), outbox.Backlog(), events.Backlog())}
}

// Backlogs 动作表按车道各报一个队列（与 ActionUsecase.Run / RunSlow 的领取条件一致）。
func (r *actionRepo) Backlogs() []basedata.BacklogSource {
	return []basedata.BacklogSource{
		basedata.Backlog{Name: "monitor-action", SQL: actionQueue.BacklogSQL(fmt.Sprintf("p.kind <> %d", mc.ActionAISummary))},
		basedata.Backlog{Name: "monitor-action-ai", SQL: actionQueue.BacklogSQL(fmt.Sprintf("p.kind = %d", mc.ActionAISummary))},
	}
}

// Backlog 通知发件箱的积压自报。
func (r *outboxRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "monitor-notify", SQL: fmt.Sprintf("SELECT count(*), min(create_time) FROM monitor_notify_outbox WHERE status = %d", mc.OutboxPending)}
}

// Backlog 引擎自监控事件表的积压自报。
func (r *engineEventRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "monitor-engine-notify", SQL: fmt.Sprintf("SELECT count(*), min(create_time) FROM monitor_engine_event WHERE status = %d", mc.OutboxPending)}
}
