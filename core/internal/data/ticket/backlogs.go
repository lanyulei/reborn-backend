package data

import basedata "github.com/lanyulei/reborn/backend/core/internal/data"

// slaBacklogSQL ticket-sla 的待处理：进行中的工单里已超时（响应 / 解决）且对应的通知位还没置上的；等待起点为
// 超时时刻。暂缓重试中的（sla_next_time 在将来）也算待处理——它们还没通知出去。
const slaBacklogSQL = `SELECT count(*), min(LEAST(
	   CASE WHEN response_time IS NULL AND response_due IS NOT NULL AND response_due <= now() AND (sla_notified & 1) = 0 THEN response_due END,
	   CASE WHEN resolve_due IS NOT NULL AND resolve_due <= now() AND (sla_notified & 2) = 0 THEN resolve_due END))
	 FROM ticket_order WHERE status = 1
	   AND ((response_time IS NULL AND response_due IS NOT NULL AND response_due <= now() AND (sla_notified & 1) = 0)
	     OR (resolve_due IS NOT NULL AND resolve_due <= now() AND (sla_notified & 2) = 0))`

// Backlogs 工单域出队循环的积压自报：自动动作（ticket-action）与 SLA 巡检（ticket-sla）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(tickets *ticketRepo) Backlogs {
	return Backlogs{Sources: tickets.Backlogs()}
}

// Backlogs 工单表与动作表的积压自报。
func (r *ticketRepo) Backlogs() []basedata.BacklogSource {
	return []basedata.BacklogSource{
		basedata.Backlog{Name: "ticket-action", SQL: actionQueue.BacklogSQL("")},
		basedata.Backlog{Name: "ticket-sla", SQL: slaBacklogSQL},
	}
}
