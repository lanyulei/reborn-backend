package data

import (
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// Backlogs 资源编排域各出队循环的积压自报（队列名与 internal/worker 里的循环名一致）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 五个队列：
//   - provision-settle：已结束、未落账的运行（部分索引 idx_provision_run_unsettled）；
//   - provision-launch：已批准、冷静期已过的计划（idx_provision_plan_ready）——全局或云账号暂停期间它会积着，属预期；
//   - provision-expire：已过期而尚未处理的计划与销毁许可（idx_provision_plan_open / idx_provision_destroy_permit_open）。
func NewBacklogs() Backlogs {
	return Backlogs{Sources: []basedata.BacklogSource{
		basedata.Backlog{Name: "provision-settle", SQL: `SELECT count(*), min(finish_time) FROM provision_run
			WHERE settle_time IS NULL AND status IN ` + finishedStatuses},
		basedata.Backlog{Name: "provision-launch", SQL: `SELECT count(*), min(COALESCE(execute_after, update_time)) FROM provision_plan
			WHERE status = '` + pc.PlanApproved + `' AND (execute_after IS NULL OR execute_after <= now())`},
		basedata.Backlog{Name: "provision-expire", SQL: `SELECT sum(n)::bigint, min(oldest) FROM (
			SELECT count(*) AS n, min(expire_time) AS oldest FROM provision_plan
			 WHERE status IN ('` + pc.PlanPending + `', '` + pc.PlanApproved + `') AND expire_time <= now()
			UNION ALL
			SELECT count(*), min(expire_time) FROM provision_destroy_permit
			 WHERE status IN ('` + pc.PermitPending + `', '` + pc.PermitApproved + `') AND expire_time <= now()) q`},
		// provision-check：事件请求了核对、此刻提交得了（没有在途运行）而尚未提交的栈。定时到期的不算积压——
		// 那是按周期自然产生的，受「系统发起的排队运行数」上限节流。
		basedata.Backlog{Name: "provision-check", SQL: `SELECT count(*), min(check_request_time) FROM provision_stack s
			WHERE s.check_request_time IS NOT NULL AND s.delete_time IS NULL AND s.active_run_id IS NULL
			  AND s.status IN ` + checkDueStatuses},
		// provision-audit：已入库、尚未下结论的云操作审计事件（部分索引 idx_provision_audit_event_pending）。
		// 平台身份的创建事件要等宽限期（缺省 30 分钟）过了才处理，所以「最早一条的时间」会有这么长的底噪。
		basedata.Backlog{Name: "provision-audit", SQL: `SELECT count(*), min(create_time) FROM provision_audit_event
			WHERE verdict = '` + pc.AuditPending + `'`},
		// provision-inventory：资源清单待写进推送型采集源的云账号（部分索引 idx_provision_account_inventory_dirty）。
		// 关掉登记兜底（provision.inventory_fallback_off）后标记不再产生。孤儿扫描按周期轮转，不是队列，不计积压。
		basedata.Backlog{Name: "provision-inventory", SQL: `SELECT count(*), min(inventory_dirty_time) FROM provision_account
			WHERE inventory_dirty_time IS NOT NULL AND delete_time IS NULL AND cmdb_source_id IS NULL`},
	}}
}
