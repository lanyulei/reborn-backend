package data

import (
	"fmt"

	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
)

// Backlogs 容器平台域出队循环的积压自报：「申请权限」变更单的执行队列（k8s-change）。
type Backlogs struct {
	Sources []basedata.BacklogSource
}

// NewBacklogs 收集本域的积压自报（组合根 internal/data/backlogs 汇总）。
func NewBacklogs(changes *changeRepo) Backlogs {
	return Backlogs{Sources: []basedata.BacklogSource{changes.Backlog()}}
}

// Backlog 待执行的权限申请：已批准、或执行中但租约已到期（与 Claim 同一谓词，走 idx_k8s_change_permission_due）。
func (r *changeRepo) Backlog() basedata.BacklogSource {
	return basedata.Backlog{Name: "k8s-change", SQL: fmt.Sprintf(
		"SELECT count(*), min(approve_time) FROM k8s_change WHERE kind = %d AND expire_time > now() AND (status = %d OR (status = %d AND lease_until <= now()))",
		kc.ChangeKindPermission, kc.ChangeApproved, kc.ChangeExecuting)}
}
