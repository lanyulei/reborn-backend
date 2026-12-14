package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 变更记录（audit_event，module = cost）的对象类型与动作。码发布后不改。
const (
	auditObjectAccount = "account"
	auditObjectRule    = "alloc_rule"
	auditObjectBudget  = "budget"
	// 到期与闲置：一条条目、全局设置。
	auditObjectFinding        = "finding"
	auditObjectAdvisorSetting = "advisor_setting"
	// 账期（对象标识是 YYYY-MM）、资源成本报表（导出）。
	auditObjectPeriod       = "period"
	auditObjectResourceCost = "resource_cost"
	// 费用异常：一条条目、全局设置；定期报告的计划。
	auditObjectAnomaly        = "anomaly"
	auditObjectAnomalySetting = "anomaly_setting"
	auditObjectReportPlan     = "report_plan"

	auditCreate  = "create"
	auditUpdate  = "update"
	auditDelete  = "delete"
	auditSync    = "sync"
	auditImport  = "import"
	auditIgnore  = "ignore"
	auditRestore = "restore"
	auditLock    = "lock"
	auditUnlock  = "unlock"
	auditExport  = "export"
	auditHandle  = "handle"
	auditReopen  = "reopen"
	auditSend    = "send"
)

var auditModule = auditevent.MustModule("cost", "成本管理",
	[]auditevent.Object{
		{Type: auditObjectAccount, Name: "账单账号"},
		{Type: auditObjectRule, Name: "分摊规则"},
		{Type: auditObjectBudget, Name: "预算"},
		{Type: auditObjectFinding, Name: "到期或闲置资源"},
		{Type: auditObjectAdvisorSetting, Name: "到期与闲置设置"},
		{Type: auditObjectPeriod, Name: "账期"},
		{Type: auditObjectResourceCost, Name: "资源成本"},
		{Type: auditObjectAnomaly, Name: "费用异常"},
		{Type: auditObjectAnomalySetting, Name: "成本异常设置"},
		{Type: auditObjectReportPlan, Name: "成本报告计划"},
	},
	[]auditevent.Action{
		{Code: auditCreate, Name: "新建"},
		{Code: auditUpdate, Name: "修改"},
		{Code: auditDelete, Name: "删除"},
		{Code: auditSync, Name: "重拉账单"},
		{Code: auditImport, Name: "导入账单"},
		{Code: auditIgnore, Name: "忽略"},
		{Code: auditRestore, Name: "取消忽略"},
		{Code: auditLock, Name: "锁定"},
		{Code: auditUnlock, Name: "解锁"},
		{Code: auditExport, Name: "导出"},
		{Code: auditHandle, Name: "标记已处理"},
		{Code: auditReopen, Name: "重新打开"},
		{Code: auditSend, Name: "立即发送"},
	})

// AuditModule 成本管理的变更记录模块声明（组合根据此登记进审计中心）。
func AuditModule() auditevent.Module { return auditModule }

// recordChange 业务写入提交之后旁路记一条变更（仓储自己开事务，用例层拿不到事务句柄）；before / after 相同不记。
// 密钥不进快照：是否更换密钥由调用方以布尔值给出。
func recordChange(ctx context.Context, txs txrun.Manager, objectType, id, name, action string, before, after map[string]any) {
	var detail any
	if before != nil || after != nil {
		d, changed := auditevent.Diff(before, after)
		if !changed {
			return
		}
		detail = d
	}
	auditModule.RecordDetached(ctx, txs, auditevent.Entry{ObjectType: objectType, ObjectID: id, ObjectName: name, Action: action, Detail: detail})
}

// auditEntry 没有前后快照的变更（重拉、导入）：detail 直接给出。
func auditEntry(objectType, id, name, action string, detail map[string]any) auditevent.Entry {
	return auditevent.Entry{ObjectType: objectType, ObjectID: id, ObjectName: name, Action: action, Detail: detail}
}
