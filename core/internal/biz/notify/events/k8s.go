package events

import (
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"
)

// ---------------------------------------------------------------------------
// k8s 域（biz_id=default）
// ---------------------------------------------------------------------------

// 事件名沿用 kit/k8scontract（数据面写 k8s_notify_outbox 时也用它们）。
const (
	// K8sChangeSucceededEvent 变更单执行成功（通知发起人）。
	K8sChangeSucceededEvent = kc.NotifyChangeSucceeded
	// K8sChangeFailedEvent 变更单执行失败 / 过期作废（通知发起人）。
	K8sChangeFailedEvent = kc.NotifyChangeFailed
	// K8sClusterUnreachableEvent 集群不可达（数据面写发件箱，core 转发）。
	K8sClusterUnreachableEvent = kc.NotifyClusterUnreachable
	// K8sClusterRecoveredEvent 集群恢复（数据面写发件箱，core 转发）。
	K8sClusterRecoveredEvent = kc.NotifyClusterRecovered
	// K8sInspectionReportEvent 巡检报告（数据面写发件箱，core 转发）。
	K8sInspectionReportEvent = kc.NotifyInspectionReport
	// K8sEventPrefix 集群事件通知的事件名前缀：k8s.event.<原因小写>（K8sEventName）。
	K8sEventPrefix = kc.NotifyEventPrefix
)

// K8sEventName 某个事件原因对应的事件名（k8s.event.<原因小写>，非法字符替换为连字符）。
func K8sEventName(reason string) string { return kc.EventNotifyType(reason) }

// K8sChange 变更单结果通知的公共内容体。
type K8sChange struct {
	// Title 通知标题（变更已执行 / 变更未执行：摘要，≤200 字符）。
	Title string `json:"title"`
	// ChangeID 变更单 ID。
	ChangeID string `json:"change_id"`
	// ClusterID / ClusterName 目标集群。
	ClusterID   string `json:"cluster_id"`
	ClusterName string `json:"cluster_name"`
	// Namespace 目标命名空间（集群级资源为空）。
	Namespace string `json:"namespace"`
	// Target 目标对象（<Kind> <name>）。
	Target string `json:"target"`
	// Summary 变更摘要。
	Summary string `json:"summary"`
	// StatusText 结果中文说明（已执行成功 / 执行失败 / 已批准但超过有效期未能执行，已作废）。
	StatusText string `json:"status_text"`
	// Message 执行结果说明（失败原因等）。
	Message string `json:"message"`
	// TicketID / TicketNumber 关联工单（直接执行的变更为空）。
	TicketID     string `json:"ticket_id"`
	TicketNumber string `json:"ticket_number"`
	// ChangeURL 变更单页面地址。
	ChangeURL string `json:"change_url"`
	// Time 通知时间文本（2006-01-02 15:04:05）。
	Time string `json:"time"`
}

// K8sChangeSucceeded k8s.change.succeeded 的载荷。
type K8sChangeSucceeded struct{ K8sChange }

func (K8sChangeSucceeded) EventName() string { return K8sChangeSucceededEvent }

// K8sChangeFailed k8s.change.failed 的载荷。
type K8sChangeFailed struct{ K8sChange }

func (K8sChangeFailed) EventName() string { return K8sChangeFailedEvent }

// K8sClusterUnreachable k8s.cluster.unreachable 的载荷（数据面 kit/k8scontract.ClusterNotifyPayload）。
type K8sClusterUnreachable struct{ kc.ClusterNotifyPayload }

func (K8sClusterUnreachable) EventName() string { return K8sClusterUnreachableEvent }

// K8sClusterRecovered k8s.cluster.recovered 的载荷（数据面 kit/k8scontract.ClusterNotifyPayload）。
type K8sClusterRecovered struct{ kc.ClusterNotifyPayload }

func (K8sClusterRecovered) EventName() string { return K8sClusterRecoveredEvent }

// K8sInspectionReport k8s.inspection.report 的载荷（数据面 kit/k8scontract.InspectionNotifyPayload）。
type K8sInspectionReport struct{ kc.InspectionNotifyPayload }

func (K8sInspectionReport) EventName() string { return K8sInspectionReportEvent }

// K8sEvent k8s.event.<原因> 的载荷（数据面 kit/k8scontract.EventNotifyPayload）；事件名由 Reason 推出。
type K8sEvent struct{ kc.EventNotifyPayload }

func (p K8sEvent) EventName() string { return K8sEventName(p.Reason) }
