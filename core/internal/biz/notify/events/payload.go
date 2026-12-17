// Package events 定义 core 各域经 NotificationWriter 直插的通知事件：事件名常量与每种事件的载荷 struct。
//
// 载荷 struct 的 json tag 就是 notify_event.payload（jsonb）里的键，也是内置模板与用户自定义模板里
// {{ .Payload.xxx }} 引用的键：键名一经发布不可改（camelCase / snake_case 混用是历史遗留，照旧保留），
// 改了会让既有模板渲染成空。新事件先在这里定义载荷 struct 与事件名，模板只引用 struct 里有的键；
// 守护测试（template_guard_test.go）核对迁移里预置的模板引用的键都在对应 struct 里。
//
// 本包属于 notify 域（任何域都可以直接 import），只放纯数据定义，不依赖 core 其他包。
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
)

// Payload 通知事件载荷：每种事件一个 struct，经 json.Marshal 得到落库的 JSON 对象。
// NotificationWriter 只接受本接口，业务域不能再传裸 map。
type Payload interface {
	// EventName 事件名（notify_event.event_type）：小写点分，如 ticket.sla.breached。
	EventName() string
}

// Validator 载荷自检（可选）：实现了本接口的载荷在落库前由 NotificationWriter 调用，
// 失败即拒绝（调用方事务整体回滚）。
type Validator interface {
	Validate() error
}

// ErrPayloadInvalid 载荷自检失败。
var ErrPayloadInvalid = errors.New("notify event payload invalid")

// Encode 把载荷编码为落库的 JSON；nil 载荷与 Raw(name, nil) / RawJSON(name, nil) 编码为 nil（无载荷）。
func Encode(p Payload) ([]byte, error) {
	switch v := p.(type) {
	case nil:
		return nil, nil
	case rawPayload:
		if v.m == nil {
			return nil, nil
		}
		return json.Marshal(v.m)
	case rawJSONPayload:
		if len(v.raw) == 0 {
			return nil, nil
		}
		return v.raw, nil
	}
	return json.Marshal(p)
}

// ---------------------------------------------------------------------------
// 任意载荷适配器
// ---------------------------------------------------------------------------

// rawPayload 任意键值载荷（见 Raw）。
type rawPayload struct {
	name string
	m    map[string]any
}

func (p rawPayload) EventName() string { return p.name }

// rawJSONPayload 已编码的 JSON 对象载荷（见 RawJSON）。
type rawJSONPayload struct {
	name string
	raw  json.RawMessage
}

func (p rawJSONPayload) EventName() string { return p.name }

// Raw 把任意键值 map 包成载荷。只允许在「载荷本身就是任意的」入口使用：通知域自己的测试
// （NotificationWriter 的校验 / 去重用例）。业务事件一律用本包的 struct；
// TestRawAdaptersOnlyInAllowedFiles 把关调用点。
func Raw(name string, m map[string]any) Payload { return rawPayload{name: name, m: m} }

// RawJSON 把已编码的 JSON 对象原样包成载荷（不解码再编码：数字与键序不被改写）。只允许在「载荷由
// 上游生产、本地只做转发」的入口使用：容器平台数据面写进 k8s_notify_outbox 的事件由 core 的
// k8s 派发循环原样转发（内容体结构见 K8sClusterUnreachable / K8sEvent / K8sInspectionReport）。
// TestRawAdaptersOnlyInAllowedFiles 把关调用点。
func RawJSON(name string, raw json.RawMessage) Payload { return rawJSONPayload{name: name, raw: raw} }

// ---------------------------------------------------------------------------
// 目录
// ---------------------------------------------------------------------------

// Catalog 全部事件载荷的样例（每个事件名一个零值 struct；一个 struct 对应多个事件名时每个事件名
// 各一项）。供守护测试按事件名找到载荷 struct；运行期不用。
func Catalog() []Payload {
	out := []Payload{
		PermissionChange{},
		KnowledgeReviewPending{},
		KnowledgeReviewDue{},
		KnowledgeReviewResult{},
		KnowledgeReviewResult{Approved: true},
		WorkflowTaskAssigned{},
		WorkflowTaskCC{},
		WorkflowInstanceFinished{},
		WorkflowTaskRemind{},
		WorkflowServiceFailed{},
		TicketSLABreached{},
		TicketActionFailed{},
		OncallShiftRemind{},
		OncallShiftChanged{},
		OncallDailyDigest{},
		OncallIssueDetected{},
		K8sChangeSucceeded{},
		K8sChangeFailed{},
		K8sClusterUnreachable{},
		K8sClusterRecovered{},
		K8sInspectionReport{},
		K8sEvent{},
		JobExecutionFinished{},
		CicdRunFailed{},
		CicdReleasePendingApproval{},
		CicdReleaseFinished{},
		CicdBatchWaiting{},
		CicdRolloutPaused{},
		CicdTrainPendingApproval{},
		CostBudgetExceeded{},
		CostBudgetForecast{},
		CostAdvisorDigest{},
		CostAnomalyDigest{},
		CostReportDigest{},
		CmdbCIRetired{},
		CicdTrainFinished{},
		CicdForkPending{},
		CicdAutoRollback{},
		AgentRunWaiting{},
		AgentRunFailed{},
		AgentRunSucceeded{},
		&IncidentEngine{},
		ProvisionPlanPendingApproval{},
		ProvisionPermitPendingApproval{},
		ProvisionStateRestorePendingApproval{},
		ProvisionDriftPendingApproval{},
		ProvisionPlanVoided{},
		ProvisionRunFailed{},
		ProvisionStackStatus{Status: provisionStackNeedsCheck},
		ProvisionStackStatus{Status: provisionStackDrifted},
	}
	for _, name := range MonitorAlertEvents() {
		out = append(out, MonitorAlert{Event: name})
	}
	for _, name := range MonitorEngineEvents() {
		out = append(out, MonitorEngine{Event: name})
	}
	for severity := int32(1); severity <= 4; severity++ {
		for _, p := range incidentActionPayloads() {
			b := p.Base()
			b.Severity, b.Action = severity, p.NotifyAction()
			out = append(out, p)
		}
	}
	return out
}

// Lookup 按事件名找载荷（精确匹配目录；k8s.event.<原因> 这类按原因派生的事件名都对应 K8sEvent）。
// 找不到返回 nil。
func Lookup(eventName string) []Payload {
	var out []Payload
	for _, p := range Catalog() {
		if p.EventName() == eventName {
			out = append(out, p)
		}
	}
	if out == nil && strings.HasPrefix(eventName, K8sEventPrefix) {
		out = append(out, K8sEvent{})
	}
	return out
}

// EventNames 目录里全部事件名（去重、字典序）。
func EventNames() []string {
	seen := map[string]bool{}
	var names []string
	for _, p := range Catalog() {
		if name := p.EventName(); !seen[name] {
			seen[name] = true
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return names
}

// checkEventName 事件名须符合 notify 的事件类型正则（供多事件名 struct 的 Validate 复用）。
func checkEventName(name string, allowed []string) error {
	if !notifycontract.EventTypePattern.MatchString(name) {
		return fmt.Errorf("%w: event name %q", ErrPayloadInvalid, name)
	}
	for _, a := range allowed {
		if a == name {
			return nil
		}
	}
	return fmt.Errorf("%w: event name %q is not one of %v", ErrPayloadInvalid, name, allowed)
}
