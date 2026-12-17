// Package opcode 是接口操作的注册表：从全部 API 的 proto 描述符读出每个 rpc 的稳定权限码（方法选项
// `system.v1.perm`）、免登录 / 自助标记（`anonymous` / `self_service`）与展示名，供授权中间件、授权存储、
// 权限枚举与助手工具目录使用。它是「proto full method → 权限码」的唯一事实源：
//
//   - 权限码与 rpc 名字解耦：rpc 改名不影响已授权数据，改 perm 等于新建权限；
//   - 进程启动（包 init）即核对：每个 rpc 都有 perm、perm 全局唯一，否则 panic——拼错与重复在测试期就暴露；
//   - 只依赖生成的 api 包与 protobuf 反射，biz / service / server 都可以 import。
//
// 两个不是 proto rpc 的入口（容器平台 Web 终端的 WebSocket、作业开放触发）在这里以常量登记为匿名操作。
package opcode

import (
	"cmp"
	"fmt"
	"slices"
	"sync"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	assistantv1 "github.com/lanyulei/reborn/backend/core/api/assistant/v1"
	auditv1 "github.com/lanyulei/reborn/backend/core/api/audit/v1"
	cicdv1 "github.com/lanyulei/reborn/backend/core/api/cicd/v1"
	cmdbv1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"
	costv1 "github.com/lanyulei/reborn/backend/core/api/cost/v1"
	filev1 "github.com/lanyulei/reborn/backend/core/api/file/v1"
	incidentv1 "github.com/lanyulei/reborn/backend/core/api/incident/v1"
	jobv1 "github.com/lanyulei/reborn/backend/core/api/job/v1"
	k8sv1 "github.com/lanyulei/reborn/backend/core/api/k8s/v1"
	knowledgev1 "github.com/lanyulei/reborn/backend/core/api/knowledge/v1"
	monitorv1 "github.com/lanyulei/reborn/backend/core/api/monitor/v1"
	notifyv1 "github.com/lanyulei/reborn/backend/core/api/notify/v1"
	oncallv1 "github.com/lanyulei/reborn/backend/core/api/oncall/v1"
	pluginv1 "github.com/lanyulei/reborn/backend/core/api/plugin/v1"
	provisionv1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	v1 "github.com/lanyulei/reborn/backend/core/api/system/v1"
	telemetryv1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	ticketv1 "github.com/lanyulei/reborn/backend/core/api/ticket/v1"
	workflowv1 "github.com/lanyulei/reborn/backend/core/api/workflow/v1"

	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// 不是 proto rpc 的两个入口在中间件链里的操作名（原生路由自己 SetOperation）。
const (
	// K8sExecConnect 容器平台 Web 终端 WebSocket 入口（GET /api/v1/k8s/exec）：浏览器的 WebSocket 不能带
	// Authorization 头，凭一次性票据认证（库内只存哈希，30 秒有效，核销即删），校验在用例层；签发票据的接口不免检。
	K8sExecConnect = "/k8s.v1.K8sExecService/Connect"
	// JobOpenFire 作业中心开放触发接口（POST /api/v1/open/job/trigger/{id}）：认证要对原始请求体验签，所以走原生
	// 路由；凭触发器的调用令牌或流程 Webhook 签名认证，校验在用例层；触发器的管理接口不免检。
	JobOpenFire = "/job.v1.JobOpenService/FireTrigger"
	// CicdWebhook 持续交付的代码平台 webhook 入口（POST /api/v1/open/cicd/webhook/{source_id}）：按来源密钥对原始请求体
	// 验签，所以走原生路由；代码源的管理接口不免检。
	CicdWebhook = "/cicd.v1.CicdOpenService/Webhook"
	// CicdOpenRun 持续交付的 API 触发入口（POST /api/v1/open/cicd/pipeline/{id}/run）：凭流水线的调用令牌认证，校验在用例层。
	CicdOpenRun = "/cicd.v1.CicdOpenService/RunPipeline"
	// CicdBadge 流水线状态徽章（GET /api/v1/cicd/pipeline/{id}/badge.svg?t=<令牌>）：匿名只读，凭地址里的不可猜测令牌，
	// 流水线显式开放后才有令牌；返回 SVG 图片，无任何写操作。
	CicdBadge = "/cicd.v1.CicdOpenService/Badge"
	// CicdDebugConnect 持续交付调试终端的 WebSocket 入口（GET /api/v1/cicd/debug?ticket=）：与 K8sExecConnect 同理，
	// 凭 OpenCicdDebugSession 签发的一次性票据认证（30 秒有效、核销即废），签发接口本身不免检。
	CicdDebugConnect = "/cicd.v1.CicdDebugService/Connect"
)

// Files 参与接口授权的全部 proto 文件描述符（编译期引用，不走 protoregistry 字符串查找）。新加一个 api 文件
// 必须追加在这里，否则它的 rpc 既不可授权也不会出现在权限枚举里（TestRegistryCoversAllServices 会把关）。
var Files = []protoreflect.FileDescriptor{
	v1.File_system_v1_user_proto,
	v1.File_system_v1_role_proto,
	v1.File_system_v1_dept_proto,
	v1.File_system_v1_auth_proto,
	v1.File_system_v1_system_config_proto,
	v1.File_system_v1_login_log_proto,
	v1.File_system_v1_identity_proto,
	v1.File_system_v1_mfa_proto,
	v1.File_system_v1_operation_log_proto,
	v1.File_system_v1_status_proto,
	auditv1.File_audit_v1_event_proto,
	notifyv1.File_notify_v1_channel_proto,
	notifyv1.File_notify_v1_template_proto,
	notifyv1.File_notify_v1_route_proto,
	notifyv1.File_notify_v1_silence_proto,
	notifyv1.File_notify_v1_subscription_proto,
	notifyv1.File_notify_v1_producer_proto,
	notifyv1.File_notify_v1_event_proto,
	notifyv1.File_notify_v1_dispatch_proto,
	notifyv1.File_notify_v1_delivery_log_proto,
	notifyv1.File_notify_v1_dead_letter_proto,
	assistantv1.File_assistant_v1_assistant_proto,
	agentv1.File_agent_v1_skill_proto,
	agentv1.File_agent_v1_mcp_proto,
	agentv1.File_agent_v1_agent_proto,
	agentv1.File_agent_v1_memory_proto,
	agentv1.File_agent_v1_insight_proto,
	cmdbv1.File_cmdb_v1_model_proto,
	cmdbv1.File_cmdb_v1_ci_proto,
	cmdbv1.File_cmdb_v1_relation_proto,
	cmdbv1.File_cmdb_v1_sync_proto,
	cmdbv1.File_cmdb_v1_insight_proto,
	oncallv1.File_oncall_v1_group_proto,
	oncallv1.File_oncall_v1_schedule_proto,
	oncallv1.File_oncall_v1_share_proto,
	filev1.File_file_v1_file_proto,
	workflowv1.File_workflow_v1_definition_proto,
	workflowv1.File_workflow_v1_runtime_proto,
	workflowv1.File_workflow_v1_config_proto,
	workflowv1.File_workflow_v1_open_proto,
	ticketv1.File_ticket_v1_ticket_proto,
	monitorv1.File_monitor_v1_datasource_proto,
	monitorv1.File_monitor_v1_rule_group_proto,
	monitorv1.File_monitor_v1_rule_proto,
	monitorv1.File_monitor_v1_alert_proto,
	monitorv1.File_monitor_v1_mute_proto,
	monitorv1.File_monitor_v1_subscription_proto,
	monitorv1.File_monitor_v1_escalation_proto,
	monitorv1.File_monitor_v1_inhibit_proto,
	monitorv1.File_monitor_v1_record_rule_proto,
	monitorv1.File_monitor_v1_alert_view_proto,
	monitorv1.File_monitor_v1_stats_proto,
	monitorv1.File_monitor_v1_engine_proto,
	jobv1.File_job_v1_credential_proto,
	jobv1.File_job_v1_project_proto,
	jobv1.File_job_v1_template_proto,
	jobv1.File_job_v1_execution_proto,
	jobv1.File_job_v1_runner_proto,
	jobv1.File_job_v1_script_proto,
	jobv1.File_job_v1_policy_proto,
	jobv1.File_job_v1_schedule_proto,
	jobv1.File_job_v1_trigger_proto,
	k8sv1.File_k8s_v1_cluster_proto,
	k8sv1.File_k8s_v1_scope_proto,
	k8sv1.File_k8s_v1_audit_proto,
	k8sv1.File_k8s_v1_resource_proto,
	k8sv1.File_k8s_v1_workload_proto,
	k8sv1.File_k8s_v1_insight_proto,
	k8sv1.File_k8s_v1_helm_proto,
	k8sv1.File_k8s_v1_governance_proto,
	k8sv1.File_k8s_v1_change_proto,
	knowledgev1.File_knowledge_v1_knowledge_proto,
	incidentv1.File_incident_v1_incident_proto,
	incidentv1.File_incident_v1_config_proto,
	incidentv1.File_incident_v1_proposal_proto,
	incidentv1.File_incident_v1_update_proto,
	incidentv1.File_incident_v1_postmortem_proto,
	incidentv1.File_incident_v1_stats_proto,
	incidentv1.File_incident_v1_open_proto,
	pluginv1.File_plugin_v1_bundle_proto,
	cicdv1.File_cicd_v1_project_proto,
	cicdv1.File_cicd_v1_integration_proto,
	cicdv1.File_cicd_v1_runner_proto,
	cicdv1.File_cicd_v1_application_proto,
	cicdv1.File_cicd_v1_pipeline_proto,
	cicdv1.File_cicd_v1_run_proto,
	cicdv1.File_cicd_v1_release_proto,
	cicdv1.File_cicd_v1_train_proto,
	cicdv1.File_cicd_v1_stats_proto,
	cicdv1.File_cicd_v1_dora_proto,
	cicdv1.File_cicd_v1_provenance_proto,
	cicdv1.File_cicd_v1_policy_proto,
	cicdv1.File_cicd_v1_template_proto,
	cicdv1.File_cicd_v1_drift_proto,
	cicdv1.File_cicd_v1_assist_proto,
	cicdv1.File_cicd_v1_debug_proto,
	telemetryv1.File_telemetry_v1_datasource_proto,
	telemetryv1.File_telemetry_v1_log_proto,
	telemetryv1.File_telemetry_v1_trace_proto,
	telemetryv1.File_telemetry_v1_scope_proto,
	telemetryv1.File_telemetry_v1_link_proto,
	telemetryv1.File_telemetry_v1_mask_proto,
	telemetryv1.File_telemetry_v1_saved_query_proto,
	telemetryv1.File_telemetry_v1_audit_proto,
	telemetryv1.File_telemetry_v1_setting_proto,
	telemetryv1.File_telemetry_v1_collect_proto,
	costv1.File_cost_v1_account_proto,
	costv1.File_cost_v1_report_proto,
	costv1.File_cost_v1_allocation_proto,
	costv1.File_cost_v1_budget_proto,
	costv1.File_cost_v1_advisor_proto,
	costv1.File_cost_v1_anomaly_proto,
	costv1.File_cost_v1_digest_proto,
	provisionv1.File_provision_v1_account_proto,
	provisionv1.File_provision_v1_runner_proto,
	provisionv1.File_provision_v1_template_proto,
	provisionv1.File_provision_v1_stack_proto,
	provisionv1.File_provision_v1_run_proto,
	provisionv1.File_provision_v1_plan_proto,
	provisionv1.File_provision_v1_control_proto,
	provisionv1.File_provision_v1_drift_proto,
}

// Entry 一个接口操作。
type Entry struct {
	// Name proto full method（/package.Service/Method），中间件链里的 operation。
	Name string
	// Code 稳定权限码（方法选项 perm）。
	Code string
	// Title 中文显示名（方法选项 title）。
	Title string
	// Anonymous 免登录；SelfService 需登录但免接口授权。两者都不可授权。
	Anonymous   bool
	SelfService bool
	// Method 方法描述符（读其它方法选项、HTTP 绑定、入参出参用）；非 proto 的入口为 nil。
	Method protoreflect.MethodDescriptor
}

// Authorizable 是否进入可授权操作的集合（既不免登录也不是自助接口）。
func (e Entry) Authorizable() bool { return !e.Anonymous && !e.SelfService }

// AuthzExempt 是否免接口授权（匿名或自助）。
func (e Entry) AuthzExempt() bool { return e.Anonymous || e.SelfService }

type registry struct {
	byName  map[string]Entry
	byCode  map[string]Entry
	ordered []Entry
}

var reg = sync.OnceValue(build)

func build() *registry {
	r := &registry{byName: map[string]Entry{}, byCode: map[string]Entry{}}
	add := func(e Entry) {
		if _, dup := r.byName[e.Name]; dup {
			panic(fmt.Sprintf("opcode: operation %s registered twice", e.Name))
		}
		if e.Code != "" {
			if prev, dup := r.byCode[e.Code]; dup {
				panic(fmt.Sprintf("opcode: perm %q is used by both %s and %s", e.Code, prev.Name, e.Name))
			}
			r.byCode[e.Code] = e
		}
		r.byName[e.Name] = e
		r.ordered = append(r.ordered, e)
	}
	for _, fd := range Files {
		services := fd.Services()
		for i := range services.Len() {
			svc := services.Get(i)
			methods := svc.Methods()
			for j := range methods.Len() {
				m := methods.Get(j)
				name := fmt.Sprintf("/%s/%s", svc.FullName(), m.Name())
				e := Entry{
					Name:        name,
					Code:        stringOption(m, v1.E_Perm),
					Title:       stringOption(m, v1.E_Title),
					Anonymous:   Flag(m, v1.E_Anonymous),
					SelfService: Flag(m, v1.E_SelfService),
					Method:      m,
				}
				if e.Code == "" {
					panic(fmt.Sprintf("opcode: rpc %s has no (system.v1.perm) option", name))
				}
				add(e)
			}
		}
	}
	add(Entry{Name: K8sExecConnect, Anonymous: true})
	add(Entry{Name: JobOpenFire, Anonymous: true})
	add(Entry{Name: CicdWebhook, Anonymous: true})
	add(Entry{Name: CicdOpenRun, Anonymous: true})
	add(Entry{Name: CicdBadge, Anonymous: true})
	add(Entry{Name: CicdDebugConnect, Anonymous: true})
	slices.SortFunc(r.ordered, func(a, b Entry) int { return cmp.Compare(a.Name, b.Name) })
	return r
}

// Lookup 按 proto full method 查操作。
func Lookup(name string) (Entry, bool) {
	e, ok := reg().byName[name]
	return e, ok
}

// ByCode 按权限码查操作。
func ByCode(code string) (Entry, bool) {
	e, ok := reg().byCode[code]
	return e, ok
}

// Code 操作的权限码。未登记的名字返回 ("", false)。
func Code(name string) (string, bool) {
	e, ok := reg().byName[name]
	if !ok || e.Code == "" {
		return "", false
	}
	return e.Code, true
}

// All 全部操作（含免检的），按 Name 字典序。
func All() []Entry { return slices.Clone(reg().ordered) }

// Authorizable 全部可授权操作，按 Name 字典序。
func Authorizable() []Entry {
	all := reg().ordered
	out := make([]Entry, 0, len(all))
	for _, e := range all {
		if e.Authorizable() {
			out = append(out, e)
		}
	}
	return out
}

// IsAnonymous 操作是否免登录。
func IsAnonymous(name string) bool {
	e, ok := reg().byName[name]
	return ok && e.Anonymous
}

// IsAuthzExempt 操作是否免接口授权（匿名或自助）。
func IsAuthzExempt(name string) bool {
	e, ok := reg().byName[name]
	return ok && e.AuthzExempt()
}

// Flag 读方法描述符上的布尔选项；未标注返回 false。
func Flag(m protoreflect.MethodDescriptor, ext protoreflect.ExtensionType) bool {
	if m == nil {
		return false
	}
	opts := m.Options()
	if opts == nil || !proto.HasExtension(opts, ext) {
		return false
	}
	v, _ := proto.GetExtension(opts, ext).(bool)
	return v
}

// HTTPRoute 读 rpc 的 google.api.http 注解，返回 (HTTP 方法, 接口地址)；多重绑定只取主绑定；没有注解返回空串。
func HTTPRoute(m protoreflect.MethodDescriptor) (method, path string) {
	if m == nil {
		return "", ""
	}
	opts := m.Options()
	if opts == nil || !proto.HasExtension(opts, annotations.E_Http) {
		return "", ""
	}
	rule, ok := proto.GetExtension(opts, annotations.E_Http).(*annotations.HttpRule)
	if !ok || rule == nil {
		return "", ""
	}
	switch pattern := rule.Pattern.(type) {
	case *annotations.HttpRule_Get:
		return "GET", pattern.Get
	case *annotations.HttpRule_Put:
		return "PUT", pattern.Put
	case *annotations.HttpRule_Post:
		return "POST", pattern.Post
	case *annotations.HttpRule_Delete:
		return "DELETE", pattern.Delete
	case *annotations.HttpRule_Patch:
		return "PATCH", pattern.Patch
	case *annotations.HttpRule_Custom:
		return pattern.Custom.GetKind(), pattern.Custom.GetPath()
	default:
		return "", ""
	}
}

func stringOption(m protoreflect.MethodDescriptor, ext protoreflect.ExtensionType) string {
	opts := m.Options()
	if opts == nil || !proto.HasExtension(opts, ext) {
		return ""
	}
	v, _ := proto.GetExtension(opts, ext).(string)
	return v
}
