package biz

import (
	"context"

	incidentv1 "github.com/lanyulei/reborn/backend/core/api/incident/v1"
	jobv1 "github.com/lanyulei/reborn/backend/core/api/job/v1"
	k8sv1 "github.com/lanyulei/reborn/backend/core/api/k8s/v1"
	monitorv1 "github.com/lanyulei/reborn/backend/core/api/monitor/v1"
	oncallv1 "github.com/lanyulei/reborn/backend/core/api/oncall/v1"
	ticketv1 "github.com/lanyulei/reborn/backend/core/api/ticket/v1"
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizknowledge "github.com/lanyulei/reborn/backend/core/internal/biz/knowledge"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"

	"github.com/google/wire"
)

// system 域对其它域的端口：接口权限判定（PermissionGate）、启用角色（RoleSource）、超管判定、角色目录。
// 各域的权限窄接口方法名不同（CanViewAll / CanBypass / ……），这里每个只是一行转发到 AuthzUsecase.Gate 构造
// 的判定器——操作码换算一次，判定与授权中间件同一口径（超管恒为 true，非可用用户恒为 false）。

// SystemPortSet system 端口的 providers：接口权限判定器与角色目录各构造一次，按字段拆给各域的窄接口。
var SystemPortSet = wire.NewSet(
	NewPermissionGates, wire.FieldsOf(new(PermissionGates), "TicketSupervisor", "TicketCatalog", "Monitor", "K8s", "Job", "Incident"),
	NewRoleDirectories, wire.FieldsOf(new(RoleDirectories), "Monitor", "Knowledge"),
)

// PermissionGates 各域的接口权限判定器（每个都是 AuthzUsecase.Gate 的一行转发）。
type PermissionGates struct {
	TicketSupervisor bizticket.Supervisor
	TicketCatalog    bizticket.CatalogManager
	Monitor          bizmonitor.Permissions
	K8s              bizk8s.BypassChecker
	Job              bizjob.RunPermission
	Incident         bizincident.Permissions
}

// NewPermissionGates 一次构造各域的接口权限判定器。
func NewPermissionGates(authz *bizsystem.AuthzUsecase) PermissionGates {
	tickets := ticketGates{
		viewAll:       authz.Gate(ticketv1.OperationTicketServiceListTickets),
		manageCatalog: authz.Gate(ticketv1.OperationTicketCatalogServiceListManagedCatalog),
	}
	monitor := monitorGates{
		readAlerts:      authz.Gate(monitorv1.OperationMonitorAlertServiceListAlerts),
		editDatasource:  authz.Gate(monitorv1.OperationMonitorDatasourceServiceUpdateDatasource),
		oncallCalendars: authz.Gate(oncallv1.OperationOncallScheduleServiceListShifts),
	}
	return PermissionGates{
		TicketSupervisor: tickets, TicketCatalog: tickets, Monitor: monitor,
		K8s: k8sGates{
			bypass: authz.Gate(k8sv1.OperationK8SChangeServiceCheckChangeBypass),
			debug:  authz.Gate(k8sv1.OperationK8SGovernanceServiceCheckDebugContainer),
		},
		Job: jobGates{
			run:     authz.Gate(jobv1.OperationJobExecutionServiceSubmitJobExecution),
			viewAll: authz.Gate(jobv1.OperationJobExecutionServiceListJobExecutions),
			roles:   authz.EnabledRoleIDs,
		},
		Incident: incidentGates{read: authz.Gate(incidentv1.OperationIncidentServiceGetIncident)},
	}
}

// ticketGates 工单域：能否查看全部工单（管理视图）、能否读完整服务目录（含已停用的模板）。
type ticketGates struct{ viewAll, manageCatalog bizsystem.PermissionGate }

func (g ticketGates) CanViewAll(ctx context.Context, userID string) (bool, error) {
	return g.viewAll(ctx, userID)
}

func (g ticketGates) CanManageCatalog(ctx context.Context, userID string) (bool, error) {
	return g.manageCatalog(ctx, userID)
}

// monitorGates 监控域：查询告警事件（告警详情免接口授权——通知收件人要能打开，非收件人能否查看由它与数据范围
// 共同决定）、编辑监控数据源、查看值班日历。
type monitorGates struct{ readAlerts, editDatasource, oncallCalendars bizsystem.PermissionGate }

func (g monitorGates) CanReadAlerts(ctx context.Context, userID string) (bool, error) {
	return g.readAlerts(ctx, userID)
}

func (g monitorGates) CanEditDatasource(ctx context.Context, userID string) (bool, error) {
	return g.editDatasource(ctx, userID)
}

func (g monitorGates) CanViewOncallCalendar(ctx context.Context, userID string) (bool, error) {
	return g.oncallCalendars(ctx, userID)
}

// k8sGates 容器平台：免审批执行变更（紧急变更）、调试容器。
type k8sGates struct{ bypass, debug bizsystem.PermissionGate }

func (g k8sGates) CanBypass(ctx context.Context, userID string) (bool, error) {
	return g.bypass(ctx, userID)
}

func (g k8sGates) CanDebug(ctx context.Context, userID string) (bool, error) {
	return g.debug(ctx, userID)
}

// jobGates 作业中心：按模板提交执行、查看全部执行记录；roles 取用户的超管标记与启用角色（凭据使用范围的判定）。
type jobGates struct {
	run, viewAll bizsystem.PermissionGate
	roles        func(ctx context.Context, userID string) (bool, []string, error)
}

func (g jobGates) CanRun(ctx context.Context, userID string) (bool, error) { return g.run(ctx, userID) }

func (g jobGates) CanViewAll(ctx context.Context, userID string) (bool, error) {
	return g.viewAll(ctx, userID)
}

func (g jobGates) Roles(ctx context.Context, userID string) (bool, []string, error) {
	return g.roles(ctx, userID)
}

// incidentGates 故障域：查询故障详情（附件访问与免接口授权的「按告警查故障」用）。
type incidentGates struct{ read bizsystem.PermissionGate }

func (g incidentGates) CanReadIncidents(ctx context.Context, userID string) (bool, error) {
	return g.read(ctx, userID)
}

// permissionViewer 以一项接口权限回答流程实例的业务侧查看权限（不看具体是哪个实例）。
type permissionViewer func(ctx context.Context, userID string) (bool, error)

// CanViewInstance implements bizworkflow.Viewer.
func (v permissionViewer) CanViewInstance(ctx context.Context, userID, _ string) (bool, error) {
	return v(ctx, userID)
}

// RoleDirectories 监控 / 知识库的角色目录（分组授权页展示角色名与启用状态）：同一份角色清单的两种展示模型。
type RoleDirectories struct {
	Monitor   bizmonitor.RoleDirectory
	Knowledge bizknowledge.RoleDirectory
}

// NewRoleDirectories 构造两个域的角色目录。
func NewRoleDirectories(roles *bizsystem.RoleUsecase) RoleDirectories {
	return RoleDirectories{
		Monitor: roleDirectory[bizmonitor.RoleRef]{roles: roles, mk: func(id, name string, enabled bool) bizmonitor.RoleRef {
			return bizmonitor.RoleRef{ID: id, Name: name, Enabled: enabled}
		}},
		Knowledge: roleDirectory[bizknowledge.RoleRef]{roles: roles, mk: func(id, name string, enabled bool) bizknowledge.RoleRef {
			return bizknowledge.RoleRef{ID: id, Name: name, Enabled: enabled}
		}},
	}
}

// roleDirectory 把 system 域的全部角色换成消费域的角色引用。
type roleDirectory[T any] struct {
	roles *bizsystem.RoleUsecase
	mk    func(id, name string, enabled bool) T
}

// ListRoles 全部角色（启用状态随带）。
func (d roleDirectory[T]) ListRoles(ctx context.Context) ([]T, error) {
	roles, err := d.roles.All(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]T, 0, len(roles))
	for _, r := range roles {
		out = append(out, d.mk(r.ID, r.Name, r.Status == bizsystem.RoleStatusEnabled))
	}
	return out, nil
}

// 编译期断言：下面这些跨域窄接口由 system / workflow 域的用例直接满足（biz.go 里 wire.Bind；MemberDirectory /
// LeaderDirectory / HandlerDeptFlows 是可选能力，按类型断言取用——少了方法不会编译报错，只会让那些规则解析为空）。
// 四个域各自声明的 RoleSource（用户的启用角色）与容器平台的账号状态查询也都是同一个 AuthzUsecase：消费方各定义
// 自己的接口是对的，绑定只在 biz.go 的一组里。
var (
	_ bizincident.Admins          = (*bizsystem.AuthzUsecase)(nil)
	_ bizcmdb.RoleSource          = (*bizsystem.AuthzUsecase)(nil)
	_ bizmonitor.RoleSource       = (*bizsystem.AuthzUsecase)(nil)
	_ bizk8s.RoleSource           = (*bizsystem.AuthzUsecase)(nil)
	_ bizknowledge.RoleSource     = (*bizsystem.AuthzUsecase)(nil)
	_ bizk8s.Accounts             = (*bizsystem.AuthzUsecase)(nil)
	_ bizworkflow.MemberDirectory = (*bizsystem.DirectoryUsecase)(nil)
	_ bizticket.LeaderDirectory   = (*bizsystem.DirectoryUsecase)(nil)
	_ bizticket.HandlerDeptFlows  = (*bizworkflow.DefinitionUsecase)(nil)
)
