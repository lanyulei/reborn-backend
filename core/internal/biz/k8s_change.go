package biz

import (
	"context"
	"errors"
	"strings"

	bizcicd "github.com/lanyulei/reborn/backend/core/internal/biz/cicd"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// 本文件是容器平台变更审批（k8s）对工单、流程、system 三个域的适配器：都是经端口「调用对方已有用例」，
// 单向依赖 k8s → 其他域。唯一的登记点是流程引擎的监听器注册表（NewWorkflowListeners）：变更的审批
// 就是一张普通工单，工单流程结束时除了同步工单状态，再把结果落到对应的变更单上（同一事务）。

// k8sTickets 以工单端口实现变更审批所需的工单操作（文本怎么填进表单、模板能否由系统代填的规则在工单域）。
type k8sTickets struct {
	port *TicketPort
}

// NewK8sChangeTickets 构造变更审批的工单适配器。
func NewK8sChangeTickets(port *TicketPort) bizk8s.ChangeTickets { return k8sTickets{port: port} }

func templateUnavailable(msg string) error {
	return kerrors.New(int(bizk8s.ErrChangeTemplate.Code), bizk8s.ErrChangeTemplate.Reason, msg)
}

// CheckTemplate implements bizk8s.ChangeTickets.
func (t k8sTickets) CheckTemplate(ctx context.Context, templateID string) error {
	tpl, err := t.port.Reader.GetTemplate(ctx, templateID)
	if err != nil {
		if errors.Is(err, bizticket.ErrTemplateNotFound) {
			return templateUnavailable("the ticket template does not exist")
		}
		return err
	}
	if problem := bizticket.CheckTextFillable(tpl, bizk8s.TicketFieldCodes); problem != "" {
		return templateUnavailable(problem)
	}
	return nil
}

// Create implements bizk8s.ChangeTickets：只填模板里有的、本系统认识的文本字段（过长的内容由工单域截到字段的
// 长度上限以内，详情以变更单页面为准）。
func (t k8sTickets) Create(ctx context.Context, in bizk8s.ChangeTicket) (id, number string, finished bool, status int32, err error) {
	fields := make(map[string]string, len(in.Fields))
	for _, code := range bizk8s.TicketFieldCodes {
		fields[code] = in.Fields[code]
	}
	ticket, err := t.port.Tickets.CreateWithText(ctx, bizticket.CreateParams{
		TemplateID: in.TemplateID, Title: in.Title, Priority: 2, Creator: in.Creator, RequestID: in.RequestID,
	}, fields, "")
	if err != nil {
		if errors.Is(err, bizticket.ErrTemplateNotFound) {
			return "", "", false, 0, templateUnavailable("the ticket template used for approval no longer exists")
		}
		if e := kerrors.FromError(err); e != nil && e.Code >= 400 && e.Code < 500 {
			return "", "", false, 0, templateUnavailable("the approval ticket could not be created: " + e.Message)
		}
		return "", "", false, 0, err
	}
	return ticket.ID, ticket.Number, ticket.Status != bizticket.StatusProcessing, ticket.Status, nil
}

// Cancel implements bizk8s.ChangeTickets：撤销工单的流程实例（工单与变更单由监听器同事务同步）。
func (t k8sTickets) Cancel(ctx context.Context, ticketID, userID string) error {
	err := t.port.CancelFlow(ctx, ticketID, userID, "变更单已撤回")
	if errors.Is(err, bizworkflow.ErrInstanceNotFound) {
		return bizk8s.ErrChangeState
	}
	if e := kerrors.FromError(err); err != nil && e != nil && e.Code >= 400 && e.Code < 500 {
		return kerrors.New(int(bizk8s.ErrChangeState.Code), bizk8s.ErrChangeState.Reason, "the approval can no longer be withdrawn: "+e.Message)
	}
	return err
}

// NewK8sChangeSiteURL 工单与通知里变更单链接的站点地址：与监控告警共用 monitor.site_url。
func NewK8sChangeSiteURL(c *conf.Monitor) bizk8s.ChangeSiteURL {
	return bizk8s.ChangeSiteURL(strings.TrimRight(strings.TrimSpace(c.GetSiteUrl()), "/"))
}

// k8sSelfRoles 自助授权的专属角色：每个用户一个，由平台创建并绑定给他；申请到的数据范围记在这个角色上。
// 角色本身不带任何菜单 / 接口权限——能进哪些页面仍由用户的其他角色决定，这里只承载集群数据范围。
type k8sSelfRoles struct {
	roles *bizsystem.RoleUsecase
	users *bizsystem.UserUsecase
}

// NewK8sSelfRoles 构造自助授权角色的适配器。
func NewK8sSelfRoles(roles *bizsystem.RoleUsecase, users *bizsystem.UserUsecase) bizk8s.SelfRoles {
	return k8sSelfRoles{roles: roles, users: users}
}

// K8sSelfRoleCode 用户专属角色的标识：k8s_self_<用户 ID 去掉连字符>。
func K8sSelfRoleCode(userID string) string {
	return "k8s_self_" + strings.ReplaceAll(strings.ToLower(userID), "-", "")
}

func (s k8sSelfRoles) find(ctx context.Context, code string) (*bizsystem.Role, error) {
	role, err := s.roles.GetByCode(ctx, code)
	if errors.Is(err, bizsystem.ErrRoleNotFound) {
		return nil, nil
	}
	return role, err
}

// Ensure implements bizk8s.SelfRoles。幂等：角色已存在即复用，已绑定即不动；并发创建以标识唯一约束兜底，
// 并发绑定以 (user_id, role_id) 唯一约束兜底。
func (s k8sSelfRoles) Ensure(ctx context.Context, userID, username string) (string, error) {
	code := K8sSelfRoleCode(userID)
	role, err := s.find(ctx, code)
	if err != nil {
		return "", err
	}
	if role == nil {
		name := "k8s 自助授权: " + username
		if r := []rune(name); len(r) > 64 {
			name = string(r[:64])
		}
		role, err = s.roles.Create(ctx, &bizsystem.Role{Name: name, Code: code, Status: bizsystem.RoleStatusEnabled})
		if errors.Is(err, bizsystem.ErrRoleCodeExists) {
			role, err = s.find(ctx, code)
		}
		if err != nil {
			return "", err
		}
		if role == nil {
			return "", errors.New("k8s self-service role vanished after creation")
		}
	}
	// 复用已有的专属角色前确认它仍启用：停用的角色授权不生效，照常「成功」只会让申请人以为已有权限。
	if role.Status != bizsystem.RoleStatusEnabled {
		return "", errors.New("the self-service role of this user is disabled; ask an administrator to enable or remove role " + code)
	}
	// 只追加这一条绑定（已绑定即不动），不走「读出现有绑定 → 整组替换」：两个实例同时为同一用户首次授权、
	// 或与管理员编辑他的角色撞在一起时，整组写回会把对方刚写的绑定覆盖掉。
	if err := s.users.AddRole(ctx, userID, role.ID); err != nil {
		return "", err
	}
	return role.ID, nil
}

// ticketWithK8sChange 工单的流程监听器，外加容器平台的变更单同步。内嵌工单的 StatusSyncer：它的可选能力
// （Guard / ProgressListener 等，引擎按类型断言调用）原样保留，只在实例结束时多做一步。
type ticketWithK8sChange struct {
	*bizticket.StatusSyncer
	changes *bizk8s.ChangeSyncer
	// releases / trains 持续交付的发布 / 发布单审批（同一张工单机制，见 cicd_adapters.go）。
	releases *bizcicd.ReleaseSyncer
	trains   *bizcicd.TrainSyncer
}

// OnInstanceFinished implements bizworkflow.Listener：先同步工单状态，再把审批结果落到变更单（同一事务）。
// 放行口径只在 workflow 域（Outcome.Granted）：容器平台拿到的是两个布尔值——普通变更看宽松口径，自助申请看严格口径。
func (l ticketWithK8sChange) OnInstanceFinished(ctx context.Context, tx txrun.Tx, in *bizworkflow.Instance) error {
	if err := l.StatusSyncer.OnInstanceFinished(ctx, tx, in); err != nil {
		return err
	}
	if err := l.changes.Resolve(ctx, tx, in.BusinessID, in.Status, k8sApprovalOutcome(bizworkflow.OutcomeOf(in))); err != nil {
		return err
	}
	if err := l.releases.Resolve(ctx, tx, in.BusinessID, in.Status, bizworkflow.OutcomeOf(in).Granted(true)); err != nil {
		return err
	}
	return l.trains.Resolve(ctx, tx, in.BusinessID, in.Status, bizworkflow.OutcomeOf(in).Granted(true))
}

// k8sApprovalOutcome 把流程结论换算成容器平台要的两个布尔值（规则只在 workflow 域）。
func k8sApprovalOutcome(result bizworkflow.Outcome) bizk8s.ApprovalOutcome {
	return bizk8s.ApprovalOutcome{Reviewed: result.Granted(false), Approved: result.Granted(true)}
}

// TicketOutcome implements bizk8s.TicketViewers：变更单挂上工单之后在 tx 内加锁补查流程结论（一行换算，规则在工单端口）。
func (p *TicketPort) TicketOutcome(ctx context.Context, tx txrun.Tx, ticketID string) (int32, bizk8s.ApprovalOutcome, bool, error) {
	outcome, finished, err := p.Outcome(ctx, tx, ticketID)
	return outcome.Status, k8sApprovalOutcome(outcome), finished, err
}

// 编译期核对：容器平台的工单终态与流程实例的终态逐个同值，监听器才能把实例状态原样传入（每对一条断言，
// 两处偏差正好抵消时也编不过）。
var (
	_ = [1]struct{}{}[bizk8s.TicketApproved-bizworkflow.InstanceCompleted]
	_ = [1]struct{}{}[bizk8s.TicketRejected-bizworkflow.InstanceRejected]
	_ = [1]struct{}{}[bizk8s.TicketCancelled-bizworkflow.InstanceCancelled]
	_ = [1]struct{}{}[bizk8s.TicketTerminated-bizworkflow.InstanceTerminated]
)

// BeforeApprove implements bizworkflow.Guard：工单自己的检查之外，挂着容器平台变更单的工单不允许发起人
// 本人同意，也不接受超时自动同意（变更审批要求由他人审批）。in 可能是子流程：取根流程所挂的工单。
func (l ticketWithK8sChange) BeforeApprove(ctx context.Context, tx txrun.Tx, in *bizworkflow.Instance, n *bizworkflow.Node, userID string) error {
	if err := l.StatusSyncer.BeforeApprove(ctx, tx, in, n, userID); err != nil {
		return err
	}
	if err := l.changes.CheckApprover(ctx, tx, in.RootBusinessID, userID); err != nil {
		return err
	}
	if err := l.releases.CheckApprover(ctx, tx, in.RootBusinessID, userID); err != nil {
		return err
	}
	return l.trains.CheckApprover(ctx, tx, in.RootBusinessID, userID)
}
