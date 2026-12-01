package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"

	"github.com/go-kratos/kratos/v3/errors"
)

// 流程通过后的自动动作（模板上配置，提单时随表单一起存成快照）。
//
// 做法：流程以「已完成」结束的那个事务里只登记一条待执行的动作（ticket_action，每张工单至多一条）；
// 后台循环领取后在事务之外执行、把结果落回动作并以系统评论写在工单上。这样动作的执行不占流程事务的
// 连接，执行失败也不影响流程已经给出的结论——工单详情里单独标出动作的状态。
//
// 动作必须幂等：领取靠租约，执行到一半实例退出后会被另一台重新领取再做一遍。
const (
	// ActionBindRole 给人绑定平台角色：角色取表单里的角色字段，人取表单里的人员字段（没有配置则是提单人）。
	ActionBindRole = "bind_role"
)

// 动作状态。
const (
	ActionPending int32 = 1
	ActionDone    int32 = 2
	ActionFailed  int32 = 3
)

const (
	// actionBatch 一轮最多领取的动作数。
	actionBatch = 20
	// actionLease 领取后的租约：到期仍未落结果（实例退出）的由别的实例重新领取。
	actionLease = 2 * time.Minute
	// actionMaxAttempts 最多尝试的次数；用完仍失败则落为失败，等人处理。
	actionMaxAttempts = 5
	// actionMessageMax 动作结果说明的长度上限（字符）。
	actionMessageMax = 500
)

// CompleteAction 流程通过后的自动动作配置（jsonb 持久化，json 标签即契约）；零值 = 不做任何事。
type CompleteAction struct {
	// Kind 动作类型（Action* 常量）；空 = 没有动作。
	Kind string `json:"kind,omitempty"`
	// RoleField 绑定角色：取哪个表单字段里选的角色（平台数据字段，来源为角色）。
	RoleField string `json:"roleField,omitempty"`
	// UserField 绑定角色：给哪个表单字段里选的人绑定（人员字段）；空 = 给提单人。
	UserField string `json:"userField,omitempty"`
}

// Action 一条登记了的自动动作。
type Action struct {
	ID       string
	TicketID string
	Kind     string
	Status   int32
	Attempts int32
	// Message 结果说明：成功时是做了什么，失败时是原因。
	Message string
}

// ActionStore 自动动作的仓储。
type ActionStore interface {
	// Claim 领取至多 limit 条到期的待执行动作并续上租约（多实例并发安全：各自领到不同的行）。
	Claim(ctx context.Context, limit int, lease time.Duration) ([]*Action, error)
	// Finish 落结果：status 为 ActionDone / ActionFailed 时动作结束，并以 userID 的名义在工单上写一条
	// 系统评论（comment 为空则不写）；为 ActionPending 时只记下这次失败的原因，等租约到期后重试。
	// 只有仍是待执行状态的动作才会被改写。
	Finish(ctx context.Context, a *Action, status int32, message, userID, comment string) error
	// Of 工单上登记的动作；没有返回 (nil, nil)。
	Of(ctx context.Context, ticketID string) (*Action, error)
}

// RoleBinder 给用户追加一个角色（system 域实现）：已绑定则不动（幂等）；用户或角色不存在返回 404 类错误。
type RoleBinder interface {
	AddRole(ctx context.Context, userID, roleID string) error
}

// validateCompleteAction 校验并归一化模板的自动动作配置：引用的表单字段须存在且类型相符。
func validateCompleteAction(t *Template) error {
	a := &t.CompleteAction
	a.Kind, a.RoleField, a.UserField = clean(a.Kind), clean(a.RoleField), clean(a.UserField)
	switch a.Kind {
	case "":
		*a = CompleteAction{}
		return nil
	case ActionBindRole:
	default:
		return detail(ErrTemplateInvalid, "unknown action after approval")
	}
	field := func(code string) *FormField {
		i := slices.IndexFunc(t.Form, func(f FormField) bool { return f.Code == code })
		if i < 0 {
			return nil
		}
		return &t.Form[i]
	}
	if f := field(a.RoleField); f == nil || f.Type != formschema.TypeRef || f.Source != SourceRole {
		return detail(ErrTemplateInvalid, "binding roles after approval needs a form field whose data source is roles")
	}
	if a.UserField != "" {
		if f := field(a.UserField); f == nil || f.Type != formschema.TypeUser {
			return detail(ErrTemplateInvalid, "the field that says who gets the roles must be a user field")
		}
	}
	// 启用的模板：能自动绑定哪些角色必须圈定（否则任何启用的角色都能通过这张工单申请到）。
	if t.Status == TemplateEnabled && len(field(a.RoleField).RefItems) == 0 {
		return detail(ErrTemplateInvalid, "binding roles after approval requires the role field to be limited to specific roles; choose them before enabling the template")
	}
	return nil
}

// RunActions 领取并执行一批到期的自动动作，返回处理的条数。多实例并发安全；单条失败不影响其它。
func (uc *Usecase) RunActions(ctx context.Context) (int, error) {
	if uc.ext.Actions == nil {
		return 0, nil
	}
	actions, err := uc.ext.Actions.Claim(ctx, actionBatch, actionLease)
	if err != nil {
		return 0, err
	}
	for _, a := range actions {
		uc.runAction(ctx, a)
	}
	return len(actions), nil
}

// runAction 执行一条动作并落结果。落结果失败只记日志：租约到期后会被重新领取，动作是幂等的。
func (uc *Usecase) runAction(ctx context.Context, a *Action) {
	t, err := uc.reader.Get(ctx, a.TicketID)
	var done string
	if err == nil {
		done, err = uc.execAction(ctx, t)
	}
	status, message, comment := ActionDone, done, "【系统】"+done
	userID := ""
	if t != nil {
		userID = t.Creator
	}
	if err != nil {
		message = truncate(err.Error(), actionMessageMax)
		// 业务上不可能成功的（对象已不存在、配置不对）不重试；其余的重试到上限。
		permanent := false
		if e := errors.FromError(err); e != nil && e.Code >= 400 && e.Code < 500 {
			permanent = true
		}
		if permanent || a.Attempts >= actionMaxAttempts {
			status, comment = ActionFailed, "【系统】审批通过后的自动操作没有完成，请手动处理："+message
		} else {
			status, comment = ActionPending, ""
		}
		uc.ext.Log.WarnContext(ctx, "ticket action failed", "ticket_id", a.TicketID, "kind", a.Kind, "attempt", a.Attempts, "final", status == ActionFailed, "error", err)
	}
	if ferr := uc.ext.Actions.Finish(ctx, a, status, truncate(message, actionMessageMax), userID, truncate(comment, 1900)); ferr != nil {
		uc.ext.Log.ErrorContext(ctx, "save ticket action result failed", "ticket_id", a.TicketID, "kind", a.Kind, "error", ferr)
	}
}

// execAction 按工单上的动作快照执行，返回做了什么的说明。
func (uc *Usecase) execAction(ctx context.Context, t *Ticket) (string, error) {
	switch t.CompleteAction.Kind {
	case ActionBindRole:
		return uc.bindRoles(ctx, t)
	}
	return "", detail(ErrFormInvalid, fmt.Sprintf("unknown action %q", t.CompleteAction.Kind))
}

// bindRoles 给表单里选的人（没有配置人员字段则是提单人）绑定表单里选的角色。逐个追加，已绑定的不动。
func (uc *Usecase) bindRoles(ctx context.Context, t *Ticket) (string, error) {
	if uc.ext.Roles == nil {
		return "", detail(ErrFormInvalid, "binding roles is not available")
	}
	a := t.CompleteAction
	roles, _ := refValues(t.Data[a.RoleField])
	users := []string{t.Creator}
	if a.UserField != "" {
		users, _ = refValues(t.Data[a.UserField])
	}
	if len(roles) == 0 || len(users) == 0 {
		return "", detail(ErrFormInvalid, "the ticket names no role or no user to bind")
	}
	for _, userID := range users {
		for _, roleID := range roles {
			if err := uc.ext.Roles.AddRole(ctx, userID, roleID); err != nil {
				return "", err
			}
		}
	}
	// 说明里用名称：角色取提单时的快照，人取当前的显示名（取不到就用标识）。
	names, err := uc.dir.UserNames(ctx, users)
	if err != nil {
		return "", err
	}
	label := func(ids []string, of map[string]string) string {
		out := make([]string, 0, len(ids))
		for _, id := range ids {
			if name := of[id]; name != "" {
				out = append(out, name)
			} else {
				out = append(out, id)
			}
		}
		return strings.Join(out, "、")
	}
	return fmt.Sprintf("审批通过，已为 %s 绑定角色：%s", label(users, names), label(roles, t.RefLabels)), nil
}
