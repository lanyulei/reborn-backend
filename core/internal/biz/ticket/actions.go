package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/go-kratos/kratos/v3/errors"
)

// 流程通过后的自动动作（模板上配置，提单时随表单一起存成快照）。
//
// 做法：流程以「已完成」结束的那个事务里只登记一条待执行的动作（ticket_action，每张工单至多一条）；
// 后台循环领取后在事务之外执行、把结果落回动作并以系统评论写在工单上。这样动作的执行不占流程事务的
// 连接，执行失败也不影响流程已经给出的结论——工单详情里单独标出动作的状态。
//
// 动作能做什么由登记的处理器（ActionHandler）决定：工单域只负责登记、领取、重试、落结果与评论；
// 每种动作的校验与执行在处理器里。内置的「绑定角色」是第一个处理器（action_bind_role.go），别的业务域
// 要让工单通过后替它做事，在组合根登记一个处理器即可，不必改工单域。
//
// 动作必须幂等：领取靠租约，执行到一半实例退出后会被另一台重新领取再做一遍。
const (
	// ActionBindRole 给人绑定平台角色：角色取表单里的角色字段，人取表单里的人员字段（没有配置则是提单人）。
	ActionBindRole = "bind_role"
	// ActionCmdbTransition 把表单里选的资源切到指定状态（如审批通过后退役、从规划中转在用）：资源取表单里的
	// 资源字段，目标状态在模板上配置。
	ActionCmdbTransition = "cmdb_transition"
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
// Kind 之外的字段是各处理器自己的配置（绑定角色用 RoleField / UserField，变更资源状态用 CIField / TargetStatus）。
type CompleteAction struct {
	// Kind 动作类型（处理器登记时的键，如 ActionBindRole）；空 = 没有动作。
	Kind string `json:"kind,omitempty"`
	// RoleField 绑定角色：取哪个表单字段里选的角色（平台数据字段，来源为角色）。
	RoleField string `json:"roleField,omitempty"`
	// UserField 绑定角色：给哪个表单字段里选的人绑定（人员字段）；空 = 给提单人。
	UserField string `json:"userField,omitempty"`
	// CIField 变更资源状态：取哪个表单字段里选的资源（平台数据字段，来源为资源）。
	CIField string `json:"ciField,omitempty"`
	// TargetStatus 变更资源状态：切到哪个状态（kit/cmdbcontract 的资源状态编码）。
	TargetStatus string `json:"targetStatus,omitempty"`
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
	// Finish 落结果：动作结束（ActionDone / ActionFailed），并以 userID 的名义在工单上写一条系统评论
	// （comment 为空则不写）。只有仍是待执行状态的动作才会被改写。
	Finish(ctx context.Context, a *Action, status int32, message, userID, comment string) error
	// Retry 暂时性失败：记下原因，下次可领取时间推到 backoff 之后（0 = 立刻可被重领）。围栏：仍是待执行且
	// 尝试次数等于领取时的值。
	Retry(ctx context.Context, a *Action, backoff time.Duration, message string) error
	// Of 工单上登记的动作；没有返回 (nil, nil)。
	Of(ctx context.Context, ticketID string) (*Action, error)
}

// ActionHandler 一种自动动作的实现。
type ActionHandler interface {
	// Validate 模板保存时校验并归一化动作配置（引用的表单字段是否齐、类型对不对、启用时的额外要求）。
	// 配置不合法返回 problem（说明文字）；err 只表示校验本身没能完成。
	Validate(t *Template) (problem string, err error)
	// Execute 按工单上的动作快照执行，返回做了什么的说明（写进系统评论）。须幂等；对象已不存在、配置不对
	// 这类不可能成功的失败返回 4xx 类错误（不重试，落为失败等人处理），其余错误重试到上限。
	Execute(ctx context.Context, t *Ticket) (summary string, err error)
	// Strict 动作是不是「审批即授权」：为 true 时流程以「已完成」结束还不够，必须有发起人以外的人点过同意
	// （bizworkflow.Outcome.Granted(true)）才登记执行；审批环节全被跳过的「通过」不执行它。给人加权限的
	// 动作一律严格。
	Strict() bool
}

// ActionHandlers 已登记的自动动作（动作类型 → 处理器）。nil / 空 = 不支持自动动作。
type ActionHandlers map[string]ActionHandler

// Kinds 已登记的动作类型（排序；模板设计器的下拉项）。
func (h ActionHandlers) Kinds() []string {
	out := make([]string, 0, len(h))
	for kind := range h {
		out = append(out, kind)
	}
	slices.Sort(out)
	return out
}

// validateCompleteAction 校验并归一化模板的自动动作配置：动作类型须已登记，其余交给处理器。
func validateCompleteAction(handlers ActionHandlers, t *Template) error {
	a := &t.CompleteAction
	a.Kind, a.RoleField, a.UserField = clean(a.Kind), clean(a.RoleField), clean(a.UserField)
	a.CIField, a.TargetStatus = clean(a.CIField), clean(a.TargetStatus)
	if a.Kind == "" {
		*a = CompleteAction{}
		return nil
	}
	h := handlers[a.Kind]
	if h == nil {
		return detail(ErrTemplateInvalid, "unknown action after approval")
	}
	problem, err := h.Validate(t)
	if err != nil {
		return err
	}
	if problem != "" {
		return detail(ErrTemplateInvalid, problem)
	}
	return nil
}

// RunActions 领取并执行一批到期的自动动作，返回处理的条数。多实例并发安全；单条失败不影响其它。
// 领取、失败分类、退避重试、放弃、停机放回由 kit/workq.Runner 统一处理，这里只给出落账方式（actionQueue）
// 与「执行一条」（runAction）。
func (uc *Usecase) RunActions(ctx context.Context) (int, error) {
	if uc.ext.Actions == nil {
		return 0, nil
	}
	runner, err := workq.New[*Action](actionQueue{uc: uc}, uc.runAction, workq.Policy[*Action]{
		Name: "ticket-action", Batch: actionBatch, Lease: actionLease,
		Attempts:    func(a *Action) int32 { return a.Attempts },
		MaxAttempts: func(*Action) int32 { return actionMaxAttempts },
		// 业务上不可能成功的（对象已不存在、配置不对）不重试；其余的重试到上限。
		Permanent:         func(err error) bool { e := errors.FromError(err); return e != nil && e.Code >= 400 && e.Code < 500 },
		OverClaimedReason: fmt.Sprintf("gave up after %d attempts that never finished", actionMaxAttempts),
		Logger:            uc.ext.Log,
		Attrs:             func(a *Action) []any { return []any{"ticket_id", a.TicketID, "kind", a.Kind} },
	})
	if err != nil {
		return 0, err
	}
	return runner.Run(ctx)
}

// runAction 执行一条动作；成功的落账（结果 + 以提单人名义的系统评论）随返回的函数一起交给 Runner。
func (uc *Usecase) runAction(ctx context.Context, a *Action) (workq.Finisher, error) {
	t, err := uc.reader.Get(ctx, a.TicketID)
	if err != nil {
		return nil, err
	}
	done, err := uc.execAction(ctx, t)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		return uc.ext.Actions.Finish(ctx, a, ActionDone, truncate(done, actionMessageMax), t.Creator, truncate("【系统】"+done, 1900))
	}, nil
}

// actionQueue 把动作仓储接成 workq.Store：放弃时以提单人名义写一条系统评论并通知该管的人；暂时性失败只记
// 原因并按退避推后下次领取。成功的落账由 runAction 返回的函数完成（Done 不会被调用）。
type actionQueue struct{ uc *Usecase }

func (q actionQueue) Claim(ctx context.Context, limit int, lease time.Duration) ([]*Action, error) {
	return q.uc.ext.Actions.Claim(ctx, limit, lease)
}

func (q actionQueue) Done(ctx context.Context, a *Action) error {
	return q.uc.ext.Actions.Finish(ctx, a, ActionDone, "", "", "")
}

func (q actionQueue) Drop(ctx context.Context, a *Action, reason string) error {
	// 工单可能已经没了：那就只落动作本身，不写评论也不通知。
	t, _ := q.uc.reader.Get(ctx, a.TicketID)
	userID := ""
	if t != nil {
		userID = t.Creator
	}
	reason = truncate(reason, actionMessageMax)
	if err := q.uc.ext.Actions.Finish(ctx, a, ActionFailed, reason, userID, truncate("【系统】审批通过后的自动操作没有完成，请手动处理："+reason, 1900)); err != nil {
		return err
	}
	if t != nil {
		q.uc.notifyActionFailed(ctx, t, a.Kind, reason)
	}
	return nil
}

func (q actionQueue) Retry(ctx context.Context, a *Action, backoff time.Duration, reason string) error {
	return q.uc.ext.Actions.Retry(ctx, a, backoff, truncate(reason, actionMessageMax))
}

// EventActionFailed 流程通过后的自动动作最终失败时的通知事件类型（通知域按它匹配路由与模板；
// 内置模板与路由见迁移 0103；载荷 events.TicketActionFailed）。
const EventActionFailed = events.TicketActionFailedEvent

// notifyActionFailed 自动动作落为失败后通知该管的人：提单人，以及模板配置的处理部门的负责人（有的话）。
// 评论与详情页的标记只有打开工单才看得见，没人打开就没人知道审批通过的事其实没做成。通知写在独立
// 事务里、尽力而为：发不出去只记日志（评论与标记已经在），不影响动作本身的结果。
func (uc *Usecase) notifyActionFailed(ctx context.Context, t *Ticket, kind, message string) {
	if uc.ext.Notify == nil || uc.txs == nil {
		return
	}
	recipients := []string{t.Creator}
	if tpl, err := uc.getTemplate(ctx, t.TemplateID); err == nil && tpl != nil && tpl.HandlerDept != "" {
		if leaders, ok := uc.dir.(LeaderDirectory); ok {
			ids, err := leaders.DeptLeaderIDs(ctx, tpl.HandlerDept, 1, "")
			if err != nil {
				uc.ext.Log.WarnContext(ctx, "ticket action failure: resolve handler dept leaders", "ticket_id", t.ID, "error", err)
			}
			recipients = append(recipients, ids...)
		}
	}
	slices.Sort(recipients)
	recipients = slices.DeleteFunc(slices.Compact(recipients), func(id string) bool { return id == "" })
	if len(recipients) == 0 {
		return
	}
	payload := events.TicketActionFailed{TicketID: t.ID, Number: t.Number, Title: t.Title, Kind: kind, Message: message, Creator: t.Creator}
	err := uc.txs.WithinTx(ctx, func(tx txrun.Tx) error {
		for chunk := range slices.Chunk(recipients, notifyChunk) {
			// 不设 GroupKey：事件带着明确的收件人，被通知域按分组聚合的话这些收件人就收不到了。
			if _, err := uc.ext.Notify.NotifyEvent(ctx, tx, biznotify.Notice{
				BizID: biznotify.DefaultBizID, Severity: slaSeverity,
				Title: truncate(fmt.Sprintf("%s %s", t.Number, t.Title), maxNoticeTitle), Payload: payload, Recipients: chunk,
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		uc.ext.Log.WarnContext(ctx, "ticket action failure notification not sent", "ticket_id", t.ID, "error", err)
	}
}

// getTemplate 模板目录可选（测试装配可不带）：没有目录就当没有模板。
func (uc *Usecase) getTemplate(ctx context.Context, id string) (*Template, error) {
	if uc.catalog == nil || id == "" {
		return nil, nil
	}
	return uc.catalog.GetTemplate(ctx, id)
}

// execAction 按工单上的动作快照找到处理器执行。处理器已不再登记（升级后撤掉了某种动作）按配置不对处理。
func (uc *Usecase) execAction(ctx context.Context, t *Ticket) (string, error) {
	h := uc.ext.Handlers[t.CompleteAction.Kind]
	if h == nil {
		return "", detail(ErrFormInvalid, fmt.Sprintf("action %q is not available", t.CompleteAction.Kind))
	}
	return h.Execute(ctx, t)
}

// labelOf 用名称表显示一组标识（取不到名称就用标识本身）。
func labelOf(ids []string, names map[string]string) string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if name := names[id]; name != "" {
			out = append(out, name)
		} else {
			out = append(out, id)
		}
	}
	return strings.Join(out, "、")
}
