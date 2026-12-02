package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// 编辑、等级、状态
// ---------------------------------------------------------------------------

// UpdateInput 编辑入参。
type UpdateInput struct {
	Title         string
	BusinessID    string
	Summary       string
	AffectedCIIDs []string
	Groups        []string
	OccurTime     *time.Time
	IsDrill       bool
	Version       int32
}

// Update 编辑基本信息（处理人以上）。
func (uc *IncidentUsecase) Update(ctx context.Context, userID, id string, in UpdateInput) (*View, error) {
	in.Title = cleanText(in.Title)
	if in.Title == "" {
		return nil, invalid("title is required")
	}
	if in.BusinessID != "" {
		if _, err := uc.d.Businesses.Get(ctx, in.BusinessID); err != nil {
			return nil, err
		}
	}
	// 新加的受影响资源须在操作人的资源数据范围内。事务之外按当前快照算出「新加的」并校验；事务里
	// 再对一遍——期间故障被别人改过（版本号会变）而多出没校验过的，按版本冲突处理。
	cis := uniq(in.AffectedCIIDs)
	current, err := uc.d.Incidents.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	checked := addedTo(cis, current.AffectedCIIDs)
	if err := uc.checkAffected(ctx, userID, checked); err != nil {
		return nil, err
	}
	return uc.userMutate(ctx, userID, id, func(m *mutation, a access) error {
		if !a.canHandle() {
			return ErrForbidden
		}
		if m.inc.Version != in.Version {
			return ErrVersionConflict
		}
		if m.inc.Status == StatusMerged {
			return ErrStateInvalid
		}
		inc := m.inc
		if slices.ContainsFunc(addedTo(cis, inc.AffectedCIIDs), func(id string) bool { return !slices.Contains(checked, id) }) {
			return ErrVersionConflict
		}
		var changes []string
		if inc.Title != in.Title {
			changes = append(changes, "标题")
			inc.Title = truncate(in.Title, 255)
		}
		if inc.BusinessID != in.BusinessID {
			changes = append(changes, "业务")
			inc.BusinessID = in.BusinessID
		}
		if summary := cleanText(in.Summary); inc.Summary != summary {
			changes = append(changes, "摘要")
			inc.Summary = summary
		}
		if !slices.Equal(cis, inc.AffectedCIIDs) {
			changes = append(changes, "受影响资源")
			inc.AffectedCIIDs = cis
		}
		if groups := uniq(in.Groups); !slices.Equal(groups, inc.Groups) {
			changes = append(changes, "通知群")
			inc.Groups = groups
		}
		if in.OccurTime != nil && !in.OccurTime.Equal(inc.OccurTime) {
			changes = append(changes, "发生时间")
			inc.OccurTime = *in.OccurTime
		}
		if inc.IsDrill != in.IsDrill {
			changes = append(changes, "演练标记")
			inc.IsDrill = in.IsDrill
		}
		if len(changes) > 0 {
			m.event(EventEdit, EventDetail{Text: "修改了 " + strings.Join(changes, "、")})
		}
		return nil
	})
}

// ChangeSeverity 调整等级（指挥 / 管理员）。
func (uc *IncidentUsecase) ChangeSeverity(ctx context.Context, userID, id string, severity int32, note string) (*View, error) {
	if !ValidSeverity(severity) {
		return nil, invalid("severity must be 1-4")
	}
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	return uc.userMutate(ctx, userID, id, func(m *mutation, a access) error {
		if !a.canManage() {
			return ErrForbidden
		}
		inc := m.inc
		if !IsActive(inc.Status) && inc.Status != StatusResolved {
			return ErrStateInvalid
		}
		if inc.Severity == severity {
			return nil
		}
		from := inc.Severity
		inc.Severity = severity
		// 复盘要求随等级重算（已完成 / 复盘中的不动）。
		if inc.Status == StatusResolved && inc.ReviewStatus <= ReviewPending {
			if err := uc.applyReview(ctx, inc, settings); err != nil {
				return err
			}
		}
		m.event(EventSeverity, EventDetail{From: from, To: severity, Text: cleanText(note)})
		n := notice{action: NotifySeverityChanged, dedup: fmt.Sprint(inc.Version + 1), extra: map[string]any{"from_label": SeverityLabel(from), "text": cleanText(note)}}
		if settings.Personal(NotifySeverityChanged) {
			n.users = uc.roleUsers(m)
		}
		m.notify(n)
		m.hook("severity", map[string]any{"from": from, "to": severity})
		// 等级上调（数字变小）且触发规则开了 Agent：再入队一次诊断（Agent 域按故障唯一去重，只提优先级）。
		if severity < from && inc.RuleID != "" && IsActive(inc.Status) && uc.d.Agent != nil {
			if rule, err := uc.d.Rules.Get(ctx, inc.RuleID); err == nil && rule.Spec.Action.Agent {
				m.agent("escalated")
			}
		}
		return nil
	})
}

// roleUsers 指挥 + 处理人（个人通知对象）。
func (uc *IncidentUsecase) roleUsers(m *mutation) []string {
	users := []string{m.inc.CommanderID}
	for _, mb := range m.members {
		if mb.Role == RoleResponder {
			users = append(users, mb.UserID)
		}
	}
	return uniq(users)
}

// applyReview 恢复时按等级设定复盘要求与到期日。
//
// 复盘允许在恢复之前就写、就完成（Save / Complete 不看故障状态），所以这里不能无条件置回「待复盘」：
// 已完成的原样保留——此前恢复时被重置，用户得把同一份复盘再完成一次（或强制关闭）；已在起草的保持起草，
// 只补上到期日（等级不要求复盘时仍按原口径清掉要求，否则一份没写完的草稿会挡住关闭）。
func (uc *IncidentUsecase) applyReview(ctx context.Context, inc *Incident, settings *Settings) error {
	if inc.ReviewStatus == ReviewDone {
		return nil
	}
	days := settings.Sev(inc.Severity).ReviewDays
	if days <= 0 || inc.IsDrill {
		inc.ReviewStatus, inc.ReviewDue = ReviewNone, nil
		return nil
	}
	base := uc.now()
	if inc.ResolveTime != nil {
		base = *inc.ResolveTime
	}
	due, err := uc.d.Workdays.AddWorkdays(ctx, base, int(days))
	if err != nil {
		return err
	}
	inc.ReviewDue, inc.ReviewRemind = &due, 0
	if inc.ReviewStatus != ReviewDrafting {
		inc.ReviewStatus = ReviewPending
	}
	return nil
}

// 状态流转动作。
const (
	ActionRespond  = "respond"
	ActionMitigate = "mitigate"
	ActionResolve  = "resolve"
	ActionClose    = "close"
	ActionReopen   = "reopen"
)

// TransitionInput 状态流转入参。
type TransitionInput struct {
	Action        string
	Note          string
	RootCauseCode string
	Force         bool
}

// Transition 状态流转。
func (uc *IncidentUsecase) Transition(ctx context.Context, userID, id string, in TransitionInput) (*View, error) {
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	in.Note = cleanText(in.Note)
	return uc.userMutate(ctx, userID, id, func(m *mutation, a access) error {
		return uc.transition(ctx, m, a, in, settings)
	})
}

// transition 在事务内执行一次流转（用户 / 系统共用）。
func (uc *IncidentUsecase) transition(ctx context.Context, m *mutation, a access, in TransitionInput, settings *Settings) error {
	inc := m.inc
	from := inc.Status
	if inc.Status == StatusMerged {
		return ErrStateInvalid
	}
	switch in.Action {
	case ActionRespond:
		if inc.Status != StatusOpen {
			return ErrStateInvalid
		}
		// 任何有读权限的人都能认领：非成员认领即成为处理人。
		if !a.canHandle() && m.actorType == ActorUser && m.actorID != "" {
			if len(m.members) >= maxMembers {
				return invalid("too many members")
			}
			if err := uc.d.Members.SetTx(ctx, m.tx, &Member{IncidentID: inc.ID, UserID: m.actorID, Role: RoleResponder}, m.actorID); err != nil {
				return err
			}
			m.members = append(m.members, &Member{IncidentID: inc.ID, UserID: m.actorID, Role: RoleResponder})
			m.event(EventMemberAdd, EventDetail{UserID: m.actorID, To: RoleResponder, Text: "认领"})
		}
		inc.Status = StatusResponding
		inc.RespondTime = ptr(m.now)
		m.touch()
	case ActionMitigate:
		if !a.canHandle() {
			return ErrForbidden
		}
		if inc.Status != StatusOpen && inc.Status != StatusResponding {
			return ErrStateInvalid
		}
		if inc.RespondTime == nil {
			inc.RespondTime = ptr(m.now)
		}
		inc.Status = StatusMitigated
		inc.MitigateTime = ptr(m.now)
		m.touch()
	case ActionResolve:
		if !a.canHandle() {
			return ErrForbidden
		}
		if !IsActive(inc.Status) {
			return ErrStateInvalid
		}
		if in.Note == "" && m.actorType == ActorUser {
			return invalid("resolve note is required")
		}
		if !settings.ValidRootCause(in.RootCauseCode) {
			return invalid("unknown root cause code")
		}
		if inc.RespondTime == nil {
			inc.RespondTime = ptr(m.now)
		}
		inc.Status = StatusResolved
		inc.ResolveTime = ptr(m.now)
		if inc.FirstResolve == nil {
			inc.FirstResolve = ptr(m.now)
		}
		inc.ResolveNote = in.Note
		if in.RootCauseCode != "" {
			inc.RootCauseCode = in.RootCauseCode
		}
		if err := uc.applyReview(ctx, inc, settings); err != nil {
			return err
		}
		inc.AgentOwner, inc.AgentLeaseUntil = "", nil
		if err := uc.cancelPendingProposals(ctx, m, "故障已恢复"); err != nil {
			return err
		}
		m.action(ActionTicketNote, "", map[string]any{"status": StatusResolved})
		m.touch()
	case ActionClose:
		// 关闭（含 force 跳过复盘）的权限是同一条：故障指挥或超级管理员（canManage）。force 不另设更高的
		// 权限，只多要求填写原因并记入时间线。
		if !a.canManage() {
			return ErrForbidden
		}
		if inc.Status != StatusResolved {
			return ErrStateInvalid
		}
		if inc.ReviewStatus == ReviewPending || inc.ReviewStatus == ReviewDrafting {
			if !in.Force {
				return ErrReviewRequired
			}
			if in.Note == "" {
				return invalid("a reason is required to close without a postmortem")
			}
		}
		inc.Status = StatusClosed
		inc.CloseTime = ptr(m.now)
		if err := uc.d.Links.ReleaseAllTx(ctx, m.tx, inc.ID); err != nil {
			return err
		}
		if err := uc.cancelPendingProposals(ctx, m, "故障已关闭"); err != nil {
			return err
		}
	case ActionReopen:
		if !a.canManage() {
			return ErrForbidden
		}
		if inc.Status != StatusResolved {
			return ErrStateInvalid
		}
		if inc.ResolveTime != nil && m.now.Sub(*inc.ResolveTime) > time.Duration(settings.ReopenWindowHours)*time.Hour {
			return detail(ErrStateInvalid, "reopen window (%d hours) has passed", settings.ReopenWindowHours)
		}
		// 同规则、同归并键已有活跃故障时，重开会撞唯一索引 uk_incident_correlation：此前被报成「已被他人修改，
		// 请刷新重试」，刷新重试仍然失败。先查出来，提示改用合并。
		other, err := uc.activeByCorrelation(ctx, inc)
		if err != nil {
			return err
		}
		if other != nil {
			return detail(ErrStateInvalid, "incident %s with the same correlation key is already active, merge into it instead", other.Number)
		}
		inc.Status = StatusResponding
		inc.ResolveTime, inc.MitigateTime = nil, nil
		inc.ReopenCount++
		// 重开后复盘要求作废（再次恢复时按等级重算）：留着旧的到期日，处理中的故障也会收到「复盘即将到期 / 已超期」。
		inc.ReviewStatus, inc.ReviewDue, inc.ReviewRemind = ReviewNone, nil, 0
		m.touch()
		m.event(EventReopen, EventDetail{Text: in.Note})
	default:
		return invalid("unknown action %q", in.Action)
	}
	m.event(EventStatus, EventDetail{From: from, To: inc.Status, Text: in.Note})
	n := notice{action: NotifyStatusChanged, dedup: fmt.Sprintf("%d-%d", inc.Status, inc.Version+1), extra: map[string]any{"text": in.Note}}
	if settings.Personal(NotifyStatusChanged) {
		n.users = uc.roleUsers(m)
	}
	m.notify(n)
	m.hook("status", map[string]any{"from": from, "to": inc.Status, "action": in.Action})
	return nil
}

// activeByCorrelation 同触发规则、同归并键的活跃故障（没有返回 nil）。uk_incident_correlation 保证至多一条。
// 规则开出的故障才有归并键，手动 / 开放接口开出的（RuleID 为空）不存在这种冲突。
func (uc *IncidentUsecase) activeByCorrelation(ctx context.Context, inc *Incident) (*Incident, error) {
	if inc.RuleID == "" || inc.CorrelationKey == "" {
		return nil, nil
	}
	items, _, err := uc.d.Incidents.List(ctx, IncidentFilter{
		RuleID: inc.RuleID, CorrelationKey: inc.CorrelationKey, Statuses: []int32{StatusOpen, StatusResponding, StatusMitigated},
	}, 1, 1)
	if err != nil || len(items) == 0 {
		return nil, err
	}
	return items[0], nil
}

func ptr(t time.Time) *time.Time { return &t }

// ---------------------------------------------------------------------------
