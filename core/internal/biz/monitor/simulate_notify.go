package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

func userRefs(ids []string, names map[string]string) []NamedRef {
	out := make([]NamedRef, 0, len(ids))
	for _, id := range ids {
		out = append(out, NamedRef{ID: id, Name: names[id]})
	}
	return out
}

// ciEntry 事件关联的资源（通知对象解析与通知内容用）。
func (ev *SimulateEvent) ciEntry() *CIEntry {
	if ev.ci == nil {
		return nil
	}
	return &CIEntry{ID: ev.ci.ID, Name: ev.ci.Name, Owner: ev.ci.Owner, Valid: true}
}

// notify 解析规则的通知对象、命中的订阅与升级策略各级的通知对象（与通知派发同一份实现），并试算通知路由。
func (s *simulation) notify(ctx context.Context, ev *SimulateEvent) error {
	sess := s.uc.resolver.Session(s.now)
	users, notes, err := sess.Rule(ctx, s.spec.Notify, ev.ciEntry())
	if err != nil {
		return err
	}
	subs, err := s.uc.matcher.Match(ctx, SubscriptionEvent{
		GroupID: s.spec.GroupID, RuleID: s.ruleID, DatasourceID: s.ds.ID, Severity: ev.Severity, Labels: ev.Labels,
	})
	if err != nil {
		return err
	}
	type subHit struct {
		sub        *Subscription
		recipients []string
	}
	var hits []subHit
	notified := slices.Clone(users)
	nameIDs := slices.Clone(users)
	for _, sub := range subs {
		if len(hits) >= simulateMaxSubscriptions {
			break
		}
		su, err := sess.Subscription(ctx, sub)
		if err != nil {
			return err
		}
		recipients := slices.DeleteFunc(slices.Concat(su, sub.Spec.Receivers.Groups), func(id string) bool { return slices.Contains(notified, id) })
		if len(recipients) == 0 {
			continue
		}
		notified = append(notified, recipients...)
		nameIDs = append(nameIDs, su...)
		hits = append(hits, subHit{sub: sub, recipients: recipients})
	}
	type levelHit struct {
		level mc.EscalationLevel
		users []string
	}
	var levels []levelHit
	if s.spec.EscalationID != "" {
		e, err := s.uc.d.Escalations.Get(ctx, s.spec.EscalationID)
		switch {
		case kerrors.Is(err, ErrEscalationNotFound):
		case err != nil:
			return err
		case e.Spec.Enabled && ev.Severity >= e.Spec.MinSeverity:
			for _, l := range e.Spec.Levels {
				lu, ln, err := sess.Escalation(ctx, l.Targets)
				if err != nil {
					return err
				}
				notes = append(notes, ln...)
				nameIDs = append(nameIDs, lu...)
				levels = append(levels, levelHit{level: l, users: lu})
			}
		}
	}
	userNames := map[string]string{}
	if nameIDs = uniq(nameIDs); len(nameIDs) > 0 {
		if userNames, err = s.uc.d.Dir.UserNames(ctx, nameIDs); err != nil {
			return err
		}
	}
	s.res.Recipients = userRefs(users, userNames)
	s.res.Subscriptions = make([]SimulateSubscription, 0, len(hits))
	for _, h := range hits {
		item := SimulateSubscription{ID: h.sub.ID, Name: h.sub.Spec.Name, Recipients: make([]NamedRef, 0, len(h.recipients))}
		for _, id := range h.recipients {
			name := userNames[id]
			if isGroupRecipient(id) {
				name = id
			}
			item.Recipients = append(item.Recipients, NamedRef{ID: id, Name: name})
		}
		s.res.Subscriptions = append(s.res.Subscriptions, item)
	}
	s.res.Escalation = make([]SimulateLevel, 0, len(levels))
	for i, l := range levels {
		s.res.Escalation = append(s.res.Escalation, SimulateLevel{
			Level: int32(i + 1), AfterM: l.level.AfterM, Trigger: l.level.Trigger, Recipients: userRefs(l.users, userNames), // #nosec G115 -- 至多 MaxEscalationLevels 级
		})
	}
	if s.res.RecipientNotes, err = s.noteTexts(ctx, notes, ev); err != nil {
		return err
	}
	if s.res.RouteMatched, err = s.uc.d.Routes.RouteMatched(ctx, mc.EventAlertFiring, ev.Severity, ev.Labels); err != nil {
		return err
	}
	switch {
	case ev.Outcome != OutcomeNotify:
		s.stage(StageNotify, StageSkip, "事件不会通知（%s）；下面列出的是假如通知时会解析出的对象", ev.Reason)
	case !s.res.RouteMatched:
		s.stage(StageNotify, StageWarn, "通知管理里没有路由能匹配这条规则的告警事件，通知不会被投递")
	case len(users) == 0:
		s.stage(StageNotify, StageWarn, "没有解析到通知对象：事件不带收件人，交由通知管理的路由与订阅决定发给谁")
	case len(notes) > 0:
		s.stage(StageNotify, StageWarn, "解析出 %d 个通知对象，命中 %d 条订阅；部分通知对象没有解析到人，见说明", len(users), len(hits))
	default:
		s.stage(StageNotify, StagePass, "解析出 %d 个通知对象，命中 %d 条订阅", len(users), len(hits))
	}
	return nil
}

// noteTexts 把解析通知对象时的说明写成中文（带对象名称；各类名称各查一次）。
func (s *simulation) noteTexts(ctx context.Context, notes []ResolveNote, ev *SimulateEvent) ([]string, error) {
	if len(notes) == 0 {
		return []string{}, nil
	}
	var scheduleIDs, deptIDs []string
	needGroups := false
	for _, n := range notes {
		switch n.Kind {
		case NoteScheduleEmpty:
			scheduleIDs = append(scheduleIDs, n.ID)
		case NoteDeptNoLeader:
			deptIDs = append(deptIDs, n.ID)
		case NoteOncallGroupNoAdmin:
			needGroups = true
		}
	}
	scheduleNames, deptNames, groupNames := map[string]string{}, map[string]string{}, map[string]string{}
	var err error
	if scheduleIDs = uniq(scheduleIDs); len(scheduleIDs) > 0 {
		if scheduleNames, err = s.uc.d.Schedules.ScheduleNames(ctx, scheduleIDs); err != nil {
			return nil, err
		}
	}
	if deptIDs = uniq(deptIDs); len(deptIDs) > 0 {
		if deptNames, err = s.uc.d.Dir.DeptNames(ctx, deptIDs); err != nil {
			return nil, err
		}
	}
	if needGroups && s.uc.d.Groups != nil {
		groups, err := s.uc.d.Groups.Groups(ctx)
		if err != nil {
			return nil, err
		}
		for _, g := range groups {
			groupNames[g.ID] = g.Name
		}
	}
	label := func(id string, names map[string]string) string {
		if name := names[id]; name != "" {
			return name
		}
		return id
	}
	out := make([]string, 0, len(notes))
	for _, n := range notes {
		text := ""
		switch n.Kind {
		case NoteScheduleEmpty:
			text = "值班表「" + label(n.ID, scheduleNames) + "」当前无人值班（或已停用）"
		case NoteDeptNoLeader:
			text = "部门「" + label(n.ID, deptNames) + "」及其上级部门没有可用的负责人"
		case NoteOncallGroupNoAdmin:
			text = "值班分组「" + label(n.ID, groupNames) + "」没有可用的管理员"
		case NoteCIOwnerNotUser:
			name := n.ID
			if ev.ci != nil {
				name = ev.ci.Name
			}
			text = "资源「" + name + "」的负责人不是可用的系统用户"
		case NoteCINotLinked:
			text = "规则要求通知资源负责人，但事件没有关联到资源"
		case NoteUsersInactive:
			text = "部分通知对象已停用或不存在，已略过"
		}
		if text != "" && !slices.Contains(out, text) {
			out = append(out, text)
		}
	}
	return out, nil
}

// send 真实发送一条带 [TEST] 的通知：只发给规则通知对象解析出的用户（不发给订阅者，不触发升级与事件
// 动作）；一个事务，经通知域写入。不写告警表、发件箱、时间线与通知记录。
func (s *simulation) send(ctx context.Context, want bool, ev *SimulateEvent) error {
	switch {
	case !want:
		s.stage(StageSend, StageSkip, "干跑：没有发送测试通知")
		return nil
	case ev.Outcome != OutcomeNotify:
		s.stage(StageSend, StageSkip, "事件不会通知，没有发送测试通知")
		return nil
	}
	value := ev.Value
	p := buildPayload(payloadInput{
		Alert: &Alert{
			RuleID: s.ruleID, RuleName: s.spec.Name, DatasourceName: s.ds.Name, Severity: ev.Severity,
			Labels: ev.Labels, Annotations: ev.Annotations, Expr: s.exprOf(ev.Severity), Value: &value, FirstFireTime: s.now,
		},
		Timezone: s.spec.Effective.Timezone, GroupName: s.scope.GroupName(s.spec.GroupID), SiteURL: s.uc.siteURL,
		Seq: 1, Now: s.now, CI: ev.ciEntry(),
	})
	// 没有对应的告警事件：链接指向规则页，不带事件 ID。
	p.Test, p.AlertID, p.AlertURL = true, "", s.uc.siteURL+simulateRulePath
	if s.ruleID == unsavedRuleID {
		p.RuleID = ""
	}
	fitted, err := fitPayload(p)
	if err != nil {
		return fmt.Errorf("encode test notify payload: %w", err)
	}
	body := events.MonitorAlert{Event: mc.EventAlertFiring, NotifyPayload: fitted}
	// 每次调用一个新的去重键：重复点击都会发出。
	nonce, err := idgen.NewID()
	if err != nil {
		return err
	}
	title := truncateBytes(simulateTestPrefix+alertTitle(s.spec.Name, ev.Labels), maxTitleBytes)
	recipients := make([]string, 0, len(s.res.Recipients))
	for _, r := range s.res.Recipients {
		recipients = append(recipients, r.ID)
	}
	chunks := [][]string{nil}
	if len(recipients) > 0 {
		chunks = slices.Collect(slices.Chunk(recipients, maxEventRecipients))
	}
	ids := make([]string, 0, len(chunks))
	err = s.uc.d.Txm.WithinTx(ctx, func(tx txrun.Tx) error {
		ids = ids[:0]
		for i, chunk := range chunks {
			out, err := s.uc.d.Events.NotifyEvent(ctx, tx, biznotify.Notice{
				BizID: mc.NotifyBizID, Severity: ev.Severity, Title: title, Payload: body,
				DedupKey: "monitor:test:" + strings.ReplaceAll(nonce, "-", "") + ":" + fmt.Sprint(i), Recipients: chunk,
			})
			if err != nil {
				return err
			}
			ids = append(ids, out.ID)
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.res.Sent, s.res.NotifyEventIDs = true, ids
	s.stage(StageSend, StagePass, "测试通知已写入通知管道（标题带 [TEST]），可到「通知管理 → 事件」查看投递情况")
	return nil
}

// exprOf 该级别对应的查询表达式。
func (s *simulation) exprOf(severity int32) string {
	for _, q := range s.spec.Queries {
		if q.Severity == severity {
			return q.Expr
		}
	}
	return ""
}
