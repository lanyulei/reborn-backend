package biz

import (
	"context"
	"slices"
	"time"

	bizincident "github.com/lanyulei/reborn/backend/core/internal/biz/incident"
	bizmonitor "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// monitor
// ---------------------------------------------------------------------------

type incidentAlerts struct {
	feed   bizmonitor.AlertFeedRepo
	alerts bizmonitor.AlertRepo
	events bizmonitor.AlertEventRepo
	scopes *bizmonitor.ScopeUsecase
}

// NewIncidentAlerts 构造告警事件适配器（监控域只读 + 一条「关联故障」说明的回写）。
func NewIncidentAlerts(feed bizmonitor.AlertFeedRepo, alerts bizmonitor.AlertRepo, events bizmonitor.AlertEventRepo,
	scopes *bizmonitor.ScopeUsecase,
) bizincident.Alerts {
	return incidentAlerts{feed: feed, alerts: alerts, events: events, scopes: scopes}
}

func alertRefOf(a *bizmonitor.Alert) *bizincident.AlertRef {
	ref := &bizincident.AlertRef{
		ID: a.ID, RuleID: a.RuleID, RuleName: a.RuleName, GroupID: a.GroupID, Severity: a.Severity, Status: a.Status, Labels: a.Labels,
		CIID: a.CIID, FirstFireTime: a.FirstFireTime, ResolveTime: a.ResolveTime, Muted: a.Muted, Inhibited: a.Inhibited,
	}
	if a.Value != nil {
		ref.Value = mc.FormatValue(*a.Value)
	}
	return ref
}

func (m incidentAlerts) Feed(ctx context.Context, afterSeq int64, limit int) ([]*bizincident.AlertSignal, error) {
	items, err := m.feed.ListAfter(ctx, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	return signalsOf(items), nil
}

func (m incidentAlerts) FeedRange(ctx context.Context, afterSeq, untilSeq int64, exclude []int64, limit int) ([]*bizincident.AlertSignal, error) {
	items, err := m.feed.ListBetween(ctx, afterSeq, untilSeq, exclude, limit)
	if err != nil {
		return nil, err
	}
	return signalsOf(items), nil
}

func (m incidentAlerts) FeedSeqOlderThan(ctx context.Context, untilSeq int64, age time.Duration, span int64) (int64, error) {
	return m.feed.LastSeqOlderThan(ctx, untilSeq, age, span)
}

func signalsOf(items []*bizmonitor.AlertFeedItem) []*bizincident.AlertSignal {
	out := make([]*bizincident.AlertSignal, 0, len(items))
	for _, it := range items {
		out = append(out, &bizincident.AlertSignal{Seq: it.Seq, Kind: it.Type, Time: it.Time, Alert: *alertRefOf(it.Alert)})
	}
	return out
}

func (m incidentAlerts) CountFiring(ctx context.Context, ids []string) (int, error) {
	return m.feed.CountFiring(ctx, ids)
}

// unresolvedChunk AnyUnresolved 逐批读取告警的批大小。
const unresolvedChunk = 500

// AnyUnresolved implements bizincident.Alerts：ids 里是否还有 status = 告警中 的，被屏蔽 / 抑制的也算。
// 监控域的 CountFiring 把被屏蔽 / 抑制的排除在外（那是「是否参与归并」的口径），而本域只有它和 ListByIDs
// 两个批量读：先用 CountFiring 走一条轻量计数——有未屏蔽的告警中事件就已经能下结论（绝大多数调用止步于此）；
// 为 0 时再分批读出告警看状态，遇到第一条告警中的即返回。
func (m incidentAlerts) AnyUnresolved(ctx context.Context, ids []string) (bool, error) {
	n, err := m.feed.CountFiring(ctx, ids)
	if err != nil || n > 0 {
		return n > 0, err
	}
	for chunk := range slices.Chunk(ids, unresolvedChunk) {
		items, err := m.feed.ListByIDs(ctx, chunk)
		if err != nil {
			return false, err
		}
		if slices.ContainsFunc(items, func(a *bizmonitor.Alert) bool { return a.Status == mc.AlertFiring }) {
			return true, nil
		}
	}
	return false, nil
}

func (m incidentAlerts) Get(ctx context.Context, id string) (*bizincident.AlertRef, error) {
	a, err := m.alerts.Get(ctx, id)
	if kerrors.Is(err, bizmonitor.ErrAlertNotFound) {
		return nil, bizincident.ErrAlertNotFound
	}
	if err != nil {
		return nil, err
	}
	return alertRefOf(a), nil
}

func (m incidentAlerts) ListByIDs(ctx context.Context, ids []string) ([]*bizincident.AlertRef, error) {
	items, err := m.feed.ListByIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make([]*bizincident.AlertRef, 0, len(items))
	for _, a := range items {
		out = append(out, alertRefOf(a))
	}
	return out, nil
}

func (m incidentAlerts) RecentFiring(ctx context.Context, since time.Time, limit int) ([]*bizincident.AlertRef, error) {
	items, err := m.alerts.Scan(ctx, bizmonitor.AlertFilter{Groups: bizmonitor.GroupFilter{All: true}, FireStart: &since}, limit)
	if err != nil {
		return nil, err
	}
	out := make([]*bizincident.AlertRef, 0, len(items))
	for _, a := range items {
		out = append(out, alertRefOf(a))
	}
	return out, nil
}

// Reader implements bizincident.Alerts：按监控域的分组数据范围（超级管理员全部可见）；范围只解析一次。
func (m incidentAlerts) Reader(ctx context.Context, userID string) (func(alert *bizincident.AlertRef) bool, error) {
	scope, err := m.scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	return func(alert *bizincident.AlertRef) bool { return scope.IsAdmin() || scope.CanRead(alert.GroupID) }, nil
}

func (m incidentAlerts) Note(ctx context.Context, alertID, operator, text string) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	return m.events.Append(ctx, &bizmonitor.AlertEvent{ID: id, AlertID: alertID, Type: mc.AlertEventIncident, Operator: operator, Detail: mc.AlertEventDetail{Text: text}})
}

type incidentMatchers struct{}

// NewIncidentMatchers 构造标签匹配编译器（kit/monitorcontract，与监控域同一实现）。
func NewIncidentMatchers() bizincident.MatcherCompiler { return incidentMatchers{} }

func (incidentMatchers) Compile(matchers []bizincident.Matcher) (bizincident.MatcherSet, error) {
	if len(matchers) == 0 {
		return (*mc.Matchers)(nil), nil
	}
	in := make([]mc.Matcher, 0, len(matchers))
	for _, m := range matchers {
		in = append(in, mc.Matcher{Label: m.Label, Op: m.Op, Value: m.Value, Values: m.Values})
	}
	return mc.CompileMatchers(in)
}
