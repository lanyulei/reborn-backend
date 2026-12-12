package testfake

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---- 告警事件与通知记录 ----

type monitorAlertView struct{ s *MonitorStore }

// Alerts 返回告警事件仓储视图。
func (s *MonitorStore) Alerts() biz.AlertRepo { return monitorAlertView{s} }

func (v monitorAlertView) match(a *biz.Alert, f biz.AlertFilter) bool {
	switch {
	case !inGroups(f.Groups, a.GroupID),
		len(f.Statuses) > 0 && !slices.Contains(f.Statuses, a.Status),
		len(f.RuleIDs) > 0 && !slices.Contains(f.RuleIDs, a.RuleID),
		len(f.DatasourceIDs) > 0 && !slices.Contains(f.DatasourceIDs, a.DatasourceID),
		len(f.Severities) > 0 && !slices.Contains(f.Severities, a.Severity),
		f.Muted != nil && a.Muted != *f.Muted,
		f.Fingerprint != "" && a.Fingerprint != f.Fingerprint,
		f.Keyword != "" && !strings.Contains(a.RuleName, f.Keyword),
		f.FireStart != nil && a.FirstFireTime.Before(*f.FireStart),
		f.FireEnd != nil && a.FirstFireTime.After(*f.FireEnd),
		f.FireAfter != nil && cmp.Or(a.FirstFireTime.Compare(f.FireAfter.FirstFireTime), cmp.Compare(a.ID, f.FireAfter.ID)) <= 0,
		f.HistorySince != nil && a.Status != mc.AlertFiring && a.LastFireTime.Before(*f.HistorySince):
		return false
	}
	for k, val := range f.Labels {
		if a.Labels[k] != val {
			return false
		}
	}
	if f.NewSince != nil {
		for _, p := range v.s.alerts {
			if p.Fingerprint == a.Fingerprint && p.ResolveTime != nil && !p.ResolveTime.Before(*f.NewSince) && p.FirstFireTime.Before(*f.NewSince) {
				return false
			}
		}
	}
	switch {
	case f.CIID != "" && a.CIID != f.CIID,
		f.Acked != nil && (a.AckUser != "") != *f.Acked,
		f.Inhibited != nil && a.Inhibited != *f.Inhibited,
		f.AckUserID != "" && a.AckUser != f.AckUserID,
		f.HandleState != 0 && a.HandleState() != f.HandleState:
		return false
	}
	if f.RecipientID != "" {
		notified := slices.ContainsFunc(v.s.logs, func(l *biz.NotifyLog) bool {
			return l.AlertID == a.ID && slices.Contains(l.Recipients, f.RecipientID)
		})
		return notified || (f.OrAckUser && a.AckUser == f.RecipientID)
	}
	return true
}

func (v monitorAlertView) filtered(f biz.AlertFilter) []*biz.Alert {
	var out []*biz.Alert
	for _, a := range v.s.alerts {
		if v.match(a, f) {
			cp := *a
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(a, b *biz.Alert) int {
		if f.FireAfter != nil {
			return cmp.Or(a.FirstFireTime.Compare(b.FirstFireTime), cmp.Compare(a.ID, b.ID))
		}
		// 与 data 层的 listOrder 同一口径：活跃事件在前、按首次触发时间倒序，其后历史事件按最近告警时间倒序。
		key := func(x *biz.Alert) (int, time.Time) {
			if x.Status == mc.AlertFiring {
				return 1, x.FirstFireTime
			}
			return 0, x.LastFireTime
		}
		af, at := key(a)
		bf, bt := key(b)
		return cmp.Or(cmp.Compare(bf, af), bt.Compare(at), cmp.Compare(b.ID, a.ID))
	})
	return out
}

func (v monitorAlertView) List(_ context.Context, f biz.AlertFilter, page, pageSize int64) ([]*biz.Alert, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out, total := pageOf(v.filtered(f), page, pageSize)
	return out, total, nil
}

func (v monitorAlertView) Scan(_ context.Context, f biz.AlertFilter, limit int) ([]*biz.Alert, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	items := v.filtered(f)
	return items[:min(len(items), limit)], nil
}

func (v monitorAlertView) Get(_ context.Context, id string) (*biz.Alert, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	a, ok := v.s.alerts[id]
	if !ok {
		return nil, biz.ErrAlertNotFound
	}
	cp := *a
	return &cp, nil
}

func (v monitorAlertView) Aggregate(_ context.Context, by biz.AggregateBy, f biz.AlertFilter, limit int) ([]*biz.AlertAggregate, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	index := map[string]*biz.AlertAggregate{}
	var total int64
	for _, a := range v.filtered(f) {
		key, name := "", ""
		switch by.Kind {
		case biz.AggregateByRule:
			key, name = a.RuleID, a.RuleName
		case biz.AggregateBySeverity:
			key = string(rune('0' + a.Severity))
		case biz.AggregateByGroup:
			key = a.GroupID
		case biz.AggregateByLabel:
			key = a.Labels[by.Label]
		}
		it, ok := index[key]
		if !ok {
			it = &biz.AlertAggregate{Key: key, Name: name}
			index[key] = it
		}
		it.Count++
		it.MaxSeverity = max(it.MaxSeverity, a.Severity)
		it.SeverityCounts[a.Severity-1]++
		if a.LastFireTime.After(it.LastFireTime) {
			it.LastFireTime = a.LastFireTime
		}
		total++
	}
	out := make([]*biz.AlertAggregate, 0, len(index))
	for _, it := range index {
		out = append(out, it)
	}
	slices.SortFunc(out, func(a, b *biz.AlertAggregate) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.Key, b.Key))
	})
	return out[:min(len(out), limit)], total, nil
}

func (v monitorAlertView) MutedCounts(_ context.Context, muteIDs []string) (map[string]int32, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string]int32{}
	for _, a := range v.s.alerts {
		if a.Status == mc.AlertFiring && a.Muted && slices.Contains(muteIDs, a.MuteID) {
			out[a.MuteID]++
		}
	}
	return out, nil
}

type monitorLogView struct{ s *MonitorStore }

// Logs 返回通知记录读仓储视图。
func (s *MonitorStore) Logs() biz.NotifyLogRepo { return monitorLogView{s} }

func (v monitorLogView) ListByAlert(_ context.Context, alertID string, limit int) ([]*biz.NotifyLog, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var out []*biz.NotifyLog
	for _, l := range v.s.logs {
		if l.AlertID == alertID && len(out) < limit {
			cp := *l
			if sub, ok := v.s.subs[l.SubscriptionID]; ok {
				cp.SubscriptionName = sub.Spec.Name
			}
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (v monitorLogView) IsRecipient(_ context.Context, alertID, userID string) (bool, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	return slices.ContainsFunc(v.s.logs, func(l *biz.NotifyLog) bool {
		return l.AlertID == alertID && slices.Contains(l.Recipients, userID)
	}), nil
}

func (v monitorLogView) AlertOfNotifyEvent(_ context.Context, notifyEventID string, since time.Time) (string, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	for _, l := range v.s.logs {
		if slices.Contains(l.NotifyEventIDs, notifyEventID) && !l.CreateTime.Before(since) {
			return l.AlertID, nil
		}
	}
	return "", nil
}

func (v monitorLogView) NotifyEventIDs(_ context.Context, alertID string, since time.Time) ([]string, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	var out []string
	for _, l := range v.s.logs {
		if l.AlertID != alertID || l.CreateTime.Before(since) {
			continue
		}
		for _, id := range l.NotifyEventIDs {
			if !slices.Contains(out, id) {
				out = append(out, id)
			}
		}
	}
	return out, nil
}

func (v monitorLogView) SubscriptionHits(_ context.Context, ids []string, since time.Time) (map[string]biz.SubscriptionHit, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string]biz.SubscriptionHit{}
	for _, l := range v.s.logs {
		if l.SubscriptionID == "" || !slices.Contains(ids, l.SubscriptionID) {
			continue
		}
		h := out[l.SubscriptionID]
		if l.CreateTime.After(h.LastTime) {
			h.LastTime = l.CreateTime
		}
		if !l.CreateTime.Before(since) {
			h.Count++
		}
		out[l.SubscriptionID] = h
	}
	return out, nil
}

// ---- 屏蔽规则 ----

type monitorMuteView struct{ s *MonitorStore }

// Mutes 返回屏蔽规则仓储视图。
func (s *MonitorStore) Mutes() biz.MuteRepo { return monitorMuteView{s} }

func (v monitorMuteView) List(_ context.Context, f biz.MuteFilter, page, pageSize int64) ([]*biz.Mute, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	now := v.s.now()
	var items []*biz.Mute
	for _, m := range v.s.mutes {
		s := &m.Spec
		expired := s.EndTime != nil && !now.Before(*s.EndTime)
		switch {
		case s.GroupID == "" && !f.IncludeGlobal,
			s.GroupID != "" && !inGroups(f.Groups, s.GroupID),
			f.Keyword != "" && !strings.Contains(s.Name+s.Reason, f.Keyword),
			f.Enabled != nil && s.Enabled != *f.Enabled,
			f.Mode != nil && s.Mode != *f.Mode,
			f.State == biz.MuteStateDisabled && s.Enabled,
			f.State == biz.MuteStateExpired && (!s.Enabled || !expired),
			f.Live && (!s.Enabled || expired):
			continue
		}
		cp := *m
		items = append(items, &cp)
	}
	slices.SortFunc(items, func(a, b *biz.Mute) int { return cmp.Compare(b.ID, a.ID) })
	out, total := pageOf(items, page, pageSize)
	return out, total, nil
}

func (v monitorMuteView) Get(_ context.Context, id string) (*biz.Mute, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	m, ok := v.s.mutes[id]
	if !ok {
		return nil, biz.ErrMuteNotFound
	}
	cp := *m
	return &cp, nil
}

func (v monitorMuteView) Names(_ context.Context, ids []string) (map[string]string, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	out := map[string]string{}
	for _, id := range ids {
		if m, ok := v.s.mutes[id]; ok {
			out[id] = m.Spec.Name
		}
	}
	return out, nil
}

func (v monitorMuteView) Create(_ context.Context, m *biz.Mute, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cp := *m
	cp.Version, cp.CreateUser, cp.UpdateUser, cp.CreateTime, cp.UpdateTime = 1, actor, actor, v.s.now(), v.s.now()
	v.s.mutes[m.ID] = &cp
	v.s.cfg[mc.CfgMute]++
	return nil
}

func (v monitorMuteView) Update(_ context.Context, m *biz.Mute, expectVersion int32, actor string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.mutes[m.ID]
	if !ok {
		return biz.ErrMuteNotFound
	}
	if cur.Version != expectVersion {
		return biz.ErrVersionConflict
	}
	cur.Spec, cur.Version, cur.UpdateUser, cur.UpdateTime = m.Spec, cur.Version+1, actor, v.s.now()
	v.s.cfg[mc.CfgMute]++
	return nil
}

func (v monitorMuteView) Delete(_ context.Context, id string, expectVersion int32, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.mutes[id]
	if !ok {
		return biz.ErrMuteNotFound
	}
	if cur.Version != expectVersion {
		return biz.ErrVersionConflict
	}
	delete(v.s.mutes, id)
	v.s.cfg[mc.CfgMute]++
	return nil
}

// ---- 订阅规则 ----

type monitorSubscriptionView struct{ s *MonitorStore }

// Subscriptions 返回订阅规则仓储视图。
func (s *MonitorStore) Subscriptions() biz.SubscriptionRepo { return monitorSubscriptionView{s} }

func intersects(a, b []string) bool {
	return slices.ContainsFunc(a, func(x string) bool { return slices.Contains(b, x) })
}

func (v monitorSubscriptionView) sorted(keep func(*biz.Subscription) bool) []*biz.Subscription {
	var out []*biz.Subscription
	for _, s := range v.s.subs {
		if keep(s) {
			cp := *s
			out = append(out, &cp)
		}
	}
	slices.SortFunc(out, func(a, b *biz.Subscription) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

func (v monitorSubscriptionView) List(_ context.Context, f biz.SubscriptionFilter, page, pageSize int64) ([]*biz.Subscription, int64, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	items := v.sorted(func(s *biz.Subscription) bool {
		switch {
		case f.OwnerID != "" && s.OwnerID != f.OwnerID,
			f.OwnerID == "" && !f.Groups.All && s.OwnerID != f.ViewerID && !intersects(s.Spec.GroupIDs, f.Groups.IDs),
			len(f.CoverGroupIDs) > 0 && !intersects(s.Spec.GroupIDs, f.CoverGroupIDs),
			f.Keyword != "" && !strings.Contains(s.Spec.Name, f.Keyword),
			f.Enabled != nil && s.Spec.Enabled != *f.Enabled:
			return false
		}
		return true
	})
	out, total := pageOf(items, page, pageSize)
	return out, total, nil
}

func (v monitorSubscriptionView) Get(_ context.Context, id string) (*biz.Subscription, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	s, ok := v.s.subs[id]
	if !ok {
		return nil, biz.ErrSubscriptionNotFound
	}
	cp := *s
	return &cp, nil
}

func (v monitorSubscriptionView) ListCandidates(_ context.Context, c biz.SubscriptionCandidate, limit int) ([]*biz.Subscription, int, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	items := v.sorted(func(sub *biz.Subscription) bool {
		s := &sub.Spec
		event := s.OnFiring
		if c.Resolved {
			event = s.OnResolved
		}
		return s.Enabled && event && (s.FollowRepeat || !c.RepeatOnly) && intersects(s.GroupIDs, c.GroupIDs) &&
			(len(s.RuleIDs) == 0 || slices.Contains(s.RuleIDs, c.RuleID)) &&
			(len(s.DatasourceIDs) == 0 || slices.Contains(s.DatasourceIDs, c.DatasourceID)) && slices.Contains(s.Severities, c.Severity)
	})
	return items[:min(len(items), limit)], len(items), nil
}

func (v monitorSubscriptionView) Create(_ context.Context, s *biz.Subscription) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	for _, g := range s.Spec.GroupIDs {
		if _, ok := v.s.groups[g]; !ok {
			return biz.ErrGroupNotFound
		}
	}
	cp := *s
	cp.Version, cp.CreateTime, cp.UpdateTime = 1, v.s.now(), v.s.now()
	v.s.subs[s.ID] = &cp
	return nil
}

func (v monitorSubscriptionView) Update(_ context.Context, s *biz.Subscription, expectVersion int32, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.subs[s.ID]
	if !ok {
		return biz.ErrSubscriptionNotFound
	}
	if cur.Version != expectVersion {
		return biz.ErrVersionConflict
	}
	cur.Spec, cur.Version, cur.UpdateTime = s.Spec, cur.Version+1, v.s.now()
	return nil
}

func (v monitorSubscriptionView) Delete(_ context.Context, id string, expectVersion int32, _ string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	cur, ok := v.s.subs[id]
	if !ok {
		return biz.ErrSubscriptionNotFound
	}
	if cur.Version != expectVersion {
		return biz.ErrVersionConflict
	}
	delete(v.s.subs, id)
	return nil
}

// ---- 发件箱与派发写入 ----

type monitorOutboxView struct{ s *MonitorStore }

// Outbox 返回发件箱与派发写入仓储视图。
func (s *MonitorStore) Outbox() biz.OutboxRepo { return monitorOutboxView{s} }

// ClaimTx 取最早的待派发行；同一事件更早的待派发行存在时不领取后面的（失败退避不模拟）。
func (v monitorOutboxView) ClaimTx(_ context.Context, _ txrun.Tx, exclude []string) (*biz.OutboxItem, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	blocked := map[string]bool{}
	for _, r := range v.s.outbox {
		if r.Status != mc.OutboxPending {
			continue
		}
		if !blocked[r.AlertID] && !slices.Contains(exclude, r.ID) {
			item := r.OutboxItem
			return &item, nil
		}
		blocked[r.AlertID] = true
	}
	return nil, nil
}

func (v monitorOutboxView) row(id string) *MonitorOutboxRow {
	for _, r := range v.s.outbox {
		if r.ID == id {
			return r
		}
	}
	return nil
}

func (v monitorOutboxView) FinishTx(_ context.Context, _ txrun.Tx, id string, status int32, reason string) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if r := v.row(id); r != nil && r.Status == mc.OutboxPending {
		r.Status, r.LastError = status, reason
	}
	return nil
}

func (v monitorOutboxView) Fail(_ context.Context, id, reason string) (bool, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	r := v.row(id)
	if r == nil || r.Status != mc.OutboxPending {
		return false, nil
	}
	r.Attempts++
	r.LastError = reason
	if r.Attempts >= mc.OutboxMaxAttempts {
		r.Status = mc.OutboxDropped
	}
	return r.Status == mc.OutboxDropped, nil
}

func (v monitorOutboxView) InsertLogTx(_ context.Context, _ txrun.Tx, l *biz.NotifyLog) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	if v.s.failCount > 0 {
		v.s.failCount--
		return v.s.failInsert
	}
	cp := *l
	cp.CreateTime = v.s.now()
	v.s.logs = append(v.s.logs, &cp)
	return nil
}

// LockAlertTx implements biz.OutboxRepo（内存实现没有并发的引擎，只读回状态）。
func (v monitorOutboxView) LockAlertTx(_ context.Context, _ txrun.Tx, alertID string) (int32, bool, error) {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	a, ok := v.s.alerts[alertID]
	if !ok {
		return 0, false, nil
	}
	return a.Status, true, nil
}

func (v monitorOutboxView) TouchAlertTx(_ context.Context, _ txrun.Tx, alertID string, seq int32) error {
	v.s.mu.Lock()
	defer v.s.mu.Unlock()
	a, ok := v.s.alerts[alertID]
	if !ok {
		return nil
	}
	a.NotifyCount = max(a.NotifyCount, seq)
	now := v.s.now()
	a.LastNotifyTime = &now
	return nil
}
