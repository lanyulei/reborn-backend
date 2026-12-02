package biz

import (
	"cmp"
	"context"
	"maps"
	"slices"

	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/monitorpipeline"
)

func (s *simulation) pipeline(samples []simSample) []*SimulateEvent {
	events := make([]*SimulateEvent, 0, len(samples))
	kept := map[string]*SimulateEvent{}
	templates := make(map[string]*monitorpipeline.Template, len(s.spec.Annotations))
	for name, text := range s.spec.Annotations {
		t, err := monitorpipeline.CompileTemplate(text)
		if err != nil {
			t = nil
		}
		templates[name] = t
	}
	for _, sm := range samples {
		// 克隆：查询结果的标签归查询方所有，这里要就地改写。
		labels := maps.Clone(sm.labels)
		if labels == nil {
			labels = map[string]string{}
		}
		delete(labels, "__name__")
		maps.Copy(labels, s.spec.Labels)
		ev := &SimulateEvent{SourceLabels: maps.Clone(labels), Severity: sm.severity, Value: sm.value, Outcome: OutcomeNotify}
		s.pipe.Relabel(labels)
		ev.relabeled = !maps.Equal(labels, ev.SourceLabels)
		fpSeverity := sm.severity
		if s.spec.LevelInhibit {
			fpSeverity = 0
		}
		ev.Fingerprint = mc.Fingerprint(s.ruleID, s.ds.ID, labels, fpSeverity)
		res := s.pipe.Resolve(labels, sm.value, s.cis)
		ev.Labels, ev.CIStatus, ev.dropErr, ev.verdict, ev.maintenance, ev.ci = labels, res.CIStatus.String(), res.DropErr, res.Verdict, res.Maintenance, res.CI
		if res.CI != nil {
			ev.CI = &NamedRef{ID: res.CI.ID, Name: res.CI.Name}
		}
		if res.DropErr != nil {
			ev.Reason = "条件丢弃表达式执行出错（事件不丢弃）：" + truncate(res.DropErr.Error(), 200)
		}
		ev.Annotations = make(map[string]string, len(templates))
		for name, t := range templates {
			ev.Annotations[name] = templateErrorText
			if t != nil {
				if text, err := t.Render(labels, sm.value); err == nil {
					ev.Annotations[name] = text
				}
			}
		}
		events = append(events, ev)
		switch res.Verdict {
		case monitorpipeline.Dropped:
			ev.Outcome, ev.Reason = OutcomeDropped, "条件丢弃表达式的结果为 true"
			continue
		case monitorpipeline.OutOfScope:
			ev.Outcome, ev.Reason = OutcomeOutOfScope, "事件没有关联到资源，或关联的资源不满足规则限定的模型 / 环境 / 标签"
			continue
		case monitorpipeline.Keep:
		}
		prev, dup := kept[ev.Fingerprint]
		switch {
		case !dup:
			kept[ev.Fingerprint] = ev
		case ev.Severity > prev.Severity:
			prev.Outcome, prev.Reason = OutcomeLevelInhibited, "同一序列同时命中了更高级别的查询"
			kept[ev.Fingerprint] = ev
		default:
			// 同级别的重复序列只留先出现的一条；低级别被抑制。
			ev.Outcome, ev.Reason = OutcomeLevelInhibited, "同一序列同时命中了更高级别的查询"
		}
	}
	return events
}

// compiledSimMute 一条对本规则此刻生效的屏蔽规则。
type compiledSimMute struct {
	mute *Mute
	c    criteria
}

// activeMutes 对「该规则 + 该数据源」此刻生效的屏蔽规则，强者在前（屏蔽事件先于只屏蔽通知，同一方式按
// ID 升序）——与引擎的判定同一口径：作用分组覆盖规则所在分组（含上级）或全局、限定的规则 / 数据源命中、
// 启用且在屏蔽时间内；匹配条件非法的不生效。
func (s *simulation) activeMutes(ctx context.Context) ([]compiledSimMute, error) {
	filter := MuteFilter{Groups: GroupFilter{IDs: s.scope.Ancestors(s.spec.GroupID)}, IncludeGlobal: true, Live: true}
	mutes, _, err := s.uc.d.Mutes.List(ctx, filter, 1, maxMuteScan)
	if err != nil {
		return nil, err
	}
	out := make([]compiledSimMute, 0, len(mutes))
	for _, m := range mutes {
		sp := &m.Spec
		if muteState(sp, s.now) != MuteStateActive ||
			(len(sp.RuleIDs) > 0 && !slices.Contains(sp.RuleIDs, s.ruleID)) ||
			(len(sp.DatasourceIDs) > 0 && !slices.Contains(sp.DatasourceIDs, s.ds.ID)) {
			continue
		}
		ms, err := mc.CompileMatchers(sp.Matchers)
		if err != nil {
			continue
		}
		out = append(out, compiledSimMute{mute: m, c: criteria{severities: sp.Severities, matchers: ms}})
	}
	slices.SortFunc(out, func(a, b compiledSimMute) int {
		return cmp.Or(cmp.Compare(b.mute.Spec.Mode, a.mute.Spec.Mode), cmp.Compare(a.mute.ID, b.mute.ID))
	})
	return out, nil
}

// inhibitSnapshot 抑制索引：全部启用的抑制规则 + 此刻告警中且未被抑制的事件（不含本规则自己的）。
func (s *simulation) inhibitSnapshot(ctx context.Context) (*monitorpipeline.InhibitSnapshot, map[string]string, error) {
	inhibits, err := s.uc.d.Inhibits.ListEnabled(ctx, simulateMaxInhibits)
	if err != nil {
		return nil, nil, err
	}
	rules := make([]monitorpipeline.InhibitRule, 0, len(inhibits))
	names := make(map[string]string, len(inhibits))
	for _, in := range inhibits {
		path := ""
		if in.Spec.GroupID != "" {
			g, ok := s.scope.Group(in.Spec.GroupID)
			if !ok {
				continue // 作用分组已删除
			}
			path = g.Path
		}
		names[in.ID] = in.Spec.Name
		rules = append(rules, monitorpipeline.InhibitRule{
			ID: in.ID, GroupPath: path, Source: in.Spec.Source, Target: in.Spec.Target, Equal: in.Spec.EqualLabels,
		})
	}
	notInhibited := false
	active, err := s.uc.d.Alerts.Scan(ctx, AlertFilter{
		Groups: GroupFilter{All: true}, Statuses: []int32{mc.AlertFiring}, Inhibited: &notInhibited,
	}, simulateSnapshotLimit)
	if err != nil {
		return nil, nil, err
	}
	refs := make([]monitorpipeline.AlertRef, 0, len(active))
	for _, a := range active {
		if a.RuleID == s.ruleID {
			continue
		}
		g, _ := s.scope.Group(a.GroupID)
		refs = append(refs, monitorpipeline.AlertRef{ID: a.ID, RuleID: a.RuleID, GroupPath: g.Path, Severity: a.Severity, Labels: a.Labels, CIID: a.CIID})
	}
	return monitorpipeline.CompileInhibits(rules).Snapshot(refs), names, nil
}

// suppress 对还会产生事件的样本判定抑制与屏蔽。去向的优先级与引擎一致：屏蔽事件 > 被抑制 > 只屏蔽
// 通知 > 资源维护态。
func (s *simulation) suppress(ctx context.Context, events []*SimulateEvent) error {
	mutes, err := s.activeMutes(ctx)
	if err != nil {
		return err
	}
	snap, inhibitNames, err := s.inhibitSnapshot(ctx)
	if err != nil {
		return err
	}
	group, _ := s.scope.Group(s.spec.GroupID)
	for _, ev := range events {
		if ev.Outcome != OutcomeNotify {
			continue
		}
		ref := monitorpipeline.AlertRef{RuleID: s.ruleID, GroupPath: group.Path, Severity: ev.Severity, Labels: ev.Labels}
		if ev.ci != nil {
			ref.CIID = ev.ci.ID
		}
		hit, inhibited := snap.Match(&ref)
		if !inhibited && s.spec.TopologyInhibit && ev.ci != nil {
			upstream := slices.DeleteFunc(slices.Clone(ev.ci.UpstreamIDs), func(id string) bool { return id == ev.ci.ID })
			hit, inhibited = snap.Upstream(upstream)
		}
		probe := &Alert{Severity: ev.Severity, Labels: ev.Labels}
		for _, m := range mutes {
			if m.c.match(probe) {
				ev.MuteID, ev.muteMode, ev.muteName = m.mute.ID, m.mute.Spec.Mode, m.mute.Spec.Name
				break
			}
		}
		if inhibited {
			ev.InhibitID, ev.InhibitAlertID, ev.inhibitKind = hit.InhibitID, hit.AlertID, hit.Kind
		}
		switch {
		case ev.muteMode == mc.MuteModeEvent:
			ev.Outcome, ev.Reason = OutcomeMutedEvent, "命中屏蔽规则「"+ev.muteName+"」（屏蔽事件：不产生事件）"
		case inhibited && hit.Kind == mc.InhibitTopology:
			ev.Outcome, ev.Reason = OutcomeInhibited, "关联资源的上游资源正在告警（拓扑抑制）"
		case inhibited:
			ev.Outcome, ev.Reason = OutcomeInhibited, "命中抑制规则「"+inhibitNames[hit.InhibitID]+"」"
		case ev.muteMode == mc.MuteModeNotify:
			ev.Outcome, ev.Reason = OutcomeMutedNotify, "命中屏蔽规则「"+ev.muteName+"」（只屏蔽通知）"
		case ev.maintenance:
			ev.Outcome, ev.Reason = OutcomeMaintenance, "关联的资源处于维护态，只屏蔽通知"
		}
	}
	return nil
}

// ciStatusText 关联结论的说明。
var ciStatusText = map[string]string{
	monitorpipeline.CIDisabled.String():    "规则关闭了资源关联",
	monitorpipeline.CINoLabel.String():     "事件上没有用于关联资源的标签",
	monitorpipeline.CINotFound.String():    "没有找到与标签取值对应的资源",
	monitorpipeline.CIAmbiguous.String():   "标签取值对应到多个资源，不关联（可在规则里限定模型来消歧）",
	monitorpipeline.CIUnavailable.String(): "资源索引尚未同步，暂时无法关联资源",
}

// pipelineStages 针对一个事件给出 relabel 至 mute 各阶段的结论。事件在某一步被拦下后，其后依赖它的阶段
// 记为未执行。
func (s *simulation) pipelineStages(ev *SimulateEvent) {
	switch {
	case len(s.spec.Relabel) == 0:
		s.stage(StageRelabel, StageSkip, "规则没有配置标签改写")
	case ev.relabeled:
		s.stage(StageRelabel, StagePass, "标签改写生效，事件标签已按规则改写（指纹按改写后的标签计算）")
	default:
		s.stage(StageRelabel, StagePass, "标签改写没有改动这个事件的标签")
	}
	switch ev.CIStatus {
	case monitorpipeline.CIMatched.String():
		s.stage(StageCI, StagePass, "已关联资源「%s」，并写入 ci_ 开头的富化标签", ev.ci.Name)
	case monitorpipeline.CIDisabled.String():
		s.stage(StageCI, StageSkip, "%s", ciStatusText[ev.CIStatus])
	default:
		s.stage(StageCI, StageWarn, "%s", ciStatusText[ev.CIStatus])
	}
	switch {
	case s.spec.DropExpr == "":
		s.stage(StageDrop, StageSkip, "规则没有配置条件丢弃")
	case ev.dropErr != nil:
		s.stage(StageDrop, StageError, "条件丢弃表达式执行出错，事件不丢弃：%s", truncate(ev.dropErr.Error(), 200))
	case ev.verdict == monitorpipeline.Dropped:
		s.stage(StageDrop, StageBlock, "条件丢弃表达式的结果为 true，事件被丢弃")
	default:
		s.stage(StageDrop, StagePass, "条件丢弃表达式的结果不是 true，事件保留")
	}
	blocked := ev.verdict == monitorpipeline.Dropped
	skip := func(stage string) { s.stage(stage, StageSkip, "事件已在前面的阶段被拦下，未执行") }
	switch {
	case !s.spec.ResourceScope.Enabled:
		s.stage(StageScope, StageSkip, "规则没有限定资源范围")
	case blocked:
		skip(StageScope)
	case ev.verdict == monitorpipeline.OutOfScope:
		s.stage(StageScope, StageBlock, "%s，不产生事件", ev.Reason)
	default:
		s.stage(StageScope, StagePass, "关联的资源在规则限定的资源范围内")
	}
	blocked = blocked || ev.verdict == monitorpipeline.OutOfScope
	switch {
	case !s.spec.LevelInhibit || len(s.spec.Queries) < 2:
		s.stage(StageLevelInhibit, StageSkip, "规则只有一档级别，或没有开启级别抑制")
	case blocked:
		skip(StageLevelInhibit)
	case ev.Outcome == OutcomeLevelInhibited:
		s.stage(StageLevelInhibit, StageBlock, "%s，只保留最高级别的事件", ev.Reason)
	default:
		s.stage(StageLevelInhibit, StagePass, "这是该序列命中的最高级别")
	}
	if blocked = blocked || ev.Outcome == OutcomeLevelInhibited; blocked {
		skip(StageInhibit)
		skip(StageMute)
		return
	}
	switch ev.inhibitKind {
	case mc.InhibitRule, mc.InhibitTopology:
		reason := ev.Reason
		if ev.Outcome != OutcomeInhibited {
			reason = "同时命中了抑制"
		}
		s.stage(StageInhibit, StageBlock, "%s：事件照常产生并留档，但不通知、不升级", reason)
	default:
		s.stage(StageInhibit, StagePass, "没有被抑制规则或上游资源的告警抑制")
	}
	switch {
	case ev.muteMode == mc.MuteModeEvent:
		s.stage(StageMute, StageBlock, "命中屏蔽规则「%s」（屏蔽事件）：不产生事件", ev.muteName)
	case ev.muteMode == mc.MuteModeNotify:
		s.stage(StageMute, StageBlock, "命中屏蔽规则「%s」（只屏蔽通知）：事件照常产生，但不通知", ev.muteName)
	case ev.maintenance:
		s.stage(StageMute, StageBlock, "关联的资源处于维护态：事件照常产生，但不通知")
	default:
		s.stage(StageMute, StagePass, "没有命中屏蔽规则")
	}
}

// userRefs 用户 ID → NamedRef（保持顺序）。
