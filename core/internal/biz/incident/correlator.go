package biz

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 关联器（功能设计 §3.2 / §11.2）：单实例 tail 监控域的告警时间线（按 seq），按触发规则匹配，归并到活跃故障、
// 候选故障或开新故障；恢复事件触发「关联告警全部恢复」的检查；风暴保护。全部写幂等，崩溃后从游标重放不重复开故障。

const (
	feedCursor   = "alert_feed"
	feedBatch    = 500
	feedLookback = 1000
	// feedLookbackAge / feedLookbackSpan 回看至少覆盖最近这么久写入的事件，至多回看这么多个序号（见 Run）。
	feedLookbackAge  = 5 * time.Minute
	feedLookbackSpan = 50000
	ruleCacheTTL     = 30 * time.Second
	stormWindow      = time.Minute
	feedLagThreshold = 10 * time.Minute
	engineLagDedup   = 30 * time.Minute
	// cursorCommitTimeout 游标 / 已处理序号提交的独立超时（不随停机取消，见 markSeen）。
	cursorCommitTimeout = 10 * time.Second
)

// CorrelatorUsecase 关联器后台用例。
type CorrelatorUsecase struct {
	d        *CoreDeps
	x        *IntegrationDeps
	inc      *IncidentUsecase
	settings *SettingsUsecase
	now      func() time.Time

	rulesAt time.Time
	rules   []*compiledRule
	// lagNotified 上次发出「关联器落后」自监控通知的时间（进程内）。
	lagNotified time.Time
	// idleRounds 连续没有新事件的轮数（进程内）：空闲时回看段每 lookbackIdleEvery 轮才读一次。
	idleRounds int
}

// lookbackIdleEvery 空闲时隔多少轮读一次回看段。回看是为了接住「取号早、提交晚」的事件，这种事件本来就
// 迟到了，再晚几秒处理没有区别；此前空闲时每 2 秒都把回看窗口里的上千条事件读一遍。
const lookbackIdleEvery = 10

// NewCorrelatorUsecase new a CorrelatorUsecase；必填依赖缺失时返回错误。
func NewCorrelatorUsecase(d *CoreDeps, x *IntegrationDeps, inc *IncidentUsecase, settings *SettingsUsecase) (*CorrelatorUsecase, error) {
	const what = "incident correlator usecase"
	if err := d.require(what); err != nil {
		return nil, err
	}
	if err := x.require(what); err != nil {
		return nil, err
	}
	if err := deps.Require(what, map[string]any{"IncidentUsecase": inc, "SettingsUsecase": settings}); err != nil {
		return nil, err
	}
	return newCorrelatorUsecase(d, x, inc, settings), nil
}

// newCorrelatorUsecase 不做必填校验的装配（单元测试用）。
func newCorrelatorUsecase(d *CoreDeps, x *IntegrationDeps, inc *IncidentUsecase, settings *SettingsUsecase) *CorrelatorUsecase {
	return &CorrelatorUsecase{d: d, x: x, inc: inc, settings: settings, now: time.Now}
}

// loadRules 启用的规则（带短缓存），编译匹配器。
func (uc *CorrelatorUsecase) loadRules(ctx context.Context) ([]*compiledRule, error) {
	if uc.rules != nil && uc.now().Sub(uc.rulesAt) < ruleCacheTTL {
		return uc.rules, nil
	}
	rules, err := uc.d.Rules.ListEnabled(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*compiledRule, 0, len(rules))
	for _, r := range rules {
		set, err := uc.x.Matchers.Compile(r.Spec.Match.Matchers)
		if err != nil {
			uc.d.Logger.WarnContext(ctx, "incident correlator: skip rule with invalid matchers", "rule", r.ID, "error", err)
			continue
		}
		out = append(out, &compiledRule{rule: r, matchers: set})
	}
	uc.rules, uc.rulesAt = out, uc.now()
	return out, nil
}

// Run 处理一批告警事件，返回处理条数。由 loop.Leader 保证单实例执行。
//
// 两段读取：先回看游标之前的事件（覆盖「取号早、提交晚」的事务）——至少 feedLookback 个序号，并且覆盖最近
// feedLookbackAge 内写入的全部事件（封顶 feedLookbackSpan 个序号）。只按条数回看的话，告警风暴里一个提交得晚的
// 事务等它提交时序号早已滑出窗口，那条触发 / 恢复就再也读不到了。只处理 incident_feed_seen
// 里没有记录的序号——否则每轮重放会把解除关联的告警重新归并、把已关闭的故障重开、重建已忽略的候选并不断刷新候选的
// update_time 让它永不过期；再向前读游标之后的全部事件并据此推进游标——回看段不参与推进，否则回看窗口里堆满事件时
// 游标会原地不动。前向处理过的序号与游标在同一事务里记为已处理；回看补处理的逐条记录；滑出回看窗口的记录每轮清理。
// 单条处理失败：游标停在它之前（下一轮从它重试），错误上抛给循环记录与退避；回看段的失败只停回看段，前向段照常处理。
// 失败的事件已落后超过 feedLagThreshold 时发一条自监控通知（进程内去重）。
func (uc *CorrelatorUsecase) Run(ctx context.Context) (int, error) {
	cursor, err := uc.d.Cursor.Get(ctx, feedCursor)
	if err != nil {
		return 0, err
	}
	forward, err := uc.x.Alerts.Feed(ctx, cursor, feedBatch)
	if err != nil {
		return 0, err
	}
	// 有新事件、或空闲满 lookbackIdleEvery 轮，才读回看段。
	var lookback []*AlertSignal
	lookbackFrom := max(cursor-feedLookback, 0)
	readLookback := len(forward) > 0 || uc.idleRounds >= lookbackIdleEvery-1
	if readLookback {
		older, err := uc.x.Alerts.FeedSeqOlderThan(ctx, cursor, feedLookbackAge, feedLookbackSpan)
		if err != nil {
			return 0, err
		}
		lookbackFrom = max(min(lookbackFrom, older), 0)
		// 已处理的序号交给读取去排除：窗口里绝大多数都处理过，limit 只该数没处理的。
		seen, err := uc.d.Cursor.Seen(ctx, lookbackFrom, cursor)
		if err != nil {
			return 0, err
		}
		exclude := make([]int64, 0, len(seen))
		for seq := range seen {
			exclude = append(exclude, seq)
		}
		if lookback, err = uc.x.Alerts.FeedRange(ctx, lookbackFrom, cursor, exclude, feedLookback); err != nil {
			return 0, err
		}
	}
	if len(lookback) == 0 && len(forward) == 0 {
		if readLookback {
			uc.idleRounds = 0
		} else {
			uc.idleRounds++
		}
		return 0, nil
	}
	uc.idleRounds = 0
	rules, err := uc.loadRules(ctx)
	if err != nil {
		return 0, err
	}
	settings, err := uc.settings.Get(ctx)
	if err != nil {
		return 0, err
	}
	processed := 0
	// runErr 本轮第一条处理失败的错误，stuck 是那条事件。
	var runErr error
	var stuck *AlertSignal
	for _, s := range lookback {
		if err := uc.handle(ctx, s, rules, settings); err != nil {
			uc.d.Logger.ErrorContext(ctx, "incident correlator: handle signal", "seq", s.Seq, "alert", s.Alert.ID, "kind", s.Kind, "error", err)
			// 回看段的失败不挡住前向段：这条没记为已处理，下一轮照样重试；此前直接返回，一条迟到事件持续失败时
			// 游标之后的新事件一条也处理不了。回看补的本来就是乱序到达的事件，handle 按告警当前状态判断，不依赖先后。
			runErr, stuck = err, s
			break
		}
		if err := uc.markSeen(ctx, []int64{s.Seq}, 0); err != nil {
			return processed, err
		}
		processed++
	}
	maxSeq := cursor
	done := make([]int64, 0, len(forward))
	for _, s := range forward {
		if err := uc.handle(ctx, s, rules, settings); err != nil {
			uc.d.Logger.ErrorContext(ctx, "incident correlator: handle signal", "seq", s.Seq, "alert", s.Alert.ID, "kind", s.Kind, "error", err)
			if runErr == nil {
				runErr, stuck = err, s
			}
			break
		}
		maxSeq = max(maxSeq, s.Seq)
		done = append(done, s.Seq)
		processed++
	}
	if maxSeq > cursor {
		// 停机打断在这里最常见（handle 带着取消的 ctx 返回错误、跳出循环）：已处理的位置照样提交，否则重启后从旧
		// 游标把这些事件再处理一遍。
		if err := uc.markSeen(ctx, done, maxSeq); err != nil {
			return processed, err
		}
	}
	// 只清已滑出回看窗口的记录：窗口起点按时间算（lookbackFrom），按条数清会把窗口里还要用的记录删掉。
	// 没读回看段的轮次 lookbackFrom 是按条数的保守值，可能高于真实起点，所以只在读了回看段时清理。
	if below := lookbackFrom; readLookback && below > 0 {
		if err := uc.d.Cursor.PruneBelow(ctx, below); err != nil {
			uc.d.Logger.WarnContext(ctx, "incident correlator: prune feed seen", "error", err)
		}
	}
	if runErr != nil {
		// 同一条事件一直处理失败时游标停在它之前：此前只有日志，归并停摆没有任何通知。
		if !stuck.Time.IsZero() && uc.now().Sub(stuck.Time) > feedLagThreshold {
			uc.reportLag(ctx, stuck.Time, fmt.Sprintf("告警事件（seq=%d）持续处理失败，请查看 core 日志", stuck.Seq))
		}
		return processed, runErr
	}
	if len(forward) == feedBatch {
		if last := forward[len(forward)-1]; uc.now().Sub(last.Time) > feedLagThreshold {
			uc.reportLag(ctx, last.Time, "请检查 core worker 负载")
		}
	}
	return processed, nil
}

// markSeen 把已处理的序号记入 incident_feed_seen，cursor > 0 时同一事务推进游标。处理已经发生（故障已开 / 已归并），
// 位置必须记下，所以不随停机取消（独立超时）：否则停机时游标停在旧位置，重启后这些事件会被当成新事件再处理一遍
// ——回看段靠 incident_feed_seen 去重，前向段只认游标。
func (uc *CorrelatorUsecase) markSeen(ctx context.Context, seqs []int64, cursor int64) error {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cursorCommitTimeout)
	defer cancel()
	return uc.d.Txm.WithinTx(cctx, func(tx Tx) error {
		if err := uc.d.Cursor.MarkSeenTx(cctx, tx, seqs); err != nil {
			return err
		}
		if cursor <= 0 {
			return nil
		}
		return uc.d.Cursor.SetTx(cctx, tx, feedCursor, cursor)
	})
}

// handle 处理一条信号。
func (uc *CorrelatorUsecase) handle(ctx context.Context, s *AlertSignal, rules []*compiledRule, settings *Settings) error {
	a := &s.Alert
	switch s.Kind {
	case "fire", "unmute", "uninhibit":
		if a.Status != 1 || a.Muted || a.Inhibited {
			return nil
		}
		return uc.onFire(ctx, a, rules, settings)
	case "resolve", "close":
		incidentID, err := uc.d.Links.ActiveIncident(ctx, a.ID)
		if err != nil || incidentID == "" {
			return err
		}
		return uc.inc.onAlertsResolved(ctx, incidentID, settings)
	}
	return nil
}

// onFire 告警触发：已属于活跃故障的不再归并；否则按顺序找到第一条命中的规则。
func (uc *CorrelatorUsecase) onFire(ctx context.Context, a *AlertRef, rules []*compiledRule, settings *Settings) error {
	if existing, err := uc.d.Links.ActiveIncident(ctx, a.ID); err != nil || existing != "" {
		return err
	}
	if len(rules) == 0 {
		return nil
	}
	mc := matchContext{ciModel: map[string]string{}}
	needModel := slices.ContainsFunc(rules, func(r *compiledRule) bool { return len(r.rule.Spec.Match.ModelCodes) > 0 })
	if needModel && a.CIID != "" {
		if cards, err := uc.x.CMDB.Cards(ctx, SystemActor, []string{a.CIID}); err == nil && len(cards) == 1 {
			mc.ciModel[a.CIID] = cards[0].ModelCode
		}
	}
	for _, r := range rules {
		if !r.matches(a, mc) {
			continue
		}
		return uc.correlate(ctx, r.rule, a, settings)
	}
	return nil
}

// correlate 把告警归并到规则下的活跃故障 / 候选桶，或开新故障。
func (uc *CorrelatorUsecase) correlate(ctx context.Context, rule *Rule, a *AlertRef, settings *Settings) error {
	spec := &rule.Spec
	businessID := spec.Incident.BusinessID
	if businessID == "" && spec.Incident.BusinessLabel != "" {
		if all, err := uc.d.Businesses.ListAll(ctx); err == nil {
			if b := matchBusiness(all, a.Labels[spec.Incident.BusinessLabel]); b != nil {
				businessID = b.ID
			}
		}
	}
	var upstream []string
	if a.CIID != "" && slices.Contains(spec.Correlation.Keys, "ci") {
		ups, err := uc.x.CMDB.Upstream(ctx, SystemActor, a.CIID)
		if err != nil {
			return err
		}
		upstream = ups
	}
	key := correlationKey(spec, a, businessID, upstream)
	// 1. 同规则同键的活跃故障：直接归并。
	if target, err := uc.findActive(ctx, rule.ID, key, spec.Correlation.WindowM, settings); err != nil {
		return err
	} else if target != nil {
		return uc.attachToIncident(ctx, target, a, rule)
	}
	// 2. 候选桶：达到门槛即开故障。
	var opened *Incident
	var c *Candidate
	err := uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		var err error
		if c, err = uc.d.Candidates.LockOpenTx(ctx, tx, rule.ID, key); err != nil {
			return err
		}
		if c == nil {
			id, err := idgen.NewID()
			if err != nil {
				return err
			}
			c = &Candidate{ID: id, RuleID: rule.ID, CorrelationKey: key, Status: CandidateOpen, FirstTime: uc.now()}
		}
		if !slices.Contains(c.AlertIDs, a.ID) {
			c.AlertIDs = append(c.AlertIDs, a.ID)
		}
		if a.CIID != "" && !slices.Contains(c.CIIDs, a.CIID) {
			c.CIIDs = append(c.CIIDs, a.CIID)
		}
		c.UpdateTime = uc.now()
		if len(c.AlertIDs) > 1000 {
			c.AlertIDs = c.AlertIDs[len(c.AlertIDs)-1000:]
		}
		return uc.d.Candidates.UpsertTx(ctx, tx, c)
	})
	if err != nil {
		return err
	}
	if len(c.AlertIDs) < int(spec.Correlation.MinAlerts) || (spec.Correlation.MinCIs > 1 && len(c.CIIDs) < int(spec.Correlation.MinCIs)) {
		return nil
	}
	// 3. 风暴保护：同规则一分钟内开出过多故障时不再开新的，挂到最近一条。
	recent, err := uc.d.Incidents.CountRecentByRule(ctx, rule.ID, uc.now().Add(-stormWindow))
	if err != nil {
		return err
	}
	if recent >= int(settings.StormThreshold) {
		return uc.storm(ctx, rule, a, c, settings)
	}
	refs, err := uc.inc.promotableRefs(ctx, c.AlertIDs, true)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		// 桶里的告警都已恢复或归了别的故障：关闭候选，下一条告警重新开桶。
		return uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
			return uc.d.Candidates.SetStatusTx(ctx, tx, c.ID, CandidateExpired, "")
		})
	}
	in := uc.inc.ruleCreateInput(ctx, rule, key, refs)
	opened, err = uc.inc.open(ctx, ActorSystem, "", in)
	if err != nil {
		if ErrVersionConflict.Is(err) || ErrAlertLinked.Is(err) {
			// 并发开出或告警已被别处关联：下一轮按活跃故障归并。
			return nil
		}
		return err
	}
	return uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		return uc.d.Candidates.SetStatusTx(ctx, tx, c.ID, CandidatePromoted, opened.ID)
	})
}

// findActive 规则 + 归并键对应的活跃故障（或恢复后仍在归并窗口内的）。
func (uc *CorrelatorUsecase) findActive(ctx context.Context, ruleID, key string, windowM int32, settings *Settings) (*Incident, error) {
	filter := IncidentFilter{RuleID: ruleID, CorrelationKey: key, Statuses: []int32{StatusOpen, StatusResponding, StatusMitigated, StatusResolved}}
	items, _, err := uc.d.Incidents.List(ctx, filter, 1, 10)
	if err != nil {
		return nil, err
	}
	var resolved *Incident
	for _, it := range items {
		if IsActive(it.Status) {
			return it, nil
		}
		if it.Status == StatusResolved && it.ResolveTime != nil && uc.now().Sub(*it.ResolveTime) <= time.Duration(windowM)*time.Minute {
			resolved = it
		}
	}
	if resolved != nil {
		// 归并窗口内再次触发：系统自动恢复的故障自动重开后归并；手动恢复的不重开（autoReopenIfNeeded 返回
		// false），落到下面的 nil——调用方按没有活跃故障走候选 / 开单。
		ok, err := uc.inc.autoReopenIfNeeded(ctx, resolved, settings)
		if err != nil {
			return nil, err
		}
		if ok {
			return uc.d.Incidents.Get(ctx, resolved.ID)
		}
	}
	return nil, nil
}

// attachToIncident 归并一条告警到故障。
func (uc *CorrelatorUsecase) attachToIncident(ctx context.Context, inc *Incident, a *AlertRef, rule *Rule) error {
	_, err := uc.inc.mutate(ctx, inc.ID, ActorSystem, "", func(ctx context.Context, m *mutation) error {
		if !IsActive(m.inc.Status) {
			return errNoOp
		}
		n, err := uc.d.Links.Count(ctx, m.inc.ID)
		if err != nil {
			return err
		}
		if n >= maxAlertsPerIncident {
			return errNoOp
		}
		ok, err := uc.inc.attachOne(ctx, m, a, LinkRule, "")
		if err != nil {
			if ErrAlertLinked.Is(err) {
				return errNoOp
			}
			return err
		}
		if !ok {
			return errNoOp
		}
		m.event(EventAlertAttach, EventDetail{AlertIDs: []string{a.ID}, AlertCount: 1, To: LinkRule, Text: "规则「" + rule.Spec.Name + "」归并"})
		m.hook("alert", map[string]any{"attached": []string{a.ID}})
		return nil
	})
	if errors.Is(err, errNoOp) {
		return nil
	}
	if err == nil {
		uc.inc.noteAlert(ctx, a.ID, "", inc)
	}
	return err
}

// storm 风暴归并：挂到规则最近开出的活跃故障并通知管理员。
func (uc *CorrelatorUsecase) storm(ctx context.Context, rule *Rule, a *AlertRef, c *Candidate, settings *Settings) error {
	items, _, err := uc.d.Incidents.List(ctx, IncidentFilter{RuleID: rule.ID, Statuses: []int32{StatusOpen, StatusResponding, StatusMitigated}}, 1, 1)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	target := items[0]
	err = uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		return uc.d.Candidates.SetStatusTx(ctx, tx, c.ID, CandidatePromoted, target.ID)
	})
	if err != nil {
		return err
	}
	// 桶里的告警（至多 1000 条）在事务之前一次读出：此前在持有故障行锁的事务里逐条读监控域，既占着行锁做上千次
	// 往返，又在事务里向连接池要第二条连接（见 mutate）。已不存在的告警不在结果里，与此前逐条读时跳过相同。
	refs, err := uc.x.Alerts.ListByIDs(ctx, c.AlertIDs)
	if err != nil {
		return err
	}
	byID := make(map[string]*AlertRef, len(refs))
	for _, r := range refs {
		byID[r.ID] = r
	}
	_, err = uc.inc.mutate(ctx, target.ID, ActorSystem, "", func(ctx context.Context, m *mutation) error {
		// 通知里的关联告警数要是归并之后的：归并前的现有数 + 本次新关联的，自己记（commit 只在没给时才去数）。
		existing, err := uc.d.Links.Count(ctx, m.inc.ID)
		if err != nil {
			return err
		}
		linked := 0
		for _, id := range c.AlertIDs {
			ref := byID[id]
			if ref == nil {
				continue
			}
			ok, err := uc.inc.attachOne(ctx, m, ref, LinkRule, "")
			if err != nil && !ErrAlertLinked.Is(err) {
				return err
			}
			if ok {
				linked++
			}
		}
		m.alerts = existing + linked
		m.event(EventStorm, EventDetail{AlertCount: i32(len(c.AlertIDs)), Text: fmt.Sprintf("规则「%s」1 分钟内开出的故障已达 %d 条，后续告警归并到本故障", rule.Spec.Name, settings.StormThreshold)})
		m.notify(notice{
			body: &events.IncidentStorm{RuleName: rule.Spec.Name}, dedup: fmt.Sprint(uc.now().Truncate(10 * time.Minute).Unix()),
			noGroups: true, users: uniq([]string{m.inc.CommanderID}),
		})
		return nil
	})
	_ = a
	return err
}

// reportLag 关联器落后告警（进程内去重 30 分钟）：写一条不带收件人的自监控通知，交由路由。
func (uc *CorrelatorUsecase) reportLag(ctx context.Context, last time.Time, hint string) {
	if uc.now().Sub(uc.lagNotified) < engineLagDedup {
		return
	}
	uc.lagNotified = uc.now()
	text := fmt.Sprintf("故障关联器落后告警事件 %s，%s", humanDuration(uc.now().Sub(last)), hint)
	uc.d.Logger.WarnContext(ctx, "incident correlator lagging", "last_event_time", last)
	err := uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		_, err := uc.d.Notify.NotifyEvent(ctx, tx, biznotify.Notice{
			BizID: notifyBizID, Severity: events.IncidentEngineSeverity, Title: "【故障关联器】落后告警事件",
			Payload:  &events.IncidentEngine{Text: text, URL: string(uc.d.Site) + "/incident"},
			DedupKey: "incident:engine:lag:" + uc.now().Truncate(engineLagDedup).Format(time.RFC3339), GroupKey: "incident:engine",
		})
		return err
	})
	if err != nil {
		uc.d.Logger.ErrorContext(ctx, "incident correlator: report lag", "error", err)
	}
}
