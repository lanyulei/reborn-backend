package biz

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/conf"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	"github.com/lanyulei/reborn/backend/kit/monitorpipeline"

	kerrors "github.com/go-kratos/kratos/v3/errors"
)

// 模拟触发（P2/P3 设计 §3.7）：按表单当前的规则内容在指定数据源上执行查询，再走与评估引擎相同的
// 处理流程，逐阶段给出结论。流水线各阶段（改写、指纹、关联 / 富化 / 丢弃 / 资源范围、抑制、生效时间）
// 调的是引擎所用的同一套 kit 纯函数；通知对象与订阅解析用的是通知派发的同一份实现（recipients.go）。
// 不写告警表、发件箱、时间线与通知记录；send 时只经通知域写一条带 [TEST] 的通知事件。
//
// 与引擎的已知差别（都只影响展示，不产生副作用）：
//   - 抑制快照取「此刻告警中且未被抑制」的事件（引擎落库的结论），至多 simulateSnapshotLimit 条；
//   - 引擎对上游序列的标签个数 / 长度有上限（其实现在引擎内，不在 kit），这里不裁剪；
//   - 不模拟持续时长（for）：直接当作已满足。

// 模拟触发的阶段（固定顺序）与结论。
const (
	StageQuery        = "query"
	StageEffective    = "effective"
	StageRelabel      = "relabel"
	StageCI           = "ci"
	StageDrop         = "drop"
	StageScope        = "scope"
	StageLevelInhibit = "level_inhibit"
	StageInhibit      = "inhibit"
	StageMute         = "mute"
	StageNotify       = "notify"
	StageSend         = "send"

	StagePass  = "pass"
	StageWarn  = "warn"
	StageBlock = "block"
	StageError = "error"
	StageSkip  = "skip"
)

// 事件的去向（SimulateEvent.Outcome）。
const (
	OutcomeNotify         = "notify"
	OutcomeDropped        = "dropped"
	OutcomeOutOfScope     = "out_of_scope"
	OutcomeLevelInhibited = "level_inhibited"
	OutcomeInhibited      = "inhibited"
	OutcomeMutedEvent     = "muted_event"
	OutcomeMutedNotify    = "muted_notify"
	OutcomeMaintenance    = "maintenance"
)

// 模拟触发的限额。
const (
	// simulateMaxEvents 返回的事件数上限。
	simulateMaxEvents = 20
	// simulateMaxSubscriptions 返回的命中订阅数上限。
	simulateMaxSubscriptions = 50
	// simulateSnapshotLimit 抑制快照装入的活跃告警数上限。
	simulateSnapshotLimit = 5000
	// simulateMaxInhibits / simulateMaxCIs 装入的抑制规则数与资源数上限。
	simulateMaxInhibits = 2000
	simulateMaxCIs      = 50000
	// simulateMaxSampleLabels 合成事件的样例标签个数上限（与接口校验同一口径）。
	simulateMaxSampleLabels = 30
	// simulateTestPrefix 测试通知标题的前缀。
	simulateTestPrefix = "[TEST] "
	// simulateRulePath 测试通知里的链接（没有对应的告警事件，指向规则页）。
	simulateRulePath = "/monitor/rule"
	// unsavedRuleID 规则尚未保存时参与指纹与订阅预筛的规则 ID。
	unsavedRuleID = "00000000-0000-0000-0000-000000000000"
	// templateErrorText 附加信息渲染失败时的取值（与引擎一致）。
	templateErrorText = "<template error>"
)

// RouteProbe 通知路由试算（组合根以 notify 域的 PreviewUsecase 适配）。
type RouteProbe interface {
	// RouteMatched 是否有启用的通知路由能匹配该类型、级别与标签的监控事件。
	RouteMatched(ctx context.Context, eventType string, severity int32, labels map[string]string) (bool, error)
}

// SimulateInput 模拟触发入参。
type SimulateInput struct {
	Spec         RuleSpec
	DatasourceID string
	SampleLabels map[string]string
	SampleValue  float64
	Send         bool
	// RuleID 正在编辑的规则（可空）：判断抑制时把它自己的活跃告警排除在外。
	RuleID string
}

// SimulateStage 一个阶段的结论。
type SimulateStage struct {
	Stage   string
	Status  string
	Message string
}

// SimulateQuery 一条查询的执行结果。
type SimulateQuery struct {
	Index      int32
	Severity   int32
	Series     int32
	Truncated  bool
	Error      string
	DurationMS int32
}

// SimulateEvent 一个事件及其去向。
type SimulateEvent struct {
	Labels         map[string]string
	SourceLabels   map[string]string
	Severity       int32
	Value          float64
	Fingerprint    string
	Annotations    map[string]string
	Outcome        string
	Reason         string
	CIStatus       string
	CI             *NamedRef
	InhibitID      string
	InhibitAlertID string
	MuteID         string

	// 以下供阶段说明与通知解析用，不出接口。
	relabeled   bool
	dropErr     error
	verdict     monitorpipeline.Verdict
	maintenance bool
	ci          *monitorpipeline.CI
	muteMode    int32
	muteName    string
	inhibitKind int32
}

// SimulateSubscription 命中的一条订阅。
type SimulateSubscription struct {
	ID         string
	Name       string
	Recipients []NamedRef
}

// SimulateLevel 升级策略一级此刻解析出的通知对象。
type SimulateLevel struct {
	Level      int32
	AfterM     int32
	Trigger    int32
	Recipients []NamedRef
}

// SimulateResult 模拟触发的结果。
type SimulateResult struct {
	Stages         []SimulateStage
	Queries        []SimulateQuery
	Synthetic      bool
	InEffect       bool
	Events         []*SimulateEvent
	EventTotal     int32
	Recipients     []NamedRef
	RecipientNotes []string
	Subscriptions  []SimulateSubscription
	Escalation     []SimulateLevel
	RouteMatched   bool
	Sent           bool
	NotifyEventIDs []string
}

// SimulateDeps 模拟触发的依赖（合成一组，免得构造函数的参数无限变长）。
type SimulateDeps struct {
	Scopes      *ScopeUsecase
	Rules       *RuleUsecase
	Sources     *DatasourceUsecase
	Mutes       MuteReader
	Alerts      AlertReader
	Inhibits    InhibitReader
	CIs         CIIndexReader
	Cfg         CfgVersionReader
	Calendar    CalendarReader
	Escalations EscalationReader
	Subs        SubscriptionReader
	Dir         Directory
	Leaders     DeptLeaders
	Duty        Duty
	Roster      DutyRoster
	Groups      OncallGroups
	Schedules   Schedules
	Routes      RouteProbe
	Events      EventWriter
	Txm         TxManager
}

// SimulateUsecase 模拟触发用例。进程内只有「资源索引」的只读缓存（按 monitor_cfg_version 的版本号
// 失效），不承载正确性；可并发使用。
type SimulateUsecase struct {
	d        SimulateDeps
	resolver *RecipientResolver
	matcher  *SubscriptionMatcher
	siteURL  string
	now      func() time.Time

	// mu 保护 ciVersion / ciIndex：资源索引缓存及其对应的配置版本。
	mu        sync.Mutex
	ciVersion int64
	ciIndex   *monitorpipeline.CIIndex
	ciLoaded  bool
}

// NewSimulateUsecase new a SimulateUsecase.
func NewSimulateUsecase(d SimulateDeps, logger *slog.Logger, c *conf.Monitor) (*SimulateUsecase, error) {
	siteURL, err := normalizeSiteURL(c.GetSiteUrl())
	if err != nil {
		return nil, err
	}
	return &SimulateUsecase{
		d: d, resolver: NewRecipientResolver(d.Dir, d.Leaders, d.Duty, d.Roster, d.Groups),
		matcher: NewSubscriptionMatcher(d.Subs, d.Scopes, logger), siteURL: siteURL, now: time.Now,
	}, nil
}

func simulateInvalid(format string, args ...any) error {
	return detail(ErrSimulateInvalid, format, args...)
}

// Simulate 执行一次模拟触发。要求对规则所在分组可管理。
func (uc *SimulateUsecase) Simulate(ctx context.Context, userID string, in SimulateInput) (*SimulateResult, error) {
	scope, err := uc.d.Scopes.Resolve(ctx, userID)
	if err != nil {
		return nil, err
	}
	rules := uc.d.Rules
	if err := requireTargetGroup(scope, in.Spec.GroupID); err != nil {
		return nil, err
	}
	spec := in.Spec
	// 正在编辑的规则：保存前就在规则里的引用按保存时的口径豁免（与编辑保存一致）。
	var old *RuleSpec
	ruleID := unsavedRuleID
	if in.RuleID != "" {
		saved, err := rules.reader.Get(ctx, in.RuleID)
		switch {
		case kerrors.Is(err, ErrRuleNotFound):
		case err != nil:
			return nil, err
		case scope.CanManage(saved.Spec.GroupID):
			old, ruleID = &saved.Spec, saved.ID
		}
	}
	if err := rules.validate(ctx, scope, &spec, old); err != nil {
		return nil, err
	}
	if len(in.SampleLabels) > simulateMaxSampleLabels {
		return nil, simulateInvalid("at most %d sample labels", simulateMaxSampleLabels)
	}
	for name, value := range in.SampleLabels {
		if !mc.ValidLabelName(name) || !mc.ValidLabelValue(value) {
			return nil, simulateInvalid("sample label %q is invalid", truncate(name, 64))
		}
	}
	if spec.DatasourceScope == mc.DatasourceScopeSpecified && !slices.Contains(spec.DatasourceIDs, in.DatasourceID) {
		return nil, simulateInvalid("the datasource is not one of the rule's datasources")
	}
	ds, err := uc.d.Sources.reader.Get(ctx, in.DatasourceID)
	if kerrors.Is(err, ErrDatasourceNotFound) {
		return nil, simulateInvalid("the datasource does not exist")
	}
	if err != nil {
		return nil, err
	}
	if !ds.Enabled {
		return nil, simulateInvalid("the datasource is disabled")
	}
	pipe, err := monitorpipeline.Compile(pipelineSpec(&spec))
	if err != nil {
		return nil, ruleInvalid("%s", truncate(err.Error(), 300)) // validate 已通过，理论上不会到这里
	}
	now := uc.now()
	run := &simulation{uc: uc, scope: scope, spec: &spec, ruleID: ruleID, ds: ds, pipe: pipe, now: now, res: &SimulateResult{}}
	return run.run(ctx, in)
}

// simulation 一次模拟的上下文。
type simulation struct {
	uc     *SimulateUsecase
	scope  Scope
	spec   *RuleSpec
	ruleID string
	ds     *Datasource
	pipe   *monitorpipeline.Pipeline
	now    time.Time
	res    *SimulateResult
	cis    *monitorpipeline.CIIndex
}

func (s *simulation) stage(stage, status, format string, args ...any) {
	s.res.Stages = append(s.res.Stages, SimulateStage{Stage: stage, Status: status, Message: fmt.Sprintf(format, args...)})
}

// sample 一条查询结果序列（或合成的样本）。
type simSample struct {
	labels   map[string]string
	value    float64
	severity int32
}

// query 逐条执行规则的查询（复用即时查询的出站路径：同样的地址守卫、并发额度与凭据处理）。
func (s *simulation) query(ctx context.Context) ([]simSample, error) {
	var samples []simSample
	failed, truncated := 0, false
	var firstErr string
	for i, q := range s.spec.Queries {
		item := SimulateQuery{Index: int32(i), Severity: q.Severity} // #nosec G115 -- 至多 MaxRuleQueries 条
		res, err := s.uc.d.Sources.Query(ctx, s.ds.ID, q.Expr, time.Time{})
		switch {
		case err != nil && ctx.Err() != nil:
			return nil, ctx.Err()
		case err != nil && kerrors.FromError(err).Code >= 500 && !kerrors.Is(err, ErrDatasourceUnreachable):
			return nil, err
		case err != nil:
			item.Error = truncate(errorMessage(err), 512)
			if failed++; firstErr == "" {
				firstErr = item.Error
			}
		default:
			item.Series, item.Truncated = int32(len(res.Series)), res.Truncated // #nosec G115 -- 至多 maxQuerySeries
			item.DurationMS = int32(min(res.Duration.Milliseconds(), 1<<30))    // #nosec G115 -- 已夹紧
			truncated = truncated || res.Truncated
			for _, sr := range res.Series {
				if len(sr.Points) == 0 {
					continue
				}
				samples = append(samples, simSample{labels: sr.Labels, value: sr.Points[len(sr.Points)-1].Value, severity: q.Severity})
			}
		}
		s.res.Queries = append(s.res.Queries, item)
	}
	switch {
	case failed == len(s.spec.Queries):
		s.stage(StageQuery, StageError, "查询失败：%s", firstErr)
		return nil, nil
	case len(samples) == 0:
		s.res.Synthetic = true
		s.stage(StageQuery, StageWarn, "查询没有返回任何序列（当前没有满足条件的数据），已用样例标签合成一个事件继续模拟")
	case failed > 0:
		s.stage(StageQuery, StageWarn, "%d 条查询失败（%s），其余查询共返回 %d 条序列", failed, firstErr, len(samples))
	case truncated:
		s.stage(StageQuery, StageWarn, "查询返回的序列数超过上限已被截断，取到 %d 条序列", len(samples))
	default:
		s.stage(StageQuery, StagePass, "查询共返回 %d 条序列，每条序列对应一个告警事件", len(samples))
	}
	return samples, nil
}

func (s *simulation) run(ctx context.Context, in SimulateInput) (*SimulateResult, error) {
	samples, err := s.query(ctx)
	if err != nil {
		return nil, err
	}
	if len(s.res.Stages) == 1 && s.res.Stages[0].Status == StageError {
		for _, st := range []string{StageEffective, StageRelabel, StageCI, StageDrop, StageScope, StageLevelInhibit, StageInhibit, StageMute, StageNotify, StageSend} {
			s.stage(st, StageSkip, "查询失败，未执行")
		}
		return s.res, nil
	}
	if s.res.Synthetic {
		samples = []simSample{{labels: maps.Clone(in.SampleLabels), value: in.SampleValue, severity: s.spec.MaxSeverity()}}
	}
	if err := s.effective(ctx); err != nil {
		return nil, err
	}
	if s.cis, err = s.uc.ciIndexFor(ctx); err != nil {
		return nil, err
	}
	events := s.pipeline(samples)
	s.res.EventTotal = int32(min(len(events), 1<<30)) // #nosec G115 -- 已夹紧
	events = events[:min(len(events), simulateMaxEvents)]
	if err := s.suppress(ctx, events); err != nil {
		return nil, err
	}
	s.res.Events = events
	first := events[0]
	s.pipelineStages(first)
	if err := s.notify(ctx, first); err != nil {
		return nil, err
	}
	return s.res, s.send(ctx, in.Send, first)
}

// effective 生效时间：与引擎同一个判定函数（按工作日历的方式在日历缺失时恒为生效）。
func (s *simulation) effective(ctx context.Context) error {
	e := s.spec.Effective
	var cal *mc.Calendar
	note := ""
	if e.UsesCalendar() {
		snap, err := s.uc.d.Calendar.Snapshot(ctx)
		if err != nil {
			return err
		}
		if cal, err = snap.Compile(); err != nil {
			cal, note = nil, "；工作日历尚未同步或配置不合法，按全时段生效处理"
		}
	}
	s.res.InEffect = e.ContainsWithCalendar(s.now, cal)
	switch {
	case !s.res.InEffect:
		s.stage(StageEffective, StageWarn, "此刻不在规则的生效时间内，评估引擎不会评估；以下各阶段仍照常模拟")
	case note != "":
		s.stage(StageEffective, StageWarn, "此刻在生效时间内%s", note)
	default:
		s.stage(StageEffective, StagePass, "此刻在规则的生效时间内")
	}
	return nil
}

// ciIndexFor 取资源索引：按 monitor_cfg_version 的版本号缓存，版本不变不重读。从未同步过返回 nil
// （与引擎「索引尚未加载」同一语义）。
func (uc *SimulateUsecase) ciIndexFor(ctx context.Context) (*monitorpipeline.CIIndex, error) {
	version, err := uc.d.Cfg.CfgVersion(ctx, mc.CfgCIIndex)
	if err != nil {
		return nil, err
	}
	uc.mu.Lock()
	if uc.ciLoaded && uc.ciVersion == version {
		idx := uc.ciIndex
		uc.mu.Unlock()
		return idx, nil
	}
	uc.mu.Unlock()
	entries, err := uc.d.CIs.ListValid(ctx, simulateMaxCIs)
	if err != nil {
		return nil, err
	}
	var idx *monitorpipeline.CIIndex
	if len(entries) == 0 {
		_, lastSync, err := uc.d.CIs.Summary(ctx)
		if err != nil {
			return nil, err
		}
		if lastSync != nil {
			idx = monitorpipeline.NewCIIndex(nil)
		}
	} else {
		cis := make([]monitorpipeline.CI, 0, len(entries))
		for _, e := range entries {
			cis = append(cis, monitorpipeline.CI{
				ID: e.ID, ModelCode: e.ModelCode, Name: e.Name, Env: e.Env, Status: e.Status, Owner: e.Owner,
				Tags: e.Tags, Attrs: e.Attrs, UpstreamIDs: e.UpstreamIDs,
			})
		}
		idx = monitorpipeline.NewCIIndex(cis)
	}
	uc.mu.Lock()
	uc.ciVersion, uc.ciIndex, uc.ciLoaded = version, idx, true
	uc.mu.Unlock()
	return idx, nil
}

// pipeline 样本 → 事件：与引擎的 mergeSamples 同一顺序——去掉 __name__、合并规则附加标签 → 改写 →
// 指纹（开启级别抑制时不含级别）→ 关联 / 富化 / 丢弃 / 资源范围 → 级别抑制（同指纹只留最高级别）。
