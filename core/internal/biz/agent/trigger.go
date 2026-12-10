package biz

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/robfig/cron/v3"
)

// 触发器：怎么产生一次运行。manual = 界面手动发起（prompt 是缺省提示）；schedule = 定时（cron，循环按 next_time 领取）；
// incident = 故障开启（按等级 / 业务过滤，prompt 是 text/template 模板）；alert / ticket = 事件流（见 feed.go）。
// 都只是往运行队列写一行，执行在数据面。

// 触发器类型（agent_trigger.kind / agent_run.kind）。
const (
	TriggerManual   = "manual"
	TriggerSchedule = "schedule"
	TriggerIncident = "incident"
)

// 触发器字段上限。
const (
	maxTriggerNameLen   = 64
	maxTriggerPromptLen = 65536
	maxTriggerCooldown  = 86400
	maxTriggerSeverity  = 8
	maxTriggerBusiness  = 64
	// scheduleBatch 一轮最多触发的定时任务数（n>0 立即续跑，积压不会落下）。
	scheduleBatch = 50
	// minScheduleInterval cron 两次触发的最小间隔：防止每分钟一次的定时把队列刷满。
	minScheduleInterval = 5 * time.Minute
	// scheduleCatchUpWindow 到期超过这么久的定时触发（Agent 停用了一段时间、循环长时间没跑）只推进下次时间、不补跑：
	// 过期的巡检没有价值，补跑只会在恢复的瞬间堆一批运行。
	scheduleCatchUpWindow = time.Hour
)

// ErrTriggerNotFound 触发器不存在。
var ErrTriggerNotFound = errors.NotFound(agentv1.ErrorReason_AGENT_TRIGGER_NOT_FOUND.String(), "trigger not found")

// cronParser 五段 cron（分 时 日 月 周），与作业中心同口径。
var cronParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

// Trigger 触发器（DO）。
type Trigger struct {
	ID       string
	AgentID  string
	Name     string
	Kind     string
	Prompt   string
	Cron     string
	Timezone string
	NextTime *time.Time
	// Severities / BusinessIDs 故障过滤；空 = 全部。
	Severities      []int32
	BusinessIDs     []string
	CooldownSeconds int32
	LastFireTime    *time.Time
	Enabled         bool
	// SourceAgentID / SourceAgentName 上游 Agent（kind = agent）；Match 对上游结论顶层字段的要求；RequireVerified 只接受核验通过的。
	SourceAgentID   string
	SourceAgentName string
	Match           map[string]string
	RequireVerified bool
	CreateUser      string
	UpdateUser      string
	CreateTime      time.Time
	UpdateTime      time.Time
}

// TriggerInput 新建输入。
type TriggerInput struct {
	AgentID         string
	Name            string
	Kind            string
	Prompt          string
	Cron            string
	Timezone        string
	Severities      []int32
	BusinessIDs     []string
	CooldownSeconds int32
	Enabled         bool
	SourceAgentID   string
	Match           map[string]string
	RequireVerified bool
}

// TriggerUpdate 更新：指针为 nil 表示不改；类型不可改。
type TriggerUpdate struct {
	Name            *string
	Prompt          *string
	Cron            *string
	Timezone        *string
	Severities      *[]int32
	BusinessIDs     *[]string
	CooldownSeconds *int32
	Enabled         *bool
	Match           *map[string]string
	RequireVerified *bool
}

// TriggerMutation 用例层在锁定的当前行上算出的改动。
type TriggerMutation struct {
	Next *Trigger
	Skip bool
}

// DueSchedule 到期的定时触发器与它所属 Agent 的信息（领取时一并读出，省一次查询）。
type DueSchedule struct {
	Trigger   Trigger
	AgentName string
}

// ScheduleFire 一次定时触发要落的结果：新的下次触发时间与要入队的运行（nil = 这次不入队，只推进时间）。
type ScheduleFire struct {
	TriggerID string
	NextTime  time.Time
	Run       *Run
}

// IncidentTrigger 故障触发器及其 Agent（读事务内的快照）。
type IncidentTrigger struct {
	Trigger   Trigger
	AgentName string
}

// TriggerReader 触发器只读仓储。
type TriggerReader interface {
	// Get 按 ID 取；不存在返回 ErrTriggerNotFound。
	Get(ctx context.Context, id string) (*Trigger, error)
	// ListByAgent 某 Agent 的全部触发器，按创建时间升序。
	ListByAgent(ctx context.Context, agentID string) ([]*Trigger, error)
	// ManualPrompt 某 Agent 的手动触发器缺省提示（没有返回空串）。
	ManualPrompt(ctx context.Context, agentID string) (string, error)
}

// TriggerWriter 触发器写仓储。
type TriggerWriter interface {
	// Create 新建（所属 Agent 不存在返回 ErrAgentNotFound）。
	Create(ctx context.Context, t *Trigger) error
	// Mutate 锁行 → 用例层算改动 → 落库；不存在返回 ErrTriggerNotFound。
	Mutate(ctx context.Context, id string, mutate func(current *Trigger) (*TriggerMutation, error)) error
	// Delete 硬删；不存在返回 ErrTriggerNotFound。
	Delete(ctx context.Context, id string) error
}

// TriggerFirer 触发执行面（多实例安全：定时用行锁 + SKIP LOCKED，故障用条件更新实现冷却）。
type TriggerFirer interface {
	// FireDue 一个事务里领取至多 limit 个到期的定时触发器（启用、所属 Agent 启用），逐个交给 fire 算下次时间与运行，
	// 把结果落库（运行按去重键 ON CONFLICT DO NOTHING）。返回入队的运行数。
	FireDue(ctx context.Context, limit int, fire func(due *DueSchedule) (*ScheduleFire, error)) (int, error)
	// ListIncidentTriggersTx 事务内读全部启用的故障触发器（所属 Agent 启用）。
	ListIncidentTriggersTx(ctx context.Context, tx txrun.Tx) ([]*IncidentTrigger, error)
	// TryFireTx 事务内按冷却判定并记下触发时间：冷却期内返回 false。
	TryFireTx(ctx context.Context, tx txrun.Tx, triggerID string, cooldown time.Duration) (bool, error)
	// FireFeed 一个事务里领取至多 limit 个某类型的事件流触发器（启用、所属 Agent 启用；行锁 + SKIP LOCKED），逐个交给 fire；
	// fire 返回非 nil 的结果即落库（推进游标、入队运行并记下触发时间），返回 nil 不动，返回错误跳过该触发器。
	// 返回入队的运行数与处理中遇到的第一个错误（已处理的触发器照常提交）。
	FireFeed(ctx context.Context, kind string, limit int, fire func(t *FeedTrigger) (*FeedFire, error)) (int, error)
}

// TriggerRepo 触发器仓储。
type TriggerRepo interface {
	TriggerReader
	TriggerWriter
	TriggerFirer
}

// IncidentOpened 故障开启事件（由组合根从故障域的实体转换）。
type IncidentOpened struct {
	ID         string
	Number     string
	Title      string
	Severity   int32
	BusinessID string
	URL        string
}

// TriggerDeps TriggerUsecase 的依赖。
type TriggerDeps struct {
	Repo TriggerRepo
	Runs RunWriter
	Defs DefinitionReader
	// Feeds 事件流来源（可选：nil = 没有 alert / ticket 触发器）。
	Feeds EventFeeds
	// Chain / Edges Agent 接力的事件来源与成环检查（可选：nil = 没有 agent 触发器）。
	Chain FinishedRunFeed
	Edges TriggerEdges
	// Accounts 机器账号（可选：nil = 不做「谁能改别人账号上的触发器」的核对）。
	Accounts AccountSource
}

// TriggerUsecase 触发器用例：管理 + 两种自动触发。
type TriggerUsecase struct {
	d   *TriggerDeps
	now func() time.Time
}

// NewTriggerUsecase new a TriggerUsecase.
func NewTriggerUsecase(d *TriggerDeps) (*TriggerUsecase, error) {
	if err := deps.Require("agent trigger usecase", map[string]any{"Repo": d.Repo, "Runs": d.Runs, "Defs": d.Defs}); err != nil {
		return nil, err
	}
	return &TriggerUsecase{d: d, now: time.Now}, nil
}

// Create 新建触发器。
func (uc *TriggerUsecase) Create(ctx context.Context, in TriggerInput) (*Trigger, error) {
	if !idgen.IsUUIDFold(in.AgentID) {
		return nil, ErrAgentNotFound
	}
	def, err := uc.d.Defs.Get(ctx, in.AgentID)
	if err != nil {
		return nil, err
	}
	// 触发器决定机器账号在什么时候、带着什么提示去做事：与修改任务说明同一个口径。
	if err := uc.checkBinder(ctx, def.UserID); err != nil {
		return nil, err
	}
	t := &Trigger{
		AgentID: in.AgentID, Name: strings.TrimSpace(in.Name), Kind: in.Kind, Prompt: in.Prompt, Cron: strings.TrimSpace(in.Cron),
		Timezone: strings.TrimSpace(in.Timezone), Severities: in.Severities, BusinessIDs: in.BusinessIDs, CooldownSeconds: in.CooldownSeconds, Enabled: in.Enabled,
		SourceAgentID: in.SourceAgentID, Match: in.Match, RequireVerified: in.RequireVerified,
	}
	if err := uc.validate(ctx, t); err != nil {
		return nil, err
	}
	if t.ID, err = idgen.NewID(); err != nil {
		return nil, err
	}
	now := uc.now()
	t.CreateTime, t.UpdateTime = now, now
	if err := uc.d.Repo.Create(ctx, t); err != nil {
		return nil, err
	}
	return uc.d.Repo.Get(ctx, t.ID)
}

// Update 更新触发器（类型不可改；cron 变了重算下次触发时间）。
func (uc *TriggerUsecase) Update(ctx context.Context, id string, upd TriggerUpdate) (*Trigger, error) {
	if !idgen.IsUUIDFold(id) {
		return nil, ErrTriggerNotFound
	}
	owner, err := uc.triggerOwner(ctx, id)
	if err != nil {
		return nil, err
	}
	err = uc.d.Repo.Mutate(ctx, id, func(current *Trigger) (*TriggerMutation, error) {
		next := *current
		next.Severities, next.BusinessIDs = slices.Clone(current.Severities), slices.Clone(current.BusinessIDs)
		if upd.Name != nil {
			next.Name = strings.TrimSpace(*upd.Name)
		}
		if upd.Prompt != nil {
			next.Prompt = *upd.Prompt
		}
		if upd.Cron != nil {
			next.Cron = strings.TrimSpace(*upd.Cron)
		}
		if upd.Timezone != nil {
			next.Timezone = strings.TrimSpace(*upd.Timezone)
		}
		if upd.Severities != nil {
			next.Severities = *upd.Severities
		}
		if upd.BusinessIDs != nil {
			next.BusinessIDs = *upd.BusinessIDs
		}
		if upd.CooldownSeconds != nil {
			next.CooldownSeconds = *upd.CooldownSeconds
		}
		if upd.Enabled != nil {
			next.Enabled = *upd.Enabled
		}
		next.Match = maps.Clone(current.Match)
		if upd.Match != nil {
			next.Match = *upd.Match
		}
		if upd.RequireVerified != nil {
			next.RequireVerified = *upd.RequireVerified
		}
		// 定时参数或启停变了就重算下次触发时间（validate 里算：启用取下一次，停用清空），否则保留当前的。
		// 启用中却没有下次时间的（曾因表达式不合法被停住）：任何一次成功保存都让它恢复。
		parked := next.Kind == TriggerSchedule && next.Enabled && current.NextTime == nil
		rescheduled := next.Cron != current.Cron || next.Timezone != current.Timezone || next.Enabled != current.Enabled || parked
		if !rescheduled {
			next.NextTime = current.NextTime
		}
		if err := uc.validate(ctx, &next); err != nil {
			return nil, err
		}
		if !rescheduled {
			next.NextTime = current.NextTime
		}
		changed := next.Name != current.Name || next.Prompt != current.Prompt || rescheduled || !slices.Equal(next.Severities, current.Severities) ||
			!slices.Equal(next.BusinessIDs, current.BusinessIDs) || next.CooldownSeconds != current.CooldownSeconds || next.Enabled != current.Enabled ||
			!maps.Equal(next.Match, current.Match) || next.RequireVerified != current.RequireVerified
		// 只核对「改变机器账号何时、带着什么去做事」的修改；改名、启停、冷却时间与定义的启停同一个口径，不核对。
		delegation := next.Prompt != current.Prompt || next.Cron != current.Cron || next.Timezone != current.Timezone ||
			!slices.Equal(next.Severities, current.Severities) || !slices.Equal(next.BusinessIDs, current.BusinessIDs) ||
			!maps.Equal(next.Match, current.Match) || next.RequireVerified != current.RequireVerified
		if delegation && owner != "" {
			if err := uc.checkBinder(ctx, owner); err != nil {
				return nil, err
			}
		}
		return &TriggerMutation{Next: &next, Skip: !changed}, nil
	})
	if err != nil {
		return nil, err
	}
	return uc.d.Repo.Get(ctx, id)
}

// checkBinder 操作者能不能动绑在 userID 这个账号上的 Agent 的触发器（口径见 DefinitionUsecase.checkBinder）。
// 没装配 Accounts 时不核对。
func (uc *TriggerUsecase) checkBinder(ctx context.Context, userID string) error {
	if uc.d.Accounts == nil {
		return nil
	}
	return checkBinder(ctx, uc.d.Accounts, userID)
}

// triggerOwner 触发器所属 Agent 绑定的账号（修改前取一次，供 checkBinder 用）。不需要核对（没装配 Accounts、没有操作者
// 上下文）或所属 Agent 已删除时返回空串；触发器不存在返回 ErrTriggerNotFound。
func (uc *TriggerUsecase) triggerOwner(ctx context.Context, id string) (string, error) {
	if uc.d.Accounts == nil || operator.FromContext(ctx) == "" {
		return "", nil
	}
	t, err := uc.d.Repo.Get(ctx, id)
	if err != nil {
		return "", err
	}
	def, err := uc.d.Defs.Get(ctx, t.AgentID)
	if err != nil {
		if errors.Is(err, ErrAgentNotFound) {
			return "", nil
		}
		return "", err
	}
	return def.UserID, nil
}

// Delete 硬删触发器。
func (uc *TriggerUsecase) Delete(ctx context.Context, id string) error {
	if !idgen.IsUUIDFold(id) {
		return ErrTriggerNotFound
	}
	return uc.d.Repo.Delete(ctx, id)
}

// validate 名称、提示、按类型校验参数；定时触发算出下次触发时间；故障模板试渲染。
func (uc *TriggerUsecase) validate(ctx context.Context, t *Trigger) error {
	if t.Kind != TriggerAgent {
		t.SourceAgentID, t.Match, t.RequireVerified = "", nil, false
	}
	if msg := textProblem("name", t.Name, 1, maxTriggerNameLen); msg != "" {
		return agentInvalidf("%s", msg)
	}
	if msg := textProblem("prompt", t.Prompt, 1, maxTriggerPromptLen); msg != "" {
		return agentInvalidf("%s", msg)
	}
	if len(t.Prompt) > aicontract.AgentRunMaxPromptBytes {
		return agentInvalidf("prompt must be at most %d bytes", aicontract.AgentRunMaxPromptBytes)
	}
	if t.CooldownSeconds < 0 || t.CooldownSeconds > maxTriggerCooldown {
		return agentInvalidf("cooldown_seconds must be within 0..%d", maxTriggerCooldown)
	}
	switch t.Kind {
	case TriggerManual:
		t.Cron, t.Timezone, t.NextTime, t.Severities, t.BusinessIDs = "", "", nil, nil, nil
	case TriggerSchedule:
		t.Severities, t.BusinessIDs = nil, nil
		sched, loc, err := parseCron(t.Cron, t.Timezone)
		if err != nil {
			return err
		}
		now := uc.now()
		if err := checkScheduleInterval(sched, now.In(loc)); err != nil {
			return err
		}
		if t.Enabled {
			first := sched.Next(now.In(loc))
			t.NextTime = &first
		} else {
			t.NextTime = nil
		}
	case TriggerIncident:
		t.Cron, t.Timezone, t.NextTime = "", "", nil
		if len(t.Severities) > maxTriggerSeverity || len(t.BusinessIDs) > maxTriggerBusiness {
			return agentInvalidf("too many filter values")
		}
		for _, s := range t.Severities {
			if s < 1 || s > 4 {
				return agentInvalidf("severity %d is invalid", s)
			}
		}
		for i, b := range t.BusinessIDs {
			if !idgen.IsUUIDFold(b) {
				return agentInvalidf("business id %q is not a uuid", b)
			}
			// 与触发时的比较口径一致（故障事件里的业务 ID 按小写比较）。
			t.BusinessIDs[i] = strings.ToLower(b)
		}
		slices.Sort(t.Severities)
		t.Severities = slices.Compact(t.Severities)
		slices.Sort(t.BusinessIDs)
		t.BusinessIDs = slices.Compact(t.BusinessIDs)
		if _, err := renderIncidentPrompt(t.Prompt, IncidentOpened{Number: "INC-0", Title: "t", Severity: 1}); err != nil {
			return err
		}
	case TriggerAlert, TriggerTicket:
		return uc.validateFeedTrigger(t)
	case TriggerAgent:
		return uc.validateChainTrigger(ctx, t)
	default:
		return agentInvalidf("kind must be manual / schedule / incident / alert / ticket / agent")
	}
	return nil
}

// scheduleIntervalProbe 检查最短间隔时向前看的触发次数：覆盖「每小时的 0 分和 1 分」这类只在局部密集的表达式
// （只看第一个间隔会因校验时刻不同而时而放过）。
const scheduleIntervalProbe = 48

// checkScheduleInterval 从 from 起连续算 scheduleIntervalProbe 次触发，任何相邻两次间隔小于 minScheduleInterval 即拒绝。
func checkScheduleInterval(sched cron.Schedule, from time.Time) error {
	prev := sched.Next(from)
	for range scheduleIntervalProbe {
		next := sched.Next(prev)
		if next.IsZero() {
			return nil
		}
		if next.Sub(prev) < minScheduleInterval {
			return agentInvalidf("schedule must fire at most once every %s", minScheduleInterval)
		}
		prev = next
	}
	return nil
}

// parseCron 解析五段 cron 与时区。时区必填：多实例必须算出同一个下次时间，不能依赖各自进程的本地时区；也不缺省 UTC——
// 「0 9 * * *」默默跑在 UTC 九点是用户陷阱，让界面显式选。
func parseCron(expr, timezone string) (cron.Schedule, *time.Location, error) {
	if expr == "" {
		return nil, nil, agentInvalidf("cron is required for schedule triggers")
	}
	if timezone == "" {
		return nil, nil, agentInvalidf("timezone is required for schedule triggers (e.g. Asia/Shanghai)")
	}
	loc, err := time.LoadLocation(timezone)
	if err != nil {
		return nil, nil, agentInvalidf("timezone %q is invalid", timezone)
	}
	sched, err := cronParser.Parse(expr)
	if err != nil {
		return nil, nil, agentInvalidf("cron %q is invalid: %v", expr, err)
	}
	return sched, loc, nil
}

// promptRenderTimeout 一次提示模板渲染的时间上限（正常模板是微秒级；故障触发器在故障域的事务里渲染）。
const promptRenderTimeout = 250 * time.Millisecond

// renderPrompt 渲染触发器的提示模板：与通知模板同一套沙箱（kit/notifycontract 的 sandbox.go——拒绝
// define / template / block、嵌套 range 与可迭代的大数字面量，拼接类内建限长，输出限长、到时即停）。
// 不开放自定义函数，引用不存在的字段报错。
func renderPrompt(tpl string, data any) (string, error) {
	t, err := notifycontract.ParseSandboxedText("prompt", tpl, "error", nil)
	if err != nil {
		return "", agentInvalidf("prompt template is invalid: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), promptRenderTimeout)
	defer cancel()
	out, err := notifycontract.ExecuteSandboxed(ctx, t, data, aicontract.AgentRunMaxPromptBytes)
	switch {
	case errors.Is(err, notifycontract.ErrTemplateOutputTooLarge):
		return "", agentInvalidf("rendered prompt exceeds %d bytes", aicontract.AgentRunMaxPromptBytes)
	case err != nil:
		return "", agentInvalidf("prompt template failed to render: %v", err)
	}
	return out, nil
}

// renderIncidentPrompt 用故障事件渲染提示模板。
func renderIncidentPrompt(tpl string, ev IncidentOpened) (string, error) {
	return renderPrompt(tpl, ev)
}

// FireSchedules 后台循环：领取到期的定时触发器，各入队一次运行并推进下次时间。返回入队数（n>0 立即续跑）。
func (uc *TriggerUsecase) FireSchedules(ctx context.Context) (int, error) {
	return uc.d.Repo.FireDue(ctx, scheduleBatch, func(due *DueSchedule) (*ScheduleFire, error) {
		t := &due.Trigger
		sched, loc, err := parseCron(t.Cron, t.Timezone)
		if err != nil {
			// 存量里不合法的表达式：停住它（下次时间清空需要管理员处理），不让循环反复报错。
			return nil, err
		}
		now := uc.now()
		scheduled := now
		if t.NextTime != nil {
			scheduled = *t.NextTime
		}
		// 下一次从「本机时钟」与「刚到期的那个时刻」里较晚的往后算：到期按数据库时钟判定，本机时钟落后几秒时
		// 只按本机算会得到刚触发过的同一个时刻，立刻又到期、重复入队。
		after := now
		if scheduled.After(after) {
			after = scheduled
		}
		next := sched.Next(after.In(loc))
		if now.Sub(scheduled) > scheduleCatchUpWindow {
			return &ScheduleFire{TriggerID: t.ID, NextTime: next}, nil
		}
		id, err := idgen.NewID()
		if err != nil {
			return nil, err
		}
		run := &Run{
			ID: id, AgentID: t.AgentID, TriggerID: t.ID, Kind: TriggerSchedule, Status: RunPending, Prompt: t.Prompt,
			DedupKey: fmt.Sprintf("schedule:%s:%d", t.ID, scheduled.Unix()),
		}
		return &ScheduleFire{TriggerID: t.ID, NextTime: next, Run: run}, nil
	})
}

// OnIncidentOpened 故障开启（在故障域的事务里调用）：匹配的启用触发器各入队一次运行（冷却期内的跳过；同一故障同一
// 触发器只入队一次）。任何一步失败都让故障域的事务回滚——触发器的问题不该阻断故障开启，所以只有仓储故障才返回错误，
// 模板渲染失败只跳过。
func (uc *TriggerUsecase) OnIncidentOpened(ctx context.Context, tx txrun.Tx, ev IncidentOpened) error {
	triggers, err := uc.d.Repo.ListIncidentTriggersTx(ctx, tx)
	if err != nil {
		return err
	}
	for _, it := range triggers {
		t := &it.Trigger
		if len(t.Severities) > 0 && !slices.Contains(t.Severities, ev.Severity) {
			continue
		}
		if len(t.BusinessIDs) > 0 && (ev.BusinessID == "" || !slices.Contains(t.BusinessIDs, strings.ToLower(ev.BusinessID))) {
			continue
		}
		prompt, err := renderIncidentPrompt(t.Prompt, ev)
		if err != nil {
			continue
		}
		if t.CooldownSeconds > 0 {
			ok, err := uc.d.Repo.TryFireTx(ctx, tx, t.ID, time.Duration(t.CooldownSeconds)*time.Second)
			if err != nil {
				return err
			}
			if !ok {
				continue
			}
		} else if _, err := uc.d.Repo.TryFireTx(ctx, tx, t.ID, 0); err != nil {
			// 没有冷却也记下触发时间（界面上的「最近一次触发」）。
			return err
		}
		id, err := idgen.NewID()
		if err != nil {
			return err
		}
		run := &Run{
			ID: id, AgentID: t.AgentID, TriggerID: t.ID, Kind: TriggerIncident, Status: RunPending, Prompt: prompt,
			AnchorType: "incident", AnchorID: ev.ID, DedupKey: "incident:" + ev.ID + ":" + t.ID,
			// 提示里渲染了故障标题（开故障的人或告警规则写的）：与告警 / 工单触发同一个口径，写操作不自动放行。
			InputUntrusted: true,
		}
		if _, err := uc.d.Runs.CreateTx(ctx, tx, run); err != nil {
			return err
		}
	}
	return nil
}

// manualPromptLen 手动发起时自定义提示的上限（字符）。
const manualPromptLen = maxTriggerPromptLen

// validPrompt 校验一段提示文本。
func validPrompt(p string) error {
	if strings.TrimSpace(p) == "" {
		return agentInvalidf("prompt is required")
	}
	if utf8.RuneCountInString(p) > manualPromptLen || len(p) > aicontract.AgentRunMaxPromptBytes {
		return agentInvalidf("prompt is too long")
	}
	return nil
}
