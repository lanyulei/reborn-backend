package biz

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ---------------------------------------------------------------------------
// 内存仓储
// ---------------------------------------------------------------------------

type memDefRepo struct {
	mu   sync.Mutex
	defs map[string]*Definition
}

func newMemDefRepo() *memDefRepo { return &memDefRepo{defs: map[string]*Definition{}} }

func (r *memDefRepo) Create(_ context.Context, d *Definition) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.defs {
		if e.Name == d.Name {
			return ErrAgentNameExists
		}
	}
	cp := *d
	r.defs[d.ID] = &cp
	return nil
}

func (r *memDefRepo) Mutate(_ context.Context, id string, mutate func(current *Definition) (*DefinitionMutation, error)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.defs[id]
	if !ok {
		return ErrAgentNotFound
	}
	snap := *cur
	m, err := mutate(&snap)
	if err != nil {
		return err
	}
	if m.Skip {
		return nil
	}
	next := *m.Next
	next.UpdateTime = time.Now()
	r.defs[id] = &next
	return nil
}

func (r *memDefRepo) SoftDelete(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.defs[id]; !ok {
		return ErrAgentNotFound
	}
	delete(r.defs, id)
	return nil
}

func (r *memDefRepo) Get(_ context.Context, id string) (*Definition, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	d, ok := r.defs[id]
	if !ok {
		return nil, ErrAgentNotFound
	}
	cp := *d
	return &cp, nil
}

func (r *memDefRepo) List(_ context.Context, _ DefinitionFilter, _, _ int64) ([]*Definition, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*Definition, 0, len(r.defs))
	for _, d := range r.defs {
		cp := *d
		out = append(out, &cp)
	}
	return out, int64(len(out)), nil
}

type memRunRepo struct {
	mu   sync.Mutex
	runs map[string]*Run
}

func newMemRunRepo() *memRunRepo { return &memRunRepo{runs: map[string]*Run{}} }

func (r *memRunRepo) insert(run *Run) bool {
	for _, e := range r.runs {
		if e.AgentID == run.AgentID && run.DedupKey != "" && e.DedupKey == run.DedupKey && (e.Status == RunPending || e.Status == RunWaiting) {
			return false
		}
	}
	cp := *run
	cp.CreateTime = time.Now()
	r.runs[run.ID] = &cp
	return true
}

func (r *memRunRepo) CreateTx(_ context.Context, _ txrun.Tx, run *Run) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.insert(run), nil
}

func (r *memRunRepo) Create(_ context.Context, run *Run) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.insert(run), nil
}

func (r *memRunRepo) Decide(_ context.Context, id string, d aicontract.AgentRunDecision, userID string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	run, ok := r.runs[id]
	if !ok || run.Status != RunWaiting || !strings.Contains(string(run.PendingTool), d.ToolCallID) {
		return false, nil
	}
	run.Status, run.DecidedBy = RunPending, userID
	run.Decision, _ = json.Marshal(d)
	return true, nil
}

// PurgeFinishedTx 删掉结束时间早于 keep 的运行，返回它们承载的会话。
func (r *memRunRepo) PurgeFinishedTx(_ context.Context, _ txrun.Tx, keep time.Duration, _ int) (int, []string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var n int
	var conversations []string
	for id, run := range r.runs {
		if run.FinishTime == nil || time.Since(*run.FinishTime) < keep {
			continue
		}
		if run.ConversationID != "" {
			conversations = append(conversations, run.ConversationID)
		}
		delete(r.runs, id)
		n++
	}
	return n, conversations, nil
}

// conversationsStub 会话运行时的桩：owners 是会话 → 归属用户；discarded 记下被回收的会话；failDiscard 让回收失败。
type conversationsStub struct {
	owners      map[string]string
	discarded   []string
	failDiscard error
}

func (c *conversationsStub) Owner(_ context.Context, id string) (string, error) {
	return c.owners[id], nil
}

func (c *conversationsStub) DiscardTx(_ context.Context, _ txrun.Tx, ids []string) error {
	if c.failDiscard != nil {
		return c.failDiscard
	}
	c.discarded = append(c.discarded, ids...)
	return nil
}

// messagesStub 记下取消息时用的身份。
type messagesStub struct {
	userID, conversationID string
}

func (m *messagesStub) ListMessages(_ context.Context, userID, conversationID string) ([]RunMessage, error) {
	m.userID, m.conversationID = userID, conversationID
	return []RunMessage{{Role: "assistant", Content: "done"}}, nil
}

func (r *memRunRepo) Cancel(_ context.Context, id string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	run, ok := r.runs[id]
	if !ok || (run.Status != RunPending && run.Status != RunWaiting) {
		return false, nil
	}
	run.Status = RunCancelled
	return true, nil
}

func (r *memRunRepo) Get(_ context.Context, id string) (*Run, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	run, ok := r.runs[id]
	if !ok {
		return nil, ErrRunNotFound
	}
	cp := *run
	return &cp, nil
}

func (r *memRunRepo) List(_ context.Context, filter RunFilter, _, _ int64) ([]*Run, int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*Run
	for _, run := range r.runs {
		if (filter.AgentID == "" || run.AgentID == filter.AgentID) && (filter.Status == "" || run.Status == filter.Status) {
			cp := *run
			out = append(out, &cp)
		}
	}
	return out, int64(len(out)), nil
}

type memTriggerRepo struct {
	mu       sync.Mutex
	triggers map[string]*Trigger
	defs     *memDefRepo
	runs     *memRunRepo
	fired    map[string]time.Time
	cursors  map[string]FeedCursor
}

func newMemTriggerRepo(defs *memDefRepo, runs *memRunRepo) *memTriggerRepo {
	return &memTriggerRepo{triggers: map[string]*Trigger{}, defs: defs, runs: runs, fired: map[string]time.Time{}, cursors: map[string]FeedCursor{}}
}

// feedStub 事件来源桩：按 (Time, ID) 升序返回游标之后的事件。
type feedStub struct {
	mu     sync.Mutex
	events []*FeedEvent
	err    error
}

func (f *feedStub) push(ev *FeedEvent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, ev)
}

func (f *feedStub) After(_ context.Context, cursor FeedCursor, limit int) ([]*FeedEvent, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	var out []*FeedEvent
	for _, ev := range f.events {
		if (ev.Time.After(cursor.Time) || (ev.Time.Equal(cursor.Time) && ev.ID > cursor.ID)) && len(out) < limit {
			out = append(out, ev)
		}
	}
	return out, nil
}

func (r *memTriggerRepo) Create(_ context.Context, t *Trigger) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cp := *t
	r.triggers[t.ID] = &cp
	return nil
}

func (r *memTriggerRepo) Mutate(_ context.Context, id string, mutate func(current *Trigger) (*TriggerMutation, error)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	cur, ok := r.triggers[id]
	if !ok {
		return ErrTriggerNotFound
	}
	snap := *cur
	m, err := mutate(&snap)
	if err != nil {
		return err
	}
	if !m.Skip {
		next := *m.Next
		r.triggers[id] = &next
	}
	return nil
}

func (r *memTriggerRepo) Delete(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.triggers[id]; !ok {
		return ErrTriggerNotFound
	}
	delete(r.triggers, id)
	return nil
}

func (r *memTriggerRepo) Get(_ context.Context, id string) (*Trigger, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.triggers[id]
	if !ok {
		return nil, ErrTriggerNotFound
	}
	cp := *t
	return &cp, nil
}

func (r *memTriggerRepo) ListByAgent(_ context.Context, agentID string) ([]*Trigger, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*Trigger
	for _, t := range r.triggers {
		if t.AgentID == agentID {
			cp := *t
			out = append(out, &cp)
		}
	}
	return out, nil
}

func (r *memTriggerRepo) ManualPrompt(_ context.Context, agentID string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, t := range r.triggers {
		if t.AgentID == agentID && t.Kind == TriggerManual && t.Enabled {
			return t.Prompt, nil
		}
	}
	return "", nil
}

func (r *memTriggerRepo) FireDue(_ context.Context, limit int, fire func(due *DueSchedule) (*ScheduleFire, error)) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fired := 0
	for _, t := range r.triggers {
		if !t.Enabled || t.Kind != TriggerSchedule || t.NextTime == nil || t.NextTime.After(time.Now()) || fired >= limit {
			continue
		}
		if d, ok := r.defs.defs[t.AgentID]; !ok || !d.Enabled {
			continue
		}
		f, err := fire(&DueSchedule{Trigger: *t})
		if err != nil {
			t.NextTime = nil
			continue
		}
		next := f.NextTime
		t.NextTime = &next
		if f.Run != nil {
			r.runs.mu.Lock()
			created := r.runs.insert(f.Run)
			r.runs.mu.Unlock()
			if created {
				fired++
			}
		}
	}
	return fired, nil
}

// FireFeed 内存版：游标记在 cursors 里；fire 返回错误的触发器跳过并带回第一个错误。
func (r *memTriggerRepo) FireFeed(_ context.Context, kind string, limit int, fire func(t *FeedTrigger) (*FeedFire, error)) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fired, seen := 0, 0
	var first error
	for _, t := range r.triggers {
		if !t.Enabled || t.Kind != kind || seen >= limit {
			continue
		}
		d, ok := r.defs.defs[t.AgentID]
		if !ok || !d.Enabled {
			continue
		}
		seen++
		ft := &FeedTrigger{Trigger: *t, AgentName: d.Name}
		if c, ok := r.cursors[t.ID]; ok {
			cp := c
			ft.Cursor = &cp
		}
		f, err := fire(ft)
		if err != nil {
			if first == nil {
				first = err
			}
			continue
		}
		if f == nil {
			continue
		}
		r.cursors[t.ID] = f.Cursor
		if f.Run != nil {
			r.runs.mu.Lock()
			created := r.runs.insert(f.Run)
			r.runs.mu.Unlock()
			if created {
				fired++
				now := time.Now()
				t.LastFireTime = &now
			}
		}
	}
	return fired, first
}

func (r *memTriggerRepo) ListIncidentTriggersTx(context.Context, txrun.Tx) ([]*IncidentTrigger, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*IncidentTrigger
	for _, t := range r.triggers {
		if t.Enabled && t.Kind == TriggerIncident {
			if d, ok := r.defs.defs[t.AgentID]; ok && d.Enabled {
				out = append(out, &IncidentTrigger{Trigger: *t, AgentName: d.Name})
			}
		}
	}
	return out, nil
}

func (r *memTriggerRepo) TryFireTx(_ context.Context, _ txrun.Tx, id string, cooldown time.Duration) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if last, ok := r.fired[id]; ok && time.Since(last) < cooldown {
		return false, nil
	}
	r.fired[id] = time.Now()
	return true, nil
}

// ---------------------------------------------------------------------------
// 桩
// ---------------------------------------------------------------------------

type accountStub map[string]*AccountInfo

func (a accountStub) Describe(_ context.Context, id string) (*AccountInfo, error) { return a[id], nil }

type namesStub []string

func (n namesStub) ServerNames(context.Context) ([]string, error) { return n, nil }

type authzStub map[string][]string

func (a authzStub) EffectiveOperations(_ context.Context, userID string) ([]string, error) {
	return a[userID], nil
}

type delegatorStub struct{}

func (delegatorStub) SignDelegated(userID, _, passwordStamp, conversationID string, _ time.Time, ttl time.Duration) (string, error) {
	return "tok:" + userID + ":" + passwordStamp + ":" + conversationID + ":" + ttl.String(), nil
}

type mcpScopeStub []string

func (m mcpScopeStub) AllowedServers(context.Context, string) ([]string, error) { return m, nil }

const (
	botUser   = "018f3e1a-0000-7000-8000-0000000000b0"
	botUser2  = "018f3e1a-0000-7000-8000-0000000000b2"
	adminUser = "018f3e1a-0000-7000-8000-0000000000ad"
	offUser   = "018f3e1a-0000-7000-8000-0000000000ff"
	humanUser = "018f3e1a-0000-7000-8000-0000000000aa"
	// readerUser 只有读权限的普通用户（裁决 / 改定义的越权用例）。
	readerUser = "018f3e1a-0000-7000-8000-0000000000ab"
)

type agentHarness struct {
	defs     *DefinitionUsecase
	triggers *TriggerUsecase
	runs     *RunUsecase
	defRepo  *memDefRepo
	trigRepo *memTriggerRepo
	runRepo  *memRunRepo
	alerts   *feedStub
	// conversations / messages 会话运行时与消息转发的桩。
	conversations *conversationsStub
	messages      *messagesStub
}

func newAgentHarness(t *testing.T) *agentHarness {
	t.Helper()
	accounts := accountStub{
		botUser:   {Username: "bot", Enabled: true},
		botUser2:  {Username: "bot2", Enabled: true},
		adminUser: {Username: "root", Enabled: true, IsAdmin: true},
		offUser:   {Username: "off", Enabled: false},
	}
	catalog := catalogSet{"T_Read": true, "T_Write": true, "MonitorAlertService_AckAlert": true, "MonitorAlertService_CloseAlert": true, "TicketService_CreateTicket": true}
	alerts := &feedStub{}
	defRepo := newMemDefRepo()
	runRepo := newMemRunRepo()
	trigRepo := newMemTriggerRepo(defRepo, runRepo)
	defs, err := NewDefinitionUsecase(&DefinitionDeps{Repo: defRepo, Accounts: accounts, Tools: catalog, Mcp: namesStub{"demo"}})
	if err != nil {
		t.Fatal(err)
	}
	triggers, err := NewTriggerUsecase(&TriggerDeps{Repo: trigRepo, Runs: runRepo, Defs: defRepo, Feeds: EventFeeds{TriggerAlert: alerts}, Accounts: accounts})
	if err != nil {
		t.Fatal(err)
	}
	conversations, messages := &conversationsStub{owners: map[string]string{}}, &messagesStub{}
	runs, err := NewRunUsecase(&RunDeps{
		Repo: runRepo, Defs: defRepo, Triggers: trigRepo, Accounts: accounts,
		Authz:   authzStub{botUser: {"T_Read", "T_Write"}, humanUser: {"T_Read", "T_Write"}, readerUser: {"T_Read"}},
		Catalog: catalog, Delegator: delegatorStub{}, Mcp: mcpScopeStub{"demo", "other"},
		Conversations: conversations, Messages: messages, Txs: testfake.NewTxManager(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &agentHarness{
		defs: defs, triggers: triggers, runs: runs, defRepo: defRepo, trigRepo: trigRepo, runRepo: runRepo, alerts: alerts,
		conversations: conversations, messages: messages,
	}
}

func (h *agentHarness) enabledAgent(t *testing.T, in DefinitionInput) *Definition {
	t.Helper()
	ctx := context.Background()
	d, err := h.defs.Create(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	if d, err = h.defs.SetEnabled(ctx, d.ID, true); err != nil {
		t.Fatal(err)
	}
	return d
}

// 定义：名称、机器账号（不存在 / 停用 / 超管都拒绝）、工具与 MCP 白名单存在性、缺省值；重名 409；更新 MaxSteps 校验。
func TestDefinitionUsecase_Create(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	bad := []DefinitionInput{
		{Name: "Bad", Title: "t", UserID: botUser},
		{Name: "ok", Title: "t", UserID: "018f3e1a-0000-7000-8000-00000000dead"},
		{Name: "ok", Title: "t", UserID: offUser},
		{Name: "ok", Title: "t", UserID: adminUser},
		{Name: "ok", Title: "t", UserID: botUser, Tools: []string{"Nope"}},
		{Name: "ok", Title: "t", UserID: botUser, MCPServers: []string{"unknown"}},
		{Name: "ok", Title: "t", UserID: botUser, WritePolicy: "auto"},
		{Name: "ok", Title: "t", UserID: botUser, MaxSteps: 1000},
	}
	for i, in := range bad {
		if _, err := h.defs.Create(ctx, in); reasonOf(err) != "AGENT_INVALID" {
			t.Fatalf("case %d: error = %v, want AGENT_INVALID", i, err)
		}
	}
	d, err := h.defs.Create(ctx, DefinitionInput{
		Name: "patrol", Title: "巡检", UserID: botUser, Tools: []string{"T_Write", "T_Read", "T_Read"},
		Skills: []string{"disk_full"}, RestrictSkills: true, MCPServers: []string{"demo"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if d.Enabled || d.WritePolicy != aicontract.WritePolicyPropose || d.MaxSteps != defaultAgentMaxSteps || d.RunTimeoutSeconds != defaultAgentTimeout ||
		!slices.Equal(d.Tools, []string{"T_Read", "T_Write"}) || !d.RestrictSkills() {
		t.Fatalf("created = %+v", d)
	}
	if _, err := h.defs.Create(ctx, DefinitionInput{Name: "patrol", Title: "t", UserID: botUser}); !errors.Is(err, ErrAgentNameExists) {
		t.Fatalf("duplicate error = %v", err)
	}
	restrict := false
	got, err := h.defs.Update(ctx, d.ID, DefinitionUpdate{RestrictSkills: &restrict})
	if err != nil || got.RestrictSkills() {
		t.Fatalf("clearing skill restriction = %+v, %v", got, err)
	}
	if _, err := h.defs.SetEnabled(ctx, d.ID, true); err != nil {
		t.Fatal(err)
	}
	// 启用期间机器账号被禁用：再启用时拒绝。
	h.defs.d.Accounts.(accountStub)[botUser].Enabled = false
	if _, err := h.defs.SetEnabled(ctx, d.ID, false); err != nil {
		t.Fatal(err)
	}
	if _, err := h.defs.SetEnabled(ctx, d.ID, true); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("enable with disabled account error = %v", err)
	}
}

// 触发器：定时 cron 校验与最小间隔、故障模板校验、手动；FireSchedules 入队并推进；故障开启按过滤与冷却入队、去重。
func TestTriggerUsecase(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d := h.enabledAgent(t, DefinitionInput{Name: "patrol", Title: "巡检", UserID: botUser})
	bad := []TriggerInput{
		{AgentID: d.ID, Name: "s", Kind: TriggerSchedule, Prompt: "p", Cron: "bad cron", Timezone: "UTC"},
		{AgentID: d.ID, Name: "s", Kind: TriggerSchedule, Prompt: "p", Cron: "0 * * * *"},
		{AgentID: d.ID, Name: "s", Kind: TriggerSchedule, Prompt: "p", Cron: "* * * * *", Timezone: "UTC"},
		{AgentID: d.ID, Name: "s", Kind: TriggerSchedule, Prompt: "p", Cron: "0 * * * *", Timezone: "Mars/Olympus"},
		{AgentID: d.ID, Name: "i", Kind: TriggerIncident, Prompt: "{{.Nope}}"},
		{AgentID: d.ID, Name: "i", Kind: TriggerIncident, Prompt: "p", Severities: []int32{9}},
		{AgentID: d.ID, Name: "x", Kind: "webhook", Prompt: "p"},
	}
	for i, in := range bad {
		if _, err := h.triggers.Create(ctx, in); reasonOf(err) != "AGENT_INVALID" {
			t.Fatalf("case %d: error = %v, want AGENT_INVALID", i, err)
		}
	}
	sched, err := h.triggers.Create(ctx, TriggerInput{AgentID: d.ID, Name: "hourly", Kind: TriggerSchedule, Prompt: "每小时巡检", Cron: "0 * * * *", Timezone: "Asia/Shanghai", Enabled: true})
	if err != nil || sched.NextTime == nil || !sched.NextTime.After(time.Now()) {
		t.Fatalf("schedule = %+v, %v", sched, err)
	}
	// 把下次时间拨到过去：循环应入队一次并推进。
	past := time.Now().Add(-time.Minute)
	h.trigRepo.triggers[sched.ID].NextTime = &past
	n, err := h.triggers.FireSchedules(ctx)
	if err != nil || n != 1 {
		t.Fatalf("FireSchedules = %d, %v", n, err)
	}
	if nt := h.trigRepo.triggers[sched.ID].NextTime; nt == nil || !nt.After(time.Now()) {
		t.Fatalf("next time not advanced: %v", nt)
	}
	runs, _, _ := h.runs.List(ctx, RunFilter{AgentID: d.ID}, 1, 10)
	if len(runs) != 1 || runs[0].Kind != TriggerSchedule || runs[0].Prompt != "每小时巡检" || !strings.HasPrefix(runs[0].DedupKey, "schedule:") {
		t.Fatalf("runs = %+v", runs)
	}
	if n, _ := h.triggers.FireSchedules(ctx); n != 0 {
		t.Fatalf("not due: fired %d", n)
	}

	inc, err := h.triggers.Create(ctx, TriggerInput{
		AgentID: d.ID, Name: "p1", Kind: TriggerIncident, Prompt: "故障 {{.Number}}：{{.Title}}（{{.URL}}）",
		Severities: []int32{1, 2}, CooldownSeconds: 3600, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	ev := IncidentOpened{ID: "018f3e1a-0000-7000-8000-00000000f001", Number: "INC-1", Title: "数据库挂了", Severity: 1, URL: "https://x/incident/1"}
	if err := h.triggers.OnIncidentOpened(ctx, nil, ev); err != nil {
		t.Fatal(err)
	}
	runs, _, _ = h.runs.List(ctx, RunFilter{AgentID: d.ID, Status: RunPending}, 1, 10)
	var incRun *Run
	for _, r := range runs {
		if r.Kind == TriggerIncident {
			incRun = r
		}
	}
	if incRun == nil || incRun.Prompt != "故障 INC-1：数据库挂了（https://x/incident/1）" || incRun.AnchorID != ev.ID || incRun.TriggerID != inc.ID {
		t.Fatalf("incident run = %+v", incRun)
	}
	// 同一故障再开（重复事件）：去重不再入队；冷却期内另一故障：跳过；低等级：不匹配。
	_ = h.triggers.OnIncidentOpened(ctx, nil, ev)
	_ = h.triggers.OnIncidentOpened(ctx, nil, IncidentOpened{ID: "018f3e1a-0000-7000-8000-00000000f002", Number: "INC-2", Title: "x", Severity: 1})
	_ = h.triggers.OnIncidentOpened(ctx, nil, IncidentOpened{ID: "018f3e1a-0000-7000-8000-00000000f003", Number: "INC-3", Title: "x", Severity: 4})
	runs, _, _ = h.runs.List(ctx, RunFilter{AgentID: d.ID, Status: RunPending}, 1, 10)
	if len(runs) != 2 {
		t.Fatalf("expected schedule + one incident run, got %d", len(runs))
	}
	// 停用 Agent：故障不再触发。
	if _, err := h.defs.SetEnabled(ctx, d.ID, false); err != nil {
		t.Fatal(err)
	}
	h.trigRepo.fired = map[string]time.Time{}
	_ = h.triggers.OnIncidentOpened(ctx, nil, IncidentOpened{ID: "018f3e1a-0000-7000-8000-00000000f004", Number: "INC-4", Title: "x", Severity: 1})
	if runs, _, _ = h.runs.List(ctx, RunFilter{AgentID: d.ID, Status: RunPending}, 1, 10); len(runs) != 2 {
		t.Fatalf("disabled agent must not be triggered, got %d", len(runs))
	}
}

// 运行：手动发起（停用拒绝、缺省提示）、运行规格（工具 ∩ 白名单、MCP ∩ 白名单、令牌、裁决）、裁决与取消的状态约束。
func TestRunUsecase(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d, err := h.defs.Create(ctx, DefinitionInput{Name: "patrol", Title: "巡检", UserID: botUser, Tools: []string{"T_Read"}, MCPServers: []string{"demo"}, Instructions: "只读巡检"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.runs.Start(ctx, humanUser, d.ID, "go"); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("start on disabled agent error = %v", err)
	}
	if _, err := h.defs.SetEnabled(ctx, d.ID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := h.runs.Start(ctx, humanUser, d.ID, ""); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("start without prompt or manual trigger error = %v", err)
	}
	if _, err := h.triggers.Create(ctx, TriggerInput{AgentID: d.ID, Name: "m", Kind: TriggerManual, Prompt: "缺省巡检", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	run, err := h.runs.Start(ctx, humanUser, d.ID, "")
	if err != nil || run.Prompt != "缺省巡检" || run.Status != RunPending || run.RequestedBy != humanUser {
		t.Fatalf("Start = %+v, %v", run, err)
	}
	spec, err := h.runs.Spec(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if spec.UserID != botUser || spec.Prompt != "缺省巡检" || spec.Spec.WritePolicy != aicontract.WritePolicyPropose ||
		!slices.Equal(spec.Spec.Tools, []string{"T_Read"}) || !slices.Equal(spec.Spec.MCPServers, []string{"demo"}) ||
		spec.Spec.Instructions != "只读巡检" || !strings.HasPrefix(spec.Delegated, "tok:"+botUser) || spec.Decision != nil ||
		!slices.Equal(spec.AllowedTools, []string{"T_Read", "T_Write"}) {
		t.Fatalf("spec = %+v", spec)
	}
	// 裁决：不在 waiting 时 409。
	if _, err := h.runs.Decide(ctx, humanUser, run.ID, "018f3e1a-0000-7000-8000-00000000e001", true, ""); !errors.Is(err, ErrRunState) {
		t.Fatalf("decide on pending error = %v", err)
	}
	// 数据面挂起：模拟 waiting。
	h.runRepo.runs[run.ID].Status = RunWaiting
	h.runRepo.runs[run.ID].PendingTool = []byte(`{"id":"018f3e1a-0000-7000-8000-00000000e001","tool":"T_Write"}`)
	if _, err := h.runs.Spec(ctx, run.ID); !errors.Is(err, ErrRunState) {
		t.Fatalf("spec on waiting error = %v", err)
	}
	if _, err := h.runs.Decide(ctx, humanUser, run.ID, "018f3e1a-0000-7000-8000-00000000e002", true, ""); !errors.Is(err, ErrRunState) {
		t.Fatalf("decide with wrong tool call error = %v", err)
	}
	got, err := h.runs.Decide(ctx, humanUser, run.ID, "018f3e1a-0000-7000-8000-00000000e001", true, "先只处理这一台")
	if err != nil || got.Status != RunPending || got.DecidedBy != humanUser {
		t.Fatalf("Decide = %+v, %v", got, err)
	}
	spec, err = h.runs.Spec(ctx, run.ID)
	if err != nil || spec.Decision == nil || !spec.Decision.Approved || spec.Decision.ToolCallID != "018f3e1a-0000-7000-8000-00000000e001" {
		t.Fatalf("spec after decision = %+v, %v", spec, err)
	}
	if got, err = h.runs.Cancel(ctx, run.ID); err != nil || got.Status != RunCancelled {
		t.Fatalf("Cancel = %+v, %v", got, err)
	}
	if _, err := h.runs.Cancel(ctx, run.ID); !errors.Is(err, ErrRunState) {
		t.Fatalf("double cancel error = %v", err)
	}
	if _, err := h.runs.Spec(ctx, run.ID); !errors.Is(err, ErrRunState) {
		t.Fatalf("spec on cancelled error = %v", err)
	}
	// 没有会话时消息为空。
	if msgs, err := h.runs.Messages(ctx, run.ID); err != nil || len(msgs) != 0 {
		t.Fatalf("Messages = %v, %v", msgs, err)
	}
}

// 触发器补充：业务 ID 大小写归一、最短间隔按连续多次触发检查、被停住（next_time 空）的定时触发器任何一次保存都恢复；
// 无冷却的故障触发同样记下触发时间。
func TestTriggerUsecase_Normalization(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d := h.enabledAgent(t, DefinitionInput{Name: "patrol", Title: "巡检", UserID: botUser})
	// 局部密集的表达式（每小时 0 分与 1 分）：无论何时校验都拒绝。
	if _, err := h.triggers.Create(ctx, TriggerInput{AgentID: d.ID, Name: "dense", Kind: TriggerSchedule, Prompt: "p", Cron: "0,1 * * * *", Timezone: "UTC"}); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("dense cron error = %v", err)
	}
	inc, err := h.triggers.Create(ctx, TriggerInput{
		AgentID: d.ID, Name: "i", Kind: TriggerIncident, Prompt: "p", BusinessIDs: []string{"018F3E1A-0000-7000-8000-00000000B001"}, Enabled: true,
	})
	if err != nil || inc.BusinessIDs[0] != "018f3e1a-0000-7000-8000-00000000b001" {
		t.Fatalf("business ids must be lower-cased: %+v, %v", inc, err)
	}
	if err := h.triggers.OnIncidentOpened(ctx, nil, IncidentOpened{ID: "018f3e1a-0000-7000-8000-00000000f001", Number: "INC-1", Title: "x", Severity: 1, BusinessID: "018F3E1A-0000-7000-8000-00000000B001"}); err != nil {
		t.Fatal(err)
	}
	if runs, _, _ := h.runs.List(ctx, RunFilter{AgentID: d.ID}, 1, 10); len(runs) != 1 {
		t.Fatalf("upper-case business id must match, runs = %d", len(runs))
	}
	if _, ok := h.trigRepo.fired[inc.ID]; !ok {
		t.Fatal("firing without cooldown must still record last_fire_time")
	}
	sched, err := h.triggers.Create(ctx, TriggerInput{AgentID: d.ID, Name: "hourly", Kind: TriggerSchedule, Prompt: "p", Cron: "0 * * * *", Timezone: "UTC", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	// 模拟被循环停住：下次时间清空；改个名字就该恢复。
	h.trigRepo.triggers[sched.ID].NextTime = nil
	name := "hourly-2"
	got, err := h.triggers.Update(ctx, sched.ID, TriggerUpdate{Name: &name})
	if err != nil || got.NextTime == nil {
		t.Fatalf("parked schedule must be rescheduled on save: %+v, %v", got, err)
	}
	// 到期超过补跑窗口（Agent 停用过一阵）：只推进下次时间，不补跑。
	stale := time.Now().Add(-3 * time.Hour)
	h.trigRepo.triggers[sched.ID].NextTime = &stale
	before, _, _ := h.runs.List(ctx, RunFilter{AgentID: d.ID}, 1, 50)
	if n, err := h.triggers.FireSchedules(ctx); err != nil || n != 0 {
		t.Fatalf("stale schedule must not catch up: fired %d, %v", n, err)
	}
	if after, _, _ := h.runs.List(ctx, RunFilter{AgentID: d.ID}, 1, 50); len(after) != len(before) {
		t.Fatalf("stale schedule enqueued a run: %d -> %d", len(before), len(after))
	}
	if nt := h.trigRepo.triggers[sched.ID].NextTime; nt == nil || !nt.After(time.Now()) {
		t.Fatalf("stale schedule must still be advanced: %v", nt)
	}
}

// 定义补充：启用中的 Agent 不能换机器账号（挂起的运行会以旧账号的会话续跑）；停用后可以。
func TestDefinitionUsecase_ChangeMachineAccount(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d := h.enabledAgent(t, DefinitionInput{Name: "patrol", Title: "巡检", UserID: botUser})
	other := botUser2
	if _, err := h.defs.Update(ctx, d.ID, DefinitionUpdate{UserID: &other}); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("changing account while enabled error = %v", err)
	}
	if _, err := h.defs.SetEnabled(ctx, d.ID, false); err != nil {
		t.Fatal(err)
	}
	if got, err := h.defs.Update(ctx, d.ID, DefinitionUpdate{UserID: &other}); err != nil || got.UserID != other {
		t.Fatalf("changing account while disabled = %+v, %v", got, err)
	}
}

// 清理：结束超过保留期的运行删除，承载它们的会话在同一事务里交给会话运行时回收（没有会话的运行不列）；回收失败整体失败。
func TestRunUsecase_PurgeDiscardsConversations(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	old, recent := time.Now().Add(-runRetention-time.Hour), time.Now().Add(-time.Hour)
	const (
		oldWithConv = "018f3e1a-0000-7000-8000-00000000e101"
		oldNoConv   = "018f3e1a-0000-7000-8000-00000000e102"
		fresh       = "018f3e1a-0000-7000-8000-00000000e103"
		conv        = "018f3e1a-0000-7000-8000-00000000cc11"
	)
	h.runRepo.runs[oldWithConv] = &Run{ID: oldWithConv, Status: RunSucceeded, ConversationID: conv, FinishTime: &old}
	h.runRepo.runs[oldNoConv] = &Run{ID: oldNoConv, Status: RunFailed, FinishTime: &old}
	h.runRepo.runs[fresh] = &Run{ID: fresh, Status: RunSucceeded, ConversationID: "018f3e1a-0000-7000-8000-00000000cc12", FinishTime: &recent}
	n, err := h.runs.Purge(ctx)
	if err != nil || n != 2 {
		t.Fatalf("Purge = %d, %v", n, err)
	}
	if !slices.Equal(h.conversations.discarded, []string{conv}) {
		t.Fatalf("discarded conversations = %v", h.conversations.discarded)
	}
	if _, ok := h.runRepo.runs[fresh]; !ok || len(h.runRepo.runs) != 1 {
		t.Fatalf("runs inside the retention window must survive: %v", h.runRepo.runs)
	}
	// 回收失败：整次清理报错（事务回滚由事务管理器负责），不报已清理的条数。
	h.runRepo.runs[oldWithConv] = &Run{ID: oldWithConv, Status: RunSucceeded, ConversationID: conv, FinishTime: &old}
	h.conversations.failDiscard = errors.New("boom")
	if n, err := h.runs.Purge(ctx); err == nil || n != 0 {
		t.Fatalf("Purge with failing discard = %d, %v", n, err)
	}
}

// 运行消息：按会话当时的归属用户（机器账号）向数据面取；会话已不存在按运行不存在处理。
func TestRunUsecase_MessagesUseConversationOwner(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	const (
		runID   = "018f3e1a-0000-7000-8000-00000000e201"
		goneRun = "018f3e1a-0000-7000-8000-00000000e202"
		conv    = "018f3e1a-0000-7000-8000-00000000cc21"
	)
	h.runRepo.runs[runID] = &Run{ID: runID, Status: RunSucceeded, ConversationID: conv}
	h.runRepo.runs[goneRun] = &Run{ID: goneRun, Status: RunSucceeded, ConversationID: "018f3e1a-0000-7000-8000-00000000cc22"}
	h.conversations.owners[conv] = botUser2
	msgs, err := h.runs.Messages(ctx, runID)
	if err != nil || len(msgs) != 1 || h.messages.userID != botUser2 || h.messages.conversationID != conv {
		t.Fatalf("Messages = %v, %v (as %q on %q)", msgs, err, h.messages.userID, h.messages.conversationID)
	}
	if _, err := h.runs.Messages(ctx, goneRun); !errors.Is(err, ErrRunNotFound) {
		t.Fatalf("messages of a run whose conversation is gone error = %v", err)
	}
}
