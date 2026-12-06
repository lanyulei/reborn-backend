package biz

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/aicontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

const (
	ackTool   = "MonitorAlertService_AckAlert"
	closeTool = "MonitorAlertService_CloseAlert"
)

// 自动放行清单：只能选契约点名的低风险操作，必须在显式的工具白名单内，只读 Agent 不能配；缺省为空。
func TestDefinitionUsecase_AutoTools(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	base := DefinitionInput{Name: "triage", Title: "初判", UserID: botUser, Tools: []string{"T_Read", ackTool, closeTool}}
	bad := map[string]func(in *DefinitionInput){
		"not in whitelist": func(in *DefinitionInput) { in.Tools = []string{"T_Read"}; in.AutoTools = []string{ackTool} },
		"no whitelist":     func(in *DefinitionInput) { in.Tools = nil; in.AutoTools = []string{ackTool} },
		"not low risk":     func(in *DefinitionInput) { in.AutoTools = []string{closeTool} },
		"read tool":        func(in *DefinitionInput) { in.AutoTools = []string{"T_Read"} },
		"read-only agent": func(in *DefinitionInput) {
			in.WritePolicy = aicontract.WritePolicyDeny
			in.AutoTools = []string{ackTool}
		},
		"not in the catalog": func(in *DefinitionInput) { in.AutoTools = []string{"TicketService_AddTicketComment"} },
		"bad name":           func(in *DefinitionInput) { in.AutoTools = []string{"bad name"} },
	}
	for name, mutate := range bad {
		in := base
		mutate(&in)
		if _, err := h.defs.Create(ctx, in); reasonOf(err) != "AGENT_INVALID" {
			t.Fatalf("%s: error = %v, want AGENT_INVALID", name, err)
		}
	}
	in := base
	in.AutoTools = []string{ackTool, ackTool}
	d, err := h.defs.Create(ctx, in)
	if err != nil || !slices.Equal(d.AutoTools, []string{ackTool}) {
		t.Fatalf("Create = %+v, %v", d, err)
	}
	plain, err := h.defs.Create(ctx, DefinitionInput{Name: "plain", Title: "t", UserID: botUser})
	if err != nil || len(plain.AutoTools) != 0 {
		t.Fatalf("auto tools must default to empty: %+v, %v", plain, err)
	}
	// 把工具从白名单里拿掉却留在自动放行清单里：拒绝。
	tools := []string{"T_Read"}
	if _, err := h.defs.Update(ctx, d.ID, DefinitionUpdate{Tools: &tools}); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("shrinking the whitelist under auto tools error = %v", err)
	}
	// 改成只读：也要先清掉清单。
	deny := aicontract.WritePolicyDeny
	if _, err := h.defs.Update(ctx, d.ID, DefinitionUpdate{WritePolicy: &deny}); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("deny with auto tools error = %v", err)
	}
	none := []string{}
	if got, err := h.defs.Update(ctx, d.ID, DefinitionUpdate{WritePolicy: &deny, AutoTools: &none}); err != nil || len(got.AutoTools) != 0 {
		t.Fatalf("clearing auto tools = %+v, %v", got, err)
	}
	if opts := h.defs.AutoToolOptions(); len(opts) != 2 || opts[0].Name != ackTool {
		t.Fatalf("options must be the approvable tools present in the catalog: %+v", opts)
	}
}

// 运行规格只下发此刻仍然成立的自动放行项：账号没有权限的不下发。
func TestRunUsecase_SpecFiltersAutoApprove(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d := h.enabledAgent(t, DefinitionInput{Name: "triage", Title: "初判", UserID: botUser, Tools: []string{"T_Read", ackTool}, AutoTools: []string{ackTool}})
	run, err := h.runs.Start(ctx, humanUser, d.ID, "go")
	if err != nil {
		t.Fatal(err)
	}
	h.runs.d.Authz = authzStub{botUser: {"T_Read", ackTool}}
	spec, err := h.runs.Spec(ctx, run.ID)
	if err != nil || !slices.Equal(spec.Spec.AutoApprove, []string{ackTool}) {
		t.Fatalf("Spec = %+v, %v", spec, err)
	}
	// 账号的认领权限被收回：不再下发。
	h.runs.d.Authz = authzStub{botUser: {"T_Read"}}
	spec, err = h.runs.Spec(ctx, run.ID)
	if err != nil || len(spec.Spec.AutoApprove) != 0 {
		t.Fatalf("revoked permission must drop the auto approval: %+v, %v", spec.Spec.AutoApprove, err)
	}
}

// 通知设置：缺省通知待裁决与失败；可整组替换、可清空；非法状态与非法用户 ID 拒绝。
func TestDefinitionUsecase_NotifySettings(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d, err := h.defs.Create(ctx, DefinitionInput{Name: "a1", Title: "t", UserID: botUser, NotifyUserIDs: []string{strings.ToUpper(humanUser), humanUser}})
	if err != nil || !slices.Equal(d.NotifyEvents, []string{RunFailed, RunWaiting}) || !slices.Equal(d.NotifyUserIDs, []string{humanUser}) {
		t.Fatalf("defaults = %+v, %v", d, err)
	}
	if d, err = h.defs.Create(ctx, DefinitionInput{Name: "a2", Title: "t", UserID: botUser, NotifyEvents: []string{}}); err != nil || len(d.NotifyEvents) != 0 {
		t.Fatalf("explicit empty = %+v, %v", d, err)
	}
	if _, err := h.defs.Create(ctx, DefinitionInput{Name: "a3", Title: "t", UserID: botUser, NotifyEvents: []string{"cancelled"}}); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("invalid event error = %v", err)
	}
	if _, err := h.defs.Create(ctx, DefinitionInput{Name: "a4", Title: "t", UserID: botUser, NotifyUserIDs: []string{"nope"}}); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("invalid user error = %v", err)
	}
	all := []string{RunSucceeded, RunWaiting, RunSucceeded}
	if got, err := h.defs.Update(ctx, d.ID, DefinitionUpdate{NotifyEvents: &all}); err != nil || !slices.Equal(got.NotifyEvents, []string{RunSucceeded, RunWaiting}) {
		t.Fatalf("update = %+v, %v", got, err)
	}
}

const (
	alert1 = "018f3e1a-0000-7000-8000-0000000a0001"
	alert2 = "018f3e1a-0000-7000-8000-0000000a0002"
	alert3 = "018f3e1a-0000-7000-8000-0000000a0003"
)

// 事件流触发器的校验：来源须已登记、冷却不低于下限、级别 1–4、模板能渲染（标签经 Fields 引用）。
func TestTriggerUsecase_FeedValidation(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d := h.enabledAgent(t, DefinitionInput{Name: "triage", Title: "初判", UserID: botUser})
	ok := TriggerInput{AgentID: d.ID, Name: "告警初判", Kind: TriggerAlert, Prompt: `对告警 {{.ID}}（{{.Title}}，{{index .Fields "instance"}}）做初判`, CooldownSeconds: 60, Enabled: true}
	bad := map[string]func(in *TriggerInput){
		"cooldown too short":    func(in *TriggerInput) { in.CooldownSeconds = 30 },
		"severity out of range": func(in *TriggerInput) { in.Severities = []int32{5} },
		"unknown field":         func(in *TriggerInput) { in.Prompt = "{{.Nope}}" },
		"source not registered": func(in *TriggerInput) { in.Kind = TriggerTicket },
	}
	for name, mutate := range bad {
		in := ok
		mutate(&in)
		if _, err := h.triggers.Create(ctx, in); reasonOf(err) != "AGENT_INVALID" {
			t.Fatalf("%s: error = %v, want AGENT_INVALID", name, err)
		}
	}
	in := ok
	in.Severities, in.Cron, in.BusinessIDs = []int32{4, 3, 4}, "* * * * *", []string{humanUser}
	got, err := h.triggers.Create(ctx, in)
	if err != nil || !slices.Equal(got.Severities, []int32{3, 4}) || got.Cron != "" || got.BusinessIDs != nil || got.NextTime != nil {
		t.Fatalf("Create = %+v, %v", got, err)
	}
}

// 事件流触发：首次只定位不回放；之后匹配级别的新事件入队一次运行（带锚点与渲染后的提示）；冷却期内的事件跳过但游标照常推进；
// 同一事件不重复入队。
func TestTriggerUsecase_FireFeeds(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	h.triggers.now = func() time.Time { return now }
	d := h.enabledAgent(t, DefinitionInput{Name: "triage", Title: "初判", UserID: botUser})
	trig, err := h.triggers.Create(ctx, TriggerInput{
		AgentID: d.ID, Name: "告警初判", Kind: TriggerAlert, Prompt: `初判 {{.ID}} {{.Title}} {{index .Fields "instance"}}`,
		Severities: []int32{3, 4}, CooldownSeconds: 300, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	// 历史事件：首次运行只定位到现在，不回放。
	h.alerts.push(&FeedEvent{ID: alert1, Time: now.Add(-time.Minute), Severity: 4, Title: "旧告警"})
	if n, err := h.triggers.FireFeeds(ctx); err != nil || n != 0 {
		t.Fatalf("first scan = %d, %v", n, err)
	}
	if c := h.trigRepo.cursors[trig.ID]; !c.Time.Equal(now) {
		t.Fatalf("cursor must be positioned at now, got %v", c)
	}
	// 新事件：级别不匹配的跳过，匹配的入队一次；同一轮里第二个匹配的落在冷却期内。
	h.alerts.push(&FeedEvent{ID: alert1, Time: now.Add(time.Second), Severity: 1, Title: "提示级"})
	h.alerts.push(&FeedEvent{ID: alert2, Time: now.Add(2 * time.Second), Severity: 4, Title: "磁盘满", Fields: map[string]string{"instance": "web-01"}})
	h.alerts.push(&FeedEvent{ID: alert3, Time: now.Add(3 * time.Second), Severity: 3, Title: "内存高"})
	now = now.Add(10 * time.Second)
	if n, err := h.triggers.FireFeeds(ctx); err != nil || n != 1 {
		t.Fatalf("second scan = %d, %v", n, err)
	}
	runs, _, _ := h.runs.List(ctx, RunFilter{AgentID: d.ID}, 1, 10)
	if len(runs) != 1 || runs[0].Kind != TriggerAlert || runs[0].AnchorType != "alert" || runs[0].AnchorID != alert2 || runs[0].Prompt != "初判 "+alert2+" 磁盘满 web-01" {
		t.Fatalf("runs = %+v", runs)
	}
	if c := h.trigRepo.cursors[trig.ID]; c.ID != alert3 {
		t.Fatalf("cursor must pass every event it has seen, got %+v", c)
	}
	// 再扫一轮：没有新事件，不动。
	if n, err := h.triggers.FireFeeds(ctx); err != nil || n != 0 {
		t.Fatalf("idle scan = %d, %v", n, err)
	}
	// 冷却期内的新事件：跳过（游标推进），冷却过后的才入队。
	h.alerts.push(&FeedEvent{ID: alert1, Time: now.Add(time.Second), Severity: 4, Title: "冷却期内"})
	now = now.Add(20 * time.Second)
	h.trigRepo.triggers[trig.ID].LastFireTime = ptrTime(now.Add(-30 * time.Second))
	if n, _ := h.triggers.FireFeeds(ctx); n != 0 {
		t.Fatalf("event inside the cooldown must be skipped, got %d", n)
	}
	h.alerts.push(&FeedEvent{ID: alert3, Time: now.Add(time.Second), Severity: 4, Title: "冷却之后"})
	now = now.Add(10 * time.Minute)
	h.trigRepo.triggers[trig.ID].LastFireTime = ptrTime(now.Add(-9 * time.Minute))
	if n, _ := h.triggers.FireFeeds(ctx); n != 1 {
		t.Fatalf("event after the cooldown must fire, got %d", n)
	}
}

// 事件流的游标保养：长时间没事件往前带（留出滞后）；落后超过补跑窗口重新定位、不回放；来源出错不推进。
func TestTriggerUsecase_FeedCursorMaintenance(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	h.triggers.now = func() time.Time { return now }
	d := h.enabledAgent(t, DefinitionInput{Name: "triage", Title: "初判", UserID: botUser})
	trig, err := h.triggers.Create(ctx, TriggerInput{AgentID: d.ID, Name: "a", Kind: TriggerAlert, Prompt: "初判 {{.ID}}", CooldownSeconds: 60, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = h.triggers.FireFeeds(ctx)
	start := now
	now = now.Add(5 * time.Minute)
	_, _ = h.triggers.FireFeeds(ctx)
	if c := h.trigRepo.cursors[trig.ID]; !c.Time.Equal(start) {
		t.Fatalf("a recently positioned cursor stays put, got %v", c.Time)
	}
	now = now.Add(10 * time.Minute)
	_, _ = h.triggers.FireFeeds(ctx)
	if c := h.trigRepo.cursors[trig.ID]; !c.Time.Equal(now.Add(-feedLag)) {
		t.Fatalf("an idle cursor must be carried forward to now - lag, got %v", c.Time)
	}
	// 循环停了两小时：期间的事件不回放。
	h.alerts.push(&FeedEvent{ID: alert1, Time: now.Add(time.Minute), Severity: 4, Title: "停机期间"})
	now = now.Add(2 * time.Hour)
	if n, _ := h.triggers.FireFeeds(ctx); n != 0 {
		t.Fatalf("stale cursor must not replay, got %d", n)
	}
	if c := h.trigRepo.cursors[trig.ID]; !c.Time.Equal(now) {
		t.Fatalf("stale cursor must be repositioned to now, got %v", c.Time)
	}
	// 来源出错：带回错误，游标不动。
	h.alerts.err = errors.New("db down")
	now = now.Add(time.Second)
	before := h.trigRepo.cursors[trig.ID]
	if _, err := h.triggers.FireFeeds(ctx); err == nil || h.trigRepo.cursors[trig.ID] != before {
		t.Fatalf("feed error must surface and leave the cursor alone: %v", err)
	}
}

func ptrTime(t time.Time) *time.Time { return &t }

// notifyQueueStub 待通知队列桩：依次吐出预置的运行。
type notifyQueueStub struct {
	runs   []*Run
	failed []string
}

func (q *notifyQueueStub) ClaimNotifyTx(_ context.Context, _ txrun.Tx, _ time.Duration, exclude []string) (*Run, error) {
	for len(q.runs) > 0 {
		r := q.runs[0]
		q.runs = q.runs[1:]
		if !slices.Contains(exclude, r.ID) {
			return r, nil
		}
	}
	return nil, nil
}

func (q *notifyQueueStub) RecordNotifyFailure(_ context.Context, runID, _ string, _ int, _ time.Duration) (bool, error) {
	q.failed = append(q.failed, runID)
	return false, nil
}

// eventsStub 通知写入桩：记下每条通知；fail 非 nil 时返回它。
type eventsStub struct {
	notices []biznotify.Notice
	fail    error
}

func (e *eventsStub) NotifyEvent(_ context.Context, _ txrun.Tx, n biznotify.Notice) (*biznotify.Event, error) {
	if e.fail != nil {
		return nil, e.fail
	}
	e.notices = append(e.notices, n)
	return &biznotify.Event{}, nil
}

// 运行通知：按 Agent 定义里选的状态发；收件人 = 通知对象 + 手动发起人；三种状态各有载荷；Agent 已删除 / 状态不在范围内不发；
// 写通知失败记一次失败、不影响后面的运行。
func TestRunNotifier(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d := h.enabledAgent(t, DefinitionInput{
		Name: "triage", Title: "告警初判", UserID: botUser, NotifyUserIDs: []string{botUser2}, NotifyEvents: []string{RunWaiting, RunFailed, RunSucceeded},
	})
	quiet := h.enabledAgent(t, DefinitionInput{Name: "quiet", Title: "安静", UserID: botUser, NotifyEvents: []string{}})
	pending, _ := json.Marshal(PendingTool{ID: "x", Tool: closeTool, Title: "关闭告警", Intent: "关闭 alt-1：磁盘已恢复"})
	updated := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	queue := &notifyQueueStub{runs: []*Run{
		{ID: "r-wait", AgentID: d.ID, Kind: TriggerAlert, Status: RunWaiting, PendingTool: pending, UpdateTime: updated},
		{ID: "r-fail", AgentID: d.ID, Kind: TriggerSchedule, Status: RunFailed, LastError: "run timed out", UpdateTime: updated},
		{ID: "r-ok", AgentID: d.ID, Kind: TriggerManual, Status: RunSucceeded, Result: "一切正常", RequestedBy: humanUser, VerifyStatus: "unverified", VerifyIssues: []string{"a", "b"}, UpdateTime: updated},
		{ID: "r-quiet", AgentID: quiet.ID, Kind: TriggerManual, Status: RunFailed, UpdateTime: updated},
		{ID: "r-gone", AgentID: "018f3e1a-0000-7000-8000-00000000dead", Kind: TriggerManual, Status: RunFailed, UpdateTime: updated},
	}}
	events := &eventsStub{}
	notifier, err := NewRunNotifier(&RunNotifyDeps{Txs: testfake.NewTxManager(), Queue: queue, Defs: h.defRepo, Events: events, Site: "https://ops.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := notifier.Run(ctx); err != nil || n != 5 {
		t.Fatalf("Run = %d, %v", n, err)
	}
	if len(events.notices) != 3 {
		t.Fatalf("expected 3 notices, got %d", len(events.notices))
	}
	wait, ok := events.notices[0].Payload.(notifyevents.AgentRunWaiting)
	if !ok || wait.PendingTitle != "关闭告警" || wait.PendingIntent == "" || wait.TriggerText != "告警触发" || wait.URL != "https://ops.example.com/agent/run?id=r-wait" ||
		!slices.Equal(events.notices[0].Recipients, []string{botUser2}) || !strings.Contains(events.notices[0].Title, "告警初判") {
		t.Fatalf("waiting notice = %+v / %+v", events.notices[0], wait)
	}
	fail, ok := events.notices[1].Payload.(notifyevents.AgentRunFailed)
	if !ok || fail.Error != "run timed out" || fail.AgentName != "triage" {
		t.Fatalf("failed notice = %+v", fail)
	}
	done, ok := events.notices[2].Payload.(notifyevents.AgentRunSucceeded)
	if !ok || done.Result != "一切正常" || !strings.Contains(done.VerifyText, "2 条") || !slices.Equal(events.notices[2].Recipients, []string{botUser2, humanUser}) {
		t.Fatalf("succeeded notice = %+v / %+v", events.notices[2], done)
	}
	if events.notices[0].DedupKey == events.notices[1].DedupKey || events.notices[0].DedupKey == "" {
		t.Fatalf("dedup keys must differ per run and status")
	}
	// 写通知失败：记一次失败，本轮继续处理后面的。
	queue.runs = []*Run{
		{ID: "r-a", AgentID: d.ID, Kind: TriggerManual, Status: RunFailed, UpdateTime: updated},
		{ID: "r-b", AgentID: quiet.ID, Kind: TriggerManual, Status: RunFailed, UpdateTime: updated},
	}
	events.fail = errors.New("notify rejected")
	if n, err := notifier.Run(ctx); err != nil || n != 1 || !slices.Equal(queue.failed, []string{"r-a"}) {
		t.Fatalf("Run with a failing notice = %d, %v, failed %v", n, err, queue.failed)
	}
}
