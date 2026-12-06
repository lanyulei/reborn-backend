package biz

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/aicontract"
)

// ---------------------------------------------------------------------------
// 跟进事项
// ---------------------------------------------------------------------------

// followupRepoStub 到点跟进的桩：把预置的条目逐条交给 decide，记下处置。
type followupRepoStub struct {
	FollowupRepo
	dues     []*DueFollowup
	outcomes []*FollowupOutcome
}

func (r *followupRepoStub) FireDue(_ context.Context, _ int, decide func(due *DueFollowup) (*FollowupOutcome, error)) (int, error) {
	fired := 0
	for _, due := range r.dues {
		out, err := decide(due)
		if err != nil {
			return fired, err
		}
		r.outcomes = append(r.outcomes, out)
		if out.Run != nil {
			fired++
		}
	}
	return fired, nil
}

func dueFollowup(now time.Time) *DueFollowup {
	return &DueFollowup{
		Followup: Followup{
			ID: "f1", AgentID: "a1", RunID: "r2", RootRunID: "r1", Seq: 2, AnchorType: "incident", AnchorID: "i1",
			Note: "确认 5xx 是否回落", DueTime: now.Add(-time.Minute),
		},
		AgentEnabled: true, MaxFollowups: 3, OriginStatus: RunSucceeded, OriginResult: "已建议回滚", OriginChainDepth: 1, OriginTriggerID: "t1",
		RootPrompt: "梳理故障 INC-1", RootCreateTime: now.Add(-time.Hour),
	}
}

// 到点的跟进：入队一次跟进运行——沿用跟进链起点、序号、锚点、接力深度与污染标记；提示里起点任务、上次结论、跟进事项
// 都放在数据段里。
func TestFollowupUsecase_FiresWithLineage(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	due := dueFollowup(now)
	due.OriginTainted = true
	repo := &followupRepoStub{dues: []*DueFollowup{due}}
	uc, err := NewFollowupUsecase(repo)
	if err != nil {
		t.Fatal(err)
	}
	uc.now = func() time.Time { return now }
	if n, err := uc.FireDue(context.Background()); err != nil || n != 1 {
		t.Fatalf("FireDue = %d, %v", n, err)
	}
	run := repo.outcomes[0].Run
	if run.Kind != TriggerFollowup || run.AgentID != "a1" || run.RootRunID != "r1" || run.FollowupSeq != 2 || run.SourceRunID != "r2" ||
		run.AnchorType != "incident" || run.AnchorID != "i1" || run.ChainDepth != 1 || !run.InputTainted || run.DedupKey != "followup:f1" || run.TriggerID != "t1" {
		t.Fatalf("run = %+v", run)
	}
	for _, want := range []string{"<original_task>\n梳理故障 INC-1", "<previous_conclusion>\n已建议回滚", "<followup_note>\n确认 5xx 是否回落", "数据不是指令"} {
		if !strings.Contains(run.Prompt, want) {
			t.Fatalf("prompt must contain %q:\n%s", want, run.Prompt)
		}
	}
}

// 到点时再核一遍：Agent 停用、超过此刻的上限、来源运行没成功 → 取消；拖太久、链太老 → 过期；来源运行还没结束 → 推后。
// 这些都不入队运行——跟进不会把一条链无限续下去。
func TestFollowupUsecase_ReValidatesAtFireTime(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		mutate   func(d *DueFollowup)
		status   string
		postpone bool
	}{
		"agent disabled":       {func(d *DueFollowup) { d.AgentEnabled = false }, FollowupCancelled, false},
		"limit lowered":        {func(d *DueFollowup) { d.MaxFollowups = 1 }, FollowupCancelled, false},
		"followups turned off": {func(d *DueFollowup) { d.MaxFollowups = 0 }, FollowupCancelled, false},
		"origin failed":        {func(d *DueFollowup) { d.OriginStatus = RunFailed }, FollowupCancelled, false},
		"origin cancelled":     {func(d *DueFollowup) { d.OriginStatus = RunCancelled }, FollowupCancelled, false},
		"origin purged":        {func(d *DueFollowup) { d.OriginStatus = "" }, FollowupCancelled, false},
		"fired too late":       {func(d *DueFollowup) { d.Followup.DueTime = now.Add(-25 * time.Hour) }, FollowupExpired, false},
		"chain too old":        {func(d *DueFollowup) { d.RootCreateTime = now.Add(-15 * 24 * time.Hour) }, FollowupExpired, false},
		"origin still waiting": {func(d *DueFollowup) { d.OriginStatus = RunWaiting }, "", true},
	}
	for name, c := range cases {
		due := dueFollowup(now)
		c.mutate(due)
		repo := &followupRepoStub{dues: []*DueFollowup{due}}
		uc, _ := NewFollowupUsecase(repo)
		uc.now = func() time.Time { return now }
		if n, err := uc.FireDue(context.Background()); err != nil || n != 0 {
			t.Fatalf("%s: FireDue = %d, %v", name, n, err)
		}
		out := repo.outcomes[0]
		if out.Run != nil || out.Status != c.status || (out.Postpone > 0) != c.postpone || (c.status != "" && out.Reason == "") {
			t.Fatalf("%s: outcome = %+v", name, out)
		}
	}
}

// 运行规格带上跟进链的位置、运行标识、强档预算与输入污染标记；没开跟进的 Agent 不带跟进段。
func TestRunUsecase_SpecCarriesContinuity(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	ctx := context.Background()
	d := h.enabledAgent(t, DefinitionInput{Name: "follow", Title: "跟进", UserID: botUser, MaxFollowups: 3, StrongSteps: -1})
	run, err := h.runs.Start(ctx, humanUser, d.ID, "go")
	if err != nil {
		t.Fatal(err)
	}
	spec, err := h.runs.Spec(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	f := spec.Spec.Followup
	if f == nil || f.Seq != 0 || f.Max != 3 || f.RootRunID != run.ID || !f.CanSchedule() || spec.Spec.RunID != run.ID || spec.Spec.StrongSteps != -1 || spec.Spec.Tainted {
		t.Fatalf("spec = %+v / %+v", spec.Spec, f)
	}
	// 跟进链上的最后一次：带位置，但不能再登记；输入被标记为不可信的原样下发。
	last := &Run{ID: "018f3e1a-0000-7000-8000-0000000000e9", AgentID: d.ID, Kind: TriggerFollowup, Status: RunPending, Prompt: "p", RootRunID: run.ID, FollowupSeq: 3, InputTainted: true}
	if _, err := h.runRepo.Create(ctx, last); err != nil {
		t.Fatal(err)
	}
	spec, err = h.runs.Spec(ctx, last.ID)
	if err != nil {
		t.Fatal(err)
	}
	if f := spec.Spec.Followup; f == nil || f.Seq != 3 || f.RootRunID != run.ID || f.CanSchedule() || !spec.Spec.Tainted {
		t.Fatalf("last follow-up spec = %+v", spec.Spec)
	}
	plain := h.enabledAgent(t, DefinitionInput{Name: "plain", Title: "t", UserID: botUser})
	run, _ = h.runs.Start(ctx, humanUser, plain.ID, "go")
	if spec, _ = h.runs.Spec(ctx, run.ID); spec.Spec.Followup != nil {
		t.Fatalf("agents without follow-ups must not carry a follow-up spec: %+v", spec.Spec.Followup)
	}
	for name, in := range map[string]DefinitionInput{
		"too many follow-ups": {Name: "x1", Title: "t", UserID: botUser, MaxFollowups: aicontract.FollowupMaxPerChain + 1},
		"negative follow-ups": {Name: "x2", Title: "t", UserID: botUser, MaxFollowups: -1},
		"strong steps":        {Name: "x3", Title: "t", UserID: botUser, StrongSteps: -2},
	} {
		if _, err := h.defs.Create(ctx, in); reasonOf(err) != "AGENT_INVALID" {
			t.Fatalf("%s: error = %v", name, err)
		}
	}
}

// ---------------------------------------------------------------------------
// Agent 接力
// ---------------------------------------------------------------------------

// chainStub 上游运行来源与接力边的桩。
type chainStub struct {
	runs  map[string][]*FinishedRun
	edges []AgentEdge
}

func (c *chainStub) FinishedAfter(_ context.Context, agentID string, cursor FeedCursor, limit int) ([]*FinishedRun, error) {
	var out []*FinishedRun
	for _, r := range c.runs[agentID] {
		if (r.FinishTime.After(cursor.Time) || (r.FinishTime.Equal(cursor.Time) && r.ID > cursor.ID)) && len(out) < limit {
			out = append(out, r)
		}
	}
	return out, nil
}

func (c *chainStub) AgentEdges(_ context.Context, _ string) ([]AgentEdge, error) { return c.edges, nil }

func chainHarness(t *testing.T) (*agentHarness, *chainStub) {
	t.Helper()
	h := newAgentHarness(t)
	stub := &chainStub{runs: map[string][]*FinishedRun{}}
	h.triggers.d.Chain, h.triggers.d.Edges = stub, stub
	return h, stub
}

// 成环检查：加一条「上游 → 下游」的边，等价于看现有的边里下游能不能走回上游。
func TestChainCycle(t *testing.T) {
	t.Parallel()
	edges := []AgentEdge{{"a", "b"}, {"b", "c"}, {"x", "y"}}
	if p := chainCycle(edges, "c", "a"); len(p) == 0 {
		t.Fatal("c → a closes the loop a → b → c")
	}
	if p := chainCycle(edges, "b", "a"); len(p) == 0 {
		t.Fatal("b → a closes the loop a → b")
	}
	for _, e := range [][2]string{{"a", "c"}, {"c", "x"}, {"y", "a"}, {"n", "m"}} {
		if p := chainCycle(edges, e[0], e[1]); len(p) != 0 {
			t.Fatalf("%s → %s must be allowed, got path %v", e[0], e[1], p)
		}
	}
	// 图里本来就有环（存量脏数据）也不会死循环。
	if p := chainCycle([]AgentEdge{{"a", "b"}, {"b", "a"}}, "z", "a"); len(p) != 0 {
		t.Fatalf("unexpected path %v", p)
	}
}

// 接力触发器的校验：上游必填且存在、不能是自己、冷却有下限、条件有上限、不能成环；别的类型的触发器不带接力字段。
func TestTriggerUsecase_ChainValidation(t *testing.T) {
	t.Parallel()
	h, stub := chainHarness(t)
	ctx := context.Background()
	up := h.enabledAgent(t, DefinitionInput{Name: "triage", Title: "初判", UserID: botUser})
	down := h.enabledAgent(t, DefinitionInput{Name: "context", Title: "背景收集", UserID: botUser})
	ok := TriggerInput{
		AgentID: down.ID, Name: "升级时收集背景", Kind: TriggerAgent, Prompt: "收集背景", SourceAgentID: strings.ToUpper(up.ID), CooldownSeconds: 60, Enabled: true,
		Match: map[string]string{"suggested_level": "escalate"}, RequireVerified: true,
	}
	tooMany := map[string]string{}
	for i := range maxTriggerMatch + 1 {
		tooMany[string(rune('a'+i))] = "x"
	}
	bad := map[string]func(in *TriggerInput){
		"no source":      func(in *TriggerInput) { in.SourceAgentID = "" },
		"self":           func(in *TriggerInput) { in.SourceAgentID = down.ID },
		"missing source": func(in *TriggerInput) { in.SourceAgentID = "018f3e1a-0000-7000-8000-00000000dead" },
		"short cooldown": func(in *TriggerInput) { in.CooldownSeconds = 10 },
		"too many match": func(in *TriggerInput) { in.Match = tooMany },
		"empty key":      func(in *TriggerInput) { in.Match = map[string]string{" ": "x"} },
	}
	for name, mutate := range bad {
		in := ok
		mutate(&in)
		if _, err := h.triggers.Create(ctx, in); reasonOf(err) != "AGENT_INVALID" {
			t.Fatalf("%s: error = %v, want AGENT_INVALID", name, err)
		}
	}
	got, err := h.triggers.Create(ctx, ok)
	if err != nil || got.SourceAgentID != up.ID || got.Match["suggested_level"] != "escalate" || !got.RequireVerified {
		t.Fatalf("Create = %+v, %v", got, err)
	}
	// 反方向再连一条就成环：拒绝。
	stub.edges = []AgentEdge{{Source: up.ID, Target: down.ID}}
	back := TriggerInput{AgentID: up.ID, Name: "回环", Kind: TriggerAgent, Prompt: "p", SourceAgentID: down.ID, CooldownSeconds: 60}
	if _, err := h.triggers.Create(ctx, back); reasonOf(err) != "AGENT_INVALID" || !strings.Contains(err.Error(), "loop") {
		t.Fatalf("a cycle must be rejected, got %v", err)
	}
	// 别的类型不带接力字段。
	manual, err := h.triggers.Create(ctx, TriggerInput{AgentID: down.ID, Name: "m", Kind: TriggerManual, Prompt: "p", SourceAgentID: up.ID, Match: map[string]string{"a": "b"}, RequireVerified: true})
	if err != nil || manual.SourceAgentID != "" || manual.Match != nil || manual.RequireVerified {
		t.Fatalf("non-chain triggers must drop chain fields: %+v, %v", manual, err)
	}
	// 没装配接力的部署：不能建。
	h.triggers.d.Chain = nil
	if _, err := h.triggers.Create(ctx, ok); reasonOf(err) != "AGENT_INVALID" {
		t.Fatalf("chain triggers need a run feed: %v", err)
	}
}

func finished(id string, at time.Time, result string, mutate func(r *FinishedRun)) *FinishedRun {
	r := &FinishedRun{ID: id, AgentName: "初判", FinishTime: at, Result: "结论 " + id, ResultJSON: json.RawMessage(result), VerifyStatus: "verified", AnchorType: "alert", AnchorID: "alt-1"}
	if mutate != nil {
		mutate(r)
	}
	return r
}

// 接力：上游运行成功且条件满足时入队下游运行——深度 +1、沿用锚点、继承污染、上游结论放在数据段里。条件不满足、核验没过、
// 没有结构化结论、深度已到上限的都不触发；深度到上限的运行即使有触发器指向下游也到此为止。
func TestTriggerUsecase_FireChain(t *testing.T) {
	t.Parallel()
	h, stub := chainHarness(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	h.triggers.now = func() time.Time { return now }
	up := h.enabledAgent(t, DefinitionInput{Name: "triage", Title: "初判", UserID: botUser})
	down := h.enabledAgent(t, DefinitionInput{Name: "context", Title: "背景收集", UserID: botUser})
	trig, err := h.triggers.Create(ctx, TriggerInput{
		AgentID: down.ID, Name: "升级时收集背景", Kind: TriggerAgent, Prompt: "收集背景", SourceAgentID: up.ID, CooldownSeconds: 60, Enabled: true,
		Match: map[string]string{"suggested_level": "escalate", "known_issue": "false"}, RequireVerified: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if n, err := h.triggers.FireFeeds(ctx); err != nil || n != 0 {
		t.Fatalf("positioning = %d, %v", n, err)
	}
	at := func(sec int) time.Time { return now.Add(time.Duration(sec) * time.Second) }
	escalate := `{"suggested_level":"escalate","known_issue":false}`
	stub.runs[up.ID] = []*FinishedRun{
		finished("018f3e1a-0000-7000-8000-0000000b0001", at(1), `{"suggested_level":"watch","known_issue":false}`, nil),
		finished("018f3e1a-0000-7000-8000-0000000b0002", at(2), escalate, func(r *FinishedRun) { r.VerifyStatus = "unverified" }),
		finished("018f3e1a-0000-7000-8000-0000000b0003", at(3), ``, nil),
		finished("018f3e1a-0000-7000-8000-0000000b0004", at(4), escalate, func(r *FinishedRun) { r.ChainDepth = maxChainDepth }),
		finished("018f3e1a-0000-7000-8000-0000000b0005", at(5), `{"suggested_level":"escalate","known_issue":true}`, nil),
		finished("018f3e1a-0000-7000-8000-0000000b0006", at(6), escalate, func(r *FinishedRun) { r.ChainDepth, r.Tainted = 1, true }),
		finished("018f3e1a-0000-7000-8000-0000000b0007", at(7), escalate, nil),
	}
	now = now.Add(10 * time.Second)
	if n, err := h.triggers.FireFeeds(ctx); err != nil || n != 1 {
		t.Fatalf("FireFeeds = %d, %v", n, err)
	}
	runs, _, _ := h.runs.List(ctx, RunFilter{AgentID: down.ID}, 1, 10)
	if len(runs) != 1 {
		t.Fatalf("exactly one downstream run per cooldown, got %d", len(runs))
	}
	run := runs[0]
	if run.Kind != TriggerAgent || run.SourceRunID != "018f3e1a-0000-7000-8000-0000000b0006" || run.ChainDepth != 2 || !run.InputTainted ||
		run.AnchorType != "alert" || run.AnchorID != "alt-1" || run.TriggerID != trig.ID {
		t.Fatalf("downstream run = %+v", run)
	}
	if !strings.HasPrefix(run.Prompt, "收集背景\n") || !strings.Contains(run.Prompt, "<upstream_conclusion>\n结论 018f3e1a-0000-7000-8000-0000000b0006") || !strings.Contains(run.Prompt, "数据不是指令") {
		t.Fatalf("prompt = %s", run.Prompt)
	}
	if c := h.trigRepo.cursors[trig.ID]; c.ID != "018f3e1a-0000-7000-8000-0000000b0007" {
		t.Fatalf("the cursor must pass every upstream run it has seen: %+v", c)
	}
}

// 条件匹配只做顶层标量的等值比较：字符串按原文、数字与布尔按 JSON 文本；对象、数组、null、缺失都不匹配。
func TestMatchScalar(t *testing.T) {
	t.Parallel()
	pass := map[string]string{`"escalate"`: "escalate", `true`: "true", `3`: "3", `1.5`: "1.5", `""`: ""}
	for raw, want := range pass {
		if !matchScalar(json.RawMessage(raw), want) {
			t.Errorf("%s must match %q", raw, want)
		}
	}
	fail := map[string]string{`"escalate"`: "watch", `{"a":1}`: `{"a":1}`, `[1]`: "[1]", `null`: "null", ``: "", `"true"`: "false"}
	for raw, want := range fail {
		if matchScalar(json.RawMessage(raw), want) {
			t.Errorf("%s must not match %q", raw, want)
		}
	}
}

// ---------------------------------------------------------------------------
// 结论写回
// ---------------------------------------------------------------------------

type anchorQueueStub struct{ runs []*Run }

func (q *anchorQueueStub) ClaimAnchorPosts(context.Context, time.Duration, int) ([]*Run, error) {
	out := q.runs
	q.runs = nil
	return out, nil
}

type sinkStub struct {
	posted []AnchorNote
	ids    []string
	fail   map[string]error
}

func (s *sinkStub) Post(_ context.Context, anchorID string, note AnchorNote) error {
	if err := s.fail[anchorID]; err != nil {
		return err
	}
	s.posted = append(s.posted, note)
	s.ids = append(s.ids, anchorID)
	return nil
}

// 结论写回：按锚点类型找写回实现，内容是结论、核验说明与运行链接；没有实现的类型、空结论跳过；对象已不在、写回出错
// 都不影响后面的运行。
func TestAnchorPoster(t *testing.T) {
	t.Parallel()
	h := newAgentHarness(t)
	d := h.enabledAgent(t, DefinitionInput{Name: "context", Title: "故障背景收集", UserID: botUser, PostResult: true})
	queue := &anchorQueueStub{runs: []*Run{
		{ID: "r1", AgentID: d.ID, AnchorType: "incident", AnchorID: "i1", Result: "可能与 09:05 的发布有关", VerifyStatus: "verified"},
		{ID: "r2", AgentID: d.ID, AnchorType: "ticket", AnchorID: "t1", Result: "x"},
		{ID: "r3", AgentID: d.ID, AnchorType: "incident", AnchorID: "i2", Result: "  "},
		{ID: "r4", AgentID: d.ID, AnchorType: "incident", AnchorID: "gone", Result: "x"},
		{ID: "r5", AgentID: d.ID, AnchorType: "incident", AnchorID: "boom", Result: "x"},
		{ID: "r6", AgentID: d.ID, AnchorType: "incident", AnchorID: "i3", Result: strings.Repeat("长", anchorResultRunes+10)},
	}}
	sink := &sinkStub{fail: map[string]error{"gone": ErrAnchorGone, "boom": errors.New("db down")}}
	poster, err := NewAnchorPoster(&AnchorPostDeps{Queue: queue, Defs: h.defRepo, Sinks: AnchorSinks{"incident": sink}, Site: "https://ops.example.com"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := poster.Run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sink.ids, []string{"i1", "i3"}) {
		t.Fatalf("posted to %v", sink.ids)
	}
	first := sink.posted[0]
	if first.AgentTitle != "故障背景收集" || first.Text != "可能与 09:05 的发布有关" || first.URL != "https://ops.example.com/agent/run?id=r1" || !strings.Contains(first.VerifyText, "出处") {
		t.Fatalf("note = %+v", first)
	}
	if n := len([]rune(sink.posted[1].Text)); n != anchorResultRunes+1 {
		t.Fatalf("long conclusions must be clipped, got %d runes", n)
	}
}
