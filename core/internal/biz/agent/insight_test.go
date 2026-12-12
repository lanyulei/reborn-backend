package biz

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

// metricsStub 会话运行时度量的桩：记下窗口与条数上限。
type metricsStub struct {
	flagged []FlaggedTurn
	since   time.Time
	limit   int
	err     error
}

func (m *metricsStub) ToolStats(_ context.Context, since time.Time, limit int) ([]ToolStat, error) {
	m.since, m.limit = since, limit
	return []ToolStat{{ToolName: "T_Read", Calls: 3}}, m.err
}

func (m *metricsStub) TurnStats(_ context.Context, since time.Time) ([]TurnKindStat, []ModelStat, error) {
	m.since = since
	return []TurnKindStat{{Kind: "chat", Turns: 2}}, []ModelStat{{Model: "m1", Turns: 2}}, m.err
}

func (m *metricsStub) FlaggedTurns(_ context.Context, since time.Time, limit int) ([]FlaggedTurn, error) {
	m.since, m.limit = since, limit
	return m.flagged, m.err
}

// candidateRefsStub 本域关联的桩：记下被问到的 ID。
type candidateRefsStub struct {
	names, runs       map[string]string
	askedAgents       []string
	askedConversation []string
	calls             int
}

func (c *candidateRefsStub) AgentNames(_ context.Context, ids []string) (map[string]string, error) {
	c.calls++
	c.askedAgents = ids
	return c.names, nil
}

func (c *candidateRefsStub) RunsByConversation(_ context.Context, ids []string) (map[string]string, error) {
	c.calls++
	c.askedConversation = ids
	return c.runs, nil
}

// 评测候选：度量来自会话运行时；来源标识非空的轮次（本域的自主运行）由本域补 Agent 名与运行，交互对话的不补；
// 原因按固定顺序、可叠加；用户显示名取自组织目录。
func TestInsightUsecase_EvalCandidates(t *testing.T) {
	t.Parallel()
	const (
		agentA = "018f3e1a-0000-7000-8000-00000000a001"
		convA  = "018f3e1a-0000-7000-8000-00000000cc01"
		convB  = "018f3e1a-0000-7000-8000-00000000cc02"
		runA   = "018f3e1a-0000-7000-8000-00000000e001"
	)
	at := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	metrics := &metricsStub{flagged: []FlaggedTurn{
		{TurnID: "t1", ConversationID: convA, UserID: botUser, OriginID: agentA, Kind: "agent", Model: "big", Unverified: true, Failed: true, CreateTime: at},
		{TurnID: "t2", ConversationID: convA, UserID: botUser, OriginID: agentA, Kind: "agent", Model: "big", WriteRejected: true, CreateTime: at},
		{TurnID: "t3", ConversationID: convB, UserID: humanUser, Kind: "chat", Model: "small", FeedbackDown: true, FeedbackNote: "答非所问", CreateTime: at},
	}}
	refs := &candidateRefsStub{names: map[string]string{agentA: "triage"}, runs: map[string]string{convA: runA, convB: "must-not-be-used"}}
	uc := NewInsightUsecase(metrics, refs, dirStub{botUser: "机器人", humanUser: "张三"})
	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	uc.now = func() time.Time { return now }

	items, err := uc.EvalCandidates(context.Background(), 0)
	if err != nil || len(items) != 3 {
		t.Fatalf("EvalCandidates = %+v, %v", items, err)
	}
	if !metrics.since.Equal(now.Add(-insightDefaultDays*24*time.Hour)) || metrics.limit != evalCandidateLimit {
		t.Fatalf("window = %v, limit = %d", metrics.since, metrics.limit)
	}
	// 只问本域发起的轮次，且去重。
	if !slices.Equal(refs.askedAgents, []string{agentA}) || !slices.Equal(refs.askedConversation, []string{convA}) {
		t.Fatalf("asked agents = %v, conversations = %v", refs.askedAgents, refs.askedConversation)
	}
	if c := items[0]; c.TurnID != "t1" || c.AgentName != "triage" || c.RunID != runA || c.UserName != "机器人" ||
		!slices.Equal(c.Reasons, []string{CandidateUnverified, CandidateFailed}) || !c.CreateTime.Equal(at) {
		t.Fatalf("agent candidate = %+v", c)
	}
	if c := items[1]; !slices.Equal(c.Reasons, []string{CandidateWriteRejected}) || c.RunID != runA {
		t.Fatalf("rejected candidate = %+v", c)
	}
	if c := items[2]; c.AgentName != "" || c.RunID != "" || c.UserName != "张三" || c.FeedbackNote != "答非所问" ||
		!slices.Equal(c.Reasons, []string{CandidateFeedbackDown}) || c.Kind != "chat" || c.Model != "small" {
		t.Fatalf("chat candidate = %+v", c)
	}
}

// 没有本域发起的轮次时不查本域的表；没有候选返回空列表；没有组织目录时不带显示名；度量出错原样上抛。
func TestInsightUsecase_EvalCandidatesEdges(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	metrics := &metricsStub{flagged: []FlaggedTurn{{TurnID: "t1", ConversationID: "c1", UserID: humanUser, Kind: "chat", Failed: true}}}
	refs := &candidateRefsStub{}
	uc := NewInsightUsecase(metrics, refs, nil)
	items, err := uc.EvalCandidates(ctx, 7)
	if err != nil || len(items) != 1 || items[0].UserName != "" || items[0].UserID != humanUser || refs.calls != 0 {
		t.Fatalf("chat only = %+v, %v (ref calls %d)", items, err, refs.calls)
	}
	metrics.flagged = nil
	if items, err = uc.EvalCandidates(ctx, 7); err != nil || items == nil || len(items) != 0 {
		t.Fatalf("empty = %#v, %v", items, err)
	}
	metrics.err = errors.New("boom")
	if _, err = uc.EvalCandidates(ctx, 7); err == nil {
		t.Fatal("metrics error must surface")
	}
}

// 统计窗口与条数夹紧后透传给会话运行时。
func TestInsightUsecase_StatsWindow(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	metrics := &metricsStub{}
	uc := NewInsightUsecase(metrics, &candidateRefsStub{}, nil)
	now := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	uc.now = func() time.Time { return now }
	tools, err := uc.ToolStats(ctx, 1000, 100000)
	if err != nil || len(tools) != 1 || metrics.limit != insightMaxTop || !metrics.since.Equal(now.Add(-insightMaxDays*24*time.Hour)) {
		t.Fatalf("ToolStats = %+v, %v (limit %d, since %v)", tools, err, metrics.limit, metrics.since)
	}
	if _, err = uc.ToolStats(ctx, 0, 0); err != nil || metrics.limit != insightDefaultTop {
		t.Fatalf("default top = %d, %v", metrics.limit, err)
	}
	kinds, models, err := uc.TurnStats(ctx, 3)
	if err != nil || len(kinds) != 1 || len(models) != 1 || !metrics.since.Equal(now.Add(-3*24*time.Hour)) {
		t.Fatalf("TurnStats = %+v / %+v, %v", kinds, models, err)
	}
}
