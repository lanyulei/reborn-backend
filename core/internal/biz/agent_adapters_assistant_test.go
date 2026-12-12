package biz

import (
	"context"
	"errors"
	"testing"
	"time"

	bizassistant "github.com/lanyulei/reborn/backend/core/internal/biz/assistant"
)

type assistantMetricsStub struct {
	err error
}

func (s assistantMetricsStub) ToolStats(context.Context, time.Time, int) ([]bizassistant.ToolStat, error) {
	return []bizassistant.ToolStat{{ToolName: "T_Read", Write: true, Calls: 5, Succeeded: 3, Failed: 1, Denied: 1, AvgDurationMS: 12, RetryAfterFailure: 1}}, s.err
}

func (s assistantMetricsStub) TurnStats(context.Context, time.Time) ([]bizassistant.TurnKindStat, []bizassistant.ModelStat, error) {
	return []bizassistant.TurnKindStat{{Kind: "agent", Turns: 2, PromptTokens: 100, Compacted: 1}},
		[]bizassistant.ModelStat{{Model: "m1", Turns: 2, Escalated: 1, Unverified: 1}}, s.err
}

func (s assistantMetricsStub) FlaggedTurns(context.Context, time.Time, int) ([]bizassistant.FlaggedTurn, error) {
	return []bizassistant.FlaggedTurn{{TurnID: "t1", ConversationID: "c1", UserID: "u1", OriginID: "a1", Kind: "agent", Model: "m1", FeedbackNote: "n", Unverified: true}}, s.err
}

// 度量适配器只换算类型：字段逐个带过去，错误原样上抛。
func TestAgentMetricsAdapter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	m := NewAgentMetrics(assistantMetricsStub{})
	tools, err := m.ToolStats(ctx, time.Time{}, 10)
	if err != nil || len(tools) != 1 || tools[0].ToolName != "T_Read" || !tools[0].Write || tools[0].Calls != 5 || tools[0].Denied != 1 || tools[0].RetryAfterFailure != 1 {
		t.Fatalf("ToolStats = %+v, %v", tools, err)
	}
	kinds, models, err := m.TurnStats(ctx, time.Time{})
	if err != nil || len(kinds) != 1 || kinds[0].Kind != "agent" || kinds[0].PromptTokens != 100 || kinds[0].Compacted != 1 ||
		len(models) != 1 || models[0].Model != "m1" || models[0].Escalated != 1 || models[0].Unverified != 1 {
		t.Fatalf("TurnStats = %+v / %+v, %v", kinds, models, err)
	}
	flagged, err := m.FlaggedTurns(ctx, time.Time{}, 10)
	if err != nil || len(flagged) != 1 || flagged[0].TurnID != "t1" || flagged[0].OriginID != "a1" || flagged[0].ConversationID != "c1" || !flagged[0].Unverified || flagged[0].FeedbackNote != "n" {
		t.Fatalf("FlaggedTurns = %+v, %v", flagged, err)
	}
	failing := NewAgentMetrics(assistantMetricsStub{err: errors.New("boom")})
	if _, err := failing.ToolStats(ctx, time.Time{}, 1); err == nil {
		t.Fatal("ToolStats error must surface")
	}
	if _, _, err := failing.TurnStats(ctx, time.Time{}); err == nil {
		t.Fatal("TurnStats error must surface")
	}
	if _, err := failing.FlaggedTurns(ctx, time.Time{}, 1); err == nil {
		t.Fatal("FlaggedTurns error must surface")
	}
}
