package service

import (
	"context"

	"google.golang.org/protobuf/types/known/timestamppb"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
)

// AgentInsightService 实现 api/agent/v1 生成的 AgentInsightServiceHTTPServer。
type AgentInsightService struct {
	uc *biz.InsightUsecase
}

// NewAgentInsightService new an AgentInsightService.
func NewAgentInsightService(uc *biz.InsightUsecase) *AgentInsightService {
	return &AgentInsightService{uc: uc}
}

// GetToolStats implements proto AgentInsightService/GetToolStats.
func (s *AgentInsightService) GetToolStats(ctx context.Context, req *agentv1.GetToolStatsRequest) (*agentv1.GetToolStatsResponse, error) {
	items, err := s.uc.ToolStats(ctx, req.GetDays(), req.GetLimit())
	if err != nil {
		return nil, err
	}
	resp := &agentv1.GetToolStatsResponse{Items: make([]*agentv1.ToolStat, 0, len(items))}
	for _, it := range items {
		resp.Items = append(resp.Items, &agentv1.ToolStat{
			ToolName: it.ToolName, Write: it.Write, Calls: it.Calls, Succeeded: it.Succeeded, Failed: it.Failed, Denied: it.Denied,
			Rejected: it.Rejected, Cancelled: it.Cancelled, AvgDurationMs: it.AvgDurationMS, RetryAfterFailure: it.RetryAfterFailure,
		})
	}
	return resp, nil
}

// GetTurnStats implements proto AgentInsightService/GetTurnStats.
func (s *AgentInsightService) GetTurnStats(ctx context.Context, req *agentv1.GetTurnStatsRequest) (*agentv1.GetTurnStatsResponse, error) {
	kinds, models, err := s.uc.TurnStats(ctx, req.GetDays())
	if err != nil {
		return nil, err
	}
	resp := &agentv1.GetTurnStatsResponse{Kinds: make([]*agentv1.TurnKindStat, 0, len(kinds)), Models: make([]*agentv1.ModelStat, 0, len(models))}
	for _, k := range kinds {
		resp.Kinds = append(resp.Kinds, &agentv1.TurnKindStat{
			Kind: k.Kind, Turns: k.Turns, Completed: k.Completed, Failed: k.Failed, Cancelled: k.Cancelled, Awaiting: k.Awaiting, Steps: k.Steps,
			PromptTokens: k.PromptTokens, CompletionTokens: k.CompletionTokens, AvgDurationMs: k.AvgDurationMS,
			FeedbackUp: k.FeedbackUp, FeedbackDown: k.FeedbackDown, Compacted: k.Compacted,
		})
	}
	for _, m := range models {
		resp.Models = append(resp.Models, &agentv1.ModelStat{
			Model: m.Model, Turns: m.Turns, PromptTokens: m.PromptTokens, CompletionTokens: m.CompletionTokens,
			Completed: m.Completed, Failed: m.Failed, Steps: m.Steps, AvgDurationMs: m.AvgDurationMS, FeedbackUp: m.FeedbackUp, FeedbackDown: m.FeedbackDown,
			Escalated: m.Escalated, Fallback: m.Fallback, GuardBlocks: m.GuardBlocks, ToolCalls: m.ToolCalls, ToolFailures: m.ToolFailures,
			Verified: m.Verified, Unverified: m.Unverified,
		})
	}
	candidates, err := s.uc.EvalCandidates(ctx, req.GetDays())
	if err != nil {
		return nil, err
	}
	for _, c := range candidates {
		resp.Candidates = append(resp.Candidates, &agentv1.EvalCandidate{
			TurnId: c.TurnID, Kind: c.Kind, Model: c.Model, Reasons: c.Reasons, UserName: c.UserName, AgentName: c.AgentName, RunId: c.RunID,
			FeedbackNote: c.FeedbackNote, CreateTime: timestamppb.New(c.CreateTime),
		})
	}
	return resp, nil
}
