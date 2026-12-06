package service

import (
	"context"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// AgentMemoryService 实现 api/agent/v1 生成的 AgentMemoryServiceHTTPServer。
type AgentMemoryService struct {
	uc *biz.MemoryUsecase
}

// NewAgentMemoryService new an AgentMemoryService.
func NewAgentMemoryService(uc *biz.MemoryUsecase) *AgentMemoryService {
	return &AgentMemoryService{uc: uc}
}

func toProtoMemory(m *biz.Memory) *agentv1.Memory {
	out := &agentv1.Memory{
		Id: m.ID, Scope: m.Scope, ScopeKey: m.ScopeKey, Content: m.Content, Status: m.Status, SourceUserName: m.SourceUserName,
		SourceAgentId: m.SourceAgentID, ConversationId: m.ConversationID, ReviewedByName: m.ReviewedByName, CreateTime: timestamppb.New(m.CreateTime),
	}
	if m.ReviewTime != nil {
		out.ReviewTime = timestamppb.New(*m.ReviewTime)
	}
	if m.ExpireTime != nil {
		out.ExpireTime = timestamppb.New(*m.ExpireTime)
	}
	return out
}

// ListMemories implements proto AgentMemoryService/ListMemories.
func (s *AgentMemoryService) ListMemories(ctx context.Context, req *agentv1.ListMemoriesRequest) (*agentv1.ListMemoriesResponse, error) {
	items, total, err := s.uc.List(ctx, biz.MemoryFilter{Scope: req.GetScope(), ScopeKey: req.GetScopeKey(), Status: req.GetStatus()}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &agentv1.ListMemoriesResponse{Items: make([]*agentv1.Memory, 0, len(items)), Total: total}
	for _, m := range items {
		resp.Items = append(resp.Items, toProtoMemory(m))
	}
	return resp, nil
}

// ReviewMemory implements proto AgentMemoryService/ReviewMemory.
func (s *AgentMemoryService) ReviewMemory(ctx context.Context, req *agentv1.ReviewMemoryRequest) (*agentv1.ReviewMemoryResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	m, err := s.uc.Review(ctx, userID, req.GetId(), req.GetApproved())
	if err != nil {
		return nil, err
	}
	return &agentv1.ReviewMemoryResponse{Memory: toProtoMemory(m)}, nil
}

// DeleteMemory implements proto AgentMemoryService/DeleteMemory.
func (s *AgentMemoryService) DeleteMemory(ctx context.Context, req *agentv1.DeleteMemoryRequest) (*agentv1.DeleteMemoryResponse, error) {
	if err := s.uc.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &agentv1.DeleteMemoryResponse{}, nil
}
