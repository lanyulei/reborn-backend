// Package service 实现智能体域（agent）的 proto 服务接口：参数编排、模型转换与错误透传，业务规则全部在 biz。
package service

import (
	"context"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"

	"github.com/google/wire"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProviderSet is agent 域 service providers.
var ProviderSet = wire.NewSet(NewAgentSkillService, NewAgentMcpService, NewAgentService, NewAgentMemoryService, NewAgentInsightService)

// AgentSkillService 实现 api/agent/v1 生成的 AgentSkillServiceHTTPServer。
type AgentSkillService struct {
	uc      *biz.SkillUsecase
	distill *biz.DistillUsecase
}

// NewAgentSkillService new an AgentSkillService.
func NewAgentSkillService(uc *biz.SkillUsecase, distill *biz.DistillUsecase) *AgentSkillService {
	return &AgentSkillService{uc: uc, distill: distill}
}

// DistillSkill implements proto AgentSkillService/DistillSkill.
func (s *AgentSkillService) DistillSkill(ctx context.Context, req *agentv1.DistillSkillRequest) (*agentv1.DistillSkillResponse, error) {
	skill, err := s.distill.Distill(ctx, req.GetRunId())
	if err != nil {
		return nil, err
	}
	return &agentv1.DistillSkillResponse{Skill: toProtoSkill(skill)}, nil
}

// toProtoSkill 领域模型转 proto 实体。
func toProtoSkill(s *biz.Skill) *agentv1.AgentSkill {
	return &agentv1.AgentSkill{
		Id: s.ID, Name: s.Name, Title: s.Title, Description: s.Description, Body: s.Body,
		Tools: append([]string{}, s.Tools...), Enabled: s.Enabled, Version: s.Version,
		CreateTime: timestamppb.New(s.CreateTime), UpdateTime: timestamppb.New(s.UpdateTime),
		UpdateUserName: s.UpdateUserName,
		OutputSchema:   string(s.OutputSchema), Modules: append([]string{}, s.Modules...), Source: s.Source, OriginRunId: s.OriginRunID,
	}
}

// ListSkills implements proto AgentSkillService/ListSkills.
func (s *AgentSkillService) ListSkills(ctx context.Context, req *agentv1.ListSkillsRequest) (*agentv1.ListSkillsResponse, error) {
	filter := biz.SkillFilter{Keyword: req.GetKeyword()}
	if req.Enabled != nil {
		enabled := req.GetEnabled()
		filter.Enabled = &enabled
	}
	items, total, err := s.uc.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &agentv1.ListSkillsResponse{Items: make([]*agentv1.AgentSkill, 0, len(items)), Total: total}
	for _, it := range items {
		resp.Items = append(resp.Items, toProtoSkill(it))
	}
	return resp, nil
}

// GetSkill implements proto AgentSkillService/GetSkill.
func (s *AgentSkillService) GetSkill(ctx context.Context, req *agentv1.GetSkillRequest) (*agentv1.GetSkillResponse, error) {
	skill, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &agentv1.GetSkillResponse{Skill: toProtoSkill(skill)}, nil
}

// CreateSkill implements proto AgentSkillService/CreateSkill（enabled 缺省启用）。
func (s *AgentSkillService) CreateSkill(ctx context.Context, req *agentv1.CreateSkillRequest) (*agentv1.CreateSkillResponse, error) {
	enabled := true
	if req.Enabled != nil {
		enabled = req.GetEnabled()
	}
	skill, err := s.uc.Create(ctx, biz.SkillInput{
		Name: req.GetName(), Title: req.GetTitle(), Description: req.GetDescription(), Body: req.GetBody(),
		Tools: req.GetTools(), Enabled: enabled, OutputSchema: req.GetOutputSchema(), Modules: req.GetModules(),
	})
	if err != nil {
		return nil, err
	}
	return &agentv1.CreateSkillResponse{Skill: toProtoSkill(skill)}, nil
}

// UpdateSkill implements proto AgentSkillService/UpdateSkill：只改传入的字段；replace_tools 为 true 时整组替换建议工具。
func (s *AgentSkillService) UpdateSkill(ctx context.Context, req *agentv1.UpdateSkillRequest) (*agentv1.UpdateSkillResponse, error) {
	upd := biz.SkillUpdate{Title: req.Title, Description: req.Description, Body: req.Body, OutputSchema: req.OutputSchema}
	if req.GetReplaceTools() {
		tools := req.GetTools()
		upd.Tools = &tools
	}
	if req.GetReplaceModules() {
		modules := req.GetModules()
		upd.Modules = &modules
	}
	skill, err := s.uc.Update(ctx, req.GetId(), upd)
	if err != nil {
		return nil, err
	}
	return &agentv1.UpdateSkillResponse{Skill: toProtoSkill(skill)}, nil
}

// SetSkillEnabled implements proto AgentSkillService/SetSkillEnabled.
func (s *AgentSkillService) SetSkillEnabled(ctx context.Context, req *agentv1.SetSkillEnabledRequest) (*agentv1.SetSkillEnabledResponse, error) {
	skill, err := s.uc.SetEnabled(ctx, req.GetId(), req.GetEnabled())
	if err != nil {
		return nil, err
	}
	return &agentv1.SetSkillEnabledResponse{Skill: toProtoSkill(skill)}, nil
}

// DeleteSkill implements proto AgentSkillService/DeleteSkill.
func (s *AgentSkillService) DeleteSkill(ctx context.Context, req *agentv1.DeleteSkillRequest) (*agentv1.DeleteSkillResponse, error) {
	if err := s.uc.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &agentv1.DeleteSkillResponse{}, nil
}
