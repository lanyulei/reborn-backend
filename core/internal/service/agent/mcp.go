package service

import (
	"context"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// AgentMcpService 实现 api/agent/v1 生成的 AgentMcpServiceHTTPServer。凭据只写不读：响应里只有 has_credential。
type AgentMcpService struct {
	uc *biz.McpUsecase
}

// NewAgentMcpService new an AgentMcpService.
func NewAgentMcpService(uc *biz.McpUsecase) *AgentMcpService {
	return &AgentMcpService{uc: uc}
}

// toProtoMcpServer 领域模型转 proto 实体（凭据密文不出 service 层）。
func toProtoMcpServer(s *biz.McpServer) *agentv1.McpServer {
	out := &agentv1.McpServer{
		Id: s.ID, Name: s.Name, Title: s.Title, Description: s.Description, Url: s.URL, AuthType: s.AuthType, AuthHeader: s.AuthHeader,
		HasCredential: s.HasCredential(), RoleIds: append([]string{}, s.RoleIDs...), Enabled: s.Enabled,
		SyncStatus: s.SyncStatus, SyncError: s.SyncError, ToolTotal: s.ToolTotal, ToolApproved: s.ToolApproved,
		CreateTime: timestamppb.New(s.CreateTime), UpdateTime: timestamppb.New(s.UpdateTime), UpdateUserName: s.UpdateUserName,
	}
	if s.SyncTime != nil {
		out.SyncTime = timestamppb.New(*s.SyncTime)
	}
	for i := range s.Tools {
		t := &s.Tools[i]
		out.Tools = append(out.Tools, &agentv1.McpTool{
			Name: t.Name, ToolName: t.ToolName, Title: t.Title, Description: t.Description, InputSchema: string(t.InputSchema),
			ReadOnlyHint: t.ReadOnlyHint, ReadOnly: t.ReadOnly, Approved: t.Approved, Changed: t.Changed,
		})
	}
	return out
}

// ListMcpServers implements proto AgentMcpService/ListMcpServers.
func (s *AgentMcpService) ListMcpServers(ctx context.Context, req *agentv1.ListMcpServersRequest) (*agentv1.ListMcpServersResponse, error) {
	filter := biz.McpServerFilter{Keyword: req.GetKeyword()}
	if req.Enabled != nil {
		enabled := req.GetEnabled()
		filter.Enabled = &enabled
	}
	items, total, err := s.uc.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &agentv1.ListMcpServersResponse{Items: make([]*agentv1.McpServer, 0, len(items)), Total: total}
	for _, it := range items {
		resp.Items = append(resp.Items, toProtoMcpServer(it))
	}
	return resp, nil
}

// GetMcpServer implements proto AgentMcpService/GetMcpServer.
func (s *AgentMcpService) GetMcpServer(ctx context.Context, req *agentv1.GetMcpServerRequest) (*agentv1.GetMcpServerResponse, error) {
	server, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &agentv1.GetMcpServerResponse{Server: toProtoMcpServer(server)}, nil
}

// CreateMcpServer implements proto AgentMcpService/CreateMcpServer.
func (s *AgentMcpService) CreateMcpServer(ctx context.Context, req *agentv1.CreateMcpServerRequest) (*agentv1.CreateMcpServerResponse, error) {
	server, err := s.uc.Create(ctx, biz.McpServerInput{
		Name: req.GetName(), Title: req.GetTitle(), Description: req.GetDescription(), URL: req.GetUrl(),
		AuthType: req.GetAuthType(), AuthHeader: req.GetAuthHeader(), Credential: req.GetCredential(), RoleIDs: req.GetRoleIds(),
	})
	if err != nil {
		return nil, err
	}
	return &agentv1.CreateMcpServerResponse{Server: toProtoMcpServer(server)}, nil
}

// UpdateMcpServer implements proto AgentMcpService/UpdateMcpServer.
func (s *AgentMcpService) UpdateMcpServer(ctx context.Context, req *agentv1.UpdateMcpServerRequest) (*agentv1.UpdateMcpServerResponse, error) {
	upd := biz.McpServerUpdate{
		Title: req.Title, Description: req.Description, URL: req.Url, AuthType: req.AuthType, AuthHeader: req.AuthHeader,
		Credential: req.Credential, ClearSecret: req.GetClearSecret(),
	}
	if req.GetReplaceRoles() {
		roles := req.GetRoleIds()
		upd.RoleIDs = &roles
	}
	server, err := s.uc.Update(ctx, req.GetId(), upd)
	if err != nil {
		return nil, err
	}
	return &agentv1.UpdateMcpServerResponse{Server: toProtoMcpServer(server)}, nil
}

// SetMcpServerEnabled implements proto AgentMcpService/SetMcpServerEnabled.
func (s *AgentMcpService) SetMcpServerEnabled(ctx context.Context, req *agentv1.SetMcpServerEnabledRequest) (*agentv1.SetMcpServerEnabledResponse, error) {
	server, err := s.uc.SetEnabled(ctx, req.GetId(), req.GetEnabled())
	if err != nil {
		return nil, err
	}
	return &agentv1.SetMcpServerEnabledResponse{Server: toProtoMcpServer(server)}, nil
}

// DeleteMcpServer implements proto AgentMcpService/DeleteMcpServer.
func (s *AgentMcpService) DeleteMcpServer(ctx context.Context, req *agentv1.DeleteMcpServerRequest) (*agentv1.DeleteMcpServerResponse, error) {
	if err := s.uc.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &agentv1.DeleteMcpServerResponse{}, nil
}

// SyncMcpServerTools implements proto AgentMcpService/SyncMcpServerTools.
func (s *AgentMcpService) SyncMcpServerTools(ctx context.Context, req *agentv1.SyncMcpServerToolsRequest) (*agentv1.SyncMcpServerToolsResponse, error) {
	server, err := s.uc.Sync(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &agentv1.SyncMcpServerToolsResponse{Server: toProtoMcpServer(server)}, nil
}

// UpdateMcpServerTools implements proto AgentMcpService/UpdateMcpServerTools.
func (s *AgentMcpService) UpdateMcpServerTools(ctx context.Context, req *agentv1.UpdateMcpServerToolsRequest) (*agentv1.UpdateMcpServerToolsResponse, error) {
	reviews := make([]biz.McpToolReview, 0, len(req.GetItems()))
	for _, it := range req.GetItems() {
		reviews = append(reviews, biz.McpToolReview{Name: it.GetName(), Approved: it.GetApproved(), ReadOnly: it.GetReadOnly()})
	}
	server, err := s.uc.Review(ctx, req.GetId(), reviews)
	if err != nil {
		return nil, err
	}
	return &agentv1.UpdateMcpServerToolsResponse{Server: toProtoMcpServer(server)}, nil
}
