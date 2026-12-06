package service

import (
	"context"
	"encoding/json"

	agentv1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/agent"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// AgentService 实现 api/agent/v1 生成的 AgentServiceHTTPServer：Agent 定义、触发器、运行。
type AgentService struct {
	defs      *biz.DefinitionUsecase
	triggers  *biz.TriggerUsecase
	runs      *biz.RunUsecase
	followups *biz.FollowupUsecase
}

// NewAgentService new an AgentService.
func NewAgentService(defs *biz.DefinitionUsecase, triggers *biz.TriggerUsecase, runs *biz.RunUsecase, followups *biz.FollowupUsecase) *AgentService {
	return &AgentService{defs: defs, triggers: triggers, runs: runs, followups: followups}
}

func toProtoFollowup(f *biz.Followup) *agentv1.Followup {
	return &agentv1.Followup{
		Id: f.ID, AgentId: f.AgentID, AgentName: f.AgentName, RunId: f.RunID, RootRunId: f.RootRunID, Seq: f.Seq, AnchorType: f.AnchorType,
		AnchorId: f.AnchorID, Note: f.Note, DueTime: timestamppb.New(f.DueTime), Status: f.Status, FiredRunId: f.FiredRunID,
		CloseReason: f.CloseReason, CreateTime: timestamppb.New(f.CreateTime),
	}
}

// ListFollowups implements proto AgentService/ListFollowups.
func (s *AgentService) ListFollowups(ctx context.Context, req *agentv1.ListFollowupsRequest) (*agentv1.ListFollowupsResponse, error) {
	items, total, err := s.followups.List(ctx, biz.FollowupFilter{AgentID: req.GetAgentId(), Status: req.GetStatus()}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &agentv1.ListFollowupsResponse{Items: make([]*agentv1.Followup, 0, len(items)), Total: total}
	for _, f := range items {
		resp.Items = append(resp.Items, toProtoFollowup(f))
	}
	return resp, nil
}

// CancelFollowup implements proto AgentService/CancelFollowup.
func (s *AgentService) CancelFollowup(ctx context.Context, req *agentv1.CancelFollowupRequest) (*agentv1.CancelFollowupResponse, error) {
	f, err := s.followups.Cancel(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &agentv1.CancelFollowupResponse{Followup: toProtoFollowup(f)}, nil
}

func toProtoTrigger(t *biz.Trigger) *agentv1.Trigger {
	out := &agentv1.Trigger{
		Id: t.ID, AgentId: t.AgentID, Name: t.Name, Kind: t.Kind, Prompt: t.Prompt, Cron: t.Cron, Timezone: t.Timezone,
		Severities: append([]int32{}, t.Severities...), BusinessIds: append([]string{}, t.BusinessIDs...),
		CooldownSeconds: t.CooldownSeconds, Enabled: t.Enabled,
		SourceAgentId: t.SourceAgentID, SourceAgentName: t.SourceAgentName, Match: t.Match, RequireVerified: t.RequireVerified,
	}
	if t.NextTime != nil {
		out.NextTime = timestamppb.New(*t.NextTime)
	}
	if t.LastFireTime != nil {
		out.LastFireTime = timestamppb.New(*t.LastFireTime)
	}
	return out
}

func toProtoAgent(d *biz.Definition) *agentv1.Agent {
	out := &agentv1.Agent{
		Id: d.ID, Name: d.Name, Title: d.Title, Description: d.Description, Instructions: d.Instructions, UserId: d.UserID, UserName: d.UserName,
		Tools: append([]string{}, d.Tools...), Skills: append([]string{}, d.Skills...), RestrictSkills: d.RestrictSkills(),
		McpServers: append([]string{}, d.MCPServers...), WritePolicy: d.WritePolicy, MaxSteps: d.MaxSteps, RunTimeoutSeconds: d.RunTimeoutSeconds,
		DailyTokenBudget: d.DailyTokenBudget, Enabled: d.Enabled, CreateTime: timestamppb.New(d.CreateTime), UpdateTime: timestamppb.New(d.UpdateTime),
		UpdateUserName: d.UpdateUserName,
		AutoTools:      append([]string{}, d.AutoTools...), NotifyUserIds: append([]string{}, d.NotifyUserIDs...), NotifyEvents: append([]string{}, d.NotifyEvents...),
		NotifyUserNames: append([]string{}, d.NotifyUserNames...),
		MaxFollowups:    d.MaxFollowups, PostResult: d.PostResult, StrongSteps: d.StrongSteps,
	}
	for i := range d.Triggers {
		out.Triggers = append(out.Triggers, toProtoTrigger(&d.Triggers[i]))
	}
	return out
}

func toProtoRun(r *biz.Run) *agentv1.Run {
	out := &agentv1.Run{
		Id: r.ID, AgentId: r.AgentID, AgentName: r.AgentName, TriggerId: r.TriggerID, Kind: r.Kind, Status: r.Status, Running: r.Running,
		Prompt: r.Prompt, AnchorType: r.AnchorType, AnchorId: r.AnchorID, ConversationId: r.ConversationID, Result: r.Result, LastError: r.LastError,
		ResultJson: string(r.ResultJSON),
		Attempts:   r.Attempts, Steps: r.Steps, PromptTokens: r.PromptTokens, CompletionTokens: r.CompletionTokens,
		RequestedByName: r.RequestedByName, DecidedByName: r.DecidedByName,
		CreateTime: timestamppb.New(r.CreateTime), UpdateTime: timestamppb.New(r.UpdateTime),
		VerifyStatus: r.VerifyStatus, VerifyIssues: r.VerifyIssues,
		FollowupSeq: r.FollowupSeq, RootRunId: r.RootRunID, ChainDepth: r.ChainDepth, SourceRunId: r.SourceRunID, AnchorPosted: r.AnchorPosted,
	}
	if len(r.PendingTool) > 0 {
		var pt biz.PendingTool
		if err := json.Unmarshal(r.PendingTool, &pt); err == nil {
			out.PendingTool = &agentv1.PendingTool{Id: pt.ID, Tool: pt.Tool, Title: pt.Title, Input: string(pt.Input), Intent: pt.Intent}
		}
	}
	if r.DecideTime != nil {
		out.DecideTime = timestamppb.New(*r.DecideTime)
	}
	if r.FinishTime != nil {
		out.FinishTime = timestamppb.New(*r.FinishTime)
	}
	return out
}

// ListAgents implements proto AgentService/ListAgents.
func (s *AgentService) ListAgents(ctx context.Context, req *agentv1.ListAgentsRequest) (*agentv1.ListAgentsResponse, error) {
	filter := biz.DefinitionFilter{Keyword: req.GetKeyword()}
	if req.Enabled != nil {
		enabled := req.GetEnabled()
		filter.Enabled = &enabled
	}
	items, total, err := s.defs.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &agentv1.ListAgentsResponse{Items: make([]*agentv1.Agent, 0, len(items)), Total: total}
	for _, d := range items {
		resp.Items = append(resp.Items, toProtoAgent(d))
	}
	for _, t := range s.defs.AutoToolOptions() {
		resp.AutoToolOptions = append(resp.AutoToolOptions, &agentv1.AutoToolOption{Name: t.Name, Title: t.Title})
	}
	return resp, nil
}

// GetAgent implements proto AgentService/GetAgent.
func (s *AgentService) GetAgent(ctx context.Context, req *agentv1.GetAgentRequest) (*agentv1.GetAgentResponse, error) {
	d, err := s.defs.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &agentv1.GetAgentResponse{Agent: toProtoAgent(d)}, nil
}

// CreateAgent implements proto AgentService/CreateAgent.
func (s *AgentService) CreateAgent(ctx context.Context, req *agentv1.CreateAgentRequest) (*agentv1.CreateAgentResponse, error) {
	d, err := s.defs.Create(ctx, biz.DefinitionInput{
		Name: req.GetName(), Title: req.GetTitle(), Description: req.GetDescription(), Instructions: req.GetInstructions(), UserID: req.GetUserId(),
		Tools: req.GetTools(), Skills: req.GetSkills(), RestrictSkills: req.GetRestrictSkills(), MCPServers: req.GetMcpServers(),
		WritePolicy: req.GetWritePolicy(), MaxSteps: req.GetMaxSteps(), RunTimeoutSeconds: req.GetRunTimeoutSeconds(), DailyTokenBudget: req.GetDailyTokenBudget(),
		AutoTools: req.GetAutoTools(), NotifyUserIDs: req.GetNotifyUserIds(), NotifyEvents: notifyEventsInput(req),
		MaxFollowups: req.GetMaxFollowups(), PostResult: req.GetPostResult(), StrongSteps: req.GetStrongSteps(),
	})
	if err != nil {
		return nil, err
	}
	return &agentv1.CreateAgentResponse{Agent: toProtoAgent(d)}, nil
}

// notifyEventsInput 新建时的通知状态：没传且没声明 set_notify_events 取缺省（nil）；声明了则按传入的（可为空 = 都不通知）。
func notifyEventsInput(req *agentv1.CreateAgentRequest) []string {
	events := req.GetNotifyEvents()
	if len(events) == 0 && !req.GetSetNotifyEvents() {
		return nil
	}
	if events == nil {
		return []string{}
	}
	return events
}

// UpdateAgent implements proto AgentService/UpdateAgent.
func (s *AgentService) UpdateAgent(ctx context.Context, req *agentv1.UpdateAgentRequest) (*agentv1.UpdateAgentResponse, error) {
	upd := biz.DefinitionUpdate{
		Title: req.Title, Description: req.Description, Instructions: req.Instructions, UserID: req.UserId, WritePolicy: req.WritePolicy,
		MaxSteps: req.MaxSteps, RunTimeoutSeconds: req.RunTimeoutSeconds, DailyTokenBudget: req.DailyTokenBudget, RestrictSkills: req.RestrictSkills,
		MaxFollowups: req.MaxFollowups, PostResult: req.PostResult, StrongSteps: req.StrongSteps,
	}
	if req.GetReplaceTools() {
		tools := req.GetTools()
		upd.Tools = &tools
	}
	if req.GetReplaceSkills() {
		skills := req.GetSkills()
		upd.Skills = &skills
	}
	if req.GetReplaceMcpServers() {
		servers := req.GetMcpServers()
		upd.MCPServers = &servers
	}
	if req.GetReplaceAutoTools() {
		auto := req.GetAutoTools()
		upd.AutoTools = &auto
	}
	if req.GetReplaceNotifyUserIds() {
		users := req.GetNotifyUserIds()
		upd.NotifyUserIDs = &users
	}
	if req.GetReplaceNotifyEvents() {
		events := req.GetNotifyEvents()
		if events == nil {
			events = []string{}
		}
		upd.NotifyEvents = &events
	}
	d, err := s.defs.Update(ctx, req.GetId(), upd)
	if err != nil {
		return nil, err
	}
	return &agentv1.UpdateAgentResponse{Agent: toProtoAgent(d)}, nil
}

// SetAgentEnabled implements proto AgentService/SetAgentEnabled.
func (s *AgentService) SetAgentEnabled(ctx context.Context, req *agentv1.SetAgentEnabledRequest) (*agentv1.SetAgentEnabledResponse, error) {
	d, err := s.defs.SetEnabled(ctx, req.GetId(), req.GetEnabled())
	if err != nil {
		return nil, err
	}
	return &agentv1.SetAgentEnabledResponse{Agent: toProtoAgent(d)}, nil
}

// DeleteAgent implements proto AgentService/DeleteAgent.
func (s *AgentService) DeleteAgent(ctx context.Context, req *agentv1.DeleteAgentRequest) (*agentv1.DeleteAgentResponse, error) {
	if err := s.defs.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &agentv1.DeleteAgentResponse{}, nil
}

// CreateTrigger implements proto AgentService/CreateTrigger（enabled 缺省启用）。
func (s *AgentService) CreateTrigger(ctx context.Context, req *agentv1.CreateTriggerRequest) (*agentv1.CreateTriggerResponse, error) {
	enabled := true
	if req.Enabled != nil {
		enabled = req.GetEnabled()
	}
	t, err := s.triggers.Create(ctx, biz.TriggerInput{
		AgentID: req.GetAgentId(), Name: req.GetName(), Kind: req.GetKind(), Prompt: req.GetPrompt(), Cron: req.GetCron(), Timezone: req.GetTimezone(),
		Severities: req.GetSeverities(), BusinessIDs: req.GetBusinessIds(), CooldownSeconds: req.GetCooldownSeconds(), Enabled: enabled,
		SourceAgentID: req.GetSourceAgentId(), Match: req.GetMatch(), RequireVerified: req.GetRequireVerified(),
	})
	if err != nil {
		return nil, err
	}
	return &agentv1.CreateTriggerResponse{Trigger: toProtoTrigger(t)}, nil
}

// UpdateTrigger implements proto AgentService/UpdateTrigger.
func (s *AgentService) UpdateTrigger(ctx context.Context, req *agentv1.UpdateTriggerRequest) (*agentv1.UpdateTriggerResponse, error) {
	upd := biz.TriggerUpdate{
		Name: req.Name, Prompt: req.Prompt, Cron: req.Cron, Timezone: req.Timezone, CooldownSeconds: req.CooldownSeconds, Enabled: req.Enabled,
		RequireVerified: req.RequireVerified,
	}
	if req.GetReplaceMatch() {
		match := req.GetMatch()
		if match == nil {
			match = map[string]string{}
		}
		upd.Match = &match
	}
	if req.GetReplaceSeverities() {
		sev := req.GetSeverities()
		upd.Severities = &sev
	}
	if req.GetReplaceBusinessIds() {
		ids := req.GetBusinessIds()
		upd.BusinessIDs = &ids
	}
	t, err := s.triggers.Update(ctx, req.GetId(), upd)
	if err != nil {
		return nil, err
	}
	return &agentv1.UpdateTriggerResponse{Trigger: toProtoTrigger(t)}, nil
}

// DeleteTrigger implements proto AgentService/DeleteTrigger.
func (s *AgentService) DeleteTrigger(ctx context.Context, req *agentv1.DeleteTriggerRequest) (*agentv1.DeleteTriggerResponse, error) {
	if err := s.triggers.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &agentv1.DeleteTriggerResponse{}, nil
}

// ListRuns implements proto AgentService/ListRuns.
func (s *AgentService) ListRuns(ctx context.Context, req *agentv1.ListRunsRequest) (*agentv1.ListRunsResponse, error) {
	items, total, err := s.runs.List(ctx, biz.RunFilter{AgentID: req.GetAgentId(), Status: req.GetStatus()}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &agentv1.ListRunsResponse{Items: make([]*agentv1.Run, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoRun(r))
	}
	return resp, nil
}

// GetRun implements proto AgentService/GetRun.
func (s *AgentService) GetRun(ctx context.Context, req *agentv1.GetRunRequest) (*agentv1.GetRunResponse, error) {
	r, err := s.runs.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &agentv1.GetRunResponse{Run: toProtoRun(r)}, nil
}

// GetRunMessages implements proto AgentService/GetRunMessages.
func (s *AgentService) GetRunMessages(ctx context.Context, req *agentv1.GetRunMessagesRequest) (*agentv1.GetRunMessagesResponse, error) {
	msgs, err := s.runs.Messages(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &agentv1.GetRunMessagesResponse{Items: make([]*agentv1.RunMessage, 0, len(msgs))}
	for _, m := range msgs {
		item := &agentv1.RunMessage{Role: m.Role, Content: m.Content, Reasoning: m.Reasoning, CreateTime: timestamppb.New(m.CreateTime)}
		for _, tc := range m.ToolCalls {
			item.ToolCalls = append(item.ToolCalls, &agentv1.RunToolCall{
				Id: tc.ID, ToolName: tc.ToolName, Title: tc.Title, Status: tc.Status, Input: tc.Input, Output: tc.Output, Error: tc.Error, Write: tc.Write,
				Intent: tc.Intent, AutoApproved: tc.AutoApproved, CreateTime: timestamppb.New(tc.CreateTime),
			})
		}
		resp.Items = append(resp.Items, item)
	}
	return resp, nil
}

// StartRun implements proto AgentService/StartRun.
func (s *AgentService) StartRun(ctx context.Context, req *agentv1.StartRunRequest) (*agentv1.StartRunResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.runs.Start(ctx, userID, req.GetAgentId(), req.GetPrompt())
	if err != nil {
		return nil, err
	}
	return &agentv1.StartRunResponse{Run: toProtoRun(r)}, nil
}

// DecideRun implements proto AgentService/DecideRun.
func (s *AgentService) DecideRun(ctx context.Context, req *agentv1.DecideRunRequest) (*agentv1.DecideRunResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	r, err := s.runs.Decide(ctx, userID, req.GetId(), req.GetToolCallId(), req.GetApproved(), req.GetNote())
	if err != nil {
		return nil, err
	}
	return &agentv1.DecideRunResponse{Run: toProtoRun(r)}, nil
}

// CancelRun implements proto AgentService/CancelRun.
func (s *AgentService) CancelRun(ctx context.Context, req *agentv1.CancelRunRequest) (*agentv1.CancelRunResponse, error) {
	r, err := s.runs.Cancel(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &agentv1.CancelRunResponse{Run: toProtoRun(r)}, nil
}
