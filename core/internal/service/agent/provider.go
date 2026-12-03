// Package service 实现运维 Agent 域的 proto 服务接口（core 侧）：全部一元接口在 core 完成鉴权 / 授权 / 校验后由
// AI 网关域转给 AI 数据面执行（Profile、任务、运行、统计的业务与数据都在数据面）。
package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/agent/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	aiplaneservice "github.com/lanyulei/reborn/backend/core/internal/service/aiplane"

	"github.com/google/wire"
)

// ProviderSet is 运维 Agent 域 service providers。
var ProviderSet = wire.NewSet(
	NewProfileService, NewTaskService, NewStatsService,
	wire.Struct(new(Services), "*"),
)

// Services 本域全部服务：合成一组交给 server.NewHTTPServer 注册。
type Services struct {
	Profile *ProfileService
	Task    *TaskService
	Stats   *StatsService
}

// NewServices 由网关用例构造全部服务（测试与手工装配用；生产装配经 wire.Struct）。
func NewServices(uc *biz.PlaneUsecase) Services {
	return Services{Profile: NewProfileService(uc), Task: NewTaskService(uc), Stats: NewStatsService(uc)}
}

// ProfileService 实现 AgentProfileServiceHTTPServer（转发）。
type ProfileService struct{ uc *biz.PlaneUsecase }

// NewProfileService new a ProfileService.
func NewProfileService(uc *biz.PlaneUsecase) *ProfileService { return &ProfileService{uc: uc} }

// ListProfiles implements proto AgentProfileService/ListProfiles.
func (s *ProfileService) ListProfiles(ctx context.Context, req *v1.ListProfilesRequest) (*v1.ListProfilesResponse, error) {
	return aiplaneservice.Forward[*v1.ListProfilesRequest, *v1.ListProfilesResponse](ctx, s.uc, v1.OperationAgentProfileServiceListProfiles, req)
}

// GetProfile implements proto AgentProfileService/GetProfile.
func (s *ProfileService) GetProfile(ctx context.Context, req *v1.GetProfileRequest) (*v1.GetProfileResponse, error) {
	return aiplaneservice.Forward[*v1.GetProfileRequest, *v1.GetProfileResponse](ctx, s.uc, v1.OperationAgentProfileServiceGetProfile, req)
}

// CreateProfile implements proto AgentProfileService/CreateProfile.
func (s *ProfileService) CreateProfile(ctx context.Context, req *v1.CreateProfileRequest) (*v1.CreateProfileResponse, error) {
	return aiplaneservice.Forward[*v1.CreateProfileRequest, *v1.CreateProfileResponse](ctx, s.uc, v1.OperationAgentProfileServiceCreateProfile, req)
}

// UpdateProfile implements proto AgentProfileService/UpdateProfile.
func (s *ProfileService) UpdateProfile(ctx context.Context, req *v1.UpdateProfileRequest) (*v1.UpdateProfileResponse, error) {
	return aiplaneservice.Forward[*v1.UpdateProfileRequest, *v1.UpdateProfileResponse](ctx, s.uc, v1.OperationAgentProfileServiceUpdateProfile, req)
}

// DeleteProfile implements proto AgentProfileService/DeleteProfile.
func (s *ProfileService) DeleteProfile(ctx context.Context, req *v1.DeleteProfileRequest) (*v1.DeleteProfileResponse, error) {
	return aiplaneservice.Forward[*v1.DeleteProfileRequest, *v1.DeleteProfileResponse](ctx, s.uc, v1.OperationAgentProfileServiceDeleteProfile, req)
}

// TestProfile implements proto AgentProfileService/TestProfile.
func (s *ProfileService) TestProfile(ctx context.Context, req *v1.TestProfileRequest) (*v1.TestProfileResponse, error) {
	return aiplaneservice.Forward[*v1.TestProfileRequest, *v1.TestProfileResponse](ctx, s.uc, v1.OperationAgentProfileServiceTestProfile, req)
}

// ListProfileHistory implements proto AgentProfileService/ListProfileHistory.
func (s *ProfileService) ListProfileHistory(ctx context.Context, req *v1.ListProfileHistoryRequest) (*v1.ListProfileHistoryResponse, error) {
	return aiplaneservice.Forward[*v1.ListProfileHistoryRequest, *v1.ListProfileHistoryResponse](ctx, s.uc, v1.OperationAgentProfileServiceListProfileHistory, req)
}

// ListProfileTools implements proto AgentProfileService/ListProfileTools.
func (s *ProfileService) ListProfileTools(ctx context.Context, req *v1.ListProfileToolsRequest) (*v1.ListProfileToolsResponse, error) {
	return aiplaneservice.Forward[*v1.ListProfileToolsRequest, *v1.ListProfileToolsResponse](ctx, s.uc, v1.OperationAgentProfileServiceListProfileTools, req)
}

// TaskService 实现 AgentTaskServiceHTTPServer（转发）。
type TaskService struct{ uc *biz.PlaneUsecase }

// NewTaskService new a TaskService.
func NewTaskService(uc *biz.PlaneUsecase) *TaskService { return &TaskService{uc: uc} }

// ListTasks implements proto AgentTaskService/ListTasks.
func (s *TaskService) ListTasks(ctx context.Context, req *v1.ListTasksRequest) (*v1.ListTasksResponse, error) {
	return aiplaneservice.Forward[*v1.ListTasksRequest, *v1.ListTasksResponse](ctx, s.uc, v1.OperationAgentTaskServiceListTasks, req)
}

// GetTask implements proto AgentTaskService/GetTask.
func (s *TaskService) GetTask(ctx context.Context, req *v1.GetTaskRequest) (*v1.GetTaskResponse, error) {
	return aiplaneservice.Forward[*v1.GetTaskRequest, *v1.GetTaskResponse](ctx, s.uc, v1.OperationAgentTaskServiceGetTask, req)
}

// RunForIncident implements proto AgentTaskService/RunForIncident.
func (s *TaskService) RunForIncident(ctx context.Context, req *v1.RunForIncidentRequest) (*v1.RunForIncidentResponse, error) {
	return aiplaneservice.Forward[*v1.RunForIncidentRequest, *v1.RunForIncidentResponse](ctx, s.uc, v1.OperationAgentTaskServiceRunForIncident, req)
}

// CancelTask implements proto AgentTaskService/CancelTask.
func (s *TaskService) CancelTask(ctx context.Context, req *v1.CancelTaskRequest) (*v1.CancelTaskResponse, error) {
	return aiplaneservice.Forward[*v1.CancelTaskRequest, *v1.CancelTaskResponse](ctx, s.uc, v1.OperationAgentTaskServiceCancelTask, req)
}

// GetRun implements proto AgentTaskService/GetRun.
func (s *TaskService) GetRun(ctx context.Context, req *v1.GetRunRequest) (*v1.GetRunResponse, error) {
	return aiplaneservice.Forward[*v1.GetRunRequest, *v1.GetRunResponse](ctx, s.uc, v1.OperationAgentTaskServiceGetRun, req)
}

// ListIncidentRuns implements proto AgentTaskService/ListIncidentRuns.
func (s *TaskService) ListIncidentRuns(ctx context.Context, req *v1.ListIncidentRunsRequest) (*v1.ListIncidentRunsResponse, error) {
	return aiplaneservice.Forward[*v1.ListIncidentRunsRequest, *v1.ListIncidentRunsResponse](ctx, s.uc, v1.OperationAgentTaskServiceListIncidentRuns, req)
}

// RateRun implements proto AgentTaskService/RateRun.
func (s *TaskService) RateRun(ctx context.Context, req *v1.RateRunRequest) (*v1.RateRunResponse, error) {
	return aiplaneservice.Forward[*v1.RateRunRequest, *v1.RateRunResponse](ctx, s.uc, v1.OperationAgentTaskServiceRateRun, req)
}

// StatsService 实现 AgentStatsServiceHTTPServer（转发）。
type StatsService struct{ uc *biz.PlaneUsecase }

// NewStatsService new a StatsService.
func NewStatsService(uc *biz.PlaneUsecase) *StatsService { return &StatsService{uc: uc} }

// GetAgentOverview implements proto AgentStatsService/GetAgentOverview.
func (s *StatsService) GetAgentOverview(ctx context.Context, req *v1.GetAgentOverviewRequest) (*v1.GetAgentOverviewResponse, error) {
	return aiplaneservice.Forward[*v1.GetAgentOverviewRequest, *v1.GetAgentOverviewResponse](ctx, s.uc, v1.OperationAgentStatsServiceGetAgentOverview, req)
}
