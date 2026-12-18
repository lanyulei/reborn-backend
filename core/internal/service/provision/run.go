package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// RunService 实现 ProvisionRunServiceHTTPServer。执行类运行没有提交入口：它只由已批准的计划引出。
type RunService struct {
	uc *biz.RunUsecase
}

// NewRunService new a RunService.
func NewRunService(uc *biz.RunUsecase) *RunService { return &RunService{uc: uc} }

func toProtoCounts(c pc.Counts) *v1.ProvisionCounts {
	return &v1.ProvisionCounts{Create: c.Create, Update: c.Update, Replace: c.Replace, Delete: c.Delete}
}

// toProtoChangeSet 变更集（节点侧已打码）；before / after 是 JSON 文本。
func toProtoChangeSet(cs *pc.ChangeSet) *v1.ProvisionChangeSet {
	if cs == nil {
		return nil
	}
	out := &v1.ProvisionChangeSet{
		Resources: make([]*v1.ProvisionResourceChange, 0, len(cs.Resources)),
		Outputs:   make([]*v1.ProvisionOutputChange, 0, len(cs.Outputs)),
	}
	for _, r := range cs.Resources {
		out.Resources = append(out.Resources, &v1.ProvisionResourceChange{
			Address: r.Address, Type: r.Type, Provider: r.Provider, Action: r.Action, CreateBeforeDestroy: r.CreateBeforeDestroy,
			ReplacePaths: r.ReplacePaths, ExternalId: r.ExternalID, Before: string(r.Before), After: string(r.After), Unknown: r.Unknown,
			PreviousAddress: r.PreviousAddress,
		})
	}
	for _, o := range cs.Outputs {
		out.Outputs = append(out.Outputs, &v1.ProvisionOutputChange{Name: o.Name, Action: o.Action, Sensitive: o.Sensitive})
	}
	return out
}

func toProtoRun(r *biz.Run) *v1.ProvisionRun {
	out := &v1.ProvisionRun{
		Id: r.ID, StackId: r.StackID, StackName: r.StackName, RevisionId: r.RevisionID, PlanId: r.PlanID, Kind: r.Kind,
		Destroy: r.Destroy, Status: r.Status, Outcome: r.Outcome, Applied: r.Applied, Error: r.Error,
		Changeset: toProtoChangeSet(r.ChangeSet), Drift: toProtoChangeSet(r.Drift), BaseSerial: r.BaseSerial,
		TimeoutS: r.TimeoutS, Creator: r.Creator, StopRequested: r.StopRequested, StopUser: r.StopUser, RunnerId: r.RunnerID,
		LogSeq: r.LogSeq, LogTruncated: r.LogTruncated, EventSeq: r.EventSeq, CreateTime: timestamppb.New(r.CreateTime),
		StartTime: protoTime(r.StartTime), FinishTime: protoTime(r.FinishTime), Settled: r.SettleTime != nil,
		ExecutorImage: r.ExecutorImage, ErrorCategory: r.ErrorCategory, Revert: r.Revert, Trigger: r.Trigger,
	}
	if res := r.Result; res != nil {
		out.WaiversDropped = res.WaiversDropped
		out.StateAtRisk = res.StateAtRisk
		out.Counts = toProtoCounts(res.Counts)
		out.Violations = res.Violations
		for _, f := range res.Failures {
			out.Failures = append(out.Failures, &v1.ProvisionResourceFailure{
				Address: f.Address, Message: f.Message, Category: f.Category,
			})
		}
	}
	return out
}

// SubmitProvisionPlan implements proto ProvisionRunService/SubmitProvisionPlan.
func (s *RunService) SubmitProvisionPlan(ctx context.Context, req *v1.SubmitProvisionPlanRequest) (*v1.SubmitProvisionPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.uc.SubmitPlan(ctx, userID, req.GetStackId(), req.GetRevisionId())
	if err != nil {
		return nil, err
	}
	return &v1.SubmitProvisionPlanResponse{Run: toProtoRun(run)}, nil
}

// SubmitProvisionDestroyPlan implements proto ProvisionRunService/SubmitProvisionDestroyPlan（独立权限，须输入栈名确认）。
func (s *RunService) SubmitProvisionDestroyPlan(ctx context.Context, req *v1.SubmitProvisionDestroyPlanRequest) (*v1.SubmitProvisionDestroyPlanResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.uc.SubmitDestroyPlan(ctx, userID, req.GetStackId(), req.GetConfirmName())
	if err != nil {
		return nil, err
	}
	return &v1.SubmitProvisionDestroyPlanResponse{Run: toProtoRun(run)}, nil
}

// SubmitProvisionCheck implements proto ProvisionRunService/SubmitProvisionCheck.
func (s *RunService) SubmitProvisionCheck(ctx context.Context, req *v1.SubmitProvisionCheckRequest) (*v1.SubmitProvisionCheckResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.uc.SubmitCheck(ctx, userID, req.GetStackId())
	if err != nil {
		return nil, err
	}
	return &v1.SubmitProvisionCheckResponse{Run: toProtoRun(run)}, nil
}

// SubmitProvisionSync implements proto ProvisionRunService/SubmitProvisionSync.
func (s *RunService) SubmitProvisionSync(ctx context.Context, req *v1.SubmitProvisionSyncRequest) (*v1.SubmitProvisionSyncResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.uc.SubmitSync(ctx, userID, req.GetStackId())
	if err != nil {
		return nil, err
	}
	return &v1.SubmitProvisionSyncResponse{Run: toProtoRun(run)}, nil
}

// SubmitProvisionDetach implements proto ProvisionRunService/SubmitProvisionDetach（迁出平台，须输入栈名确认）。
func (s *RunService) SubmitProvisionDetach(ctx context.Context, req *v1.SubmitProvisionDetachRequest) (*v1.SubmitProvisionDetachResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.uc.SubmitDetach(ctx, userID, req.GetStackId(), req.GetConfirmName())
	if err != nil {
		return nil, err
	}
	return &v1.SubmitProvisionDetachResponse{Run: toProtoRun(run)}, nil
}

// CancelProvisionRun implements proto ProvisionRunService/CancelProvisionRun.
func (s *RunService) CancelProvisionRun(ctx context.Context, req *v1.CancelProvisionRunRequest) (*v1.CancelProvisionRunResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Cancel(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.CancelProvisionRunResponse{}, nil
}

// StopProvisionRun implements proto ProvisionRunService/StopProvisionRun.
func (s *RunService) StopProvisionRun(ctx context.Context, req *v1.StopProvisionRunRequest) (*v1.StopProvisionRunResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Stop(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.StopProvisionRunResponse{}, nil
}

// ListProvisionRuns implements proto ProvisionRunService/ListProvisionRuns.
func (s *RunService) ListProvisionRuns(ctx context.Context, req *v1.ListProvisionRunsRequest) (*v1.ListProvisionRunsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.List(ctx, userID, biz.RunFilter{
		StackID: req.GetStackId(), Kind: req.GetKind(), Status: req.GetStatus(), Page: req.GetPage(), PageSize: int64(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionRunsResponse{Items: make([]*v1.ProvisionRun, 0, len(items)), Total: total}
	for _, r := range items {
		resp.Items = append(resp.Items, toProtoRun(r))
	}
	return resp, nil
}

// GetProvisionRun implements proto ProvisionRunService/GetProvisionRun.
func (s *RunService) GetProvisionRun(ctx context.Context, req *v1.GetProvisionRunRequest) (*v1.GetProvisionRunResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	run, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionRunResponse{Run: toProtoRun(run)}, nil
}

// ListProvisionRunLogs implements proto ProvisionRunService/ListProvisionRunLogs。finished 为真且没有更多日志时停止轮询。
func (s *RunService) ListProvisionRunLogs(ctx context.Context, req *v1.ListProvisionRunLogsRequest) (*v1.ListProvisionRunLogsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	logs, run, err := s.uc.Logs(ctx, userID, req.GetRunId(), req.GetAfterSeq(), int(req.GetLimit()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionRunLogsResponse{
		Items: make([]*v1.ProvisionRunLog, 0, len(logs)), Finished: pc.RunTerminal(run.Status), Truncated: run.LogTruncated,
	}
	for _, l := range logs {
		resp.Items = append(resp.Items, &v1.ProvisionRunLog{Seq: l.Seq, Content: l.Content})
	}
	return resp, nil
}

// ListProvisionRunEvents implements proto ProvisionRunService/ListProvisionRunEvents.
func (s *RunService) ListProvisionRunEvents(ctx context.Context, req *v1.ListProvisionRunEventsRequest) (*v1.ListProvisionRunEventsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	events, run, err := s.uc.Events(ctx, userID, req.GetRunId(), req.GetAfterSeq(), int(req.GetLimit()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionRunEventsResponse{Items: make([]*v1.ProvisionRunEvent, 0, len(events)), Finished: pc.RunTerminal(run.Status)}
	for _, e := range events {
		resp.Items = append(resp.Items, &v1.ProvisionRunEvent{
			Seq: e.Seq, Address: e.Address, Action: e.Action, Phase: e.Phase, Message: e.Message,
			ElapsedMillis: e.ElapsedMillis, CreateTime: timestamppb.New(e.CreateTime),
		})
	}
	return resp, nil
}
