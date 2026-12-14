package service

import (
	"context"
	"fmt"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// CmdbSyncService 实现 CmdbSyncServiceServer。
type CmdbSyncService struct {
	uc    *biz.SyncUsecase
	cis   *biz.CIUsecase
	guard scopeGuard
}

// NewCmdbSyncService new a CmdbSyncService.
func NewCmdbSyncService(uc *biz.SyncUsecase, cis *biz.CIUsecase, scopes *biz.ScopeUsecase) *CmdbSyncService {
	return &CmdbSyncService{uc: uc, cis: cis, guard: newScopeGuard(scopes)}
}

func optionalTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

func toProtoSource(src *biz.SyncSource) (*v1.SyncSource, error) {
	cfg := &structpb.Struct{}
	if len(src.Config) > 0 {
		if err := protojson.Unmarshal(src.Config, cfg); err != nil {
			return nil, fmt.Errorf("decode sync source config: %w", err)
		}
	}
	return &v1.SyncSource{
		Id: src.ID, Name: src.Name, Provider: src.Provider, Config: cfg, HasCredential: src.HasCredential, Env: src.Env,
		IntervalSeconds: src.IntervalSeconds, GracePeriodSeconds: src.GracePeriodSeconds, Enabled: src.Enabled,
		NextRunTime: optionalTime(src.NextRunTime), LastRunTime: optionalTime(src.LastRunTime), LastStatus: src.LastStatus,
		ActiveTask: src.ActiveTask, Version: src.Version, WebhookEnabled: src.WebhookEnabled, WebhookPath: cmdbcontract.WebhookPath(src.ID), PushPath: pushPathOf(src),
		StaleCount: src.StaleCount,
		CreateTime: timestamppb.New(src.CreateTime), UpdateTime: timestamppb.New(src.UpdateTime),
	}, nil
}

func configBytes(s *structpb.Struct) ([]byte, error) {
	if s == nil {
		return []byte("{}"), nil
	}
	return protojson.Marshal(s)
}

// ListSyncProviders implements proto CmdbSyncService/ListSyncProviders.
func (s *CmdbSyncService) ListSyncProviders(ctx context.Context, _ *v1.ListSyncProvidersRequest) (*v1.ListSyncProvidersResponse, error) {
	providers, err := s.uc.ListProviders(ctx)
	if err != nil {
		return nil, err
	}
	resp := &v1.ListSyncProvidersResponse{Items: make([]*v1.SyncProvider, 0, len(providers))}
	for i := range providers {
		p := &providers[i]
		resp.Items = append(resp.Items, &v1.SyncProvider{Name: p.Name, Title: p.Title, Builtin: p.Builtin, Models: p.Models, Enabled: p.Enabled})
	}
	return resp, nil
}

// ListSources implements proto CmdbSyncService/ListSources.
func (s *CmdbSyncService) ListSources(ctx context.Context, req *v1.ListSourcesRequest) (*v1.ListSourcesResponse, error) {
	items, total, err := s.uc.List(ctx, biz.SyncSourceFilter{Keyword: req.GetKeyword(), Provider: req.GetProvider()}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListSourcesResponse{Items: make([]*v1.SyncSource, 0, len(items)), Total: total}
	for _, src := range items {
		p, err := toProtoSource(src)
		if err != nil {
			return nil, err
		}
		resp.Items = append(resp.Items, p)
	}
	return resp, nil
}

// GetSource implements proto CmdbSyncService/GetSource.
func (s *CmdbSyncService) GetSource(ctx context.Context, req *v1.GetSourceRequest) (*v1.GetSourceResponse, error) {
	src, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	p, err := toProtoSource(src)
	if err != nil {
		return nil, err
	}
	return &v1.GetSourceResponse{Source: p}, nil
}

// CreateSource implements proto CmdbSyncService/CreateSource.
func (s *CmdbSyncService) CreateSource(ctx context.Context, req *v1.CreateSourceRequest) (*v1.CreateSourceResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	cfg, err := configBytes(req.GetConfig())
	if err != nil {
		return nil, err
	}
	src := &biz.SyncSource{
		Name: req.GetName(), Provider: req.GetProvider(), Config: cfg, Env: req.GetEnv(),
		IntervalSeconds: req.GetIntervalSeconds(), GracePeriodSeconds: biz.DefaultSyncGraceSeconds, Enabled: true,
	}
	if req.GracePeriodSeconds != nil {
		src.GracePeriodSeconds = req.GetGracePeriodSeconds()
	}
	if req.Enabled != nil {
		src.Enabled = req.GetEnabled()
	}
	created, err := s.uc.Create(ctx, actor, src, req.GetCredential())
	if err != nil {
		return nil, err
	}
	p, err := toProtoSource(created)
	if err != nil {
		return nil, err
	}
	return &v1.CreateSourceResponse{Source: p}, nil
}

// UpdateSource implements proto CmdbSyncService/UpdateSource.
func (s *CmdbSyncService) UpdateSource(ctx context.Context, req *v1.UpdateSourceRequest) (*v1.UpdateSourceResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	cfg, err := configBytes(req.GetConfig())
	if err != nil {
		return nil, err
	}
	upd := biz.SyncSourceUpdate{
		Name: req.GetName(), Config: cfg, Env: req.GetEnv(), IntervalSeconds: req.GetIntervalSeconds(),
		GracePeriodSeconds: req.GetGracePeriodSeconds(), Enabled: req.GetEnabled(),
	}
	updated, err := s.uc.Update(ctx, actor, req.GetId(), req.GetVersion(), upd, req.Credential)
	if err != nil {
		return nil, err
	}
	p, err := toProtoSource(updated)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateSourceResponse{Source: p}, nil
}

// DeleteSource implements proto CmdbSyncService/DeleteSource.
func (s *CmdbSyncService) DeleteSource(ctx context.Context, req *v1.DeleteSourceRequest) (*v1.DeleteSourceResponse, error) {
	if err := s.uc.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteSourceResponse{}, nil
}

// TriggerSync implements proto CmdbSyncService/TriggerSync.
func (s *CmdbSyncService) TriggerSync(ctx context.Context, req *v1.TriggerSyncRequest) (*v1.TriggerSyncResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	task, err := s.uc.Trigger(ctx, actor, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.TriggerSyncResponse{TaskId: task.ID}, nil
}

// RotateWebhook implements proto CmdbSyncService/RotateWebhook.
func (s *CmdbSyncService) RotateWebhook(ctx context.Context, req *v1.RotateWebhookRequest) (*v1.RotateWebhookResponse, error) {
	token, path, header, err := s.uc.RotateWebhook(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.RotateWebhookResponse{Token: token, Path: path, Header: header}, nil
}

// DisableWebhook implements proto CmdbSyncService/DisableWebhook.
func (s *CmdbSyncService) DisableWebhook(ctx context.Context, req *v1.DisableWebhookRequest) (*v1.DisableWebhookResponse, error) {
	if err := s.uc.DisableWebhook(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DisableWebhookResponse{}, nil
}

// ListRuns implements proto CmdbSyncService/ListRuns.
func (s *CmdbSyncService) ListRuns(ctx context.Context, req *v1.ListRunsRequest) (*v1.ListRunsResponse, error) {
	// 失败明细带着采集到的资源的名称与外部标识：按调用者数据范围裁剪（与冲突清单同一口径）。
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.ListRunsScoped(ctx, scope, req.GetId(), req.GetStatus(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListRunsResponse{Items: make([]*v1.SyncRun, 0, len(items)), Total: total}
	for _, run := range items {
		p := &v1.SyncRun{
			Id: run.ID, SourceId: run.SourceID, TaskId: run.TaskID, Status: run.Status,
			Discovered: run.Discovered, Created: run.Created, Updated: run.Updated, Unchanged: run.Unchanged,
			Disappeared: run.Disappeared, Retired: run.Retired, Failed: run.Failed, Error: run.Error,
			StartTime: timestamppb.New(run.StartTime), FinishTime: optionalTime(run.FinishTime),
			Errors: make([]*structpb.Struct, 0, len(run.Errors)),
		}
		for _, e := range run.Errors {
			st, err := jsonStruct(map[string]any{"modelCode": e.ModelCode, "externalId": e.ExternalID, "name": e.Name, "reason": e.Reason})
			if err != nil {
				return nil, err
			}
			p.Errors = append(p.Errors, st)
		}
		resp.Items = append(resp.Items, p)
	}
	return resp, nil
}

// ListConflicts implements proto CmdbSyncService/ListConflicts：清单与「是否封顶」都按调用者数据范围
// 过滤——受限角色不该读到范围外类型的采集资源名称与外部标识（认领接口本就要求目标资源在范围内）。
func (s *CmdbSyncService) ListConflicts(ctx context.Context, req *v1.ListConflictsRequest) (*v1.ListConflictsResponse, error) {
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.ListConflicts(ctx, scope, req.GetId(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	capped, err := s.uc.ConflictsCapped(ctx, scope, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListConflictsResponse{Items: make([]*v1.SyncConflict, 0, len(items)), Total: total, Capped: capped}
	for _, c := range items {
		resp.Items = append(resp.Items, &v1.SyncConflict{
			ModelCode: c.ModelCode, ModelName: c.ModelName, ExternalId: c.ExternalID, Name: c.Name, Reason: c.Reason,
			FirstSeen: timestamppb.New(c.FirstSeen), LastSeen: timestamppb.New(c.LastSeen),
		})
	}
	return resp, nil
}

// ClaimConflict implements proto CmdbSyncService/ClaimConflict：目标资源须在调用者数据范围内。
func (s *CmdbSyncService) ClaimConflict(ctx context.Context, req *v1.ClaimConflictRequest) (*v1.ClaimConflictResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	// 认领会改写资源（来源、之后的名称与字段）：除采集源权限外，还须有"编辑资源"权限。
	if err := s.guard.requireOperation(ctx, v1.OperationCmdbCIServiceUpdateCI); err != nil {
		return nil, err
	}
	_, scope, err := s.guard.requireCIScope(ctx, s.cis.GetByID, req.GetCiId())
	if err != nil {
		return nil, err
	}
	// 冲突行本身也须在范围内：它是采集源环境里的资源，认领等于把那边的资源并进来。清单里本来就看不到
	// 的冲突不能靠猜外部标识来认领。
	if ok, err := s.uc.ConflictVisible(ctx, scope, req.GetId(), req.GetModelCode()); err != nil {
		return nil, err
	} else if !ok {
		return nil, biz.ErrScopeForbidden
	}
	if err := s.uc.ClaimConflict(ctx, actor, req.GetId(), req.GetModelCode(), req.GetExternalId(), req.GetCiId()); err != nil {
		return nil, err
	}
	return &v1.ClaimConflictResponse{}, nil
}

// pushPathOf 推送型采集源的推送路径；其它提供方为空。
func pushPathOf(src *biz.SyncSource) string {
	if src.Provider != cmdbcontract.ProviderPush {
		return ""
	}
	return cmdbcontract.PushPath(src.ID)
}
