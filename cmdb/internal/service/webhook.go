// Package service 实现 proto 生成的回调接入接口：取令牌头、调用 biz、错误透传。
package service

import (
	"context"

	v1 "github.com/lanyulei/reborn/backend/cmdb/api/webhook/v1"
	"github.com/lanyulei/reborn/backend/cmdb/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/wire"
)

// ProviderSet is service providers.
var ProviderSet = wire.NewSet(NewWebhookService)

// WebhookService 实现 CmdbWebhookServiceHTTPServer。
type WebhookService struct {
	uc *biz.WebhookUsecase
}

// NewWebhookService new a WebhookService.
func NewWebhookService(uc *biz.WebhookUsecase) *WebhookService { return &WebhookService{uc: uc} }

// Known 采集源是否存在且启用了回调（监听层认证失败窗口的分桶依据，见 biz.WebhookUsecase.Known）。
func (s *WebhookService) Known(ctx context.Context, sourceID string) bool {
	return s.uc.Known(ctx, sourceID)
}

func tokenOf(ctx context.Context) string {
	if tr, ok := transport.FromServerContext(ctx); ok {
		return tr.RequestHeader().Get(cmdbcontract.WebhookTokenHeader)
	}
	return ""
}

// Push implements proto CmdbWebhookService/Push（推送型采集源的全量快照）。
func (s *WebhookService) Push(ctx context.Context, req *v1.PushRequest) (*v1.PushResponse, error) {
	resources := make([]cmdbcontract.PluginResource, 0, len(req.GetResources()))
	for _, r := range req.GetResources() {
		item := cmdbcontract.PluginResource{ModelCode: r.GetModelCode(), ExternalID: r.GetExternalId(), Name: r.GetName()}
		if r.GetAttrs() != nil {
			item.Attrs = r.GetAttrs().AsMap()
		}
		for _, rel := range r.GetRelations() {
			item.Relations = append(item.Relations, cmdbcontract.StagingRelation{
				Type: rel.GetType(), Direction: rel.GetDirection(), PeerModel: rel.GetPeerModel(), PeerExternalID: rel.GetPeerExternalId(),
			})
		}
		resources = append(resources, item)
	}
	taskID, queued, err := s.uc.Push(ctx, req.GetSourceId(), tokenOf(ctx), req.GetMode(), resources)
	if err != nil {
		return nil, err
	}
	return &v1.PushResponse{TaskId: taskID, Queued: queued, Accepted: int32(len(resources))}, nil
}

// Trigger implements proto CmdbWebhookService/Trigger（令牌取自请求头；回调体只作记录不解析）。
func (s *WebhookService) Trigger(ctx context.Context, req *v1.TriggerRequest) (*v1.TriggerResponse, error) {
	token := tokenOf(ctx)
	taskID, queued, err := s.uc.Trigger(ctx, req.GetSourceId(), token)
	if err != nil {
		return nil, err
	}
	return &v1.TriggerResponse{TaskId: taskID, Queued: queued}, nil
}
