package service

import (
	"context"
	"mime"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"

	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/genproto/googleapis/api/httpbody"
)

// 状态导出 / 预检 / 迁入：ProvisionStackService 的一部分，规则（数据范围、限次、留痕）在 biz.PlaneUsecase。
// 导出包与上传的状态文件都含敏感值：这里不记日志、不落任何中间存储。

// exportContentType 导出包的类型（tar.gz）。
const exportContentType = "application/gzip"

// exportFilename 导出包的下载文件名：只用栈 ID（请求已校验为 uuid），不取用户可控的名称。
func exportFilename(stackID string) string { return "stack-" + stackID + ".tar.gz" }

func toProtoStateRefs(in []pc.StateResourceRef) []*v1.ProvisionStateResourceRef {
	out := make([]*v1.ProvisionStateResourceRef, 0, len(in))
	for _, r := range in {
		out = append(out, &v1.ProvisionStateResourceRef{Address: r.Address, Type: r.Type, ExternalId: r.ExternalID})
	}
	return out
}

// toProtoInspect 预检结果 → 响应（纯函数）。
func toProtoInspect(r *pc.StateInspectResponse) *v1.InspectProvisionStackStateResponse {
	return &v1.InspectProvisionStackStateResponse{
		Serial: r.Serial, Resources: toProtoStateRefs(r.Resources), ForeignResources: r.ForeignResources,
	}
}

// toProtoImport 迁入结果 → 响应（纯函数）。迁入写下的是栈的第 1 个状态版本（引擎契约），所以 serial 恒为 1；
// 内容摘要、大小与写入时间引擎的应答里没有，留空（列表接口 ListProvisionStateVersions 里有）；run_id 按约定
// 为空（不是运行写入的）。confirm_run_id 是迁入后自动提交的确认计划那条运行，没有提交成则为空。
func toProtoImport(r *biz.ImportResult) *v1.ImportProvisionStackStateResponse {
	return &v1.ImportProvisionStackStateResponse{
		StateVersion: &v1.ProvisionStateVersion{
			Id: r.VersionID, Serial: 1, ExecutorSerial: r.ExecutorSerial, Lineage: r.Lineage, ResourceCount: r.ResourceCount,
		},
		ResourceCount: int64(r.ResourceCount), ConfirmRunId: r.ConfirmRunID,
	}
}

// ExportProvisionStackState implements proto ProvisionStackService/ExportProvisionStackState：恒以附件方式返回，
// 响应不进任何缓存（内容含状态文件的明文）。
func (s *StackService) ExportProvisionStackState(ctx context.Context, req *v1.ExportProvisionStackStateRequest) (*httpbody.HttpBody, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	data, err := s.plane.ExportStackState(ctx, userID, req.GetStackId())
	if err != nil {
		return nil, err
	}
	if tr, ok := transport.FromServerContext(ctx); ok {
		h := tr.ReplyHeader()
		h.Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": exportFilename(req.GetStackId())}))
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Cache-Control", "private, no-store")
	}
	return &httpbody.HttpBody{ContentType: exportContentType, Data: data}, nil
}

// InspectProvisionStackState implements proto ProvisionStackService/InspectProvisionStackState（不写入）。
func (s *StackService) InspectProvisionStackState(ctx context.Context, req *v1.InspectProvisionStackStateRequest) (*v1.InspectProvisionStackStateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.plane.InspectStackState(ctx, userID, req.GetStackId(), req.GetStateFile())
	if err != nil {
		return nil, err
	}
	return toProtoInspect(out), nil
}

// ImportProvisionStackState implements proto ProvisionStackService/ImportProvisionStackState.
func (s *StackService) ImportProvisionStackState(ctx context.Context, req *v1.ImportProvisionStackStateRequest) (*v1.ImportProvisionStackStateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	out, err := s.plane.ImportStackState(ctx, userID, req.GetStackId(), req.GetStateFile())
	if err != nil {
		return nil, err
	}
	return toProtoImport(out), nil
}
