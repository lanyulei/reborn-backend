// Package service 实现插件域（plugin）的 proto 服务接口：参数编排、模型转换与错误透传，
// 业务规则全部在 biz。
package service

import (
	"context"
	"fmt"

	pluginv1 "github.com/lanyulei/reborn/backend/core/api/plugin/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/google/wire"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProviderSet is plugin 域 service providers.
var ProviderSet = wire.NewSet(NewPluginBundleService)

// PluginBundleService 实现 api/plugin/v1 生成的 PluginBundleServiceHTTPServer。
type PluginBundleService struct {
	uc *biz.BundleUsecase
}

// NewPluginBundleService new a PluginBundleService.
func NewPluginBundleService(uc *biz.BundleUsecase) *PluginBundleService {
	return &PluginBundleService{uc: uc}
}

// limitsFromProto 转换 proto 限额（nil = 全部取缺省值）。
func limitsFromProto(l *pluginv1.PluginLimits) pluginhost.Limits {
	return pluginhost.Limits{
		MemoryMB:       l.GetMemoryMb(),
		CPUs:           l.GetCpus(),
		PIDs:           int(l.GetPids()),
		MaxConcurrency: int(l.GetMaxConcurrency()),
		CallTimeoutMS:  l.GetCallTimeoutMs(),
		IdleTimeoutS:   l.GetIdleTimeoutS(),
		MaxResponseMB:  l.GetMaxResponseMb(),
	}
}

// toProtoLimits 领域限额转 proto。PIDs / MaxConcurrency 的取值范围由 biz 校验
// （至多 4096 / 1024），窄化到 int32 不会溢出。
func toProtoLimits(l pluginhost.Limits) *pluginv1.PluginLimits {
	return &pluginv1.PluginLimits{
		MemoryMb:       l.MemoryMB,
		Cpus:           l.CPUs,
		Pids:           int32(l.PIDs),           //nolint:gosec // 取值范围已由 Limits.Validate 限定在 int32 内
		MaxConcurrency: int32(l.MaxConcurrency), //nolint:gosec // 同上
		CallTimeoutMs:  l.CallTimeoutMS,
		IdleTimeoutS:   l.IdleTimeoutS,
		MaxResponseMb:  l.MaxResponseMB,
	}
}

// toProtoBundle 领域模型转 proto 实体。
func toProtoBundle(bundle *biz.Bundle) *pluginv1.PluginBundle {
	out := &pluginv1.PluginBundle{
		Id:             bundle.ID,
		Group:          bundle.Group,
		Name:           bundle.Name,
		Version:        bundle.Version,
		FileName:       bundle.FileName,
		Sha256:         bundle.SHA256,
		Signature:      bundle.Signature,
		Items:          make([]*pluginv1.PluginItem, 0, len(bundle.Items)),
		Limits:         toProtoLimits(bundle.Limits),
		Enabled:        bundle.Enabled,
		Revision:       bundle.Revision,
		RestartSeq:     bundle.RestartSeq,
		Remark:         bundle.Remark,
		CreateTime:     timestamppb.New(bundle.CreateTime),
		UpdateTime:     timestamppb.New(bundle.UpdateTime),
		InstanceTotal:  bundle.InstanceTotal,
		InstanceFailed: bundle.InstanceFailed,
	}
	for i := range bundle.Items {
		out.Items = append(out.Items, &pluginv1.PluginItem{
			Name:   bundle.Items[i].Name,
			Title:  bundle.Items[i].Title,
			Models: bundle.Items[i].Meta.Models,
		})
	}
	return out
}

// toProtoInstance 实例状态转 proto。
func toProtoInstance(inst *biz.Instance) *pluginv1.PluginInstance {
	return &pluginv1.PluginInstance{
		InstanceId:  inst.InstanceID,
		Revision:    inst.Revision,
		Version:     inst.Version,
		State:       inst.State,
		Isolation:   inst.Isolation,
		Pid:         inst.PID,
		Starts:      inst.Starts,
		MemoryBytes: inst.MemoryBytes,
		LastError:   inst.LastError,
		ReportTime:  timestamppb.New(inst.ReportTime),
		Stale:       inst.Stale,
		InSync:      inst.InSync,
	}
}

// UpdateBundle implements proto PluginBundleService/UpdateBundle：只改传入的字段，且只有限额与
// 备注可改——版本 / 文件名 / 摘要 / 签名 / 插件清单只取自宿主发现的文件（RegisterDiscovery）。
func (s *PluginBundleService) UpdateBundle(ctx context.Context, req *pluginv1.UpdateBundleRequest) (*pluginv1.UpdateBundleResponse, error) {
	upd := biz.BundleUpdate{Remark: req.Remark}
	if req.Limits != nil {
		limits := limitsFromProto(req.GetLimits())
		upd.Limits = &limits
	}
	bundle, err := s.uc.Update(ctx, req.GetId(), upd)
	if err != nil {
		return nil, err
	}
	return &pluginv1.UpdateBundleResponse{Bundle: toProtoBundle(bundle)}, nil
}

// SetBundleEnabled implements proto PluginBundleService/SetBundleEnabled。
func (s *PluginBundleService) SetBundleEnabled(ctx context.Context, req *pluginv1.SetBundleEnabledRequest) (*pluginv1.SetBundleEnabledResponse, error) {
	bundle, err := s.uc.SetEnabled(ctx, req.GetId(), req.GetEnabled())
	if err != nil {
		return nil, err
	}
	return &pluginv1.SetBundleEnabledResponse{Bundle: toProtoBundle(bundle)}, nil
}

// RestartBundle implements proto PluginBundleService/RestartBundle。
func (s *PluginBundleService) RestartBundle(ctx context.Context, req *pluginv1.RestartBundleRequest) (*pluginv1.RestartBundleResponse, error) {
	bundle, err := s.uc.Restart(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &pluginv1.RestartBundleResponse{Bundle: toProtoBundle(bundle)}, nil
}

// DeleteBundle implements proto PluginBundleService/DeleteBundle。
func (s *PluginBundleService) DeleteBundle(ctx context.Context, req *pluginv1.DeleteBundleRequest) (*pluginv1.DeleteBundleResponse, error) {
	if err := s.uc.Delete(ctx, req.GetId()); err != nil {
		return nil, err
	}
	return &pluginv1.DeleteBundleResponse{}, nil
}

// GetBundle implements proto PluginBundleService/GetBundle。
func (s *PluginBundleService) GetBundle(ctx context.Context, req *pluginv1.GetBundleRequest) (*pluginv1.GetBundleResponse, error) {
	bundle, instances, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	resp := &pluginv1.GetBundleResponse{
		Bundle:    toProtoBundle(bundle),
		Instances: make([]*pluginv1.PluginInstance, 0, len(instances)),
	}
	for _, inst := range instances {
		resp.Instances = append(resp.Instances, toProtoInstance(inst))
	}
	return resp, nil
}

// ListBundles implements proto PluginBundleService/ListBundles。
func (s *PluginBundleService) ListBundles(ctx context.Context, req *pluginv1.ListBundlesRequest) (*pluginv1.ListBundlesResponse, error) {
	filter := biz.BundleFilter{Group: req.GetGroup(), Keyword: req.GetKeyword()}
	bundles, total, err := s.uc.List(ctx, filter, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &pluginv1.ListBundlesResponse{
		Items: make([]*pluginv1.PluginBundle, 0, len(bundles)),
		Total: total,
	}
	for _, bundle := range bundles {
		resp.Items = append(resp.Items, toProtoBundle(bundle))
	}
	return resp, nil
}

// discoveryStatusToProto 发现状态转 proto 枚举；未知值落 UNSPECIFIED。
func discoveryStatusToProto(status biz.DiscoveryStatus) pluginv1.PluginDiscoveryStatus {
	switch status {
	case biz.DiscoveryNew:
		return pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_NEW
	case biz.DiscoveryRegistered:
		return pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_REGISTERED
	case biz.DiscoveryUpgrade:
		return pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_UPGRADE
	case biz.DiscoveryPrevious:
		return pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_PREVIOUS
	case biz.DiscoveryInvalid:
		return pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_INVALID
	default:
		return pluginv1.PluginDiscoveryStatus_PLUGIN_DISCOVERY_STATUS_UNSPECIFIED
	}
}

// toProtoManifest 清单转 proto；nil（没有可用的清单）原样返回 nil。
func toProtoManifest(m *pluginhost.Manifest) *pluginv1.PluginManifest {
	if m == nil {
		return nil
	}
	out := &pluginv1.PluginManifest{
		Bundle:  m.Bundle,
		Group:   m.Group,
		Version: m.Version,
		Plugins: make([]*pluginv1.PluginItem, 0, len(m.Plugins)),
	}
	for _, p := range m.Plugins {
		out.Plugins = append(out.Plugins, &pluginv1.PluginItem{Name: p.Name, Title: p.Title, Models: p.Models})
	}
	return out
}

// toProtoDiscovery 已发现的文件转 proto。
func toProtoDiscovery(d *biz.Discovery) *pluginv1.PluginDiscovery {
	return &pluginv1.PluginDiscovery{
		Group:             d.Group,
		FileName:          d.FileName,
		Sha256:            d.SHA256,
		SizeBytes:         d.SizeBytes,
		Manifest:          toProtoManifest(d.Manifest),
		Problem:           d.Problem,
		Signed:            d.Signed,
		SignatureVerified: d.SignatureVerified,
		InstanceIds:       d.InstanceIDs,
		HostTotal:         d.HostTotal,
		Status:            discoveryStatusToProto(d.Status),
		BundleId:          d.BundleID,
		CurrentVersion:    d.CurrentVersion,
		CurrentSha256:     d.CurrentSHA256,
	}
}

// ListDiscoveries implements proto PluginBundleService/ListDiscoveries。
func (s *PluginBundleService) ListDiscoveries(ctx context.Context, req *pluginv1.ListDiscoveriesRequest) (*pluginv1.ListDiscoveriesResponse, error) {
	discoveries, err := s.uc.ListDiscoveries(ctx, req.GetGroup())
	if err != nil {
		return nil, err
	}
	resp := &pluginv1.ListDiscoveriesResponse{Items: make([]*pluginv1.PluginDiscovery, 0, len(discoveries))}
	for _, d := range discoveries {
		resp.Items = append(resp.Items, toProtoDiscovery(d))
	}
	return resp, nil
}

// RegisterDiscovery implements proto PluginBundleService/RegisterDiscovery。
func (s *PluginBundleService) RegisterDiscovery(ctx context.Context, req *pluginv1.RegisterDiscoveryRequest) (*pluginv1.RegisterDiscoveryResponse, error) {
	enabled := true // 未指定默认启用（仅新建时生效）
	if req.Enabled != nil {
		enabled = *req.Enabled
	}
	bundle, created, err := s.uc.RegisterDiscovery(ctx, biz.DiscoveryRegistration{
		Group:    req.GetGroup(),
		FileName: req.GetFileName(),
		SHA256:   req.GetSha256(),
		Limits:   limitsFromProto(req.GetLimits()),
		Enabled:  enabled,
		Remark:   req.GetRemark(),
	})
	if err != nil {
		return nil, err
	}
	return &pluginv1.RegisterDiscoveryResponse{Bundle: toProtoBundle(bundle), Created: created}, nil
}

// ListHosts implements proto PluginBundleService/ListHosts。
func (s *PluginBundleService) ListHosts(ctx context.Context, req *pluginv1.ListHostsRequest) (*pluginv1.ListHostsResponse, error) {
	hosts, err := s.uc.ListHosts(ctx, req.GetGroup())
	if err != nil {
		return nil, err
	}
	resp := &pluginv1.ListHostsResponse{Items: make([]*pluginv1.PluginHost, 0, len(hosts))}
	for _, h := range hosts {
		resp.Items = append(resp.Items, &pluginv1.PluginHost{
			InstanceId:        h.InstanceID,
			Group:             h.Group,
			Isolation:         h.Isolation,
			SignatureRequired: h.SignatureRequired,
			Conflict:          h.Conflict,
			StartTime:         timestamppb.New(h.StartTime),
			ReportTime:        timestamppb.New(h.ReportTime),
			Stale:             h.Stale,
		})
	}
	return resp, nil
}

// ListAudits implements proto PluginBundleService/ListAudits。
func (s *PluginBundleService) ListAudits(ctx context.Context, req *pluginv1.ListAuditsRequest) (*pluginv1.ListAuditsResponse, error) {
	audits, total, err := s.uc.ListAudits(ctx, biz.AuditFilter{BundleID: req.GetBundleId()}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &pluginv1.ListAuditsResponse{
		Items: make([]*pluginv1.PluginAudit, 0, len(audits)),
		Total: total,
	}
	for _, a := range audits {
		// Detail 来自 jsonb 解码（只含 JSON 类型），转换不会失败；防御性地把错误透出。
		detail, err := structpb.NewStruct(a.Detail)
		if err != nil {
			return nil, fmt.Errorf("convert detail of plugin audit %s: %w", a.ID, err)
		}
		resp.Items = append(resp.Items, &pluginv1.PluginAudit{
			Id:           a.ID,
			BundleId:     a.BundleID,
			Group:        a.Group,
			BundleName:   a.BundleName,
			Action:       a.Action,
			Detail:       detail,
			OperatorId:   a.OperatorID,
			OperatorName: a.OperatorName,
			CreateTime:   timestamppb.New(a.CreateTime),
		})
	}
	return resp, nil
}
