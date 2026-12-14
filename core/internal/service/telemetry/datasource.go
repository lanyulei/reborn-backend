package service

import (
	"context"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/telemetry/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// DatasourceService 实现 TelemetryDatasourceServiceHTTPServer（数据源）。负责范围：管理面。
// 只做身份提取（callerOf）、参数编排与 proto ↔ 领域模型转换，业务规则全部在 biz。
type DatasourceService struct {
	uc *biz.DatasourceUsecase
}

var _ v1.TelemetryDatasourceServiceHTTPServer = (*DatasourceService)(nil)

// NewDatasourceService new a DatasourceService.
func NewDatasourceService(uc *biz.DatasourceUsecase) *DatasourceService {
	return &DatasourceService{uc: uc}
}

// protoTime 可空时间 → proto 时间戳（nil 保持 nil）。
func protoTime(t *time.Time) *timestamppb.Timestamp {
	if t == nil {
		return nil
	}
	return timestamppb.New(*t)
}

// toDatasourceInput proto 的可编辑内容 → 领域输入。凭据（connection.secret）与请求头的值只在这个方向上出现。
func toDatasourceInput(spec *v1.TelemetryDatasourceSpec) biz.DatasourceInput {
	conn, m, l := spec.GetConnection(), spec.GetMapping(), spec.GetLimits()
	in := biz.DatasourceInput{
		Name: spec.GetName(), Kind: spec.GetKind(), Enabled: spec.GetEnabled(), Description: spec.GetDescription(),
		Headers: conn.GetHeaders(),
		Spec: tc.DatasourceSpec{
			Connection: tc.Connection{
				URL: conn.GetUrl(), AuthType: conn.GetAuthType(), Username: conn.GetUsername(),
				TimeoutMs: conn.GetTimeoutMs(), TLSSkipVerify: conn.GetTlsSkipVerify(),
			},
			Mapping: tc.Mapping{
				Time: m.GetTime(), Level: m.GetLevel(), Message: m.GetMessage(), Service: m.GetService(), Cluster: m.GetCluster(),
				Namespace: m.GetNamespace(), Pod: m.GetPod(), Host: m.GetHost(), TraceID: m.GetTraceId(),
			},
			Limits: tc.Limits{
				MaxRangeHours: l.GetMaxRangeHours(), PageSize: l.GetPageSize(), MaxRows: l.GetMaxRows(), Concurrency: l.GetConcurrency(),
			},
			K8sScope: spec.GetK8SScope(), K8sCluster: spec.GetK8SCluster(), Env: spec.GetEnv(),
		},
	}
	if conn != nil {
		in.Secret = conn.Secret
	}
	if es := spec.GetEs(); es != nil {
		in.Spec.ES = &tc.ESSpec{Index: es.GetIndex(), Flavor: es.GetFlavor()}
	}
	if loki := spec.GetLoki(); loki != nil {
		in.Spec.Loki = &tc.LokiSpec{Parser: loki.GetParser(), Tenant: loki.GetTenant()}
	}
	if ch := spec.GetClickhouse(); ch != nil {
		in.Spec.ClickHouse = &tc.ClickHouseSpec{
			Database: ch.GetDatabase(), Table: ch.GetTable(), Schema: ch.GetSchema(),
			AttrsColumn: ch.GetAttrsColumn(), ResourceColumn: ch.GetResourceColumn(),
		}
	}
	if tempo := spec.GetTempo(); tempo != nil {
		in.Spec.Tempo = &tc.TempoSpec{Tenant: tempo.GetTenant()}
	}
	if link := spec.GetLink(); link != nil {
		in.Spec.Link = &tc.LinkSpec{LogURLTemplate: link.GetLogUrlTemplate(), TraceURLTemplate: link.GetTraceUrlTemplate()}
	}
	return in
}

func toProtoCapabilities(c tc.Capabilities) *v1.TelemetryCapabilities {
	return &v1.TelemetryCapabilities{
		Native: c.Native, Histogram: c.Histogram, Fields: c.Fields, FieldValues: c.FieldValues, Context: c.Context, Tail: c.Tail,
		Services: c.Services, Operations: c.Operations, Tags: c.Tags,
	}
}

func toProtoLimits(l tc.Limits) *v1.TelemetryLimits {
	return &v1.TelemetryLimits{MaxRangeHours: l.MaxRangeHours, PageSize: l.PageSize, MaxRows: l.MaxRows, Concurrency: l.Concurrency}
}

// toProtoDatasourceSpec 领域模型 → proto 的可编辑内容。凭据只写不读：connection.secret 恒不返回；请求头只有键名，
// 值恒为掩码 biz.HeaderMask（领域模型里本来就没有值）。
func toProtoDatasourceSpec(d *biz.Datasource) *v1.TelemetryDatasourceSpec {
	s := d.Spec
	spec := &v1.TelemetryDatasourceSpec{
		Name: d.Name, Kind: d.Kind, K8SScope: s.K8sScope, K8SCluster: s.K8sCluster, Env: s.Env,
		Description: d.Description, Enabled: d.Enabled,
	}
	if d.Signal != tc.SignalLink {
		headers := make(map[string]string, len(s.Connection.HeaderNames))
		for _, name := range s.Connection.HeaderNames {
			headers[name] = biz.HeaderMask
		}
		spec.Connection = &v1.TelemetryConnection{
			Url: s.Connection.URL, AuthType: s.Connection.AuthType, Username: s.Connection.Username, Headers: headers,
			TimeoutMs: s.Connection.TimeoutMs, TlsSkipVerify: s.Connection.TLSSkipVerify,
		}
		spec.Mapping = &v1.TelemetryMapping{
			Time: s.Mapping.Time, Level: s.Mapping.Level, Message: s.Mapping.Message, Service: s.Mapping.Service, Cluster: s.Mapping.Cluster,
			Namespace: s.Mapping.Namespace, Pod: s.Mapping.Pod, Host: s.Mapping.Host, TraceId: s.Mapping.TraceID,
		}
		spec.Limits = toProtoLimits(s.Limits)
	}
	if s.ES != nil {
		spec.Es = &v1.TelemetryEsSpec{Index: s.ES.Index, Flavor: s.ES.Flavor}
	}
	if s.Loki != nil {
		spec.Loki = &v1.TelemetryLokiSpec{Parser: s.Loki.Parser, Tenant: s.Loki.Tenant}
	}
	if s.ClickHouse != nil {
		spec.Clickhouse = &v1.TelemetryClickhouseSpec{
			Database: s.ClickHouse.Database, Table: s.ClickHouse.Table, Schema: s.ClickHouse.Schema,
			AttrsColumn: s.ClickHouse.AttrsColumn, ResourceColumn: s.ClickHouse.ResourceColumn,
		}
	}
	if s.Tempo != nil {
		spec.Tempo = &v1.TelemetryTempoSpec{Tenant: s.Tempo.Tenant}
	}
	if s.Link != nil {
		spec.Link = &v1.TelemetryLinkSpec{LogUrlTemplate: s.Link.LogURLTemplate, TraceUrlTemplate: s.Link.TraceURLTemplate}
	}
	return spec
}

func toProtoDatasource(d *biz.Datasource) *v1.TelemetryDatasource {
	return &v1.TelemetryDatasource{
		Id: d.ID, Spec: toProtoDatasourceSpec(d), Signal: d.Signal, HasSecret: d.HasSecret,
		HealthStatus: d.HealthStatus, HealthError: d.HealthError, HealthLatencyMs: d.HealthLatencyMs, HealthTime: protoTime(d.HealthTime),
		Capabilities: toProtoCapabilities(tc.CapabilitiesOf(d.Kind)), Version: d.Version,
		CreateTime: timestamppb.New(d.CreateTime), UpdateTime: timestamppb.New(d.UpdateTime),
		UpdateUserId: d.UpdateUser, UpdateUserName: d.UpdateUserName,
	}
}

// ListTelemetryDatasources implements proto TelemetryDatasourceService/ListTelemetryDatasources.
func (s *DatasourceService) ListTelemetryDatasources(ctx context.Context, req *v1.ListTelemetryDatasourcesRequest) (*v1.ListTelemetryDatasourcesResponse, error) {
	items, total, err := s.uc.List(ctx, biz.DatasourceFilter{Keyword: req.Keyword, Signal: req.Signal, Kind: req.Kind, Enabled: req.Enabled},
		req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListTelemetryDatasourcesResponse{Items: make([]*v1.TelemetryDatasource, 0, len(items)), Total: total}
	for _, d := range items {
		resp.Items = append(resp.Items, toProtoDatasource(d))
	}
	return resp, nil
}

// GetTelemetryDatasource implements proto TelemetryDatasourceService/GetTelemetryDatasource.
func (s *DatasourceService) GetTelemetryDatasource(ctx context.Context, req *v1.GetTelemetryDatasourceRequest) (*v1.GetTelemetryDatasourceResponse, error) {
	d, err := s.uc.Get(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetTelemetryDatasourceResponse{Datasource: toProtoDatasource(d)}, nil
}

// CreateTelemetryDatasource implements proto TelemetryDatasourceService/CreateTelemetryDatasource.
func (s *DatasourceService) CreateTelemetryDatasource(ctx context.Context, req *v1.CreateTelemetryDatasourceRequest) (*v1.CreateTelemetryDatasourceResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	d, err := s.uc.Create(ctx, caller, toDatasourceInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateTelemetryDatasourceResponse{Datasource: toProtoDatasource(d)}, nil
}

// UpdateTelemetryDatasource implements proto TelemetryDatasourceService/UpdateTelemetryDatasource.
func (s *DatasourceService) UpdateTelemetryDatasource(ctx context.Context, req *v1.UpdateTelemetryDatasourceRequest) (*v1.UpdateTelemetryDatasourceResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	d, err := s.uc.Update(ctx, caller, req.GetId(), toDatasourceInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateTelemetryDatasourceResponse{Datasource: toProtoDatasource(d)}, nil
}

// DeleteTelemetryDatasource implements proto TelemetryDatasourceService/DeleteTelemetryDatasource.
func (s *DatasourceService) DeleteTelemetryDatasource(ctx context.Context, req *v1.DeleteTelemetryDatasourceRequest) (*v1.DeleteTelemetryDatasourceResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, caller, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteTelemetryDatasourceResponse{}, nil
}

// TestTelemetryDatasourceConfig implements proto TelemetryDatasourceService/TestTelemetryDatasourceConfig.
func (s *DatasourceService) TestTelemetryDatasourceConfig(ctx context.Context, req *v1.TestTelemetryDatasourceConfigRequest) (*v1.TestTelemetryDatasourceConfigResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.TestConfig(ctx, caller, toDatasourceInput(req.GetSpec()), req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.TestTelemetryDatasourceConfigResponse{Ok: res.OK, LatencyMs: res.LatencyMs, Error: res.Error}, nil
}

// TestTelemetryDatasource implements proto TelemetryDatasourceService/TestTelemetryDatasource.
func (s *DatasourceService) TestTelemetryDatasource(ctx context.Context, req *v1.TestTelemetryDatasourceRequest) (*v1.TestTelemetryDatasourceResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	res, err := s.uc.Test(ctx, caller, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.TestTelemetryDatasourceResponse{Ok: res.OK, LatencyMs: res.LatencyMs, Error: res.Error}, nil
}

// ListTelemetryDatasourceOptions implements proto TelemetryDatasourceService/ListTelemetryDatasourceOptions.
func (s *DatasourceService) ListTelemetryDatasourceOptions(ctx context.Context, req *v1.ListTelemetryDatasourceOptionsRequest) (*v1.ListTelemetryDatasourceOptionsResponse, error) {
	caller, err := callerOf(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.Options(ctx, caller, req.GetSignal())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListTelemetryDatasourceOptionsResponse{Items: make([]*v1.TelemetryDatasourceOption, 0, len(items))}
	for _, o := range items {
		resp.Items = append(resp.Items, &v1.TelemetryDatasourceOption{
			Id: o.ID, Name: o.Name, Signal: o.Signal, Kind: o.Kind, Env: o.Env, Capabilities: toProtoCapabilities(o.Capabilities),
			HealthStatus: o.HealthStatus, Limits: toProtoLimits(o.Limits), MappedFields: o.MappedFields,
		})
	}
	return resp, nil
}

// ListTelemetryDatasourceNames implements proto TelemetryDatasourceService/ListTelemetryDatasourceNames.
func (s *DatasourceService) ListTelemetryDatasourceNames(ctx context.Context, req *v1.ListTelemetryDatasourceNamesRequest) (*v1.ListTelemetryDatasourceNamesResponse, error) {
	items, err := s.uc.Names(ctx, req.GetSignal())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListTelemetryDatasourceNamesResponse{Items: make([]*v1.TelemetryDatasourceName, 0, len(items))}
	for _, d := range items {
		resp.Items = append(resp.Items, &v1.TelemetryDatasourceName{Id: d.ID, Name: d.Name, Signal: d.Signal, Kind: d.Kind, Enabled: d.Enabled})
	}
	return resp, nil
}
