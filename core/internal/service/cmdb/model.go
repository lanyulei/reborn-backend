// Package service 实现 api/cmdb/v1 生成的服务接口：参数编排、proto ↔ DO 转换、
// 操作者提取；业务规则全部在 biz。
package service

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"unicode/utf8"

	v1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	kitoperator "github.com/lanyulei/reborn/backend/kit/operator"

	"github.com/go-kratos/kratos/v3/transport"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// maxRequestIDBytes 请求 ID 的落库列宽：cmdb_ci_history / cmdb_schema_audit 的 request_id 均为
// varchar(64)（migrations 0032、0040）。
const maxRequestIDBytes = 64

// requestIDHeader 客户端 / 网关透传请求 ID 的头。
const requestIDHeader = "X-Request-Id"

// actorFromContext 取操作者（JWT 用户 ID）与请求 ID（X-Request-Id 头；没带则用服务端请求 ID）。
func actorFromContext(ctx context.Context) (biz.Actor, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return biz.Actor{}, err
	}
	actor := biz.Actor{UserID: userID}
	if tr, ok := transport.FromServerContext(ctx); ok && tr != nil {
		actor.RequestID = requestID(tr.RequestHeader().Get(requestIDHeader))
	}
	// 客户端 / 网关没带请求 ID 时用服务端的（= 这次调用在操作日志里那一行的 ID），变更历史就能对回操作日志。
	if actor.RequestID == "" {
		actor.RequestID = kitoperator.RequestID(ctx)
	}
	return actor, nil
}

// requestID 请求头的落库取值：剔除非法 UTF-8（PG 的 varchar 拒绝 22021），再按 UTF-8 边界截断到列宽。
// 请求 ID 由客户端 / 网关任意给出、没有中间件归一化：超长或不合法的值会让每个写接口在写变更历史时
// 整个事务回滚成 500（模型 / 字段变更的审计则是写失败被吞掉），等于用一个头就能让 CMDB 不可写。
func requestID(raw string) string {
	s := strings.ToValidUTF8(raw, "")
	if len(s) <= maxRequestIDBytes {
		return s
	}
	// 切点落在多字节序列中间（切点处的字节不是 rune 首字节）就回退到 rune 边界。看切点而不是末字节：
	// 切点恰好落在一个 rune 的首字节之后时，末字节本身就是首字节，但留下的是半截序列，同样非法。
	cut := maxRequestIDBytes
	for !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

// CmdbModelService 实现 CmdbModelServiceServer。
type CmdbModelService struct {
	uc    *biz.ModelUsecase
	guard scopeGuard
}

// NewCmdbModelService new a CmdbModelService.
func NewCmdbModelService(uc *biz.ModelUsecase, scopes *biz.ScopeUsecase) *CmdbModelService {
	return &CmdbModelService{uc: uc, guard: newScopeGuard(scopes)}
}

// ListModels implements proto CmdbModelService/ListModels.
func (s *CmdbModelService) ListModels(ctx context.Context, req *v1.ListModelsRequest) (*v1.ListModelsResponse, error) {
	items, total, err := s.uc.ListModels(ctx, biz.ModelFilter{
		Keyword: req.GetKeyword(), Category: req.GetCategory(), Status: req.Status,
	}, req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListModelsResponse{Items: make([]*v1.CmdbModel, 0, len(items)), Total: total}
	for _, m := range items {
		resp.Items = append(resp.Items, toProtoModel(m))
	}
	return resp, nil
}

// GetModel implements proto CmdbModelService/GetModel.
func (s *CmdbModelService) GetModel(ctx context.Context, req *v1.GetModelRequest) (*v1.GetModelResponse, error) {
	m, fields, types, err := s.uc.GetModel(ctx, req.GetCode())
	if err != nil {
		return nil, err
	}
	resp := &v1.GetModelResponse{Model: toProtoModel(m)}
	for _, f := range fields {
		resp.Fields = append(resp.Fields, toProtoField(f))
	}
	for _, t := range types {
		resp.RelationTypes = append(resp.RelationTypes, toProtoRelationType(t))
	}
	rules, err := s.uc.ListUniqueRules(ctx, req.GetCode())
	if err != nil {
		return nil, err
	}
	for _, r := range rules {
		resp.UniqueRules = append(resp.UniqueRules, toProtoUniqueRule(r))
	}
	return resp, nil
}

// CreateModel implements proto CmdbModelService/CreateModel.
func (s *CmdbModelService) CreateModel(ctx context.Context, req *v1.CreateModelRequest) (*v1.CreateModelResponse, error) {
	m, err := s.uc.CreateModel(withActor(ctx), &biz.Model{
		Code: req.GetCode(), Name: req.GetName(), Category: req.GetCategory(),
		Icon: req.GetIcon(), Description: req.GetDescription(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateModelResponse{Model: toProtoModel(m)}, nil
}

// UpdateModel implements proto CmdbModelService/UpdateModel.
func (s *CmdbModelService) UpdateModel(ctx context.Context, req *v1.UpdateModelRequest) (*v1.UpdateModelResponse, error) {
	m, err := s.uc.UpdateModel(withActor(ctx), req.GetCode(), biz.ModelUpdate{
		Name: req.Name, Category: req.Category, Icon: req.Icon, Description: req.Description, Status: req.Status,
	})
	if err != nil {
		return nil, err
	}
	return &v1.UpdateModelResponse{Model: toProtoModel(m)}, nil
}

// DeleteModel implements proto CmdbModelService/DeleteModel.
func (s *CmdbModelService) DeleteModel(ctx context.Context, req *v1.DeleteModelRequest) (*v1.DeleteModelResponse, error) {
	if err := s.uc.DeleteModel(withActor(ctx), req.GetCode()); err != nil {
		return nil, err
	}
	return &v1.DeleteModelResponse{}, nil
}

// CreateField implements proto CmdbModelService/CreateField.
func (s *CmdbModelService) CreateField(ctx context.Context, req *v1.CreateFieldRequest) (*v1.CreateFieldResponse, error) {
	f, err := s.uc.CreateField(withActor(ctx), &biz.Field{
		ModelCode: req.GetModelCode(), Code: req.GetCode(), Name: req.GetName(), Type: req.GetType(),
		Required: req.GetRequired(), Unique: req.GetUnique(), EnumValues: req.GetEnumValues(), EnumLabels: req.GetEnumLabels(), RefModel: req.GetRefModel(),
		Rule: ruleFromProto(req.GetRule()), Owner: req.GetOwner(), ListVisible: req.GetListVisible(), Sort: req.GetSort(),
		Description: req.GetDescription(), Indexed: req.GetIndexed(), Sensitive: req.GetSensitive(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateFieldResponse{Field: toProtoField(f)}, nil
}

// UpdateField implements proto CmdbModelService/UpdateField.
func (s *CmdbModelService) UpdateField(ctx context.Context, req *v1.UpdateFieldRequest) (*v1.UpdateFieldResponse, error) {
	upd := biz.FieldUpdate{
		Name: req.Name, Required: req.Required, Unique: req.Unique, Owner: req.Owner,
		ListVisible: req.ListVisible, Sort: req.Sort, Description: req.Description, Indexed: req.Indexed, Sensitive: req.Sensitive,
	}
	if len(req.GetEnumValues()) > 0 {
		values := req.GetEnumValues()
		upd.EnumValues = &values
		// 展示值随枚举组整组替换（proto3 map 无 presence，未提供即清空）
		labels := req.GetEnumLabels()
		upd.EnumLabels = &labels
	}
	if req.Rule != nil {
		rule := ruleFromProto(req.GetRule())
		upd.Rule = &rule
	}
	f, err := s.uc.UpdateField(withActor(ctx), req.GetModelCode(), req.GetId(), upd)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateFieldResponse{Field: toProtoField(f)}, nil
}

// DeleteField implements proto CmdbModelService/DeleteField.
func (s *CmdbModelService) DeleteField(ctx context.Context, req *v1.DeleteFieldRequest) (*v1.DeleteFieldResponse, error) {
	if err := s.uc.DeprecateField(withActor(ctx), req.GetModelCode(), req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteFieldResponse{}, nil
}

// CreateUniqueRule implements proto CmdbModelService/CreateUniqueRule.
func (s *CmdbModelService) CreateUniqueRule(ctx context.Context, req *v1.CreateUniqueRuleRequest) (*v1.CreateUniqueRuleResponse, error) {
	r, err := s.uc.CreateUniqueRule(withActor(ctx), &biz.UniqueRule{
		ModelCode: req.GetModelCode(), Name: req.GetName(), FieldCodes: req.GetFieldCodes(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateUniqueRuleResponse{Rule: toProtoUniqueRule(r)}, nil
}

// UpdateUniqueRule implements proto CmdbModelService/UpdateUniqueRule.
func (s *CmdbModelService) UpdateUniqueRule(ctx context.Context, req *v1.UpdateUniqueRuleRequest) (*v1.UpdateUniqueRuleResponse, error) {
	upd := biz.UniqueRuleUpdate{Name: req.Name}
	// proto3 repeated 无 presence：非空即整组替换（规则至少 1 个字段，空组无合法含义）。
	if codes := req.GetFieldCodes(); len(codes) > 0 {
		upd.FieldCodes = &codes
	}
	r, err := s.uc.UpdateUniqueRule(withActor(ctx), req.GetModelCode(), req.GetId(), upd)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateUniqueRuleResponse{Rule: toProtoUniqueRule(r)}, nil
}

// DeleteUniqueRule implements proto CmdbModelService/DeleteUniqueRule.
func (s *CmdbModelService) DeleteUniqueRule(ctx context.Context, req *v1.DeleteUniqueRuleRequest) (*v1.DeleteUniqueRuleResponse, error) {
	if err := s.uc.DeleteUniqueRule(withActor(ctx), req.GetModelCode(), req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteUniqueRuleResponse{}, nil
}

// CheckUniqueRule implements proto CmdbModelService/CheckUniqueRule：重复组数对所有调用者可见
// （否则无法判断规则能否建立）；资源名称样例只给数据范围不受限的调用者——重复的资源可能
// 落在其可见范围之外。
func (s *CmdbModelService) CheckUniqueRule(ctx context.Context, req *v1.CheckUniqueRuleRequest) (*v1.CheckUniqueRuleResponse, error) {
	groups, samples, err := s.uc.CheckUniqueRule(ctx, req.GetModelCode(), req.GetFieldCodes())
	if err != nil {
		return nil, err
	}
	scope, err := s.guard.resolve(ctx)
	if err != nil {
		return nil, err
	}
	resp := &v1.CheckUniqueRuleResponse{ConflictGroups: groups, Samples: make([]*v1.UniqueConflict, 0, len(samples))}
	for _, c := range samples {
		item := &v1.UniqueConflict{Count: c.Count}
		if scope.Unrestricted {
			item.Names = c.Names
		}
		resp.Samples = append(resp.Samples, item)
	}
	return resp, nil
}

// ListRelationTypes implements proto CmdbModelService/ListRelationTypes.
func (s *CmdbModelService) ListRelationTypes(ctx context.Context, req *v1.ListRelationTypesRequest) (*v1.ListRelationTypesResponse, error) {
	items, err := s.uc.ListRelationTypes(ctx, req.GetModelCode())
	if err != nil {
		return nil, err
	}
	resp := &v1.ListRelationTypesResponse{Items: make([]*v1.CmdbRelationType, 0, len(items))}
	for _, t := range items {
		resp.Items = append(resp.Items, toProtoRelationType(t))
	}
	return resp, nil
}

// CreateRelationType implements proto CmdbModelService/CreateRelationType.
func (s *CmdbModelService) CreateRelationType(ctx context.Context, req *v1.CreateRelationTypeRequest) (*v1.CreateRelationTypeResponse, error) {
	t, err := s.uc.CreateRelationType(withActor(ctx), &biz.RelationType{
		Code: req.GetCode(), Name: req.GetName(), ForwardName: req.GetForwardName(), BackwardName: req.GetBackwardName(),
		SrcModel: req.GetSrcModel(), DstModel: req.GetDstModel(), Cardinality: req.GetCardinality(),
		OnDelete: req.GetOnDelete(), Description: req.GetDescription(),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateRelationTypeResponse{RelationType: toProtoRelationType(t)}, nil
}

// UpdateRelationType implements proto CmdbModelService/UpdateRelationType.
func (s *CmdbModelService) UpdateRelationType(ctx context.Context, req *v1.UpdateRelationTypeRequest) (*v1.UpdateRelationTypeResponse, error) {
	t, err := s.uc.UpdateRelationType(withActor(ctx), req.GetCode(), biz.RelationTypeUpdate{
		Name: req.Name, ForwardName: req.ForwardName, BackwardName: req.BackwardName, OnDelete: req.OnDelete, Description: req.Description,
	})
	if err != nil {
		return nil, err
	}
	return &v1.UpdateRelationTypeResponse{RelationType: toProtoRelationType(t)}, nil
}

// DeleteRelationType implements proto CmdbModelService/DeleteRelationType.
func (s *CmdbModelService) DeleteRelationType(ctx context.Context, req *v1.DeleteRelationTypeRequest) (*v1.DeleteRelationTypeResponse, error) {
	if err := s.uc.DeleteRelationType(withActor(ctx), req.GetCode()); err != nil {
		return nil, err
	}
	return &v1.DeleteRelationTypeResponse{}, nil
}

// GetModelView implements proto CmdbModelService/GetModelView.
func (s *CmdbModelService) GetModelView(ctx context.Context, req *v1.GetModelViewRequest) (*v1.GetModelViewResponse, error) {
	sections, configured, err := s.uc.GetView(ctx, req.GetModelCode())
	if err != nil {
		return nil, err
	}
	return &v1.GetModelViewResponse{ModelCode: req.GetModelCode(), Configured: configured, Sections: toProtoSections(sections)}, nil
}

// UpdateModelView implements proto CmdbModelService/UpdateModelView.
func (s *CmdbModelService) UpdateModelView(ctx context.Context, req *v1.UpdateModelViewRequest) (*v1.UpdateModelViewResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	sections := make([]biz.ViewSection, 0, len(req.GetSections()))
	for _, sec := range req.GetSections() {
		sections = append(sections, biz.ViewSection{
			Type: sec.GetType(), Title: sec.GetTitle(), Fields: sec.GetFields(), RelationType: sec.GetRelationType(),
			Direction: sec.GetDirection(), Columns: sec.GetColumns(), Collapsed: sec.GetCollapsed(),
		})
	}
	saved, err := s.uc.UpdateView(ctx, actor, req.GetModelCode(), sections)
	if err != nil {
		return nil, err
	}
	return &v1.UpdateModelViewResponse{Sections: toProtoSections(saved)}, nil
}

// ExportSchema implements proto CmdbModelService/ExportSchema：模型定义包经 JSON 往返转成 Struct（json 标签即契约）。
func (s *CmdbModelService) ExportSchema(ctx context.Context, req *v1.ExportSchemaRequest) (*v1.ExportSchemaResponse, error) {
	bundle, err := s.uc.ExportSchema(ctx, req.GetCodes())
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(bundle)
	if err != nil {
		return nil, err
	}
	st := &structpb.Struct{}
	if err := protojson.Unmarshal(raw, st); err != nil {
		return nil, err
	}
	return &v1.ExportSchemaResponse{Bundle: st}, nil
}

// ImportSchema implements proto CmdbModelService/ImportSchema。包里未知的键一律拒绝：手工改坏的包（拼错键名）
// 若静默忽略，会以「不变」的假象通过试运行。
func (s *CmdbModelService) ImportSchema(ctx context.Context, req *v1.ImportSchemaRequest) (*v1.ImportSchemaResponse, error) {
	actor, err := actorFromContext(ctx)
	if err != nil {
		return nil, err
	}
	raw, err := protojson.Marshal(req.GetBundle())
	if err != nil {
		return nil, err
	}
	var bundle biz.SchemaBundle
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&bundle); err != nil {
		return nil, biz.SchemaBundleMalformed(err)
	}
	res, err := s.uc.ImportSchema(ctx, actor, &bundle, req.GetDryRun())
	if err != nil {
		return nil, err
	}
	resp := &v1.ImportSchemaResponse{
		Applied: res.Applied, Changes: make([]*v1.SchemaChange, 0, len(res.Changes)),
		Created: res.Created, Updated: res.Updated, Unchanged: res.Unchanged,
		Conflicts: res.Conflicts, Skipped: res.Skipped, Error: res.Error,
	}
	for _, c := range res.Changes {
		resp.Changes = append(resp.Changes, &v1.SchemaChange{
			TargetType: c.TargetType, ModelCode: c.ModelCode, Code: c.Code, Kind: c.Kind,
			Changed: c.Changed, Reason: c.Reason, Applied: c.Applied,
		})
	}
	return resp, nil
}

func toProtoSections(sections []biz.ViewSection) []*v1.ViewSection {
	out := make([]*v1.ViewSection, 0, len(sections))
	for _, sec := range sections {
		p := &v1.ViewSection{Type: sec.Type, Fields: sec.Fields, Columns: sec.Columns, Collapsed: sec.Collapsed}
		if sec.Title != "" {
			p.Title = &sec.Title
		}
		if sec.RelationType != "" {
			rt := sec.RelationType
			p.RelationType = &rt
		}
		if sec.Direction != "" {
			d := sec.Direction
			p.Direction = &d
		}
		out = append(out, p)
	}
	return out
}

func toProtoModel(m *biz.Model) *v1.CmdbModel {
	return &v1.CmdbModel{
		Code: m.Code, Name: m.Name, Category: m.Category, Icon: m.Icon, Description: m.Description,
		Status: m.Status, Builtin: m.Builtin, CiCount: m.CICount,
		CreateTime: timestamppb.New(m.CreateTime), UpdateTime: timestamppb.New(m.UpdateTime),
	}
}

func toProtoUniqueRule(r *biz.UniqueRule) *v1.CmdbUniqueRule {
	return &v1.CmdbUniqueRule{
		Id: r.ID, ModelCode: r.ModelCode, Name: r.Name, FieldCodes: r.FieldCodes,
		CreateTime: timestamppb.New(r.CreateTime), UpdateTime: timestamppb.New(r.UpdateTime),
	}
}

func toProtoField(f *biz.Field) *v1.CmdbField {
	return &v1.CmdbField{
		Id: f.ID, ModelCode: f.ModelCode, Code: f.Code, Name: f.Name, Type: f.Type, Required: f.Required, Unique: f.Unique,
		EnumValues: f.EnumValues, EnumLabels: f.EnumLabels, RefModel: f.RefModel, Rule: ruleToProto(f.Rule), Owner: f.Owner, ListVisible: f.ListVisible,
		Sort: f.Sort, Description: f.Description, Deprecated: f.Deprecated, Indexed: f.Indexed, Sensitive: f.Sensitive,
	}
}

func toProtoRelationType(t *biz.RelationType) *v1.CmdbRelationType {
	return &v1.CmdbRelationType{
		Code: t.Code, Name: t.Name, ForwardName: t.ForwardName, BackwardName: t.BackwardName,
		SrcModel: t.SrcModel, DstModel: t.DstModel, Cardinality: t.Cardinality, OnDelete: t.OnDelete,
		Description: t.Description, RelationCount: t.RelationCount,
	}
}

func ruleFromProto(r *v1.FieldRule) biz.FieldRule {
	if r == nil {
		return biz.FieldRule{}
	}
	rule := biz.FieldRule{Pattern: r.Pattern, Min: r.Min, Max: r.Max, MinLen: r.MinLen, MaxLen: r.MaxLen}
	// 缺省值：JSON null 与未提供同义（= 不设缺省值）。
	if r.Default != nil {
		rule.Default = r.Default.AsInterface()
	}
	return rule
}

func ruleToProto(r biz.FieldRule) *v1.FieldRule {
	if r.IsZero() {
		return nil
	}
	out := &v1.FieldRule{Pattern: r.Pattern, Min: r.Min, Max: r.Max, MinLen: r.MinLen, MaxLen: r.MaxLen}
	if r.Default != nil {
		// 落库的缺省值已是 JSON 形状（字段定义保存时校验过），转换失败只可能是坏数据：不带出，不中断响应。
		if v, err := structpb.NewValue(r.Default); err == nil {
			out.Default = v
		}
	}
	return out
}
