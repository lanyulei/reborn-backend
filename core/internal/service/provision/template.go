package service

import (
	"context"
	"encoding/json"

	v1 "github.com/lanyulei/reborn/backend/core/api/provision/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/provision"
	systemservice "github.com/lanyulei/reborn/backend/core/internal/service/system"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"

	"google.golang.org/protobuf/types/known/timestamppb"
)

// TemplateService 实现 ProvisionTemplateServiceHTTPServer。
type TemplateService struct {
	uc    *biz.TemplateUsecase
	plane *biz.PlaneUsecase
}

// NewTemplateService new a TemplateService.
func NewTemplateService(uc *biz.TemplateUsecase, plane *biz.PlaneUsecase) *TemplateService {
	return &TemplateService{uc: uc, plane: plane}
}

func toTemplateInput(spec *v1.ProvisionTemplateSpec) biz.TemplateInput {
	return biz.TemplateInput{
		Name: spec.GetName(), Layer: spec.GetLayer(), Category: spec.GetCategory(), Description: spec.GetDescription(),
		ApplyRoles: spec.GetApplyRoles(), Enabled: spec.GetEnabled(),
	}
}

func toProtoTemplate(t *biz.Template) *v1.ProvisionTemplate {
	return &v1.ProvisionTemplate{
		Id: t.ID,
		Spec: &v1.ProvisionTemplateSpec{
			Name: t.Name, Layer: t.Layer, Description: t.Description, Enabled: t.Enabled,
			Category: t.Category, ApplyRoles: t.ApplyRoles,
		},
		Version: t.Version, CreateTime: timestamppb.New(t.CreateTime), UpdateTime: timestamppb.New(t.UpdateTime),
		Builtin: t.Builtin, LatestVersionId: t.LatestVersionID, LatestLabel: t.LatestLabel, VersionCount: t.VersionCount,
	}
}

// toVarRule 接口里的取值规则 → 契约结构；各项都是零值时按「没有规则」处理（契约不接受空规则）。
func toVarRule(r *v1.ProvisionVariableRule) *pc.VarRule {
	if r == nil {
		return nil
	}
	out := pc.VarRule{
		MinLen: int(r.GetMinLen()), MaxLen: int(r.GetMaxLen()), Pattern: r.GetPattern(), Min: r.Min, Max: r.Max,
		MinItems: int(r.GetMinItems()), MaxItems: int(r.GetMaxItems()),
	}
	if out == (pc.VarRule{}) {
		return nil
	}
	return &out
}

func toProtoVarRule(r *pc.VarRule) *v1.ProvisionVariableRule {
	if r == nil {
		return nil
	}
	return &v1.ProvisionVariableRule{
		MinLen: ruleInt(r.MinLen), MaxLen: ruleInt(r.MaxLen), Pattern: r.Pattern, Min: r.Min, Max: r.Max,
		MinItems: ruleInt(r.MinItems), MaxItems: ruleInt(r.MaxItems),
	}
}

// ruleInt 规则里的长度 / 条数 → 接口的 int32（契约限定在 0..4096 之内，这里夹一下只为转换不溢出）。
func ruleInt(n int) int32 { return int32(min(max(n, 0), 1<<30)) }

// toPricing 接口里的估价规则 → 契约结构；不传或一条规则都没有 = 不估价（nil）。合法性由 biz 校验。
func toPricing(p *v1.ProvisionPricing) *pc.Pricing {
	if p == nil || len(p.GetItems()) == 0 {
		return nil
	}
	out := &pc.Pricing{Currency: p.GetCurrency(), Items: make([]pc.PriceItem, 0, len(p.GetItems()))}
	for _, it := range p.GetItems() {
		out.Items = append(out.Items, pc.PriceItem{
			Resource: it.GetResource(), Attribute: it.GetAttribute(), Prices: it.GetPrices(), Monthly: it.GetMonthly(), Label: it.GetLabel(),
		})
	}
	return out
}

func toProtoPricing(p *pc.Pricing) *v1.ProvisionPricing {
	if p == nil {
		return nil
	}
	out := &v1.ProvisionPricing{Currency: p.Currency, Items: make([]*v1.ProvisionPriceItem, 0, len(p.Items))}
	for _, it := range p.Items {
		out.Items = append(out.Items, &v1.ProvisionPriceItem{
			Resource: it.Resource, Attribute: it.Attribute, Prices: it.Prices, Monthly: it.Monthly, Label: it.Label,
		})
	}
	return out
}

// toVariables 接口里的变量定义 → 契约结构；缺省值与候选值是 JSON 字面量文本，合法性由 biz 校验。
func toVariables(in []*v1.ProvisionVariable) []pc.Variable {
	out := make([]pc.Variable, 0, len(in))
	for _, v := range in {
		item := pc.Variable{
			Name: v.GetName(), Type: v.GetType(), Label: v.GetLabel(), Help: v.GetHelp(), Required: v.GetRequired(),
			Sensitive: v.GetSensitive(), Immutable: v.GetImmutable(), Group: v.GetGroup(), Rule: toVarRule(v.GetRule()),
		}
		if d := v.GetDefaultValue(); d != "" {
			item.Default = json.RawMessage(d)
		}
		for _, o := range v.GetOptions() {
			item.Options = append(item.Options, pc.VarOption{Label: o.GetLabel(), Value: json.RawMessage(o.GetValue())})
		}
		if c := v.GetShowIf(); c != nil {
			item.ShowIf = &pc.VarCondition{Variable: c.GetVariable(), Values: make([]json.RawMessage, 0, len(c.GetValues()))}
			for _, val := range c.GetValues() {
				item.ShowIf.Values = append(item.ShowIf.Values, json.RawMessage(val))
			}
		}
		if src := v.GetOptionsSource(); src != nil {
			item.OptionsSource = &pc.VarOptionsSource{Query: src.GetQuery(), Param: src.GetParam()}
		}
		out = append(out, item)
	}
	return out
}

func toProtoVariables(in []pc.Variable) []*v1.ProvisionVariable {
	out := make([]*v1.ProvisionVariable, 0, len(in))
	for _, v := range in {
		item := &v1.ProvisionVariable{
			Name: v.Name, Type: v.Type, Label: v.Label, Help: v.Help, Required: v.Required, Sensitive: v.Sensitive,
			Immutable: v.Immutable, DefaultValue: string(v.Default), Group: v.Group, Rule: toProtoVarRule(v.Rule),
		}
		for _, o := range v.Options {
			item.Options = append(item.Options, &v1.ProvisionVariableOption{Label: o.Label, Value: string(o.Value)})
		}
		if c := v.ShowIf; c != nil {
			item.ShowIf = &v1.ProvisionVariableCondition{Variable: c.Variable, Values: make([]string, 0, len(c.Values))}
			for _, val := range c.Values {
				item.ShowIf.Values = append(item.ShowIf.Values, string(val))
			}
		}
		if src := v.OptionsSource; src != nil {
			item.OptionsSource = &v1.ProvisionVariableSource{Query: src.Query, Param: src.Param}
		}
		out = append(out, item)
	}
	return out
}

// maxProtoDiagnostics 模板版本响应里至多带多少条校验诊断（错误在前）。
const maxProtoDiagnostics = 100

func toProtoTemplateVersion(v *biz.TemplateVersion) *v1.ProvisionTemplateVersion {
	out := &v1.ProvisionTemplateVersion{
		Id: v.ID, TemplateId: v.TemplateID, Label: v.Label, Note: v.Note, Files: v.Files, FilesSha256: v.FilesSHA256,
		Variables: toProtoVariables(v.Variables), Providers: v.Providers, ProtectedTypes: v.ProtectedTypes, RunTimeoutS: v.RunTimeoutS,
		CreateTime: timestamppb.New(v.CreateTime), CreateUser: v.CreateUser,
		Pricing: toProtoPricing(v.Pricing), ValidateStatus: v.ValidateStatus, ValidateTime: protoTime(v.ValidateTime),
	}
	for i := range v.ValidateReport {
		d := &v.ValidateReport[i]
		if d.Severity == "error" {
			out.ValidationErrors++
		} else {
			out.ValidationWarnings++
		}
		if len(out.Diagnostics) < maxProtoDiagnostics {
			out.Diagnostics = append(out.Diagnostics, &v1.ProvisionDiagnostic{
				Severity: d.Severity, Summary: d.Summary, Detail: d.Detail, File: d.File, Line: d.Line, Column: d.Column,
			})
		}
	}
	return out
}

// ListProvisionTemplates implements proto ProvisionTemplateService/ListProvisionTemplates.
func (s *TemplateService) ListProvisionTemplates(ctx context.Context, req *v1.ListProvisionTemplatesRequest) (*v1.ListProvisionTemplatesResponse, error) {
	items, total, err := s.uc.List(ctx, biz.TemplateFilter{
		Keyword: req.GetKeyword(), Layer: req.GetLayer(), Category: req.GetCategory(), BuiltinOnly: req.GetBuiltinOnly(),
		EnabledOnly: req.GetEnabledOnly(), Page: req.GetPage(), PageSize: int64(req.GetPageSize()),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionTemplatesResponse{Items: make([]*v1.ProvisionTemplate, 0, len(items)), Total: total}
	for _, t := range items {
		resp.Items = append(resp.Items, toProtoTemplate(t))
	}
	return resp, nil
}

// GetProvisionTemplate implements proto ProvisionTemplateService/GetProvisionTemplate.
func (s *TemplateService) GetProvisionTemplate(ctx context.Context, req *v1.GetProvisionTemplateRequest) (*v1.GetProvisionTemplateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.Get(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionTemplateResponse{Template: toProtoTemplate(t)}, nil
}

// CreateProvisionTemplate implements proto ProvisionTemplateService/CreateProvisionTemplate.
func (s *TemplateService) CreateProvisionTemplate(ctx context.Context, req *v1.CreateProvisionTemplateRequest) (*v1.CreateProvisionTemplateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.Create(ctx, userID, toTemplateInput(req.GetSpec()))
	if err != nil {
		return nil, err
	}
	return &v1.CreateProvisionTemplateResponse{Template: toProtoTemplate(t)}, nil
}

// UpdateProvisionTemplate implements proto ProvisionTemplateService/UpdateProvisionTemplate.
func (s *TemplateService) UpdateProvisionTemplate(ctx context.Context, req *v1.UpdateProvisionTemplateRequest) (*v1.UpdateProvisionTemplateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.Update(ctx, userID, req.GetId(), toTemplateInput(req.GetSpec()), req.GetVersion())
	if err != nil {
		return nil, err
	}
	return &v1.UpdateProvisionTemplateResponse{Template: toProtoTemplate(t)}, nil
}

// DeleteProvisionTemplate implements proto ProvisionTemplateService/DeleteProvisionTemplate.
func (s *TemplateService) DeleteProvisionTemplate(ctx context.Context, req *v1.DeleteProvisionTemplateRequest) (*v1.DeleteProvisionTemplateResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, userID, req.GetId()); err != nil {
		return nil, err
	}
	return &v1.DeleteProvisionTemplateResponse{}, nil
}

// CreateProvisionTemplateVersion implements proto ProvisionTemplateService/CreateProvisionTemplateVersion.
func (s *TemplateService) CreateProvisionTemplateVersion(ctx context.Context, req *v1.CreateProvisionTemplateVersionRequest) (*v1.CreateProvisionTemplateVersionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, warnings, err := s.uc.CreateVersion(ctx, userID, req.GetTemplateId(), biz.TemplateVersionInput{
		Label: req.GetLabel(), Note: req.GetNote(), Files: req.GetFiles(), Variables: toVariables(req.GetVariables()),
		Providers: req.GetProviders(), ProtectedTypes: req.GetProtectedTypes(), RunTimeoutS: req.GetRunTimeoutS(),
		Pricing: toPricing(req.GetPricing()),
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateProvisionTemplateVersionResponse{Version: toProtoTemplateVersion(v), Warnings: toProtoWarnings(warnings)}, nil
}

// ListProvisionTemplateVersions implements proto ProvisionTemplateService/ListProvisionTemplateVersions（不含文件内容）。
func (s *TemplateService) ListProvisionTemplateVersions(ctx context.Context, req *v1.ListProvisionTemplateVersionsRequest) (*v1.ListProvisionTemplateVersionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, total, err := s.uc.ListVersions(ctx, userID, req.GetTemplateId(), req.GetPage(), int64(req.GetPageSize()))
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionTemplateVersionsResponse{Items: make([]*v1.ProvisionTemplateVersion, 0, len(items)), Total: total}
	for _, v := range items {
		resp.Items = append(resp.Items, toProtoTemplateVersion(v))
	}
	return resp, nil
}

// GetProvisionTemplateVersion implements proto ProvisionTemplateService/GetProvisionTemplateVersion.
func (s *TemplateService) GetProvisionTemplateVersion(ctx context.Context, req *v1.GetProvisionTemplateVersionRequest) (*v1.GetProvisionTemplateVersionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, warnings, err := s.uc.GetVersion(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionTemplateVersionResponse{Version: toProtoTemplateVersion(v), Warnings: toProtoWarnings(warnings)}, nil
}

// ListProvisionTemplateCatalog implements proto ProvisionTemplateService/ListProvisionTemplateCatalog。
func (s *TemplateService) ListProvisionTemplateCatalog(ctx context.Context, req *v1.ListProvisionTemplateCatalogRequest) (*v1.ListProvisionTemplateCatalogResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.uc.Catalog(ctx, userID, biz.TemplateFilter{
		Keyword: req.GetKeyword(), Layer: req.GetLayer(), Category: req.GetCategory(), BuiltinOnly: req.GetBuiltinOnly(),
	})
	if err != nil {
		return nil, err
	}
	resp := &v1.ListProvisionTemplateCatalogResponse{Items: make([]*v1.ProvisionTemplate, 0, len(items))}
	for _, t := range items {
		resp.Items = append(resp.Items, toProtoTemplate(t))
	}
	return resp, nil
}

// ValidateProvisionTemplateVersion implements proto ProvisionTemplateService/ValidateProvisionTemplateVersion。
func (s *TemplateService) ValidateProvisionTemplateVersion(ctx context.Context, req *v1.ValidateProvisionTemplateVersionRequest) (*v1.ValidateProvisionTemplateVersionResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, err := s.uc.RequestValidation(ctx, userID, req.GetId())
	if err != nil {
		return nil, err
	}
	v.Files = nil
	return &v1.ValidateProvisionTemplateVersionResponse{Version: toProtoTemplateVersion(v)}, nil
}

// SaveProvisionTemplatePricing implements proto ProvisionTemplateService/SaveProvisionTemplatePricing。
func (s *TemplateService) SaveProvisionTemplatePricing(ctx context.Context, req *v1.SaveProvisionTemplatePricingRequest) (*v1.SaveProvisionTemplatePricingResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	v, err := s.uc.SavePricing(ctx, userID, req.GetId(), toPricing(req.GetPricing()))
	if err != nil {
		return nil, err
	}
	v.Files = nil
	return &v1.SaveProvisionTemplatePricingResponse{Version: toProtoTemplateVersion(v)}, nil
}

// toProtoWarnings 模板版本登记时的提醒。
func toProtoWarnings(in []biz.TemplateWarning) []*v1.ProvisionTemplateWarning {
	out := make([]*v1.ProvisionTemplateWarning, 0, len(in))
	for _, w := range in {
		out = append(out, &v1.ProvisionTemplateWarning{Code: w.Code, Address: w.Address, Detail: w.Detail, File: w.File})
	}
	return out
}

// toOptionsQuery 候选项请求 → 用例入参（纯函数）。给了 stack_id 是在已有的栈上改配置，否则按「新建栈的表单」查
// （云账号、地域、归属项目、环境取请求里的）；以哪个为准、能不能用这个账号查由 biz 按调用者的数据范围判定。
func toOptionsQuery(req *v1.ListProvisionVariableOptionsRequest) biz.OptionsQuery {
	return biz.OptionsQuery{
		VersionID: req.GetVersionId(), Variable: req.GetVariable(), StackID: req.GetStackId(),
		AccountID: req.GetAccountId(), Region: req.GetRegion(), ProjectID: req.GetProjectId(), Production: req.GetProduction(),
		Values: rawValues(req.GetValues()),
	}
}

func toProtoOptionItems(in []pc.OptionItem) []*v1.ProvisionOptionItem {
	out := make([]*v1.ProvisionOptionItem, 0, len(in))
	for _, it := range in {
		out = append(out, &v1.ProvisionOptionItem{Value: it.Value, Label: it.Label, Detail: it.Detail})
	}
	return out
}

// ListProvisionVariableOptions implements proto ProvisionTemplateService/ListProvisionVariableOptions.
func (s *TemplateService) ListProvisionVariableOptions(ctx context.Context, req *v1.ListProvisionVariableOptionsRequest) (*v1.ListProvisionVariableOptionsResponse, error) {
	userID, err := systemservice.UserIDFromContext(ctx)
	if err != nil {
		return nil, err
	}
	items, err := s.plane.VariableOptions(ctx, userID, toOptionsQuery(req))
	if err != nil {
		return nil, err
	}
	return &v1.ListProvisionVariableOptionsResponse{Items: toProtoOptionItems(items)}, nil
}
