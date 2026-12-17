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
	uc *biz.TemplateUsecase
}

// NewTemplateService new a TemplateService.
func NewTemplateService(uc *biz.TemplateUsecase) *TemplateService { return &TemplateService{uc: uc} }

func toTemplateInput(spec *v1.ProvisionTemplateSpec) biz.TemplateInput {
	return biz.TemplateInput{Name: spec.GetName(), Layer: spec.GetLayer(), Description: spec.GetDescription(), Enabled: spec.GetEnabled()}
}

func toProtoTemplate(t *biz.Template) *v1.ProvisionTemplate {
	return &v1.ProvisionTemplate{
		Id:      t.ID,
		Spec:    &v1.ProvisionTemplateSpec{Name: t.Name, Layer: t.Layer, Description: t.Description, Enabled: t.Enabled},
		Version: t.Version, CreateTime: timestamppb.New(t.CreateTime), UpdateTime: timestamppb.New(t.UpdateTime),
	}
}

// toVariables 接口里的变量定义 → 契约结构；缺省值与候选值是 JSON 字面量文本，合法性由 biz 校验。
func toVariables(in []*v1.ProvisionVariable) []pc.Variable {
	out := make([]pc.Variable, 0, len(in))
	for _, v := range in {
		item := pc.Variable{
			Name: v.GetName(), Type: v.GetType(), Label: v.GetLabel(), Help: v.GetHelp(), Required: v.GetRequired(),
			Sensitive: v.GetSensitive(), Immutable: v.GetImmutable(),
		}
		if d := v.GetDefaultValue(); d != "" {
			item.Default = json.RawMessage(d)
		}
		for _, o := range v.GetOptions() {
			item.Options = append(item.Options, pc.VarOption{Label: o.GetLabel(), Value: json.RawMessage(o.GetValue())})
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
			Immutable: v.Immutable, DefaultValue: string(v.Default),
		}
		for _, o := range v.Options {
			item.Options = append(item.Options, &v1.ProvisionVariableOption{Label: o.Label, Value: string(o.Value)})
		}
		out = append(out, item)
	}
	return out
}

func toProtoTemplateVersion(v *biz.TemplateVersion) *v1.ProvisionTemplateVersion {
	return &v1.ProvisionTemplateVersion{
		Id: v.ID, TemplateId: v.TemplateID, Label: v.Label, Note: v.Note, Files: v.Files, FilesSha256: v.FilesSHA256,
		Variables: toProtoVariables(v.Variables), Providers: v.Providers, ProtectedTypes: v.ProtectedTypes, RunTimeoutS: v.RunTimeoutS,
		CreateTime: timestamppb.New(v.CreateTime), CreateUser: v.CreateUser,
	}
}

// ListProvisionTemplates implements proto ProvisionTemplateService/ListProvisionTemplates.
func (s *TemplateService) ListProvisionTemplates(ctx context.Context, req *v1.ListProvisionTemplatesRequest) (*v1.ListProvisionTemplatesResponse, error) {
	items, total, err := s.uc.List(ctx, req.GetKeyword(), req.GetLayer(), req.GetPage(), int64(req.GetPageSize()))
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
	t, err := s.uc.Get(ctx, req.GetId())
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
	})
	if err != nil {
		return nil, err
	}
	return &v1.CreateProvisionTemplateVersionResponse{Version: toProtoTemplateVersion(v), Warnings: toProtoWarnings(warnings)}, nil
}

// ListProvisionTemplateVersions implements proto ProvisionTemplateService/ListProvisionTemplateVersions（不含文件内容）。
func (s *TemplateService) ListProvisionTemplateVersions(ctx context.Context, req *v1.ListProvisionTemplateVersionsRequest) (*v1.ListProvisionTemplateVersionsResponse, error) {
	items, total, err := s.uc.ListVersions(ctx, req.GetTemplateId(), req.GetPage(), int64(req.GetPageSize()))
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
	v, warnings, err := s.uc.GetVersion(ctx, req.GetId())
	if err != nil {
		return nil, err
	}
	return &v1.GetProvisionTemplateVersionResponse{Version: toProtoTemplateVersion(v), Warnings: toProtoWarnings(warnings)}, nil
}

// toProtoWarnings 模板版本登记时的提醒。
func toProtoWarnings(in []biz.TemplateWarning) []*v1.ProvisionTemplateWarning {
	out := make([]*v1.ProvisionTemplateWarning, 0, len(in))
	for _, w := range in {
		out = append(out, &v1.ProvisionTemplateWarning{Code: w.Code, Address: w.Address, Detail: w.Detail, File: w.File})
	}
	return out
}
