package biz

import (
	"context"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// TemplateUsecase 模板与模板版本用例。版本一经登记不可修改、不可删除。
type TemplateUsecase struct {
	k *Kernel
}

// NewTemplateUsecase new a TemplateUsecase.
func NewTemplateUsecase(k *Kernel) *TemplateUsecase { return &TemplateUsecase{k: k} }

// List 分页查询模板。
func (uc *TemplateUsecase) List(ctx context.Context, keyword, layer string, page, pageSize int64) ([]*Template, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.Templates.List(ctx, strings.TrimSpace(keyword), layer, page, pageSize)
}

// Get 查看模板。
func (uc *TemplateUsecase) Get(ctx context.Context, id string) (*Template, error) {
	return uc.k.Templates.Get(ctx, id)
}

func normalizeTemplate(in *TemplateInput) error {
	in.Name = strings.TrimSpace(in.Name)
	in.Description = strings.TrimSpace(in.Description)
	if in.Layer == "" {
		in.Layer = pc.LayerOther
	}
	switch {
	case in.Name == "":
		return detail(ErrInvalid, "name must not be blank")
	case !pc.ValidLayer(in.Layer):
		return detail(ErrInvalid, "invalid layer %q", in.Layer)
	}
	return nil
}

func templateSnapshot(t *Template) map[string]any {
	return map[string]any{"name": t.Name, "layer": t.Layer, "description": t.Description, "enabled": t.Enabled}
}

// Create 新建模板。
func (uc *TemplateUsecase) Create(ctx context.Context, userID string, in TemplateInput) (*Template, error) {
	if err := normalizeTemplate(&in); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	t := &Template{ID: id, Name: in.Name, Layer: in.Layer, Description: in.Description, Enabled: in.Enabled}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		if err := uc.k.Templates.Create(ctx, tx, t, userID); err != nil {
			return err
		}
		d, _ := auditevent.Diff(nil, templateSnapshot(t))
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objTemplate, ObjectID: id, ObjectName: t.Name, Action: actCreate, Detail: d})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Templates.Get(ctx, id)
}

// Update 编辑模板（整体替换）。
func (uc *TemplateUsecase) Update(ctx context.Context, userID, id string, in TemplateInput, version int32) (*Template, error) {
	if err := normalizeTemplate(&in); err != nil {
		return nil, err
	}
	t := &Template{ID: id, Name: in.Name, Layer: in.Layer, Description: in.Description, Enabled: in.Enabled}
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Templates.Get(ctx, id)
		if err != nil {
			return err
		}
		if err := uc.k.Templates.Update(ctx, tx, t, version, userID); err != nil {
			return err
		}
		d, changed := auditevent.Diff(templateSnapshot(before), templateSnapshot(t))
		if !changed {
			return nil
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objTemplate, ObjectID: id, ObjectName: t.Name, Action: actUpdate, Detail: d})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Templates.Get(ctx, id)
}

// Delete 删除模板：仍有栈在用时拒绝。
func (uc *TemplateUsecase) Delete(ctx context.Context, userID, id string) error {
	return uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Templates.Get(ctx, id)
		if err != nil {
			return err
		}
		if err := uc.k.Templates.Delete(ctx, tx, id, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objTemplate, ObjectID: id, ObjectName: before.Name, Action: actDelete})
	})
}

// CreateVersion 登记一个模板版本：先过静态检查，再入库（文件摘要由 provisioncontract.FilesDigest 给出）。
// 返回版本与登记时的提醒（不阻断登记）。
func (uc *TemplateUsecase) CreateVersion(ctx context.Context, userID, templateID string, in TemplateVersionInput) (*TemplateVersion, []TemplateWarning, error) {
	in.Label = strings.TrimSpace(in.Label)
	in.Note = strings.TrimSpace(in.Note)
	if err := CheckTemplateVersion(in); err != nil {
		return nil, nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, nil, err
	}
	warnings := uc.warnings(in)
	v := &TemplateVersion{
		ID: id, TemplateID: templateID, Label: in.Label, Note: in.Note, Files: in.Files,
		FilesSHA256: pc.FilesDigest(in.Files), Variables: in.Variables,
		Providers: slices.Clone(in.Providers), ProtectedTypes: slices.Clone(in.ProtectedTypes), RunTimeoutS: in.RunTimeoutS,
	}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		t, err := uc.k.Templates.Get(ctx, templateID)
		if err != nil {
			return err
		}
		if err := uc.k.Versions.Create(ctx, tx, v, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objTemplate, ObjectID: templateID, ObjectName: t.Name, Action: actCreateVersion,
			Summary: "登记版本 " + v.Label,
			Detail: map[string]any{
				"version_id": id, "label": v.Label, "files": len(v.Files), "files_sha256": v.FilesSHA256,
				"providers": v.Providers, "protected_types": v.ProtectedTypes, "run_timeout_s": v.RunTimeoutS,
				// 有没有带依赖锁文件、登记时有几条提醒：事后能查出这一版钉的是什么 provider。
				"lock_file": in.Files[tofuLockFile] != "", "warnings": len(warnings),
			},
		})
	})
	if err != nil {
		return nil, nil, err
	}
	out, err := uc.k.Versions.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	out.Files = nil
	return out, warnings, nil
}

// warnings 模板版本登记时的提醒：按平台的有状态资源类型清单（含本版本登记的）与删除保护属性名算出。
func (uc *TemplateUsecase) warnings(in TemplateVersionInput) []TemplateWarning {
	return TemplateWarnings(in, uc.k.Config.protectedSet(in.ProtectedTypes), uc.k.Config.DeletionGuardAttrs)
}

// ListVersions 分页查询模板版本（不含文件内容）。
func (uc *TemplateUsecase) ListVersions(ctx context.Context, templateID string, page, pageSize int64) ([]*TemplateVersion, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.k.Versions.List(ctx, templateID, page, pageSize)
}

// GetVersion 查看模板版本（含文件内容与登记时的提醒）。
func (uc *TemplateUsecase) GetVersion(ctx context.Context, id string) (*TemplateVersion, []TemplateWarning, error) {
	out, err := uc.k.Versions.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	return out, uc.warnings(TemplateVersionInput{
		Files: out.Files, Variables: out.Variables, Providers: out.Providers, ProtectedTypes: out.ProtectedTypes,
	}), nil
}
