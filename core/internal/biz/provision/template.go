package biz

import (
	"context"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/paging"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 限额。
const (
	// maxApplyRoles 模板的可申请角色个数上限。
	maxApplyRoles = 50
	// maxCatalogTemplates 服务目录一次至多列出多少个模板。
	maxCatalogTemplates = 200
	// validateTimeoutS 一次模板校验的最长时限（秒）：init + validate 通常十几秒。
	validateTimeoutS = 600
)

// TemplateUsecase 模板与模板版本用例。版本的文件与定义一经登记不可修改、不可删除；执行器校验的结果与估价规则
// 可以更新。三期起模板同时是服务目录里的一项（分类、可申请的角色），登记版本时自动做一次执行器校验。
type TemplateUsecase struct {
	k *Kernel
	// manage 用户是否有模板管理权限（SetManageGate）；nil = 只有超管算管理者。装配完成后只读。
	manage PermissionGate
}

// NewTemplateUsecase new a TemplateUsecase.
func NewTemplateUsecase(k *Kernel) *TemplateUsecase { return &TemplateUsecase{k: k} }

// SetManageGate 注入「用户是否有模板管理权限」的判定（组合根以 AuthzUsecase.Gate 按编辑模板的接口构造）：有这项
// 权限的人始终看得到限定了可申请角色的模板。只在装配阶段调用一次（服务开始接请求之前）；不注入时只有超管与
// 列在可申请角色里的人看得到这类模板。
func (uc *TemplateUsecase) SetManageGate(g PermissionGate) { uc.manage = g }

// templateViewer 一个用户对「限定了可申请角色的模板」的可见范围：all = 全部可见（模板管理者、超管）；否则只看得到
// 可申请角色与 roles 有交集的。没有限定角色的模板对谁都可见，不经过它。
type templateViewer struct {
	all   bool
	roles []string
}

func (v templateViewer) sees(t *Template) bool {
	return len(t.ApplyRoles) == 0 || v.all ||
		slices.ContainsFunc(t.ApplyRoles, func(r string) bool { return slices.Contains(v.roles, r) })
}

// viewerOf 解析用户的可见范围。userID 为空（没有身份）或没有接入角色来源时，只看得到没有限定角色的模板。
func (uc *TemplateUsecase) viewerOf(ctx context.Context, userID string) (templateViewer, error) {
	if userID == "" {
		return templateViewer{}, nil
	}
	if uc.manage != nil {
		ok, err := uc.manage(ctx, userID)
		if err != nil {
			return templateViewer{}, err
		}
		if ok {
			return templateViewer{all: true}, nil
		}
	}
	if uc.k.UserRoles == nil {
		return templateViewer{}, nil
	}
	admin, roles, err := uc.k.UserRoles.EnabledRoleIDs(ctx, userID)
	if err != nil {
		return templateViewer{}, err
	}
	return templateViewer{all: admin, roles: roles}, nil
}

// requireVisible 模板对用户不可见时按不存在返回（不给人看「有这个模板但你不配看」）。限定了可申请角色的模板，
// 其内容（说明、版本、文件）只对可申请的人与模板管理者可见。
func (uc *TemplateUsecase) requireVisible(ctx context.Context, userID string, t *Template) error {
	if len(t.ApplyRoles) == 0 {
		return nil
	}
	v, err := uc.viewerOf(ctx, userID)
	if err != nil {
		return err
	}
	if !v.sees(t) {
		return ErrNotFound
	}
	return nil
}

// List 分页查询模板（带最新版本与版本数）。调用者取自 ctx 里的操作人（鉴权中间件写入）：限定了可申请角色的模板
// 只列给可申请的人与模板管理者。过滤在分页之后做——对看不全的人，这一页可能不满，total 按本页隐藏的条数扣减
// （是近似值；管理者与超管不受影响，申请人应当用服务目录 Catalog）。
func (uc *TemplateUsecase) List(ctx context.Context, f TemplateFilter) ([]*Template, int64, error) {
	f.Page, f.PageSize = paging.Normalize(f.Page, f.PageSize)
	items, total, err := uc.k.Templates.List(ctx, f)
	if err != nil {
		return nil, 0, err
	}
	if !slices.ContainsFunc(items, func(t *Template) bool { return len(t.ApplyRoles) > 0 }) {
		return items, total, nil
	}
	v, err := uc.viewerOf(ctx, operator.FromContext(ctx))
	if err != nil {
		return nil, 0, err
	}
	if v.all {
		return items, total, nil
	}
	out := make([]*Template, 0, len(items))
	for _, t := range items {
		if v.sees(t) {
			out = append(out, t)
		}
	}
	return out, max(total-int64(len(items)-len(out)), int64(len(out))), nil
}

// Get 查看模板；对用户不可见的按不存在返回（requireVisible）。
func (uc *TemplateUsecase) Get(ctx context.Context, userID, id string) (*Template, error) {
	t, err := uc.k.Templates.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return t, uc.requireVisible(ctx, userID, t)
}

// Catalog 服务目录：启用的模板，按分类、名称排序，至多 maxCatalogTemplates 个，只列这个用户能申请的。
func (uc *TemplateUsecase) Catalog(ctx context.Context, userID string, f TemplateFilter) ([]*Template, error) {
	f.EnabledOnly, f.Page, f.PageSize = true, 1, maxCatalogTemplates
	items, _, err := uc.k.Templates.List(ctx, f)
	if err != nil {
		return nil, err
	}
	out := make([]*Template, 0, len(items))
	for _, t := range items {
		ok, err := uc.CanApply(ctx, userID, t)
		if err != nil {
			return nil, err
		}
		if ok {
			out = append(out, t)
		}
	}
	return out, nil
}

// CanApply 用户能否用这个模板申请资源（新建栈，或走工单）：超管，或者列在模板的可申请角色里；不限角色时谁都可以。
// 查询出错按不能申请处理。
func (uc *TemplateUsecase) CanApply(ctx context.Context, userID string, t *Template) (bool, error) {
	return uc.k.canApply(ctx, userID, t)
}

// canApply 见 TemplateUsecase.CanApply。放在 Kernel 上：建栈与保存修订（StackUsecase）也要判。
func (k *Kernel) canApply(ctx context.Context, userID string, t *Template) (bool, error) {
	if len(t.ApplyRoles) == 0 {
		return true, nil
	}
	if k.UserRoles == nil {
		return false, nil
	}
	admin, roles, err := k.UserRoles.EnabledRoleIDs(ctx, userID)
	if err != nil {
		return false, err
	}
	return admin || slices.ContainsFunc(t.ApplyRoles, func(r string) bool { return slices.Contains(roles, r) }), nil
}

// templateUsable 用模板的某个版本新建栈、或把栈换到这个版本之前的检查：模板启用、用户可申请；平台打开了
// 「只接受校验通过的模板」时，这一版的执行器校验必须已通过。目录页的展示与这里是同一口径：不能只靠页面不显示。
func (k *Kernel) templateUsable(ctx context.Context, userID string, t *Template, v *TemplateVersion) error {
	if !t.Enabled {
		return ErrTemplateDisabled
	}
	ok, err := k.canApply(ctx, userID, t)
	if err != nil {
		return err
	}
	if !ok {
		return ErrNotFound // 不给人看「有这个模板但你不配用」
	}
	if k.Config.ValidateRequired && v.ValidateStatus != ValidatePassed {
		return detail(ErrTemplateNotValidated, "version %s of the template has not passed the executor's validation (status: %s); validate it first or turn off provision.validate_required",
			v.Label, v.ValidateStatus)
	}
	return nil
}

// normalizeRoleIDs 规整角色 ID 列表：去空白、小写、去重、升序。
func normalizeRoleIDs(ids []string) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id = strings.ToLower(strings.TrimSpace(id)); id != "" && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

func normalizeTemplate(in *TemplateInput) error {
	in.Name = strings.TrimSpace(in.Name)
	in.Category = strings.TrimSpace(in.Category)
	in.Description = strings.TrimSpace(in.Description)
	in.ApplyRoles = normalizeRoleIDs(in.ApplyRoles)
	if in.Layer == "" {
		in.Layer = pc.LayerOther
	}
	switch {
	case in.Name == "":
		return detail(ErrInvalid, "name must not be blank")
	case !pc.ValidLayer(in.Layer):
		return detail(ErrInvalid, "invalid layer %q", in.Layer)
	case !pc.ValidCategory(in.Category):
		return detail(ErrInvalid, "invalid category %q", in.Category)
	case len(in.ApplyRoles) > maxApplyRoles:
		return detail(ErrInvalid, "at most %d roles allowed to apply", maxApplyRoles)
	}
	for _, r := range in.ApplyRoles {
		if !idgen.IsUUID(r) {
			return detail(ErrInvalid, "apply_roles must be role ids")
		}
	}
	return nil
}

func templateSnapshot(t *Template) map[string]any {
	return map[string]any{
		"name": t.Name, "layer": t.Layer, "category": t.Category, "description": t.Description,
		"enabled": t.Enabled, "apply_roles": orEmptyStrings(t.ApplyRoles),
	}
}

// Create 新建模板（人建的都不是内置模板）。
func (uc *TemplateUsecase) Create(ctx context.Context, userID string, in TemplateInput) (*Template, error) {
	if err := normalizeTemplate(&in); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	t := &Template{
		ID: id, Name: in.Name, Layer: in.Layer, Category: in.Category, Description: in.Description,
		ApplyRoles: in.ApplyRoles, Enabled: in.Enabled,
	}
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

// Update 编辑模板（整体替换）。内置模板不能改名（服务目录、帮助文档与权限说明都按它引用）。
func (uc *TemplateUsecase) Update(ctx context.Context, userID, id string, in TemplateInput, version int32) (*Template, error) {
	if err := normalizeTemplate(&in); err != nil {
		return nil, err
	}
	t := &Template{
		ID: id, Name: in.Name, Layer: in.Layer, Category: in.Category, Description: in.Description,
		ApplyRoles: in.ApplyRoles, Enabled: in.Enabled,
	}
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Templates.Get(ctx, id)
		if err != nil {
			return err
		}
		if before.Builtin && before.Name != t.Name {
			return detail(ErrInvalid, "built-in templates cannot be renamed; save it as your own template instead")
		}
		t.Builtin = before.Builtin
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

// Delete 删除模板：仍有栈在用时拒绝；内置模板不能删除（可以停用）。
func (uc *TemplateUsecase) Delete(ctx context.Context, userID, id string) error {
	return uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		before, err := uc.k.Templates.Get(ctx, id)
		if err != nil {
			return err
		}
		if before.Builtin {
			return detail(ErrInvalid, "built-in templates cannot be deleted; disable it instead")
		}
		if err := uc.k.Templates.Delete(ctx, tx, id, userID); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{ObjectType: objTemplate, ObjectID: id, ObjectName: before.Name, Action: actDelete})
	})
}

// CreateVersion 登记一个模板版本：先过静态检查，再入库（文件摘要由 provisioncontract.FilesDigest 给出），并在同一
// 事务里建一次执行器校验运行。返回版本与登记时的提醒（不阻断登记）。
func (uc *TemplateUsecase) CreateVersion(ctx context.Context, userID, templateID string, in TemplateVersionInput) (*TemplateVersion, []TemplateWarning, error) {
	in.Label = strings.TrimSpace(in.Label)
	in.Note = strings.TrimSpace(in.Note)
	if err := CheckTemplateVersion(in); err != nil {
		return nil, nil, err
	}
	// 平台级的 provider 来源清单：清单之外的 provider 不登记，也就不会引出自动校验（节点不去装它）。
	if err := uc.k.checkProviderSources(in.Providers); err != nil {
		return nil, nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, nil, err
	}
	warnings := uc.warnings(in)
	v := &TemplateVersion{
		ID: id, TemplateID: templateID, Label: in.Label, Note: in.Note, Files: in.Files,
		FilesSHA256: pc.FilesDigest(in.Files), Variables: slices.Clone(in.Variables),
		Providers: slices.Clone(in.Providers), ProtectedTypes: slices.Clone(in.ProtectedTypes), RunTimeoutS: in.RunTimeoutS,
		Pricing: in.Pricing,
	}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		t, err := uc.k.Templates.Get(ctx, templateID)
		if err != nil {
			return err
		}
		if err := uc.k.Versions.Create(ctx, tx, v, userID); err != nil {
			return err
		}
		if err := uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objTemplate, ObjectID: templateID, ObjectName: t.Name, Action: actCreateVersion,
			Summary: "登记版本 " + v.Label,
			Detail: map[string]any{
				"version_id": id, "label": v.Label, "files": len(v.Files), "files_sha256": v.FilesSHA256,
				"providers": v.Providers, "protected_types": v.ProtectedTypes, "run_timeout_s": v.RunTimeoutS,
				// 有没有带依赖锁文件、登记时有几条提醒：事后能查出这一版钉的是什么 provider。
				"lock_file": in.Files[tofuLockFile] != "", "warnings": len(warnings), "priced": in.Pricing.HasPrices(),
			},
		}); err != nil {
			return err
		}
		return uc.startValidation(ctx, tx, t, id, userID)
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

// startValidation 为模板版本建一次执行器校验运行（调用方在事务里）：已有校验在进行时不重复建。校验运行不属于任何栈，
// 由执行节点对版本的文件做 init + validate；结果在落账时写回版本（settle.go 的 settleValidation）。
func (uc *TemplateUsecase) startValidation(ctx context.Context, tx txrun.Tx, t *Template, versionID, userID string) error {
	runID, err := idgen.NewID()
	if err != nil {
		return err
	}
	// 先占住「校验中」：同一个版本并发的两次登记 / 重新校验只有一次真的建运行。
	started, err := uc.k.Versions.StartValidation(ctx, tx, versionID, runID)
	if err != nil || !started {
		return err
	}
	if err := uc.k.Runs.Insert(ctx, tx, &Run{
		ID: runID, Kind: pc.RunValidate, TemplateVersionID: versionID, TimeoutS: validateTimeoutS,
		Contract: pc.RunContract(pc.RunValidate, false), Creator: userID, Trigger: pc.TriggerManual,
	}); err != nil {
		return err
	}
	return uc.k.record(ctx, tx, auditevent.Entry{
		ObjectType: objTemplate, ObjectID: t.ID, ObjectName: t.Name, Action: actSubmit,
		Summary: "提交运行 validate",
		Detail:  map[string]any{"run_id": runID, "kind": pc.RunValidate, "version_id": versionID},
	})
}

// RequestValidation 重新校验模板版本（登记时校验过一次；改了执行镜像里的 provider 之后可以再校）。
// 已有校验在进行时返回 ErrStackBusy。
func (uc *TemplateUsecase) RequestValidation(ctx context.Context, userID, versionID string) (*TemplateVersion, error) {
	v, err := uc.k.Versions.Get(ctx, versionID)
	if err != nil {
		return nil, err
	}
	if v.ValidateStatus == ValidatePending {
		return nil, detail(ErrStackBusy, "a validation of this template version is already in progress")
	}
	// 清单收紧之后，早先登记的版本用了清单之外的 provider 的不再校验（校验要节点把 provider 装下来）。
	if err := uc.k.checkProviderSources(v.Providers); err != nil {
		return nil, err
	}
	err = uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		t, err := uc.k.Templates.Get(ctx, v.TemplateID)
		if err != nil {
			return err
		}
		// 落在「先读后判」的缝里（两次并发）：startValidation 只让先到的建运行，后到的什么也不做。
		return uc.startValidation(ctx, tx, t, versionID, userID)
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Versions.Get(ctx, versionID)
}

// SavePricing 改模板版本的估价规则：价格会变，不必为此登记新版本。版本其它内容照旧不可改。
func (uc *TemplateUsecase) SavePricing(ctx context.Context, userID, versionID string, p *pc.Pricing) (*TemplateVersion, error) {
	if err := p.Validate(); err != nil {
		return nil, detail(ErrTemplateRejected, "pricing: %s", strings.TrimPrefix(err.Error(), "provisioncontract: "))
	}
	err := uc.k.inTx(ctx, func(ctx context.Context, tx txrun.Tx) error {
		v, err := uc.k.Versions.Get(ctx, versionID)
		if err != nil {
			return err
		}
		t, err := uc.k.Templates.Get(ctx, v.TemplateID)
		if err != nil {
			return err
		}
		if err := uc.k.Versions.SavePricing(ctx, tx, versionID, p); err != nil {
			return err
		}
		// p 为 nil = 取消估价：明细里币种为空、条数为 0。
		d := map[string]any{"version_id": versionID, "currency": "", "items": 0}
		if p != nil {
			d["currency"], d["items"] = p.Currency, len(p.Items)
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objTemplate, ObjectID: t.ID, ObjectName: t.Name, Action: actUpdate,
			Summary: "修改版本 " + v.Label + " 的估价规则",
			Detail:  d,
		})
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Versions.Get(ctx, versionID)
}

// warnings 模板版本登记时的提醒：按平台的有状态资源类型清单（含本版本登记的）与删除保护属性名算出。
func (uc *TemplateUsecase) warnings(in TemplateVersionInput) []TemplateWarning {
	return TemplateWarnings(in, uc.k.Config.protectedSet(in.ProtectedTypes), uc.k.Config.DeletionGuardAttrs)
}

// ListVersions 分页查询模板版本（不含文件内容）；模板对用户不可见的按不存在返回。
func (uc *TemplateUsecase) ListVersions(ctx context.Context, userID, templateID string, page, pageSize int64) ([]*TemplateVersion, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	if _, err := uc.Get(ctx, userID, templateID); err != nil {
		return nil, 0, err
	}
	return uc.k.Versions.List(ctx, templateID, page, pageSize)
}

// GetVersion 查看模板版本（含文件内容与登记时的提醒）；所属模板对用户不可见的按不存在返回。
func (uc *TemplateUsecase) GetVersion(ctx context.Context, userID, id string) (*TemplateVersion, []TemplateWarning, error) {
	out, err := uc.k.Versions.Get(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	if _, err := uc.Get(ctx, userID, out.TemplateID); err != nil {
		return nil, nil, err
	}
	return out, uc.warnings(TemplateVersionInput{
		Files: out.Files, Variables: out.Variables, Providers: out.Providers, ProtectedTypes: out.ProtectedTypes,
	}), nil
}

// orEmptyStrings nil 换成空切片（变更记录的明细里写 [] 而不是 null）。
func orEmptyStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
