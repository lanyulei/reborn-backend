package biz

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/deps"

	bizworkflow "github.com/lanyulei/reborn/backend/core/internal/biz/workflow"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// CatalogUsecase 服务目录用例：分类与模板的维护。
type CatalogUsecase struct {
	reader     CatalogReader
	categories CategoryWriter
	templates  TemplateWriter
	workflows  WorkflowCatalog
	managers   CatalogManager
	dir        Directory
	// refs 平台数据字段的数据来源；nil = 不支持这类字段。
	refs RefSources
	// actions 已登记的自动动作；nil = 不支持。
	actions ActionHandlers
}

// CatalogDeps 分类 / 模板用例的依赖（Refs 可选：nil = 不支持平台数据字段）。
type CatalogDeps struct {
	Reader     CatalogReader
	Categories CategoryWriter
	Templates  TemplateWriter
	Workflows  WorkflowCatalog
	Managers   CatalogManager
	Dir        Directory
	Refs       RefSources
	// Actions 已登记的「流程通过后的自动动作」（可选）。
	Actions ActionHandlers
}

// NewCatalogUsecase new a CatalogUsecase；必填依赖缺失时返回错误。
func NewCatalogUsecase(d CatalogDeps) (*CatalogUsecase, error) {
	if err := deps.Require("ticket catalog usecase", map[string]any{
		"Reader": d.Reader, "Categories": d.Categories, "Templates": d.Templates, "Workflows": d.Workflows, "Managers": d.Managers, "Dir": d.Dir,
	}); err != nil {
		return nil, err
	}
	return &CatalogUsecase{reader: d.Reader, categories: d.Categories, templates: d.Templates, workflows: d.Workflows, managers: d.Managers, dir: d.Dir, refs: d.Refs, actions: d.Actions}, nil
}

// List 服务目录：全部分类，各含其下的模板（不含表单）。enabledOnly 时只含启用的模板，
// 且不返回没有可用模板的分类（提单页用）。
func (uc *CatalogUsecase) List(ctx context.Context, enabledOnly bool) ([]*Category, error) {
	categories, err := uc.reader.ListCategories(ctx)
	if err != nil {
		return nil, err
	}
	templates, err := uc.reader.ListTemplates(ctx, enabledOnly)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*Category, len(categories))
	for _, c := range categories {
		byID[c.ID] = c
	}
	for _, t := range templates {
		if c := byID[t.CategoryID]; c != nil {
			c.Templates = append(c.Templates, t)
		}
	}
	if !enabledOnly {
		return categories, nil
	}
	out := make([]*Category, 0, len(categories))
	for _, c := range categories {
		if len(c.Templates) > 0 {
			out = append(out, c)
		}
	}
	return out, nil
}

// cleanCategory 归一化分类的文本字段；名称清理后不得为空。
func cleanCategory(c *Category) error {
	c.Name, c.Description = clean(c.Name), clean(c.Description)
	if c.Name == "" {
		return detail(ErrTemplateInvalid, "category name must not be blank")
	}
	return nil
}

// CreateCategory 创建分类。
func (uc *CatalogUsecase) CreateCategory(ctx context.Context, c *Category) (*Category, error) {
	if err := cleanCategory(c); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	c.ID = id
	if err := uc.categories.CreateCategory(ctx, c, maxCategories); err != nil {
		return nil, err
	}
	return c, nil
}

// UpdateCategory 整组更新分类。
func (uc *CatalogUsecase) UpdateCategory(ctx context.Context, c *Category) error {
	if err := cleanCategory(c); err != nil {
		return err
	}
	return uc.categories.UpdateCategory(ctx, c)
}

// DeleteCategory 删除分类；分类下仍有模板时拒绝。
func (uc *CatalogUsecase) DeleteCategory(ctx context.Context, id string) error {
	return uc.categories.DeleteCategory(ctx, id)
}

// formTypes 模板表单允许的字段类型。
var formTypes = map[string]struct{}{
	formschema.TypeString: {}, formschema.TypeText: {}, formschema.TypeInt: {}, formschema.TypeFloat: {},
	formschema.TypeBool: {}, formschema.TypeEnum: {}, formschema.TypeDatetime: {},
	formschema.TypeUser: {}, formschema.TypeDept: {}, formschema.TypeDate: {}, formschema.TypeFile: {},
	formschema.TypeRef: {},
}

// defaultTypes 可以设初始值的字段类型。
var defaultTypes = map[string]struct{}{
	formschema.TypeString: {}, formschema.TypeText: {}, formschema.TypeInt: {}, formschema.TypeFloat: {},
	formschema.TypeBool: {}, formschema.TypeEnum: {},
}

// validateForm 校验表单字段定义：数量、字段码唯一、类型合法、枚举有可选值、规则自洽。
// priority 是保留字段码（流程变量里表示工单优先级）。
func validateForm(form []FormField) error {
	if len(form) > maxFormFields {
		return detail(ErrTemplateInvalid, fmt.Sprintf("a form may have at most %d fields", maxFormFields))
	}
	seen := make(map[string]struct{}, len(form))
	earlier := make(map[string]*FormField, len(form))
	fileFields := 0
	for i := range form {
		f := &form[i]
		bad := func(msg string) error {
			return detail(ErrTemplateInvalid, fmt.Sprintf("field %q %s", f.Code, msg))
		}
		if f.Code == priorityVar {
			return bad("uses a reserved code")
		}
		if _, dup := seen[f.Code]; dup {
			return bad("is duplicated")
		}
		seen[f.Code] = struct{}{}
		if _, ok := formTypes[f.Type]; !ok {
			return bad("has an unsupported type")
		}
		if f.Name == "" {
			return bad("needs a name")
		}
		if f.Type == formschema.TypeFile {
			if fileFields++; fileFields > maxFileFields {
				return detail(ErrTemplateInvalid, fmt.Sprintf("a form may have at most %d attachment fields", maxFileFields))
			}
		}
		if f.Type == formschema.TypeEnum && len(f.EnumValues) == 0 {
			return bad("needs at least one enum value")
		}
		r := f.Rule
		if r.Min != nil && r.Max != nil && *r.Min > *r.Max {
			return bad("has min greater than max")
		}
		if r.MinLen != nil && r.MaxLen != nil && *r.MinLen > *r.MaxLen {
			return bad("has minLen greater than maxLen")
		}
		if r.Pattern != nil && *r.Pattern != "" {
			if _, err := formschema.CompilePattern(*r.Pattern); err != nil {
				return bad("has an invalid pattern")
			}
		}
		if err := validateFieldExtras(f, earlier); err != nil {
			return bad(err.Error())
		}
		earlier[f.Code] = f
	}
	return nil
}

// validateFieldExtras 校验字段的扩展配置（展示值、多选、初始值、格式、小数位、显示条件）并归一化
// 初始值。earlier 是排在它前面的字段。返回的错误只是说明文字，由调用方包成业务错误。
func validateFieldExtras(f *FormField, earlier map[string]*FormField) error {
	multi := f.Type == formschema.TypeEnum || f.Type == formschema.TypeUser || f.Type == formschema.TypeDept ||
		f.Type == formschema.TypeFile || f.Type == formschema.TypeRef
	if f.Multiple && !multi {
		return fmt.Errorf("cannot be multiple for its type")
	}
	if err := validateRefField(f); err != nil {
		return err
	}
	for value := range f.EnumLabels {
		if f.Type != formschema.TypeEnum || !slices.Contains(f.EnumValues, value) {
			return fmt.Errorf("has a display label for an unknown option")
		}
	}
	if f.Format != "" && (f.Type != formschema.TypeString || !formschema.ValidFormat(f.Format)) {
		return fmt.Errorf("has an unsupported format")
	}
	if f.Precision != nil && (f.Type != formschema.TypeFloat || *f.Precision < 0 || *f.Precision > 6) {
		return fmt.Errorf("has an invalid precision")
	}
	if f.Unit != "" && f.Type != formschema.TypeInt && f.Type != formschema.TypeFloat {
		return fmt.Errorf("cannot have a unit for its type")
	}
	if f.Default != nil {
		if _, ok := defaultTypes[f.Type]; !ok {
			return fmt.Errorf("cannot have a default value for its type")
		}
		sf := schemaFields([]FormField{*f})
		sf[0].Required = false
		out, err := formschema.Validate(sf, map[string]any{f.Code: f.Default}, true)
		if err != nil {
			return fmt.Errorf("has an invalid default value")
		}
		f.Default = out[f.Code] // 空串 / 空列表归一后不保留
	}
	if w := f.ShowWhen; w != nil {
		ctl := earlier[w.Field]
		if ctl == nil || ctl.Multiple || (ctl.Type != formschema.TypeEnum && ctl.Type != formschema.TypeBool) {
			return fmt.Errorf("must depend on an earlier single-choice or yes/no field")
		}
		if len(w.Values) == 0 || len(w.Values) > 20 {
			return fmt.Errorf("needs between 1 and 20 values in its display condition")
		}
		for _, v := range w.Values {
			known := slices.Contains(ctl.EnumValues, v)
			if ctl.Type == formschema.TypeBool {
				known = v == "true" || v == "false"
			}
			if !known {
				return fmt.Errorf("has a display condition value its controlling field cannot take")
			}
		}
	}
	return nil
}

// validDuration 时限合法：单位已知、数值为正、折合不超过一年。
func validDuration(d *Duration) bool {
	minutes := int64(d.Value)
	switch d.Unit {
	case "minute":
	case "hour":
		minutes *= 60
	case "day":
		minutes *= 24 * 60
	default:
		return false
	}
	return d.Value >= 1 && minutes <= maxSLAMinutes
}

// validateSLA 校验模板的 SLA 规则与关联资源设置：每个优先级至多一条规则，每条至少配置
// 响应或解决时限之一。
func validateSLA(t *Template) error {
	if t.CILink < CILinkNone || t.CILink > CILinkRequired {
		return detail(ErrTemplateInvalid, "unknown resource link mode")
	}
	seen := map[int32]bool{}
	for _, r := range t.SLA {
		switch {
		case r.Priority < 1 || r.Priority > 4 || seen[r.Priority]:
			return detail(ErrTemplateInvalid, "each SLA rule must target a distinct priority")
		case r.Response == nil && r.Resolve == nil:
			return detail(ErrTemplateInvalid, "an SLA rule needs a response or a resolve time")
		case (r.Response != nil && !validDuration(r.Response)) || (r.Resolve != nil && !validDuration(r.Resolve)):
			return detail(ErrTemplateInvalid, "an SLA time is invalid")
		}
		seen[r.Priority] = true
	}
	return nil
}

// checkTemplate 模板保存前的归一化与校验：名称非空、表单定义合法、绑定的流程存在；
// 启用的模板还要求流程当前可发起（已发布且启用），否则目录里会出现一张提不了单的模板。
func (uc *CatalogUsecase) checkTemplate(ctx context.Context, t *Template) error {
	// 表单布局：未指定按单列；只支持单列 / 双列。
	if t.FormColumns == 0 {
		t.FormColumns = 1
	}
	if t.FormColumns != 1 && t.FormColumns != 2 {
		return detail(ErrTemplateInvalid, "form columns must be 1 or 2")
	}
	t.Name, t.Description = clean(t.Name), clean(t.Description)
	if t.Name == "" {
		return detail(ErrTemplateInvalid, "template name must not be blank")
	}
	for i := range t.Form {
		f := &t.Form[i]
		f.Name, f.Description = clean(f.Name), clean(f.Description)
		// 枚举值与正则同样要去掉 NUL：它们存进 jsonb，带着 \u0000 落库会报内部错误。
		for j := range f.EnumValues {
			f.EnumValues[j] = clean(f.EnumValues[j])
		}
		f.Placeholder, f.Group, f.Unit = clean(f.Placeholder), clean(f.Group), clean(f.Unit)
		for value, label := range f.EnumLabels {
			if label = clean(label); label == "" {
				delete(f.EnumLabels, value)
			} else {
				f.EnumLabels[value] = label
			}
		}
		if s, ok := f.Default.(string); ok {
			f.Default = clean(s)
		}
		if f.Rule.Pattern != nil {
			p := strings.ReplaceAll(*f.Rule.Pattern, "\x00", "")
			f.Rule.Pattern = &p
		}
	}
	if err := validateForm(t.Form); err != nil {
		return err
	}
	if err := uc.checkRefFields(ctx, t.Form); err != nil {
		return err
	}
	if err := validateSLA(t); err != nil {
		return err
	}
	if err := validateCompleteAction(uc.actions, t); err != nil {
		return err
	}
	exists, startable, err := uc.workflows.KeyStartable(ctx, t.WorkflowKey)
	if err != nil {
		return err
	}
	if !exists {
		return detail(ErrTemplateInvalid, fmt.Sprintf("workflow %q does not exist", t.WorkflowKey))
	}
	if t.Status == TemplateEnabled && !startable {
		return detail(ErrTemplateInvalid, fmt.Sprintf("workflow %q is not published or is disabled", t.WorkflowKey))
	}
	return uc.checkHandlerDept(ctx, t)
}

// checkHandlerDept 处理部门的校验：配置了就必须存在；启用的模板还要求——绑定的流程用到了处理部门的规则
// 时必须配置处理部门，并且按流程用到的规则此刻找得到人（负责人：该部门或它的上级有在职的负责人；成员：
// 该部门有在职的成员）。否则目录里会出现一张提了单就被拦住的模板。流程没有用到处理部门时不检查人。
func (uc *CatalogUsecase) checkHandlerDept(ctx context.Context, t *Template) error {
	t.HandlerDept = strings.ToLower(clean(t.HandlerDept))
	if t.HandlerDept != "" {
		names, err := uc.dir.DeptNames(ctx, []string{t.HandlerDept})
		if err != nil {
			return err
		}
		if _, ok := names[t.HandlerDept]; !ok {
			return detail(ErrTemplateInvalid, "the handler department does not exist")
		}
	}
	if t.Status != TemplateEnabled {
		return nil
	}
	// 流程域没有提供用法查询（不应发生）：配置了处理部门就按「要找负责人」检查。
	use := bizworkflow.HandlerDeptUse{Leader: t.HandlerDept != ""}
	if flows, ok := uc.workflows.(HandlerDeptFlows); ok {
		var err error
		if use, err = flows.HandlerDeptUse(ctx, t.WorkflowKey); err != nil {
			return err
		}
	}
	if !use.Any() {
		return nil
	}
	if t.HandlerDept == "" {
		return detail(ErrTemplateInvalid, fmt.Sprintf("workflow %q assigns work to the handler department; choose a handler department first", t.WorkflowKey))
	}
	people, ok := uc.dir.(LeaderDirectory)
	if !ok {
		return nil
	}
	if use.Leader {
		ids, err := people.DeptLeaderIDs(ctx, t.HandlerDept, 1, "")
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return detail(ErrTemplateInvalid, "the handler department has no leader; assign one before enabling the template")
		}
	}
	if use.Members || use.MembersWithSub {
		// 流程里既有含下级、也有不含下级的成员规则时按不含下级的检查（更严）。
		ids, err := people.DeptMemberIDs(ctx, t.HandlerDept, !use.Members)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			return detail(ErrTemplateInvalid, "the handler department has no member; add members before enabling the template")
		}
	}
	return nil
}

// CreateTemplate 创建模板。
func (uc *CatalogUsecase) CreateTemplate(ctx context.Context, t *Template) (*Template, error) {
	if err := uc.checkTemplate(ctx, t); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	t.ID, t.UpdateTime = id, time.Now().UTC()
	if err := uc.templates.CreateTemplate(ctx, t, maxTemplates); err != nil {
		return nil, err
	}
	return t, nil
}

// UpdateTemplate 整组更新模板；已有工单保存的是提单时的表单快照，不受影响。
func (uc *CatalogUsecase) UpdateTemplate(ctx context.Context, t *Template) error {
	if err := uc.checkTemplate(ctx, t); err != nil {
		return err
	}
	return uc.templates.UpdateTemplate(ctx, t)
}

// DeleteTemplate 软删模板。
func (uc *CatalogUsecase) DeleteTemplate(ctx context.Context, id string) error {
	return uc.templates.DeleteTemplate(ctx, id)
}

// GetTemplate 模板详情（含表单）。已停用的模板只有可查看完整目录的人能读，
// 其余人按「不存在」处理（不泄露它的存在）。
func (uc *CatalogUsecase) GetTemplate(ctx context.Context, id, userID string) (*Template, map[string]string, error) {
	t, err := uc.reader.GetTemplate(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	manager, err := uc.managers.CanManageCatalog(ctx, userID)
	if err != nil {
		return nil, nil, err
	}
	if !manager {
		if t.Status != TemplateEnabled {
			return nil, nil, ErrTemplateNotFound
		}
		// 提单人只需要填表所需的内容（名称、说明、表单、关联资源要求）。SLA 规则、升级通知
		// 对象、绑定的流程与编号前缀是目录维护者的配置，不下发给提单人。
		t.SLA, t.SLAEscalate, t.WorkflowKey, t.NumberPrefix = nil, nil, "", ""
		// 处理部门与自动动作同样是维护者的配置。
		t.HandlerDept, t.CompleteAction = "", CompleteAction{}
		return t, nil, nil
	}
	// SLA 升级对象与处理部门的显示名（模板编辑页回显用）。
	labels, err := uc.dir.UserNames(ctx, t.SLAEscalate)
	if err != nil || t.HandlerDept == "" {
		return t, labels, err
	}
	depts, err := uc.dir.DeptNames(ctx, []string{t.HandlerDept})
	if err != nil {
		return nil, nil, err
	}
	if labels == nil {
		labels = map[string]string{}
	}
	maps.Copy(labels, depts)
	return t, labels, nil
}

// ActionKinds 模板设计器用：已登记的自动动作类型。
func (uc *CatalogUsecase) ActionKinds() []string { return uc.actions.Kinds() }
