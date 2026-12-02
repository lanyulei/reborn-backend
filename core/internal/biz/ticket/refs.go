package biz

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
	"github.com/lanyulei/reborn/backend/kit/idgen"
)

// 平台数据字段（type = ref）：取值是平台里某个对象的标识（多选时是标识列表），提单人从候选项里选。
// 取值随表单数据进流程变量；对象当时的名称作为快照存在工单上（Ticket.RefLabels），对象之后改名、
// 删除，工单上显示的仍是当时的名称。
//
// 数据来源（FormField.Source）。每种来源由组合根用对应业务域的公开用例实现（RefSource），工单域
// 不 import 那些域。
const (
	// SourceCI CMDB 资源。
	SourceCI = "ci"
	// SourceRole 平台角色。
	SourceRole = "role"
	// SourceCluster 容器平台的集群。
	SourceCluster = "k8s_cluster"
	// SourceSchedule 值班表。
	SourceSchedule = "oncall_schedule"
	// SourceJobTemplate 作业中心的作业模板。
	SourceJobTemplate = "job_template"
)

// 可选范围（FormField.RefScope）。
const (
	// RefScopeOwn 只能选提单人自己有权查看的对象。
	RefScopeOwn = "own"
	// RefScopeAll 可选全部对象（候选项只带名称等最小信息）：用于「申请自己还没有的权限」这类工单。
	RefScopeAll = "all"
)

const (
	// maxRefItems 一个平台数据字段最多选的个数。
	maxRefItems = 20
	// maxRefModels 资源字段限定的资源类型个数上限。
	maxRefModels = 20
	// maxRefLimit 角色字段限定的可选角色个数上限。
	maxRefLimit = 50
	// maxRefOptions 一次返回的候选项上限。
	maxRefOptions = 50
	// maxRefLabel 名称快照的长度上限（字符）。
	maxRefLabel = 255
)

// RefOption 一个候选项 / 一个已选对象。
type RefOption struct {
	// Value 对象标识（写进表单数据的值）。
	Value string
	// Label 显示名。
	Label string
	// Description 补充说明（资源：类型名与环境；角色：角色标识；集群：环境；值班表：所属值班组）。
	Description string
	// Resource 取值是 CMDB 资源时的资源信息（提单时一并登记为工单的关联资源）；其它来源为 nil。
	Resource *Resource
}

// RefQuery 候选项查询条件。
type RefQuery struct {
	// Keyword 按名称搜索。
	Keyword string
	// Model 只看这个资源类型（仅资源字段）。
	Model string
	// Limit 条数上限（1..maxRefOptions）。
	Limit int
}

// RefSource 一种数据来源。userID 是提单人（改表单时是当前处理人），f 是字段定义（来源自己的配置
// 取自其中：RefScope、RefModels）。
type RefSource interface {
	// CheckField 模板保存时校验并归一化字段配置（如缺省的可选范围、限定的资源类型是否存在）。
	// 配置不合法返回 problem（说明文字，接在「field "x" 」之后）；err 只表示校验本身没能完成。
	CheckField(ctx context.Context, f *FormField) (problem string, err error)
	// Options 候选项；models 是可供筛选的资源类型（仅资源字段，其余为空）。
	Options(ctx context.Context, userID string, f *FormField, q RefQuery) (items, models []RefOption, err error)
	// Resolve 返回 ids 中当前有效、且该用户按字段配置可以选的对象（无效或无权的不在结果里）。
	Resolve(ctx context.Context, userID string, f *FormField, ids []string) ([]RefOption, error)
}

// RefItemLister 来源的可选能力：全部可选的对象（模板设计器里限定可选范围用，只有标识与名称）。目前只有
// 角色来源提供。
type RefItemLister interface {
	Items(ctx context.Context) ([]RefOption, error)
}

// RefModelLister 资源来源的可选能力：全部资源类型（模板设计器里限定资源类型用，只有编码与名称）。
type RefModelLister interface {
	Models(ctx context.Context) ([]RefOption, error)
}

// RefSources 已登记的数据来源（来源编码 → 实现）。nil / 空 = 不支持平台数据字段。
type RefSources map[string]RefSource

// refFieldKey 字段里决定「谁能选什么」的配置：提单事务内模板被重新读取，配置与预校验时不同就不能
// 沿用预校验的结果。
func refFieldKey(f *FormField) string {
	return f.Source + "|" + f.RefScope + "|" + strings.Join(f.RefModels, ",") + "|" + strings.Join(f.RefItems, ",")
}

// refValues 字段取值里的对象标识：单选是一个字符串，多选是字符串列表；其余形态返回 ok = false。
// 标识一律规整为去掉首尾空白的小写（各来源的标识都是 UUID）。
func refValues(v any) (ids []string, ok bool) {
	norm := func(s string) string { return strings.ToLower(strings.TrimSpace(s)) }
	switch val := v.(type) {
	case nil:
		return nil, true
	case string:
		if s := norm(val); s != "" {
			return []string{s}, true
		}
		return nil, true
	case []any:
		for _, item := range val {
			s, isStr := item.(string)
			if !isStr {
				return nil, false
			}
			if s = norm(s); s != "" && !slices.Contains(ids, s) {
				ids = append(ids, s)
			}
		}
		return ids, true
	case []string:
		for _, s := range val {
			if s = norm(s); s != "" && !slices.Contains(ids, s) {
				ids = append(ids, s)
			}
		}
		return ids, true
	}
	return nil, false
}

// normalizeRefData 把表单数据里平台数据字段的取值规整为小写标识。单选的空白值：dropEmpty 为真（提单）时
// 视为没填、去掉该键；为假（改表单）时规整为空串——与文本字段一样表示清空，必填字段由表单校验拒绝。
// 形态不对的原样留给 formschema 报错。不改入参。
func normalizeRefData(form []FormField, data map[string]any, dropEmpty bool) map[string]any {
	var out map[string]any
	for i := range form {
		f := &form[i]
		raw, has := data[f.Code]
		if f.Type != formschema.TypeRef || !has || raw == nil {
			continue
		}
		ids, ok := refValues(raw)
		if !ok {
			continue
		}
		if out == nil {
			out = maps.Clone(data)
		}
		_, single := raw.(string)
		switch {
		case f.Multiple && single:
			// 多选字段传了单个字符串：原样留给表单校验报错。
		case f.Multiple:
			list := make([]any, len(ids))
			for j, id := range ids {
				list[j] = id
			}
			out[f.Code] = list
		case len(ids) == 0 && dropEmpty:
			delete(out, f.Code)
		case len(ids) == 0:
			out[f.Code] = ""
		default:
			// 单选字段传了列表：原样留给表单校验报错。
			if single {
				out[f.Code] = ids[0]
			}
		}
	}
	if out == nil {
		return data
	}
	return out
}

// refCheck 一次预校验的结果：各字段按当时的配置校验通过的对象。
type refCheck struct {
	// keys 字段码 → 预校验时的字段配置（refFieldKey）。
	keys map[string]string
	// items 字段码 → 对象标识 → 对象。
	items map[string]map[string]RefOption
}

// labels 这些字段取值的名称快照（标识 → 名称）。
func (c *refCheck) labels(form []FormField, data map[string]any) map[string]string {
	out := map[string]string{}
	if c == nil {
		return out
	}
	for i := range form {
		f := &form[i]
		if f.Type != formschema.TypeRef {
			continue
		}
		ids, _ := refValues(data[f.Code])
		for _, id := range ids {
			if o, ok := c.items[f.Code][id]; ok {
				out[id] = truncate(o.Label, maxRefLabel)
			}
		}
	}
	return out
}

// resources 取值里的 CMDB 资源（去重）。
func (c *refCheck) resources(form []FormField, data map[string]any) []Resource {
	if c == nil {
		return nil
	}
	var out []Resource
	for i := range form {
		f := &form[i]
		if f.Type != formschema.TypeRef {
			continue
		}
		ids, _ := refValues(data[f.Code])
		for _, id := range ids {
			if o, ok := c.items[f.Code][id]; ok && o.Resource != nil &&
				!slices.ContainsFunc(out, func(r Resource) bool { return r.ID == o.Resource.ID }) {
				out = append(out, *o.Resource)
			}
		}
	}
	return out
}

// covers 报告表单数据里平台数据字段的取值是否都在这次预校验里通过了（字段配置须与预校验时相同）。
// keep 是不必重新校验的取值（字段码 → 标识集合；改表单时原来就有的值）。返回第一个不满足的字段。
func (c *refCheck) covers(form []FormField, data map[string]any, keep map[string][]string) (string, bool) {
	for i := range form {
		f := &form[i]
		if f.Type != formschema.TypeRef {
			continue
		}
		ids, ok := refValues(data[f.Code])
		if !ok {
			return f.Name, false
		}
		for _, id := range ids {
			if slices.Contains(keep[f.Code], id) {
				continue
			}
			if c == nil || c.keys[f.Code] != refFieldKey(f) {
				return f.Name, false
			}
			if _, ok := c.items[f.Code][id]; !ok {
				return f.Name, false
			}
		}
	}
	return "", true
}

// checkRefs 校验表单数据里平台数据字段的取值：每个对象都须当前有效、且 userID 按字段配置可以选。
// 只校验 data 里出现的字段；keep 里的取值不重新校验（改表单时原来就有的值——当前处理人未必有权
// 查看提单人当初选的对象）。显示条件不满足的字段不校验（它们的值不会保留）。
//
// 必须在事务之外调用：各来源走连接池里的其它连接，放在事务里就是「占着一条连接再等一条」。
func (uc *Usecase) checkRefs(ctx context.Context, userID string, form []FormField, data map[string]any, keep map[string][]string) (*refCheck, error) {
	var check *refCheck
	hidden := hiddenFields(form, data)
	for i := range form {
		f := &form[i]
		raw, has := data[f.Code]
		if f.Type != formschema.TypeRef || !has || hidden[f.Code] {
			continue
		}
		ids, ok := refValues(raw)
		if !ok {
			continue // 形态不对：留给表单校验报错
		}
		if len(ids) > maxRefItems {
			return nil, detail(ErrFormInvalid, fmt.Sprintf("field %q accepts at most %d items", f.Name, maxRefItems))
		}
		ids = slices.DeleteFunc(ids, func(id string) bool { return slices.Contains(keep[f.Code], id) })
		if len(ids) == 0 {
			continue
		}
		src := uc.ext.Refs[f.Source]
		if src == nil {
			return nil, detail(ErrFormInvalid, fmt.Sprintf("field %q cannot be filled in: its data source is not available", f.Name))
		}
		// 各来源的标识都是 UUID：格式不对的不可能存在，不必（也不能）拿去查库——uuid 列上的非法字面量
		// 会让查询报错。
		if slices.ContainsFunc(ids, func(id string) bool { return !idgen.IsUUID(id) }) {
			return nil, refUnavailable(f)
		}
		found, err := src.Resolve(ctx, userID, f, ids)
		if err != nil {
			return nil, err
		}
		if check == nil {
			check = &refCheck{keys: map[string]string{}, items: map[string]map[string]RefOption{}}
		}
		byID := make(map[string]RefOption, len(found))
		for _, o := range found {
			byID[strings.ToLower(o.Value)] = o
		}
		for _, id := range ids {
			if _, ok := byID[id]; !ok {
				return nil, refUnavailable(f)
			}
		}
		check.keys[f.Code], check.items[f.Code] = refFieldKey(f), byID
	}
	return check, nil
}

// refUnavailable 字段里选了不存在、或提单人无权选的对象（两种情况不作区分，不泄露对象是否存在）。
func refUnavailable(f *FormField) error {
	return detail(ErrFormInvalid, fmt.Sprintf("field %q: a selected item does not exist or is not available to you", f.Name))
}

// FieldOptions 平台数据字段的候选项。templateID 与 ticketID 给其一：提单时按模板（须启用）的字段
// 定义，改表单时按工单上的表单快照（须能查看该工单）。字段不存在或不是平台数据字段返回 ErrFormInvalid。
func (uc *Usecase) FieldOptions(ctx context.Context, userID, templateID, ticketID, field string, q RefQuery) (items, models []RefOption, err error) {
	var form []FormField
	switch {
	case ticketID != "":
		t, err := uc.access.visible(ctx, ticketID, userID)
		if err != nil {
			return nil, nil, err
		}
		form = t.Form
	case templateID != "":
		tpl, err := uc.catalog.GetTemplate(ctx, templateID)
		if err != nil {
			return nil, nil, err
		}
		if tpl.Status != TemplateEnabled {
			return nil, nil, ErrTemplateUnavailable
		}
		form = tpl.Form
	default:
		return nil, nil, detail(ErrFormInvalid, "a template or a ticket must be given")
	}
	i := slices.IndexFunc(form, func(f FormField) bool { return f.Code == field && f.Type == formschema.TypeRef })
	if i < 0 {
		return nil, nil, detail(ErrFormInvalid, "the field does not exist or has no candidates")
	}
	src := uc.ext.Refs[form[i].Source]
	if src == nil {
		return nil, nil, nil
	}
	q.Keyword = clean(q.Keyword)
	if q.Limit <= 0 || q.Limit > maxRefOptions {
		q.Limit = maxRefOptions
	}
	return src.Options(ctx, userID, &form[i], q)
}

// validateRefField 平台数据字段的定义校验（与来源无关的部分）并归一化限定的资源类型。
func validateRefField(f *FormField) error {
	if f.Type != formschema.TypeRef {
		if f.Source != "" || f.RefScope != "" || len(f.RefModels) > 0 || len(f.RefItems) > 0 {
			return fmt.Errorf("cannot have a data source for its type")
		}
		return nil
	}
	if f.Source != SourceRole && len(f.RefItems) > 0 {
		return fmt.Errorf("can only be limited to specific items when its data source is roles")
	}
	items := make([]string, 0, len(f.RefItems))
	for _, id := range f.RefItems {
		if id = strings.ToLower(clean(id)); id != "" && !slices.Contains(items, id) {
			items = append(items, id)
		}
	}
	if slices.ContainsFunc(items, func(id string) bool { return !idgen.IsUUID(id) }) {
		return fmt.Errorf("is limited to a role that does not exist")
	}
	if len(items) > maxRefLimit {
		return fmt.Errorf("can be limited to at most %d roles", maxRefLimit)
	}
	slices.Sort(items)
	f.RefItems = items
	if len(items) == 0 {
		f.RefItems = nil
	}
	if f.RefScope != "" && f.RefScope != RefScopeOwn && f.RefScope != RefScopeAll {
		return fmt.Errorf("has an unknown selection scope")
	}
	if f.Source != SourceCI && len(f.RefModels) > 0 {
		return fmt.Errorf("can only be limited to resource models when its data source is resources")
	}
	models := make([]string, 0, len(f.RefModels))
	for _, m := range f.RefModels {
		if m = clean(m); m != "" && !slices.Contains(models, m) {
			models = append(models, m)
		}
	}
	if len(models) > maxRefModels {
		return fmt.Errorf("can be limited to at most %d resource models", maxRefModels)
	}
	slices.Sort(models)
	f.RefModels = models
	if len(models) == 0 {
		f.RefModels = nil
	}
	return nil
}

// checkRefFields 模板保存时逐个校验平台数据字段：来源须已登记，来源自己的配置由来源校验。
func (uc *CatalogUsecase) checkRefFields(ctx context.Context, form []FormField) error {
	for i := range form {
		f := &form[i]
		if f.Type != formschema.TypeRef {
			continue
		}
		src := uc.refs[f.Source]
		if src == nil {
			return detail(ErrTemplateInvalid, fmt.Sprintf("field %q has an unknown data source", f.Code))
		}
		problem, err := src.CheckField(ctx, f)
		if err != nil {
			return err
		}
		if problem != "" {
			return detail(ErrTemplateInvalid, fmt.Sprintf("field %q %s", f.Code, problem))
		}
	}
	return nil
}

// FieldSources 模板设计器用：已登记的数据来源编码，可供资源字段限定的资源类型，以及可供角色字段限定的角色。
func (uc *CatalogUsecase) FieldSources(ctx context.Context) (sources []string, models, roles []RefOption, err error) {
	for code := range uc.refs {
		sources = append(sources, code)
	}
	slices.Sort(sources)
	// 设计器要的是全部资源类型（不按设计者自己的资源数据范围裁剪：这里只有类型的编码与名称）。
	if lister, ok := uc.refs[SourceCI].(RefModelLister); ok {
		if models, err = lister.Models(ctx); err != nil {
			return nil, nil, nil, err
		}
	}
	if lister, ok := uc.refs[SourceRole].(RefItemLister); ok {
		if roles, err = lister.Items(ctx); err != nil {
			return nil, nil, nil, err
		}
	}
	return sources, models, roles, nil
}
