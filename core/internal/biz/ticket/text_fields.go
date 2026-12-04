package biz

import (
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
)

// 别的系统替人提单（容器平台的变更审批、故障处置建议建单）时只能填文本：这里是「外部文本怎么填进表单」
// 的规则，各消费域经组合根的端口调用，不再各写一份截断 / 压行逻辑。

// 文本字段没有配置长度上限时的缺省上限（字符）。
const (
	textFieldLimitString = 255
	textFieldLimitText   = 4000
)

// IsTextField 字段是单行或多行文本。
func IsTextField(f FormField) bool {
	return f.Type == formschema.TypeString || f.Type == formschema.TypeText
}

// FillTextFields 把按字段码给出的文本填进表单：只填模板里有的、文本类型的字段；单行文本压成一行；过长的
// 内容截到字段的长度上限以内（末尾加省略号），没有配置上限时按类型的缺省上限。值为空的不填。
func FillTextFields(form []FormField, text map[string]string) map[string]any {
	data := make(map[string]any, len(text))
	for _, f := range form {
		v := text[f.Code]
		if v == "" || !IsTextField(f) {
			continue
		}
		limit := textFieldLimitString
		if f.Type == formschema.TypeText {
			limit = textFieldLimitText
		}
		if f.Rule.MaxLen != nil && *f.Rule.MaxLen > 1 && int(*f.Rule.MaxLen) < limit {
			limit = int(*f.Rule.MaxLen)
		}
		if f.Type == formschema.TypeString {
			v = strings.Join(strings.Fields(v), " ")
		}
		if r := []rune(v); len(r) > limit {
			v = string(r[:limit-1]) + "…"
		}
		data[f.Code] = v
	}
	return data
}

// DescriptionFieldCodes 按约定承载「说明 / 描述」的字段码（不区分大小写）：别的系统带一段说明文字来提单时，
// 填进表单里第一个这样的文本字段。
var DescriptionFieldCodes = []string{"description", "desc", "content", "detail", "details", "remark", "summary", "reason"}

// DescriptionField 表单里第一个按约定承载说明的文本字段的字段码；没有返回空串。
func DescriptionField(form []FormField) string {
	for _, f := range form {
		if IsTextField(f) && slices.Contains(DescriptionFieldCodes, strings.ToLower(f.Code)) {
			return f.Code
		}
	}
	return ""
}

// CheckTextFillable 报告模板能不能由只会填文本字段的系统代为提单：须已启用、不要求关联 CMDB 资源，且每个必填
// 字段都是 codes 内的文本字段。满足返回空串，否则返回不满足的原因（给调用方拼自己的错误）。
func CheckTextFillable(tpl *Template, codes []string) string {
	switch {
	case tpl.Status != TemplateEnabled:
		return "the ticket template is disabled"
	case tpl.CILink == CILinkRequired:
		return "the ticket template requires linked CMDB resources, which cannot be provided"
	}
	for _, f := range tpl.Form {
		if f.Required && (!IsTextField(f) || !slices.Contains(codes, f.Code)) {
			return "the ticket template has a required field (" + f.Name + ") that cannot be filled; " +
				"only text fields with codes " + strings.Join(codes, " / ") + " are filled"
		}
	}
	return ""
}
