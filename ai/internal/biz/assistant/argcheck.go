package biz

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strings"
	"unicode"
)

// 参数前置校验：工具调用发出之前按入参结构核一遍，不合格的直接把具体问题回给模型，不消耗一次真实接口调用。
//
// 校验是**宽松**的，只拦确定会出错或确定会被静默忽略的情况——宁可放过也不能误拦一个后端本来会接受的调用：
//   - 未知参数：结构声明了 additionalProperties=false 时才判；proto 原名（snake_case）与 JSON 名（camelCase）都认
//     （protojson 两种都接受）。后端对未知字段是静默丢弃，模型以为过滤生效了、其实拿回的是全量——这是最值得拦的一类。
//   - 缺必填参数。
//   - 形态明显不符：该是对象的给了标量 / 数组，该是数组的给了对象，该是标量的给了对象 / 数组。
//   - 枚举值不在取值范围内（数字放行：protojson 接受枚举序号）。
//
// 不判的：数字与数字字符串互换（64 位整数两种写法都合法）、布尔与 "true" / "false"、数组位置给了单个标量、
// 字符串格式（时间、时长）。这些由后端判定，错了照常以接口错误回灌。
const (
	// argCheckMaxProblems 一次回给模型的问题条数上限；argCheckMaxDepth 嵌套校验深度上限。
	argCheckMaxProblems = 3
	argCheckMaxDepth    = 6
	// argCheckMaxNames 提示里列出的可用参数名上限。
	argCheckMaxNames = 30
)

// checkArguments 按工具入参结构校验参数；返回问题说明（空 = 通过）。schema 或参数不是合法 JSON 对象时不判。
func checkArguments(schema, args json.RawMessage) string {
	if len(schema) == 0 || len(args) == 0 {
		return ""
	}
	var s map[string]any
	if err := json.Unmarshal(schema, &s); err != nil || s == nil {
		return ""
	}
	var v any
	if err := json.Unmarshal(args, &v); err != nil {
		return ""
	}
	var problems []string
	checkValue(s, v, "", 0, &problems)
	if len(problems) == 0 {
		return ""
	}
	return "参数不符合该工具的入参结构，本次调用未执行：" + strings.Join(problems, "；") + "。请修正后重新调用"
}

// checkValue 按 schema 校验一个值；path 为参数路径（顶层为空）。
func checkValue(schema map[string]any, v any, path string, depth int, problems *[]string) {
	if len(*problems) >= argCheckMaxProblems || depth > argCheckMaxDepth || v == nil {
		return
	}
	if enum, ok := schema["enum"].([]any); ok && len(enum) > 0 {
		if s, isString := v.(string); isString && !slices.Contains(enum, any(s)) {
			*problems = append(*problems, fmt.Sprintf("%s 的取值 %q 不在可选范围内（可选：%s）", pathLabel(path), truncateRunes(s, 40), enumList(enum)))
		}
		return
	}
	switch schema["type"] {
	case "object":
		obj, ok := v.(map[string]any)
		if !ok {
			*problems = append(*problems, pathLabel(path)+" 应为对象")
			return
		}
		checkObject(schema, obj, path, depth, problems)
	case "array":
		switch items := v.(type) {
		case map[string]any:
			*problems = append(*problems, pathLabel(path)+" 应为数组")
		case []any:
			item, _ := schema["items"].(map[string]any)
			if item == nil {
				return
			}
			for i, el := range items {
				checkValue(item, el, fmt.Sprintf("%s[%d]", path, i), depth+1, problems)
			}
		}
	case "string", "integer", "number", "boolean":
		switch v.(type) {
		case map[string]any, []any:
			*problems = append(*problems, fmt.Sprintf("%s 应为%s", pathLabel(path), scalarLabel(schema["type"])))
		}
	}
}

// checkObject 对象：未知参数（仅 additionalProperties=false）、缺必填、逐字段下钻。
func checkObject(schema map[string]any, obj map[string]any, path string, depth int, problems *[]string) {
	props, _ := schema["properties"].(map[string]any)
	if props == nil {
		return
	}
	closed := false
	if ap, ok := schema["additionalProperties"].(bool); ok && !ap {
		closed = true
	}
	seen := make(map[string]struct{}, len(obj))
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		name, sub := resolveProperty(props, k)
		if sub == nil {
			if closed && len(*problems) < argCheckMaxProblems {
				*problems = append(*problems, fmt.Sprintf("未知参数 %s（可用参数：%s）", joinPath(path, k), propertyList(props)))
			}
			continue
		}
		seen[name] = struct{}{}
		checkValue(sub, obj[k], joinPath(path, k), depth+1, problems)
	}
	if required, ok := schema["required"].([]any); ok {
		for _, r := range required {
			name, _ := r.(string)
			if _, ok := seen[name]; name == "" || ok {
				continue
			}
			if len(*problems) < argCheckMaxProblems {
				*problems = append(*problems, "缺少必填参数 "+joinPath(path, name))
			}
		}
	}
}

// resolveProperty 按参数名找字段定义：原名、camelCase（proto 原名 → JSON 名）、snake_case（JSON 名 → proto 原名）都认。
func resolveProperty(props map[string]any, key string) (string, map[string]any) {
	for _, name := range []string{key, snakeToCamel(key), camelToSnake(key)} {
		if sub, ok := props[name].(map[string]any); ok {
			return name, sub
		}
	}
	return "", nil
}

// snakeToCamel page_size → pageSize。
func snakeToCamel(s string) string {
	if !strings.Contains(s, "_") {
		return s
	}
	var b strings.Builder
	upper := false
	for _, r := range s {
		switch {
		case r == '_':
			upper = true
		case upper:
			b.WriteRune(unicode.ToUpper(r))
			upper = false
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// camelToSnake pageSize → page_size。
func camelToSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte('_')
			}
			b.WriteRune(unicode.ToLower(r))
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func joinPath(path, key string) string {
	if path == "" {
		return key
	}
	return path + "." + key
}

func pathLabel(path string) string {
	if path == "" {
		return "参数"
	}
	return "参数 " + path
}

func scalarLabel(t any) string {
	switch t {
	case "string":
		return "字符串"
	case "integer", "number":
		return "数字"
	case "boolean":
		return "布尔值"
	}
	return "标量"
}

// propertyList 可用参数名（升序，至多 argCheckMaxNames 个）。
func propertyList(props map[string]any) string {
	names := make([]string, 0, len(props))
	for k := range props {
		names = append(names, k)
	}
	sort.Strings(names)
	if len(names) > argCheckMaxNames {
		return strings.Join(names[:argCheckMaxNames], "、") + " 等"
	}
	return strings.Join(names, "、")
}

// enumList 枚举取值（至多 12 个）。
func enumList(enum []any) string {
	out := make([]string, 0, len(enum))
	for _, e := range enum {
		if s, ok := e.(string); ok {
			out = append(out, s)
		}
		if len(out) == 12 {
			out = append(out, "…")
			break
		}
	}
	return strings.Join(out, "、")
}
