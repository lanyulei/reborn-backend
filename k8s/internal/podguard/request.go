package podguard

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strings"

	"sigs.k8s.io/yaml"
)

// ErrUnverifiable 请求体无法可靠地解析成「会写进集群的内容」：编码不认识（protobuf / CBOR / 压缩）、JSON 里有
// 重复的键、JSON Patch 用了 copy / move ……。守卫开启时调用方对这类请求保守拒绝——放行就等于换一种编码
// 即可绕过检查。kubectl 与常见客户端发的 JSON / YAML / 合并补丁 / 策略合并补丁 / 服务端应用都能解析。
var ErrUnverifiable = errors.New("podguard: request body cannot be verified")

func unverifiable(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrUnverifiable, fmt.Sprintf(format, args...))
}

// maxDepth JSON 嵌套深度上限（Pod 规格远浅于此；防止超深嵌套耗尽栈）。
const maxDepth = 256

// CheckRequest 检查一个直接发给集群 API 的写请求（限时 kubeconfig 透传）：method 为 POST / PUT / PATCH，
// contentType 与 contentEncoding 取自请求头，body 为完整的请求体。返回命中的字段；请求体无法可靠解析时返回
// ErrUnverifiable（带原因）。不在守卫范围内的资源恒返回 nil, nil。
//
// 各类请求体的处理：
//   - POST / PUT 的 JSON、YAML：完整对象；
//   - PATCH 的合并补丁（merge-patch+json）、策略合并补丁（strategic-merge-patch+json）、服务端应用
//     （apply-patch+yaml）：都是「部分对象」，按同一套规则检查——补丁里没出现的字段不改动；
//   - PATCH 的 JSON Patch（json-patch+json）：把每个 add / replace 操作按路径还原成部分对象再检查；remove /
//     test 不引入内容；copy / move 能把别处的值搬进 Pod 规格而补丁里看不到这个值，一律视为无法核验。
func CheckRequest(group, resource, method, contentType, contentEncoding string, body []byte) ([]Violation, error) {
	if !Guarded(group, resource) {
		return nil, nil
	}
	if enc := strings.ToLower(strings.TrimSpace(contentEncoding)); enc != "" && enc != "identity" {
		return nil, unverifiable("content encoding %q is not supported", contentEncoding)
	}
	media := ""
	if strings.TrimSpace(contentType) != "" {
		parsed, _, err := mime.ParseMediaType(contentType)
		if err != nil {
			return nil, unverifiable("malformed content type")
		}
		media = strings.ToLower(parsed)
	}
	switch method {
	case http.MethodPost, http.MethodPut:
		switch media {
		case "", "application/json":
			return checkObject(group, resource, body, false)
		case "application/yaml":
			return checkObject(group, resource, body, true)
		}
	case http.MethodPatch:
		switch media {
		case "application/merge-patch+json", "application/strategic-merge-patch+json":
			return checkObject(group, resource, body, false)
		case "application/apply-patch+yaml":
			return checkObject(group, resource, body, true)
		case "application/json-patch+json":
			return checkJSONPatch(group, resource, body)
		}
	default:
		return nil, nil
	}
	return nil, unverifiable("content type %q is not supported; use JSON or YAML", media)
}

func checkObject(group, resource string, body []byte, isYAML bool) ([]Violation, error) {
	if isYAML {
		// 与 API Server 同一条路径：先转成 JSON 再解码。
		converted, err := yaml.YAMLToJSON(body)
		if err != nil {
			return nil, unverifiable("invalid YAML")
		}
		body = converted
	}
	v, err := decodeStrict(body)
	if err != nil {
		return nil, err
	}
	obj, ok := v.(map[string]any)
	if !ok {
		return nil, unverifiable("the request body is not an object")
	}
	return Check(group, resource, obj), nil
}

func checkJSONPatch(group, resource string, body []byte) ([]Violation, error) {
	v, err := decodeStrict(body)
	if err != nil {
		return nil, err
	}
	ops, ok := v.([]any)
	if !ok {
		return nil, unverifiable("a JSON patch must be an array of operations")
	}
	var out []Violation
	for i, raw := range ops {
		op, ok := raw.(map[string]any)
		if !ok {
			return nil, unverifiable("JSON patch operation %d is not an object", i)
		}
		kind, _ := field(op, "op").(string)
		path, isString := field(op, "path").(string)
		if !isString {
			return nil, unverifiable("JSON patch operation %d has no path", i)
		}
		switch strings.ToLower(kind) {
		case "remove", "test":
		case "add", "replace":
			for _, hit := range Check(group, resource, synthesize(path, field(op, "value"))) {
				hit.Field = fmt.Sprintf("patch[%d] %s", i, hit.Field)
				out = append(out, hit)
			}
		case "copy", "move":
			return nil, unverifiable("JSON patch operation %q is not allowed here; use add / replace with an explicit value", kind)
		default:
			return nil, unverifiable("unknown JSON patch operation %q", kind)
		}
	}
	return out, nil
}

// field 取映射里名字（大小写不敏感）为 name 的值；没有返回 nil。
func field(m map[string]any, name string) any {
	if v, ok := m[name]; ok {
		return v
	}
	for k, v := range m {
		if strings.EqualFold(k, name) {
			return v
		}
	}
	return nil
}

// synthesize 把 JSON Pointer 路径与取值还原成一个部分对象：数组下标（数字或 "-"）还原成单元素数组，其余还原
// 成映射。路径不是以 / 开头的非空串时返回 nil（这样的补丁集群会拒绝）。
func synthesize(pointer string, value any) map[string]any {
	if pointer == "" {
		obj, _ := value.(map[string]any)
		return obj
	}
	if !strings.HasPrefix(pointer, "/") {
		return nil
	}
	segs := strings.Split(pointer[1:], "/")
	node := value
	for i := len(segs) - 1; i >= 0; i-- {
		seg := strings.ReplaceAll(strings.ReplaceAll(segs[i], "~1", "/"), "~0", "~")
		if i > 0 && isIndex(seg) {
			node = []any{node}
			continue
		}
		node = map[string]any{seg: node}
	}
	obj, _ := node.(map[string]any)
	return obj
}

func isIndex(seg string) bool {
	if seg == "-" {
		return true
	}
	if seg == "" {
		return false
	}
	for _, r := range seg {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// decodeStrict 解码一个 JSON 值，比 encoding/json 多三条约束：同一个对象里不得有重复的键、顶层值之后不得有
// 多余内容、嵌套不超过 maxDepth。（只差大小写的键不算重复——标签键可以如此；Check 会把它们全部看一遍。）
//
// 重复键必须拒绝：解到 map 里是「后者整体覆盖前者」，而 API Server 解到结构体里是「后者合并进前者」——
// {"spec":{"hostNetwork":true},"spec":{"containers":[…]}} 在这里看不到 hostNetwork，集群却会采纳它。
func decodeStrict(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	v, err := decodeValue(dec, 0)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, unverifiable("unexpected content after the JSON value")
	}
	return v, nil
}

func decodeValue(dec *json.Decoder, depth int) (any, error) {
	if depth > maxDepth {
		return nil, unverifiable("JSON is nested too deeply")
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, unverifiable("invalid JSON")
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return tok, nil
	}
	switch delim {
	case '{':
		obj := map[string]any{}
		seen := map[string]struct{}{}
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return nil, unverifiable("invalid JSON")
			}
			key, ok := keyTok.(string)
			if !ok {
				return nil, unverifiable("invalid JSON")
			}
			if _, dup := seen[key]; dup {
				return nil, unverifiable("duplicate key %q", key)
			}
			seen[key] = struct{}{}
			if obj[key], err = decodeValue(dec, depth+1); err != nil {
				return nil, err
			}
		}
		if _, err := dec.Token(); err != nil {
			return nil, unverifiable("invalid JSON")
		}
		return obj, nil
	case '[':
		list := []any{}
		for dec.More() {
			item, err := decodeValue(dec, depth+1)
			if err != nil {
				return nil, err
			}
			list = append(list, item)
		}
		if _, err := dec.Token(); err != nil {
			return nil, unverifiable("invalid JSON")
		}
		return list, nil
	}
	return nil, unverifiable("invalid JSON")
}
