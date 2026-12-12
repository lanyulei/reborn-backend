package loki

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// query_range 的 streams 结果 → 日志行。

// queryData 查询接口响应的 data 段。
type queryData struct {
	ResultType string `json:"resultType"`
	// EncodingFlags 含 categorize-labels 时，stream 里只有流标签，结构化元数据与解析出的字段在每行的第三个元素里。
	EncodingFlags []string        `json:"encodingFlags"`
	Result        json.RawMessage `json:"result"`
}

// stream 结果里的一条流。Values 的元素是 [时间戳纳秒, 行内容] 或 [时间戳纳秒, 行内容, {structuredMetadata, parsed}]。
type stream struct {
	Stream map[string]string   `json:"stream"`
	Values [][]json.RawMessage `json:"values"`
}

type entryMeta struct {
	StructuredMetadata map[string]string `json:"structuredMetadata"`
	Parsed             map[string]string `json:"parsed"`
}

// rowMaker 把 Loki 的行换成契约里的行。
type rowMaker struct {
	spec *tc.DatasourceSpec
	// restricted 本次查询的范围受限：范围字段只认流标签（见 makeRow）。
	restricted bool
	// labels 已知的流标签名：老版本 Loki 不分类返回时，用它把流标签从混在一起的标签里分出来（用到才取）。
	labels func() map[string]bool
}

// errorLabels 解析器失败时 Loki 加的标签：不是日志的字段，不往外带。
var errorLabels = []string{"__error__", "__error_details__"}

// decode 把 streams 结果解码成行（顺序不保证，由调用方排序）。
func (rm *rowMaker) decode(d *queryData) ([]row, error) {
	if d.ResultType != "streams" {
		// 注入时已经拒绝了指标查询；真走到这里说明后端返回了别的形态，绝不当成日志行往外给。
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "only log queries are supported; Loki returned a %q result", d.ResultType)
	}
	var streams []stream
	if len(d.Result) > 0 {
		if err := json.Unmarshal(d.Result, &streams); err != nil {
			return nil, errUnparsable
		}
	}
	categorized := slices.Contains(d.EncodingFlags, "categorize-labels")
	var known map[string]bool
	if !categorized && len(streams) > 0 {
		known = rm.labels()
	}
	var rows []row
	for _, s := range streams {
		labels, mixed := s.Stream, map[string]string(nil)
		if !categorized {
			labels, mixed = split(s.Stream, known)
		}
		fp := fingerprint(labels)
		key := contextKey(labels)
		for _, v := range s.Values {
			if len(v) < 2 {
				return nil, errUnparsable
			}
			var tsText, line string
			if json.Unmarshal(v[0], &tsText) != nil || json.Unmarshal(v[1], &line) != nil {
				return nil, errUnparsable
			}
			ts, err := strconv.ParseInt(tsText, 10, 64)
			if err != nil {
				return nil, errUnparsable
			}
			var meta entryMeta
			if len(v) > 2 {
				// 形态不认识就当没有：元数据只是补充信息。
				_ = json.Unmarshal(v[2], &meta)
			}
			if mixed != nil {
				meta.Parsed = mixed
			}
			r := rm.makeRow(labels, meta, ts, line)
			r.id = rowID(fp, ts, line)
			r.log.ID, r.log.ContextKey = r.id, key
			rows = append(rows, r)
		}
	}
	return rows, nil
}

// split 老版本 Loki（不支持分类返回）把流标签、结构化元数据、解析出的字段混在 stream 里：按已知的流标签名分开。
// 不知道标签名时全部当作流标签。
func split(all map[string]string, known map[string]bool) (labels, rest map[string]string) {
	if len(known) == 0 {
		return all, nil
	}
	labels, rest = map[string]string{}, map[string]string{}
	for k, v := range all {
		if known[k] {
			labels[k] = v
		} else {
			rest[k] = v
		}
	}
	return labels, rest
}

// makeRow 组装一行：标准字段、级别、消息与其余字段。
//
// 标准字段的取值顺序是流标签 → 结构化元数据 → 解析出的字段。范围受限时，范围字段（cluster / namespace /
// service / host / pod）只认流标签：范围是按流标签注入的，而解析出的字段来自日志内容、还能被原生查询的
// label_format 改写，拿它们填 Std 会让用例层的复核形同虚设。分类返回下，被 label_format / drop 动过的流标签
// 不再出现在 stream 里，于是这样的行在复核时被丢弃——宁可少给。
func (rm *rowMaker) makeRow(labels map[string]string, meta entryMeta, ts int64, line string) row {
	m := rm.spec.Mapping
	lookup := func(field string, labelsOnly bool) string {
		if field == "" {
			return ""
		}
		if v := labels[field]; v != "" || labelsOnly {
			return v
		}
		if v := meta.StructuredMetadata[field]; v != "" {
			return v
		}
		if v := meta.Parsed[field]; v != "" {
			return v
		}
		return meta.Parsed[sanitizeName(field)]
	}
	std := map[string]string{}
	used := map[string]bool{}
	for _, k := range []string{tc.StdService, tc.StdCluster, tc.StdNamespace, tc.StdPod, tc.StdHost, tc.StdTraceID} {
		field := m.Field(k)
		used[field], used[sanitizeName(field)] = true, true
		if v := lookup(field, rm.restricted && tc.IsScopeField(k)); v != "" {
			std[k] = v
		}
	}
	level := lookup(m.Level, false)
	if level == "" && m.Level != "" {
		level = meta.StructuredMetadata[detectedLevel]
	}
	if level != "" {
		std[tc.StdLevel] = level
	}
	used[m.Level], used[sanitizeName(m.Level)] = true, true
	message := line
	if m.Message != "" {
		if v := lookup(m.Message, false); v != "" {
			message = v
			used[m.Message], used[sanitizeName(m.Message)] = true, true
		}
	}
	for _, l := range errorLabels {
		used[l] = true
	}
	fields := map[string]string{}
	for _, src := range []map[string]string{meta.Parsed, meta.StructuredMetadata, labels} {
		for k, v := range src {
			if !used[k] {
				fields[k] = v
			}
		}
	}
	return row{ts: ts, log: tc.LogRow{
		TsNs: strconv.FormatInt(ts, 10), Level: level, Message: message, Std: std, Fields: fields,
	}}
}

// fingerprint 流标签的规范文本（按名排序）：同一条流每次查询都相同。
func fingerprint(labels map[string]string) string {
	var b strings.Builder
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		b.WriteString(k)
		b.WriteByte(1)
		b.WriteString(labels[k])
		b.WriteByte(2)
	}
	return b.String()
}

// rowID 行标识。Loki 没有行 ID：用（流标签指纹 + 纳秒时间戳 + 行内容）的摘要，同一行每次查询都相同。
// 同一条流里时间戳与内容都相同的两行 Loki 自己就会去重，所以它在一次查询内唯一。
func rowID(fp string, ts int64, line string) string {
	h := sha256.New()
	h.Write([]byte(fp))
	var buf [9]byte
	binary.BigEndian.PutUint64(buf[1:], uint64(ts)) //nolint:gosec // 只作摘要输入
	h.Write(buf[:])
	h.Write([]byte(line))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// contextKey 上下文定位键：该行所在流的完整流标签（base64url 的 JSON）。放不下（超过契约上限）时为空，
// 这样的行没有上下文。
func contextKey(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	raw, err := json.Marshal(labels)
	if err != nil {
		return ""
	}
	key := base64.RawURLEncoding.EncodeToString(raw)
	if len(key) > tc.MaxContextKeyBytes {
		return ""
	}
	return key
}

// maxContextLabels 定位键里标签个数的上限（Loki 默认每条流至多 15 个标签，留足余量）。
const maxContextLabels = 64

// decodeContextKey 解码并校验定位键：必须是「合法标签名 → 值」的非空映射。它来自客户端，不可信——
// 用它拼出的选择器照样要注入范围。
func decodeContextKey(key string) (map[string]string, error) {
	bad := tc.Errorf(tc.ReasonQueryInvalid, "context_key is malformed")
	raw, err := base64.RawURLEncoding.DecodeString(key)
	if err != nil {
		return nil, bad
	}
	var labels map[string]string
	if json.Unmarshal(raw, &labels) != nil || len(labels) == 0 || len(labels) > maxContextLabels {
		return nil, bad
	}
	for k := range labels {
		if !validLabelName(k) {
			return nil, bad
		}
	}
	return labels, nil
}
