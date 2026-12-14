package tempo

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"maps"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracekit"
)

// Tempo 按 ID 取链路返回 OTLP JSON，外层有三种形态：
//
//	/api/traces/{id}     { "batches": [ ResourceSpans… ] }          （新版本改叫 resourceSpans）
//	/api/v2/traces/{id}  { "trace": { "resourceSpans": [ … ] }, "status": … }
//
// ResourceSpans = { "resource": { "attributes" }, "scopeSpans": [ { "scope", "spans": [ Span… ] } ] }。
// Tempo 用 protobuf 的 JSON 映射输出：ID 是 base64、枚举是名字、64 位整数是字符串；OTLP 规范的 JSON 则是
// 十六进制 ID 与数字枚举。两种都接受。

// flex 可能以字符串、也可能以数字出现的标量（64 位整数、枚举）：统一存成文本。
type flex string

// UnmarshalJSON implements json.Unmarshaler.
func (f *flex) UnmarshalJSON(raw []byte) error {
	if len(raw) > 0 && raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return err
		}
		*f = flex(s)
		return nil
	}
	if bytes.Equal(raw, []byte("null")) {
		*f = ""
		return nil
	}
	*f = flex(raw)
	return nil
}

// keyValue OTLP 的一个属性。
type keyValue struct {
	Key   string   `json:"key"`
	Value anyValue `json:"value"`
}

// anyValue OTLP 的属性值（恰有一个字段非空）。
type anyValue struct {
	StringValue *string `json:"stringValue"`
	BoolValue   *bool   `json:"boolValue"`
	IntValue    *flex   `json:"intValue"`
	DoubleValue *flex   `json:"doubleValue"`
	BytesValue  *string `json:"bytesValue"`
	ArrayValue  *struct {
		Values []anyValue `json:"values"`
	} `json:"arrayValue"`
	KvlistValue *struct {
		Values []keyValue `json:"values"`
	} `json:"kvlistValue"`
}

// text 属性值的字符串形态：标量取字面值；数组与键值表渲染成紧凑的 JSON。
func (v *anyValue) text() string {
	switch {
	case v.StringValue != nil:
		return *v.StringValue
	case v.BoolValue != nil:
		return strconv.FormatBool(*v.BoolValue)
	case v.IntValue != nil:
		return string(*v.IntValue)
	case v.DoubleValue != nil:
		return string(*v.DoubleValue)
	case v.BytesValue != nil:
		return *v.BytesValue
	case v.ArrayValue != nil, v.KvlistValue != nil:
		raw, err := json.Marshal(v.plain())
		if err != nil {
			return ""
		}
		return string(raw)
	}
	return ""
}

// plain 属性值的通用形态（供嵌套值渲染 JSON 用）。
func (v *anyValue) plain() any {
	switch {
	case v.ArrayValue != nil:
		out := make([]any, len(v.ArrayValue.Values))
		for i := range v.ArrayValue.Values {
			out[i] = v.ArrayValue.Values[i].plain()
		}
		return out
	case v.KvlistValue != nil:
		out := make(map[string]any, len(v.KvlistValue.Values))
		for i := range v.KvlistValue.Values {
			kv := &v.KvlistValue.Values[i]
			out[kv.Key] = kv.Value.plain()
		}
		return out
	case v.BoolValue != nil:
		return *v.BoolValue
	case v.IntValue != nil:
		return json.Number(*v.IntValue)
	}
	return v.text()
}

// attrMap 属性列表 → 键值表（同名键后者覆盖前者）；空列表返回 nil。
func attrMap(attrs []keyValue) map[string]string {
	if len(attrs) == 0 {
		return nil
	}
	out := make(map[string]string, len(attrs))
	for i := range attrs {
		out[attrs[i].Key] = attrs[i].Value.text()
	}
	return out
}

type rawSpan struct {
	SpanID       string     `json:"spanId"`
	ParentSpanID string     `json:"parentSpanId"`
	Name         string     `json:"name"`
	Kind         flex       `json:"kind"`
	Start        flex       `json:"startTimeUnixNano"`
	End          flex       `json:"endTimeUnixNano"`
	Attributes   []keyValue `json:"attributes"`
	Events       []struct {
		Time       flex       `json:"timeUnixNano"`
		Name       string     `json:"name"`
		Attributes []keyValue `json:"attributes"`
	} `json:"events"`
	Status struct {
		Code    flex   `json:"code"`
		Message string `json:"message"`
	} `json:"status"`
}

// 用到的属性键。
const (
	attrServiceName = "service.name"
	// attrStatusDescription span 状态的说明文字放进属性里的键（与 Jaeger 对 OTLP 数据的做法一致）。
	attrStatusDescription = "otel.status_description"
)

// spanSink 解码中的一条链路：收下的 span，以及是否有 span 因超过上限被跳过。
type spanSink struct {
	spans     []tc.Span
	truncated bool
}

// decodeTrace 流式解码一条链路的 OTLP JSON。至多保留 tracekit.MaxDecodeSpans 个 span，超出的逐个跳过并报告
// truncated。
func decodeTrace(raw []byte) (spans []tc.Span, truncated bool, err error) {
	return decodeTraceFrom(bytes.NewReader(raw))
}

// decodeTraceFrom 同 decodeTrace，直接从响应体读（链路详情可达几十 MiB，不整段进内存）。
func decodeTraceFrom(r io.Reader) (spans []tc.Span, truncated bool, err error) {
	dec := tracekit.NewReaderDecoder(r)
	var sink spanSink
	if err := decodeEnvelope(dec, &sink); err != nil {
		return nil, false, tracekit.ParseErrorOf(err)
	}
	return sink.spans, sink.truncated, nil
}

// decodeEnvelope 解码外层对象：batches / resourceSpans 是批次数组，trace 是再包了一层的同形对象。
// v2 接口另带 status：PARTIAL 表示 Tempo 按 max_bytes_per_trace 截掉了一部分 span（message 里是说明），
// 与超过 span 上限一样报告为截断——用户要知道看到的不是整条链路。
func decodeEnvelope(dec *json.Decoder, sink *spanSink) error {
	return tracekit.Object(dec, func(key string) error {
		switch key {
		case "trace":
			return decodeEnvelope(dec, sink)
		case "batches", "resourceSpans":
			return tracekit.Array(dec, func() error { return decodeBatch(dec, sink) })
		case "status":
			var status flex
			if err := dec.Decode(&status); err != nil {
				return err
			}
			if strings.EqualFold(string(status), statusPartial) {
				sink.truncated = true
			}
			return nil
		}
		return tracekit.Skip(dec)
	})
}

// statusPartial v2 接口 status 里「链路被截掉了一部分」的取值。
const statusPartial = "PARTIAL"

// decodeBatch 解码一个 ResourceSpans：其中的 span 共用一份资源属性。resource 通常排在 span 前面，但不依赖
// 这个顺序——span 先收下，整个批次读完再补服务名与资源属性。
func decodeBatch(dec *json.Decoder, sink *spanSink) error {
	spans := &sink.spans
	var resource struct {
		Attributes []keyValue `json:"attributes"`
	}
	first := len(*spans)
	err := tracekit.Object(dec, func(key string) error {
		switch key {
		case "resource":
			return dec.Decode(&resource)
		case "scopeSpans", "instrumentationLibrarySpans":
			return tracekit.Array(dec, func() error {
				return tracekit.Object(dec, func(key string) error {
					if key != "spans" {
						return tracekit.Skip(dec)
					}
					return tracekit.Array(dec, func() error {
						if len(*spans) >= tracekit.MaxDecodeSpans {
							sink.truncated = true
							return tracekit.Skip(dec)
						}
						var rs rawSpan
						if err := dec.Decode(&rs); err != nil {
							return err
						}
						*spans = append(*spans, convertSpan(&rs))
						return nil
					})
				})
			})
		}
		return tracekit.Skip(dec)
	})
	if err != nil {
		return err
	}
	res := attrMap(resource.Attributes)
	for i := first; i < len(*spans); i++ {
		sp := &(*spans)[i]
		sp.Service = res[attrServiceName]
		// 每个 span 一份副本：用例层会就地脱敏与截断。
		sp.Resource = maps.Clone(res)
	}
	return nil
}

// convertSpan 把一个 OTLP span 换成契约的 Span（服务名与 resource 由 decodeBatch 之后补）。
func convertSpan(rs *rawSpan) tc.Span {
	start, end := parseNanos(rs.Start), parseNanos(rs.End)
	var duration uint64
	if end > start {
		duration = end - start
	}
	sp := tc.Span{
		SpanID:       normalizeID(rs.SpanID),
		ParentSpanID: normalizeID(rs.ParentSpanID),
		Operation:    rs.Name,
		StartNs:      strconv.FormatUint(start, 10),
		DurationNs:   strconv.FormatUint(duration, 10),
		Error:        statusIsError(string(rs.Status.Code)),
		Kind:         tracekit.Kind(string(rs.Kind)),
		Attributes:   attrMap(rs.Attributes),
	}
	if rs.Status.Message != "" {
		if sp.Attributes == nil {
			sp.Attributes = map[string]string{}
		}
		sp.Attributes[attrStatusDescription] = rs.Status.Message
	}
	for i := range rs.Events {
		ev := &rs.Events[i]
		sp.Events = append(sp.Events, tc.SpanEvent{
			TsNs:       strconv.FormatUint(parseNanos(ev.Time), 10),
			Name:       ev.Name,
			Attributes: attrMap(ev.Attributes),
		})
	}
	return sp
}

// statusIsError span 状态码是否 ERROR：枚举名 STATUS_CODE_ERROR 或枚举值 2。
func statusIsError(code string) bool {
	return code == "STATUS_CODE_ERROR" || code == "2"
}

// parseNanos 纳秒时间戳（十进制 uint64 的文本）；不合法按 0。
func parseNanos(f flex) uint64 {
	n, _ := strconv.ParseUint(string(f), 10, 64)
	return n
}

// normalizeID 把 trace / span ID 归一成小写十六进制。输入可能是十六进制（OTLP 规范的 JSON，16 或 32 位）
// 或 base64（protobuf 的 JSON 映射，8 / 16 字节编码后是 12 / 24 个字符）——两种形态的长度不会相同，
// 所以长度是 16 或 32 且全是十六进制字符的按十六进制，其余先按 base64 解。全零（没有父 span）与空返回空串。
func normalizeID(s string) string {
	if s == "" {
		return ""
	}
	var id string
	switch {
	case (len(s) == 16 || len(s) == 32) && isHex(s):
		id = strings.ToLower(s)
	default:
		raw, err := base64.StdEncoding.DecodeString(s)
		switch {
		case err == nil:
			id = hex.EncodeToString(raw)
		case isHex(s):
			id = strings.ToLower(s)
		default:
			return ""
		}
	}
	if strings.Trim(id, "0") == "" {
		return ""
	}
	return id
}

func isHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}
