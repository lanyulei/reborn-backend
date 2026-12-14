package jaeger

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"strconv"
	"strings"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracekit"
)

// Jaeger Query 的链路 JSON（/api/traces 与 /api/traces/{id} 同形）：
//
//	{ "data": [ { "traceID", "spans": [ { "spanID", "operationName", "references": [{refType, spanID}],
//	  "startTime"(微秒), "duration"(微秒), "tags": [{key,type,value}], "logs": [{timestamp, fields}],
//	  "processID" } ], "processes": { "p1": { "serviceName", "tags" } } } ], "errors": [...] }
//
// processes 排在 spans 之后，所以 span 先按 processID 记下，等整条链路读完再补服务名与进程标签。

// keyValue Jaeger 的一个标签：value 随 type 是字符串、布尔或数字。
type keyValue struct {
	Key   string `json:"key"`
	Value any    `json:"value"`
}

type rawSpan struct {
	SpanID        string `json:"spanID"`
	OperationName string `json:"operationName"`
	References    []struct {
		RefType string `json:"refType"`
		SpanID  string `json:"spanID"`
	} `json:"references"`
	StartTime int64      `json:"startTime"`
	Duration  int64      `json:"duration"`
	Tags      []keyValue `json:"tags"`
	Logs      []struct {
		Timestamp int64      `json:"timestamp"`
		Fields    []keyValue `json:"fields"`
	} `json:"logs"`
	ProcessID string `json:"processID"`
}

type rawProcess struct {
	ServiceName string     `json:"serviceName"`
	Tags        []keyValue `json:"tags"`
}

// 引用类型与用到的标签键。
const (
	refChildOf     = "CHILD_OF"
	refFollowsFrom = "FOLLOWS_FROM"

	tagError      = "error"
	tagStatusCode = "otel.status_code"
	tagSpanKind   = "span.kind"
	// fieldEvent 日志字段里承载事件名的键（OTLP 的 event name 入库时落在这里）。
	fieldEvent = "event"
	// attrServiceName 写进 resource 的服务名键，与 OTLP 的资源属性同名（Jaeger 把它单独放在 serviceName 上）。
	attrServiceName = "service.name"
)

// decodeTraces 流式解码响应体里的链路，每读完一条就交给 fn（fn 用完即可丢弃，不积压）。每条链路至多保留
// tracekit.MaxDecodeSpans 个 span，超出的逐个跳过，此时交给 fn 的 truncated 为 true。
func decodeTraces(raw []byte, fn func(traceID string, spans []tc.Span, truncated bool)) error {
	return decodeTracesFrom(bytes.NewReader(raw), fn)
}

// decodeTracesFrom 同 decodeTraces，直接从响应体读（链路详情可达几十 MiB，不整段进内存）。
func decodeTracesFrom(r io.Reader, fn func(traceID string, spans []tc.Span, truncated bool)) error {
	dec := tracekit.NewReaderDecoder(r)
	err := tracekit.Object(dec, func(key string) error {
		if key != "data" {
			return tracekit.Skip(dec)
		}
		return tracekit.Array(dec, func() error {
			traceID, spans, truncated, err := decodeTrace(dec)
			if err != nil {
				return err
			}
			fn(traceID, spans, truncated)
			return nil
		})
	})
	if err != nil {
		return tracekit.ParseErrorOf(err)
	}
	return nil
}

// decodeTrace 解码一条链路；truncated 表示 span 超过上限、多出的被跳过了。
func decodeTrace(dec *json.Decoder) (traceID string, spans []tc.Span, truncated bool, err error) {
	var (
		pids      []string // 与 spans 一一对应的 processID
		processes map[string]rawProcess
	)
	err = tracekit.Object(dec, func(key string) error {
		switch key {
		case "traceID":
			return dec.Decode(&traceID)
		case "processes":
			return dec.Decode(&processes)
		case "spans":
			return tracekit.Array(dec, func() error {
				if len(spans) >= tracekit.MaxDecodeSpans {
					truncated = true
					return tracekit.Skip(dec)
				}
				var rs rawSpan
				if err := dec.Decode(&rs); err != nil {
					return err
				}
				spans = append(spans, convertSpan(&rs))
				pids = append(pids, rs.ProcessID)
				return nil
			})
		}
		return tracekit.Skip(dec)
	})
	if err != nil {
		return "", nil, false, err
	}
	resources := make(map[string]map[string]string, len(processes))
	for pid, p := range processes {
		res := tagMap(p.Tags)
		if res == nil {
			res = map[string]string{}
		}
		res[attrServiceName] = p.ServiceName
		resources[pid] = res
	}
	for i := range spans {
		if res, ok := resources[pids[i]]; ok {
			spans[i].Service = res[attrServiceName]
			// 每个 span 一份副本：用例层会就地脱敏与截断。
			spans[i].Resource = maps.Clone(res)
		}
	}
	return strings.ToLower(traceID), spans, truncated, nil
}

// convertSpan 把一个 Jaeger span 换成契约的 Span（服务名与 resource 由 decodeTrace 之后补）。
func convertSpan(rs *rawSpan) tc.Span {
	sp := tc.Span{
		SpanID:       rs.SpanID,
		ParentSpanID: parentOf(rs),
		Operation:    rs.OperationName,
		StartNs:      microsToNanos(rs.StartTime),
		DurationNs:   microsToNanos(rs.Duration),
		Attributes:   tagMap(rs.Tags),
	}
	sp.Error = sp.Attributes[tagError] == "true" || strings.EqualFold(sp.Attributes[tagStatusCode], "ERROR")
	sp.Kind = tracekit.Kind(sp.Attributes[tagSpanKind])
	for _, l := range rs.Logs {
		ev := tc.SpanEvent{TsNs: microsToNanos(l.Timestamp), Attributes: tagMap(l.Fields)}
		if name, ok := ev.Attributes[fieldEvent]; ok {
			ev.Name = name
			delete(ev.Attributes, fieldEvent)
		}
		sp.Events = append(sp.Events, ev)
	}
	return sp
}

// parentOf 父 span：取第一个 CHILD_OF 引用；没有时退到第一个 FOLLOWS_FROM（异步触发的 span 也挂在触发者下面，
// 否则它们会各自成为一棵树的根）。
func parentOf(rs *rawSpan) string {
	follows := ""
	for _, ref := range rs.References {
		switch ref.RefType {
		case refChildOf:
			return ref.SpanID
		case refFollowsFrom:
			if follows == "" {
				follows = ref.SpanID
			}
		}
	}
	return follows
}

// microsToNanos 微秒 → 纳秒的十进制字符串；负数（不该出现）按 0。
func microsToNanos(us int64) string {
	if us <= 0 {
		return "0"
	}
	return strconv.FormatUint(uint64(us)*1000, 10)
}

// tagMap 标签列表 → 键值表（同名键后者覆盖前者）；空列表返回 nil。
func tagMap(tags []keyValue) map[string]string {
	if len(tags) == 0 {
		return nil
	}
	out := make(map[string]string, len(tags))
	for _, kv := range tags {
		out[kv.Key] = tagString(kv.Value)
	}
	return out
}

// tagString 标签值的字符串形态：字符串原样，布尔 true / false，数字取 JSON 里的原文。
func tagString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case json.Number:
		return x.String()
	}
	return fmt.Sprint(v)
}
