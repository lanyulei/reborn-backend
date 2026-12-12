package telemetrycontract

import (
	"slices"
	"unicode/utf8"
)

// 查询结构：core 对外接口换算成它们放进信封的 Query，数据面再校验一次后交给适配器。时间一律 Unix 毫秒
// （请求）/ 纳秒字符串（行与 span 的时间戳，避免 JSON 数字丢精度）。

// 过滤操作符（Filter.Op）。
const (
	OpEq          = "eq"           // 等于 values[0]
	OpNe          = "ne"           // 不等于 values[0]
	OpIn          = "in"           // 在 values 之内
	OpNotIn       = "not_in"       // 不在 values 之内
	OpContains    = "contains"     // 包含子串 values[0]
	OpNotContains = "not_contains" // 不包含子串 values[0]
	OpRegex       = "regex"        // 匹配正则 values[0]（后端方言）
	OpNotRegex    = "not_regex"    // 不匹配正则 values[0]
	OpExists      = "exists"       // 字段存在（不带 values）
	OpNotExists   = "not_exists"   // 字段不存在（不带 values）
)

var filterOps = []string{OpEq, OpNe, OpIn, OpNotIn, OpContains, OpNotContains, OpRegex, OpNotRegex, OpExists, OpNotExists}

// FilterOps 全部过滤操作符。返回副本。
func FilterOps() []string { return slices.Clone(filterOps) }

// 查询的边界。
const (
	MaxFilters       = 20
	MaxFilterValues  = 100
	MaxFilterValue   = 1024 // 单个取值的字节数
	MaxKeywordRunes  = 512
	MaxNativeBytes   = 4096
	MaxCursorBytes   = 4096
	MaxContextLines  = 100
	MaxTraceTags     = 10
	DefaultTraceSize = 20
	MaxTraceSize     = 100
	// 结果截断：字段值 8KB、每行至多 200 个字段、一条链路至多 5000 个 span。
	MaxFieldValueBytes = 8 << 10
	MaxRowFields       = 200
	MaxTraceSpans      = 5000
	// 字段列表至多 500 个、字段取值缺省 Top 20（可调，至多 500）、直方图目标约 60 个桶、覆盖度 / 服务列表至多 500 个。
	MaxFieldCount       = 500
	FieldValuesTop      = 20
	MaxFieldValues      = 500
	HistogramBuckets    = 60
	MaxServices         = 500
	MaxOperations       = 500
	MaxTraceIDLen       = 64
	MaxContextKeyBytes  = 2048
	MaxServiceNameBytes = 255
)

// 排序方向（LogQuery.Direction）。
const (
	DirectionDesc = "desc" // 新的在前（缺省）
	DirectionAsc  = "asc"  // 旧的在前（实时追踪用）
)

// Filter 一个过滤条件。Field 是标准字段键或后端原始字段名（见 ValidFieldName）。
type Filter struct {
	Field  string   `json:"field"`
	Op     string   `json:"op"`
	Values []string `json:"values,omitempty"`
}

// Validate 校验过滤条件的形态（字段名、操作符、取值个数与长度）。
func (f Filter) Validate() error {
	if !ValidFieldName(f.Field) {
		return Errorf(ReasonQueryInvalid, "filter field %q is not a valid field name", f.Field)
	}
	switch f.Op {
	case OpEq, OpNe, OpContains, OpNotContains, OpRegex, OpNotRegex:
		if len(f.Values) != 1 {
			return Errorf(ReasonQueryInvalid, "filter %s %s takes exactly one value", f.Field, f.Op)
		}
	case OpIn, OpNotIn:
		if len(f.Values) == 0 || len(f.Values) > MaxFilterValues {
			return Errorf(ReasonQueryInvalid, "filter %s %s takes 1-%d values", f.Field, f.Op, MaxFilterValues)
		}
	case OpExists, OpNotExists:
		if len(f.Values) != 0 {
			return Errorf(ReasonQueryInvalid, "filter %s %s takes no value", f.Field, f.Op)
		}
	default:
		return Errorf(ReasonQueryInvalid, "filter operator %q is not supported", f.Op)
	}
	for _, v := range f.Values {
		if len(v) > MaxFilterValue || !utf8.ValidString(v) {
			return Errorf(ReasonQueryInvalid, "filter %s has an over-long or non-UTF-8 value", f.Field)
		}
	}
	return nil
}

// LogQuery 日志检索（log.search / log.histogram）。
type LogQuery struct {
	DatasourceID string `json:"datasource_id"`
	// FromMs / ToMs 时间范围（Unix 毫秒，左闭右开）；ToMs > FromMs，跨度不超过数据源的 max_range_hours。
	FromMs int64 `json:"from_ms"`
	ToMs   int64 `json:"to_ms"`
	// Filters 过滤条件（合取）；Keyword 全文包含。
	Filters []Filter `json:"filters,omitempty"`
	Keyword string   `json:"keyword,omitempty"`
	// Native 原生查询文本；非空时忽略 Filters / Keyword。
	Native string `json:"native,omitempty"`
	// Limit 行数；0 取数据源的 page_size。上限：page_size 的上限 500，导出时 5000。
	Limit int32 `json:"limit,omitempty"`
	// Cursor 翻页游标（上一页的 next_cursor，不透明）。
	Cursor string `json:"cursor,omitempty"`
	// Direction 排序方向：desc（缺省）| asc。
	Direction string `json:"direction,omitempty"`
	// Tail 实时追踪的轮询，要求 Direction=asc。调用方拿着上一次的 next_cursor 反复调用，契约是：
	//   - 每次都返回非空的 next_cursor，追到头（这次没有新行）也一样——有行时是最后一行之后的位置，没有行时
	//     是传入的游标（首次调用没带游标且没有行时，是时间范围起点的位置）；下一次调用从那里接着拿后来写入的行；
	//   - 不受数据源 max_rows 的累计限制（追踪由设置里的 tail_max_minutes 限制时长）；
	//   - 行的顺序、去重与范围强制同普通检索。
	// core 另用它归并审计（同一用户同一数据源 60 秒内只记一条）。
	Tail bool `json:"tail,omitempty"`
	// Export 导出（放宽 Limit 上限）。
	Export bool `json:"export,omitempty"`
}

// Validate 校验与数据源无关的部分（形态与上限）；时间跨度、Limit 的缺省值由数据面按数据源限额处理。
func (q *LogQuery) Validate() error {
	if err := validateRange(q.FromMs, q.ToMs); err != nil {
		return err
	}
	if len(q.Native) > MaxNativeBytes || !utf8.ValidString(q.Native) {
		return Errorf(ReasonQueryInvalid, "native query exceeds %d bytes or is not UTF-8", MaxNativeBytes)
	}
	if utf8.RuneCountInString(q.Keyword) > MaxKeywordRunes || !utf8.ValidString(q.Keyword) {
		return Errorf(ReasonQueryInvalid, "keyword exceeds %d characters or is not UTF-8", MaxKeywordRunes)
	}
	if len(q.Filters) > MaxFilters {
		return Errorf(ReasonQueryInvalid, "at most %d filters are supported", MaxFilters)
	}
	for _, f := range q.Filters {
		if err := f.Validate(); err != nil {
			return err
		}
	}
	limitMax := int32(MaxPageSize)
	if q.Export {
		limitMax = MaxExportLimit
	}
	if q.Limit < 0 || q.Limit > limitMax {
		return Errorf(ReasonQueryInvalid, "limit must be between 0 and %d", limitMax)
	}
	if len(q.Cursor) > MaxCursorBytes {
		return Errorf(ReasonQueryInvalid, "cursor is too long")
	}
	switch q.Direction {
	case "", DirectionDesc, DirectionAsc:
	default:
		return Errorf(ReasonQueryInvalid, "direction must be %s or %s", DirectionDesc, DirectionAsc)
	}
	if q.Tail && !q.Asc() {
		return Errorf(ReasonQueryInvalid, "tail requires direction %s", DirectionAsc)
	}
	return nil
}

// Asc 是否升序。
func (q *LogQuery) Asc() bool { return q.Direction == DirectionAsc }

// LogRow 一行日志。
type LogRow struct {
	// ID 行标识（后端的文档 ID；没有的后端由适配器合成稳定的摘要），同一查询内唯一，供去重与上下文定位。
	ID string `json:"id"`
	// TsNs 时间戳，Unix 纳秒的十进制字符串。
	TsNs    string `json:"ts_ns"`
	Level   string `json:"level,omitempty"`
	Message string `json:"message"`
	// Std 标准字段键 → 值（只含该数据源映射过且该行有值的键）；复核数据范围只看它。
	Std map[string]string `json:"std,omitempty"`
	// Fields 其余字段（扁平化为点分键，值截断到 8KB，至多 200 个）。
	Fields map[string]string `json:"fields,omitempty"`
	// ContextKey 上下文查询的定位键（不透明，由适配器生成与解释）。
	ContextKey string `json:"context_key,omitempty"`
}

// SearchLogsResult 日志检索结果（log.search / log.context）。
type SearchLogsResult struct {
	Rows []LogRow `json:"rows"`
	// NextCursor 下一页游标；空 = 没有更多。
	NextCursor string `json:"next_cursor,omitempty"`
	// Dropped 复核时因不在数据范围内被丢弃的行数（正常应为 0）。
	Dropped int32 `json:"dropped,omitempty"`
	// Truncated 有消息或字段被截断过。
	Truncated bool  `json:"truncated,omitempty"`
	TookMs    int32 `json:"took_ms"`
}

// HistogramBucket 一个时间桶。
type HistogramBucket struct {
	TsMs  int64 `json:"ts_ms"`
	Total int64 `json:"total"`
	// ByLevel 各级别的数量（数据源没有映射 level 时为空）。
	ByLevel map[string]int64 `json:"by_level,omitempty"`
}

// HistogramResult 数量分布（log.histogram）。
type HistogramResult struct {
	IntervalMs int64             `json:"interval_ms"`
	Buckets    []HistogramBucket `json:"buckets"`
}

// HistogramInterval 按时间范围取一个「好看的」桶宽（毫秒），使桶数接近 HistogramBuckets 且不超过它太多。
// 各适配器用同一个桶宽，前端的图才不随后端变形。
func HistogramInterval(fromMs, toMs int64) int64 {
	span := toMs - fromMs
	if span <= 0 {
		return 1000
	}
	steps := []int64{
		1000, 2000, 5000, 10000, 15000, 30000, // 秒
		60000, 120000, 300000, 600000, 900000, 1800000, // 分
		3600000, 7200000, 10800000, 21600000, 43200000, // 时
		86400000, 172800000, 604800000, // 天 / 周
	}
	for _, s := range steps {
		if span/s <= HistogramBuckets {
			return s
		}
	}
	return steps[len(steps)-1]
}

// LogFieldsQuery 字段列表（log.fields）。
type LogFieldsQuery struct {
	DatasourceID string `json:"datasource_id"`
	FromMs       int64  `json:"from_ms"`
	ToMs         int64  `json:"to_ms"`
}

// Validate 校验时间范围。
func (q *LogFieldsQuery) Validate() error { return validateRange(q.FromMs, q.ToMs) }

// FieldInfo 一个字段。
type FieldInfo struct {
	Name string `json:"name"`
	// Type 后端的类型名（keyword / text / long / label / String ……），只作展示。
	Type string `json:"type,omitempty"`
	// Std 对应的标准字段键，可空。
	Std string `json:"std,omitempty"`
}

// FieldsResult 字段列表（至多 MaxFieldCount 个）。
type FieldsResult struct {
	Fields []FieldInfo `json:"fields"`
}

// LogFieldValuesQuery 字段取值 Top N（log.field_values）：在与检索相同的条件下统计 Field 的取值分布。
// 内嵌的 LogQuery 只用它的检索条件（时间范围、Filters / Keyword / Native）；Limit 在这里是返回的取值个数 N：
// 0 取 FieldValuesTop，至多 MaxFieldValues（见 Top）。Cursor / Direction / Tail / Export 无意义。
type LogFieldValuesQuery struct {
	LogQuery
	// Field 标准字段键或后端原始字段名。
	Field string `json:"field"`
}

// Validate 校验检索条件、字段名与取值个数。
func (q *LogFieldValuesQuery) Validate() error {
	if !ValidFieldName(q.Field) {
		return Errorf(ReasonQueryInvalid, "field %q is not a valid field name", q.Field)
	}
	if q.Limit < 0 || q.Limit > MaxFieldValues {
		return Errorf(ReasonQueryInvalid, "limit must be between 0 and %d", MaxFieldValues)
	}
	return q.LogQuery.Validate()
}

// Top 返回的取值个数：Limit 未给取 FieldValuesTop，超出夹到 MaxFieldValues。
func (q *LogFieldValuesQuery) Top() int {
	switch {
	case q.Limit <= 0:
		return FieldValuesTop
	case q.Limit > MaxFieldValues:
		return MaxFieldValues
	}
	return int(q.Limit)
}

// FieldValue 一个取值及其出现次数。
type FieldValue struct {
	Value string `json:"value"`
	Count int64  `json:"count"`
}

// FieldValuesResult 字段取值（至多 LogFieldValuesQuery.Top 个，按次数降序）。
type FieldValuesResult struct {
	Values []FieldValue `json:"values"`
}

// LogContextQuery 一行日志的上下文（log.context）：以该行为中心，往前 Before 行、往后 After 行。
type LogContextQuery struct {
	DatasourceID string `json:"datasource_id"`
	// ContextKey 该行的定位键（LogRow.ContextKey）；TsNs / ID 该行的时间戳与行标识。
	ContextKey string `json:"context_key"`
	TsNs       string `json:"ts_ns"`
	ID         string `json:"id"`
	Before     int32  `json:"before"`
	After      int32  `json:"after"`
}

// Validate 校验上下文查询。
func (q *LogContextQuery) Validate() error {
	if q.ContextKey == "" || len(q.ContextKey) > MaxContextKeyBytes {
		return Errorf(ReasonQueryInvalid, "context_key is required and at most %d bytes", MaxContextKeyBytes)
	}
	if !decimal(q.TsNs) {
		return Errorf(ReasonQueryInvalid, "ts_ns must be a decimal nanosecond timestamp")
	}
	if q.Before < 0 || q.Before > MaxContextLines || q.After < 0 || q.After > MaxContextLines {
		return Errorf(ReasonQueryInvalid, "before / after must be between 0 and %d", MaxContextLines)
	}
	return nil
}

// 链路状态过滤（TraceQuery.Status）。
const (
	TraceStatusAll   int32 = 0
	TraceStatusError int32 = 1 // 仅含错误 span 的链路
)

// TraceQuery 链路检索（trace.search）。
type TraceQuery struct {
	DatasourceID  string            `json:"datasource_id"`
	FromMs        int64             `json:"from_ms"`
	ToMs          int64             `json:"to_ms"`
	Service       string            `json:"service,omitempty"`
	Operation     string            `json:"operation,omitempty"`
	MinDurationMs int64             `json:"min_duration_ms,omitempty"`
	MaxDurationMs int64             `json:"max_duration_ms,omitempty"`
	Status        int32             `json:"status,omitempty"`
	Tags          map[string]string `json:"tags,omitempty"`
	// Limit 条数；0 取 DefaultTraceSize，≤ MaxTraceSize。
	Limit int32 `json:"limit,omitempty"`
}

// Validate 校验链路检索。
func (q *TraceQuery) Validate() error {
	if err := validateRange(q.FromMs, q.ToMs); err != nil {
		return err
	}
	if len(q.Service) > MaxServiceNameBytes || len(q.Operation) > MaxFilterValue {
		return Errorf(ReasonQueryInvalid, "service or operation is too long")
	}
	if q.MinDurationMs < 0 || q.MaxDurationMs < 0 || (q.MaxDurationMs > 0 && q.MaxDurationMs < q.MinDurationMs) {
		return Errorf(ReasonQueryInvalid, "duration range is invalid")
	}
	if q.Status != TraceStatusAll && q.Status != TraceStatusError {
		return Errorf(ReasonQueryInvalid, "status must be 0 or 1")
	}
	if len(q.Tags) > MaxTraceTags {
		return Errorf(ReasonQueryInvalid, "at most %d tags are supported", MaxTraceTags)
	}
	for k, v := range q.Tags {
		if !ValidFieldName(k) || len(v) > MaxFilterValue {
			return Errorf(ReasonQueryInvalid, "tag %q is not a valid field name or its value is too long", k)
		}
	}
	if q.Limit < 0 || q.Limit > MaxTraceSize {
		return Errorf(ReasonQueryInvalid, "limit must be between 0 and %d", MaxTraceSize)
	}
	return nil
}

// ServiceCount 链路里一个服务的 span 数。
type ServiceCount struct {
	Name      string `json:"name"`
	SpanCount int32  `json:"span_count"`
}

// TraceSummary 链路摘要（列表项）。
type TraceSummary struct {
	TraceID       string         `json:"trace_id"`
	RootService   string         `json:"root_service"`
	RootOperation string         `json:"root_operation"`
	StartNs       string         `json:"start_ns"`
	DurationNs    string         `json:"duration_ns"`
	SpanCount     int32          `json:"span_count"`
	ErrorCount    int32          `json:"error_count"`
	Services      []ServiceCount `json:"services,omitempty"`
}

// SearchTracesResult 链路检索结果。
type SearchTracesResult struct {
	Traces []TraceSummary `json:"traces"`
	// Dropped 复核时整条被丢弃（没有任何范围内 span）的链路数。
	Dropped int32 `json:"dropped,omitempty"`
	TookMs  int32 `json:"took_ms"`
}

// SpanEvent span 上的事件。
type SpanEvent struct {
	TsNs       string            `json:"ts_ns"`
	Name       string            `json:"name"`
	Attributes map[string]string `json:"attributes,omitempty"`
}

// Span 一个 span。
type Span struct {
	SpanID       string `json:"span_id"`
	ParentSpanID string `json:"parent_span_id,omitempty"`
	Service      string `json:"service"`
	Operation    string `json:"operation"`
	StartNs      string `json:"start_ns"`
	DurationNs   string `json:"duration_ns"`
	Error        bool   `json:"error,omitempty"`
	// Kind span 类型（server / client / producer / consumer / internal）。
	Kind       string            `json:"kind,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
	Resource   map[string]string `json:"resource,omitempty"`
	Events     []SpanEvent       `json:"events,omitempty"`
}

// GetTraceQuery 链路详情（trace.get）。FromMs / ToMs 可选：给出时后端只在这个范围里找（Tempo 用它缩小块扫描）。
type GetTraceQuery struct {
	DatasourceID string `json:"datasource_id"`
	TraceID      string `json:"trace_id"`
	FromMs       int64  `json:"from_ms,omitempty"`
	ToMs         int64  `json:"to_ms,omitempty"`
}

// Validate 校验链路详情查询：trace_id 是 1-64 位十六进制。
func (q *GetTraceQuery) Validate() error {
	if !ValidTraceID(q.TraceID) {
		return Errorf(ReasonQueryInvalid, "trace_id must be 1-%d hex characters", MaxTraceIDLen)
	}
	if (q.FromMs != 0 || q.ToMs != 0) && (q.FromMs < 0 || q.ToMs <= q.FromMs) {
		return Errorf(ReasonQueryInvalid, "time range is invalid")
	}
	return nil
}

// ValidTraceID 报告 s 是否 1-64 位十六进制。
func ValidTraceID(s string) bool {
	if s == "" || len(s) > MaxTraceIDLen {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}

// GetTraceResult 链路详情。
type GetTraceResult struct {
	TraceID string `json:"trace_id"`
	// Spans 范围内的 span（至多 MaxTraceSpans 个，超出截断并置 Truncated）。
	Spans []Span `json:"spans"`
	// HiddenSpans 因不在数据范围内被隐藏的 span 数。
	HiddenSpans int32 `json:"hidden_spans,omitempty"`
	Truncated   bool  `json:"truncated,omitempty"`
}

// TraceServicesQuery 服务列表（trace.services）。时间范围可选（Jaeger 不支持按时间过滤服务列表）。
type TraceServicesQuery struct {
	DatasourceID string `json:"datasource_id"`
	FromMs       int64  `json:"from_ms,omitempty"`
	ToMs         int64  `json:"to_ms,omitempty"`
}

// TraceServicesResult 服务列表（至多 MaxServices 个，字典序）。
type TraceServicesResult struct {
	Services []string `json:"services"`
}

// TraceOperationsQuery 某服务的操作列表（trace.operations）。
type TraceOperationsQuery struct {
	DatasourceID string `json:"datasource_id"`
	Service      string `json:"service"`
}

// Validate 校验操作列表查询。
func (q *TraceOperationsQuery) Validate() error {
	if q.Service == "" || len(q.Service) > MaxServiceNameBytes {
		return Errorf(ReasonQueryInvalid, "service is required and at most %d bytes", MaxServiceNameBytes)
	}
	return nil
}

// TraceOperationsResult 操作列表（至多 MaxOperations 个，字典序）。
type TraceOperationsResult struct {
	Operations []string `json:"operations"`
}

// validateRange 时间范围的形态：都为正且 to > from。跨度上限由数据面按数据源限额判定。
func validateRange(fromMs, toMs int64) error {
	if fromMs <= 0 || toMs <= fromMs {
		return Errorf(ReasonQueryInvalid, "from_ms and to_ms are required and to_ms must be after from_ms")
	}
	return nil
}

// CheckRange 时间跨度是否在数据源限额内（maxHours 已取缺省值）；超出返回 TELEMETRY_RANGE_TOO_LARGE。
func CheckRange(fromMs, toMs int64, maxHours int32) error {
	if err := validateRange(fromMs, toMs); err != nil {
		return err
	}
	if toMs-fromMs > int64(maxHours)*3600*1000 {
		return Errorf(ReasonRangeTooLarge, "time range exceeds the datasource limit of %d hours", maxHours)
	}
	return nil
}

// decimal 报告 s 是否非空的十进制数字串（至多 20 位）。
func decimal(s string) bool {
	if s == "" || len(s) > 20 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
