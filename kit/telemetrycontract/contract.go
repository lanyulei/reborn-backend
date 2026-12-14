// Package telemetrycontract 是 core 管理面 / 查询网关（telemetry 域）与日志链路数据面（backend/telemetry）之间的
// 数据契约：两者同库不同进程、互不 import 业务代码，共享的只有 telemetry_* 表「落库长什么样」（jsonb 列结构，
// json 标签即落库与线上格式）、枚举字面量、内部路由、错误 reason、core ↔ 数据面的请求信封与各操作的请求 / 响应，
// 以及两端必须算出同一结果的纯函数（字段名校验、数据范围规整与判定、脱敏、各类型数据源的能力表）。
// 任何一方改契约必须改这里，由编译器把漂移点全部暴露。本包只依赖标准库，biz 层可用。
//
// 表结构见 core/migrations/0160_telemetry_init.up.sql。
package telemetrycontract

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
)

// 服务名（身份头 Service 字段）。
const (
	ServiceCore      = "core"
	ServiceTelemetry = "telemetry"
)

// 信号类型（telemetry_datasource.signal / telemetry_link_rule.signal / telemetry_saved_query.signal）。
const (
	SignalLog   int32 = 1 // 日志
	SignalTrace int32 = 2 // 链路
	SignalLink  int32 = 3 // 外链（只做跳转，不经数据面查询）
)

// ValidSignal 报告信号类型是否合法。
func ValidSignal(n int32) bool { return n >= SignalLog && n <= SignalLink }

// 数据源类型（telemetry_datasource.kind）。
const (
	KindElasticsearch = "elasticsearch" // 含 OpenSearch（spec.es.flavor 区分）
	KindLoki          = "loki"
	KindClickHouse    = "clickhouse"
	KindJaeger        = "jaeger"
	KindTempo         = "tempo"
	KindLink          = "link"
)

// kindSignals 类型 → 所属信号。
var kindSignals = map[string]int32{
	KindElasticsearch: SignalLog, KindLoki: SignalLog, KindClickHouse: SignalLog,
	KindJaeger: SignalTrace, KindTempo: SignalTrace,
	KindLink: SignalLink,
}

// Kinds 全部数据源类型（固定顺序：日志、链路、外链）。
func Kinds() []string {
	return []string{KindElasticsearch, KindLoki, KindClickHouse, KindJaeger, KindTempo, KindLink}
}

// KindSignal 数据源类型所属的信号；未知类型返回 (0, false)。
func KindSignal(kind string) (int32, bool) {
	s, ok := kindSignals[kind]
	return s, ok
}

// 认证方式（DatasourceSpec.Connection.AuthType；数值与监控数据源一致）。
const (
	AuthNone   int32 = 1
	AuthBasic  int32 = 2
	AuthBearer int32 = 3
)

// 数据源健康状态（telemetry_datasource_health.status）。
const (
	HealthUnknown int32 = 0
	HealthOK      int32 = 1
	HealthFailed  int32 = 2
)

// 查询审计结果（telemetry_query_audit.status）。
const (
	AuditOK     int32 = 1 // 成功
	AuditFailed int32 = 2 // 失败（后端不可达、超时、查询不合法……）
	AuditDenied int32 = 3 // 拒绝（无数据范围、缺少原生查询 / 导出 / 查看未脱敏的权限）
)

// Elasticsearch 的发行版（ESSpec.Flavor）。
const (
	ESFlavorElasticsearch = "elasticsearch"
	ESFlavorOpenSearch    = "opensearch"
)

// Loki 的行解析器（LokiSpec.Parser）。
const (
	LokiParserNone   = "none"
	LokiParserJSON   = "json"
	LokiParserLogfmt = "logfmt"
)

// ClickHouse 的表结构（ClickHouseSpec.Schema）。
const (
	CHSchemaOTel   = "otel"   // OpenTelemetry Collector clickhouse exporter 的 otel_logs 表结构
	CHSchemaCustom = "custom" // 自建表：列名全部取自 Mapping
)

// 边界：两端校验用同一组数。
const (
	// MaxTimeoutMs 数据源连接超时上限；出站超时取 min(请求, 数据源, 30s)。
	MaxTimeoutMs = 30000
	// DefaultTimeoutMs 数据源未配置超时时的缺省值。
	DefaultTimeoutMs = 10000
	// MaxHeaders 自定义请求头个数上限。
	MaxHeaders = 20
	// MaxResponseBytes 后端响应体上限（适配器读取时截断并报错）。
	MaxResponseBytes = 16 << 20
	// MaxTraceResponseBytes 链路详情响应体上限：一条链路取不了「下一页」，比普通响应放宽；适配器流式解码，
	// 超过 MaxTraceSpans 的 span 边读边丢，不整段进内存。
	MaxTraceResponseBytes = 64 << 20
	// MaxEnvelopeBytes core → 数据面的请求体上限。
	MaxEnvelopeBytes = 1 << 20
)

// Connection 数据源的连接配置（telemetry_datasource.spec.connection）。凭据不在这里：Basic 密码 / Bearer 令牌在
// telemetry_datasource.secret，自定义请求头的值在 headers_secret（见 SealedHeaders），都是 secretbox 密文。
type Connection struct {
	// URL 后端根地址（http / https），不含查询接口路径。
	URL string `json:"url"`
	// AuthType 认证方式：1 无 2 Basic 3 Bearer。
	AuthType int32 `json:"auth_type"`
	// Username Basic 用户名（ClickHouse 的用户名也走这里）。
	Username string `json:"username,omitempty"`
	// HeaderNames 自定义请求头的名字（值是凭据，另存密文）；顺序即展示顺序。
	HeaderNames []string `json:"header_names,omitempty"`
	// TimeoutMs 单次请求超时毫秒，≤ MaxTimeoutMs；0 取 DefaultTimeoutMs。
	TimeoutMs int32 `json:"timeout_ms,omitempty"`
	// TLSSkipVerify 跳过 TLS 证书校验（自签证书的内网后端）。
	TLSSkipVerify bool `json:"tls_skip_verify,omitempty"`
}

// Timeout 生效的超时毫秒：未配置取缺省，超过上限夹紧。
func (c Connection) Timeout() int32 {
	switch {
	case c.TimeoutMs <= 0:
		return DefaultTimeoutMs
	case c.TimeoutMs > MaxTimeoutMs:
		return MaxTimeoutMs
	default:
		return c.TimeoutMs
	}
}

// SealedHeaders 自定义请求头的值（telemetry_datasource.headers_secret 的内容：请求头名 → 该值的 secretbox 密文
// 的 JSON 对象，密文按 base64 编码）。按键分别加密：core 只能加密不能解密，编辑时却要「只换其中一个请求头的值、
// 其余沿用」——逐键的密文可以原样搬运，一整块的密文不行。请求头名本身不是秘密（spec.connection.header_names
// 里本来就有）。
type SealedHeaders map[string][]byte

// EncodeSealedHeaders 序列化为落库的内容；空表返回 nil（列置空）。
func EncodeSealedHeaders(h SealedHeaders) ([]byte, error) {
	if len(h) == 0 {
		return nil, nil
	}
	return json.Marshal(h)
}

// DecodeSealedHeaders 解析落库的内容；空返回空表。
func DecodeSealedHeaders(raw []byte) (SealedHeaders, error) {
	if len(raw) == 0 {
		return SealedHeaders{}, nil
	}
	var h SealedHeaders
	if err := json.Unmarshal(raw, &h); err != nil {
		return nil, fmt.Errorf("decode sealed headers: %w", err)
	}
	return h, nil
}

// Mapping 标准字段 → 后端字段名（telemetry_datasource.spec.mapping）；空 = 未映射。链路数据源里
// cluster / namespace / pod / host 指 span 的 resource / attributes 键（如 k8s.namespace.name）。
type Mapping struct {
	Time      string `json:"time,omitempty"`
	Level     string `json:"level,omitempty"`
	Message   string `json:"message,omitempty"`
	Service   string `json:"service,omitempty"`
	Cluster   string `json:"cluster,omitempty"`
	Namespace string `json:"namespace,omitempty"`
	Pod       string `json:"pod,omitempty"`
	Host      string `json:"host,omitempty"`
	TraceID   string `json:"trace_id,omitempty"`
}

// Field 标准字段键对应的后端字段名；未映射或不是标准字段键返回空。
func (m Mapping) Field(std string) string {
	switch std {
	case StdTime:
		return m.Time
	case StdLevel:
		return m.Level
	case StdMessage:
		return m.Message
	case StdService:
		return m.Service
	case StdCluster:
		return m.Cluster
	case StdNamespace:
		return m.Namespace
	case StdPod:
		return m.Pod
	case StdHost:
		return m.Host
	case StdTraceID:
		return m.TraceID
	}
	return ""
}

// Std 后端字段名对应的标准字段键（反查）；没有返回空。
func (m Mapping) Std(field string) string {
	if field == "" {
		return ""
	}
	for _, k := range stdKeys {
		if m.Field(k) == field {
			return k
		}
	}
	return ""
}

// OTel 表结构（OpenTelemetry Collector clickhouse exporter 的 otel_logs）的固定列名。
const (
	OTelTimeColumn     = "Timestamp"
	OTelAttrsColumn    = "LogAttributes"
	OTelResourceColumn = "ResourceAttributes"
)

// otelMapping OTel 表结构下各标准字段的缺省来源；resource 是资源属性的 Map 列名。
func otelMapping(resource string) Mapping {
	return Mapping{
		Time: OTelTimeColumn, Level: "SeverityText", Message: "Body", Service: "ServiceName", TraceID: "TraceId",
		Cluster: resource + ".k8s.cluster.name", Namespace: resource + ".k8s.namespace.name",
		Pod: resource + ".k8s.pod.name", Host: resource + ".host.name",
	}
}

// traceMapping 链路数据源的缺省来源：OTel 语义约定里的资源属性键。链路数据源通常不填映射（表单里也不要求），
// 没有这份缺省值的话，core 会把「按命名空间 / 集群授权」的条件判成无法强制，受限用户在链路数据源上就永远没有范围。
// service 恒取 span 所属的服务名（适配器不经映射取它），这里给出键名只为让它算作「已映射」。
func traceMapping() Mapping {
	return Mapping{
		Service: "service.name", Cluster: "k8s.cluster.name", Namespace: "k8s.namespace.name",
		Pod: "k8s.pod.name", Host: "host.name",
	}
}

// overlay 以 m 里填了的键为准，没填的取 def。
func (m Mapping) overlay(def Mapping) Mapping {
	pick := func(v, d string) string {
		if v != "" {
			return v
		}
		return d
	}
	return Mapping{
		Time: pick(m.Time, def.Time), Level: pick(m.Level, def.Level), Message: pick(m.Message, def.Message),
		Service: pick(m.Service, def.Service), Cluster: pick(m.Cluster, def.Cluster),
		Namespace: pick(m.Namespace, def.Namespace), Pod: pick(m.Pod, def.Pod), Host: pick(m.Host, def.Host),
		TraceID: pick(m.TraceID, def.TraceID),
	}
}

// EffectiveMapping 数据源生效的字段映射：保存的 Mapping，加上该类型固定结构的缺省来源。有缺省值的是 OTel 表结构的
// ClickHouse（没填的键取 otel_logs 的固定列 / 资源属性键）与链路数据源（Jaeger / Tempo：OTel 语义约定的资源属性键）；
// 其余类型就是保存的 Mapping。
//
// 两端凡是问「这个标准字段在该数据源上有没有映射、映射到哪」都必须用它，而不是直接读 Spec.Mapping：core 算数据范围
// （没有映射的条件无法强制）、保存时的校验（k8s_scope 要求 namespace 映射）、数据面的注入与复核。否则一个没填映射的
// OTel 数据源，适配器明明能强制范围，core 却把授权判成「无法强制」而丢弃。
func EffectiveMapping(kind string, spec DatasourceSpec) Mapping {
	if kind == KindJaeger || kind == KindTempo {
		return spec.Mapping.overlay(traceMapping())
	}
	if kind != KindClickHouse || spec.ClickHouse == nil || spec.ClickHouse.Schema == CHSchemaCustom {
		return spec.Mapping
	}
	resource := spec.ClickHouse.ResourceColumn
	if resource == "" {
		resource = OTelResourceColumn
	}
	return spec.Mapping.overlay(otelMapping(resource))
}

// Limits 数据源的查询限额（telemetry_datasource.spec.limits）；零值取缺省，见 WithDefaults。
type Limits struct {
	// MaxRangeHours 单次查询的最大时间跨度（小时），缺省 168。
	MaxRangeHours int32 `json:"max_range_hours,omitempty"`
	// PageSize 每页行数，缺省 100，≤ 500。
	PageSize int32 `json:"page_size,omitempty"`
	// MaxRows 一次检索（含翻页）最多能取到的行数，缺省 10000。
	MaxRows int32 `json:"max_rows,omitempty"`
	// Concurrency 该数据源同时进行的查询数，缺省 10。
	Concurrency int32 `json:"concurrency,omitempty"`
}

// 限额的缺省值与上限。
const (
	DefaultMaxRangeHours = 168
	DefaultPageSize      = 100
	MaxPageSize          = 500
	DefaultMaxRows       = 10000
	DefaultConcurrency   = 10
	// MaxExportLimit 导出（LogQuery.Export）时单次 limit 的上限。
	MaxExportLimit = 5000
)

// WithDefaults 把零值 / 越界值换成缺省与上限。
func (l Limits) WithDefaults() Limits {
	if l.MaxRangeHours <= 0 {
		l.MaxRangeHours = DefaultMaxRangeHours
	}
	if l.PageSize <= 0 {
		l.PageSize = DefaultPageSize
	}
	if l.PageSize > MaxPageSize {
		l.PageSize = MaxPageSize
	}
	if l.MaxRows <= 0 {
		l.MaxRows = DefaultMaxRows
	}
	if l.Concurrency <= 0 {
		l.Concurrency = DefaultConcurrency
	}
	return l
}

// ESSpec Elasticsearch / OpenSearch 专属配置。
type ESSpec struct {
	// Index 索引模式，如 logs-*。
	Index string `json:"index"`
	// Flavor 发行版：elasticsearch | opensearch。
	Flavor string `json:"flavor,omitempty"`
}

// LokiSpec Loki 专属配置。
type LokiSpec struct {
	// Parser 行解析器：none | json | logfmt。
	Parser string `json:"parser,omitempty"`
	// Tenant 租户（X-Scope-OrgID），可空。
	Tenant string `json:"tenant,omitempty"`
}

// ClickHouseSpec ClickHouse 专属配置（用户名走 Connection.Username）。
type ClickHouseSpec struct {
	Database string `json:"database"`
	Table    string `json:"table"`
	// Schema 表结构：otel | custom。
	Schema string `json:"schema,omitempty"`
	// AttrsColumn 日志属性的 Map 列名，可空；ResourceColumn 资源属性的 Map 列名，可空。
	AttrsColumn    string `json:"attrs_column,omitempty"`
	ResourceColumn string `json:"resource_column,omitempty"`
}

// JaegerSpec Jaeger 专属配置（查询接口 /api/traces 等；目前没有可配项）。
type JaegerSpec struct{}

// TempoSpec Tempo 专属配置。
type TempoSpec struct {
	// Tenant 租户（X-Scope-OrgID），可空。
	Tenant string `json:"tenant,omitempty"`
}

// LinkSpec 外链型数据源：只渲染跳转地址。占位符 {from} {to}（Unix 毫秒）{ctx.<key>} {traceId}，值做 URL 编码。
type LinkSpec struct {
	LogURLTemplate   string `json:"log_url_template,omitempty"`
	TraceURLTemplate string `json:"trace_url_template,omitempty"`
}

// DatasourceSpec 数据源内容（telemetry_datasource.spec）。各类型专属段只填与 kind 对应的那一个。
type DatasourceSpec struct {
	Connection Connection `json:"connection"`
	Mapping    Mapping    `json:"mapping"`
	Limits     Limits     `json:"limits"`
	// K8sScope true = 把用户在容器平台的集群 / 命名空间范围并入授权。
	K8sScope bool `json:"k8s_scope,omitempty"`
	// K8sCluster 非空 = 该数据源只装这一个集群的数据（范围里不再需要 cluster 字段）。
	K8sCluster string `json:"k8s_cluster,omitempty"`
	// Env 环境标签（展示与筛选用）。
	Env string `json:"env,omitempty"`

	ES         *ESSpec         `json:"es,omitempty"`
	Loki       *LokiSpec       `json:"loki,omitempty"`
	ClickHouse *ClickHouseSpec `json:"clickhouse,omitempty"`
	Jaeger     *JaegerSpec     `json:"jaeger,omitempty"`
	Tempo      *TempoSpec      `json:"tempo,omitempty"`
	Link       *LinkSpec       `json:"link,omitempty"`
}

// Capabilities 一类数据源支持的能力（按 kind 固定，前端按它显隐入口）。日志：Native / Histogram / Fields /
// FieldValues / Context / Tail；链路：Services / Operations / Tags / Native。
type Capabilities struct {
	// Native 原生查询（ES query_string、LogQL、ClickHouse 过滤条件片段）。
	Native bool `json:"native"`
	// Histogram 按时间分桶的数量分布。
	Histogram bool `json:"histogram"`
	// Fields 字段列表；FieldValues 字段取值 Top N。
	Fields      bool `json:"fields"`
	FieldValues bool `json:"field_values"`
	// Context 一行日志的上下文；Tail 实时追踪（direction=asc + 游标轮询）。
	Context bool `json:"context"`
	Tail    bool `json:"tail"`
	// Services 服务列表；Operations 某服务的操作列表；Tags 按标签过滤。
	Services   bool `json:"services"`
	Operations bool `json:"operations"`
	Tags       bool `json:"tags"`
	// ScopedCatalog 服务 / 操作列表能把数据范围里 service 之外的条件（集群、命名空间……）注入到后端查询
	// （Tempo 的取值接口接受 TraceQL 条件）。为 false 的类型（Jaeger）只能按 service 条件筛，含其它条件的授权
	// 在操作列表上不生效，用例层按「只凭 service 条件能确定在范围内的服务」收紧。
	ScopedCatalog bool `json:"scoped_catalog"`
}

// capabilities 各类型的能力表。Tempo 的原生 TraceQL 本期不做；外链型没有任何查询能力。
var capabilities = map[string]Capabilities{
	KindElasticsearch: {Native: true, Histogram: true, Fields: true, FieldValues: true, Context: true, Tail: true},
	KindLoki:          {Native: true, Histogram: true, Fields: true, FieldValues: true, Context: true, Tail: true},
	KindClickHouse:    {Native: true, Histogram: true, Fields: true, FieldValues: true, Context: true, Tail: true},
	KindJaeger:        {Services: true, Operations: true, Tags: true},
	KindTempo:         {Services: true, Operations: true, Tags: true, ScopedCatalog: true},
	KindLink:          {},
}

// CapabilitiesOf 数据源类型的能力；未知类型返回零值（什么都不支持）。
func CapabilitiesOf(kind string) Capabilities { return capabilities[kind] }

// Settings 模块设置（telemetry_setting.spec）；零值取缺省，见 WithDefaults。
type Settings struct {
	// DefaultRangeMinutes 检索页缺省的时间范围（分钟）。
	DefaultRangeMinutes int32 `json:"default_range_minutes"`
	// QueryTimeoutSeconds 单次查询的超时（秒），≤ 30。
	QueryTimeoutSeconds int32 `json:"query_timeout_seconds"`
	// UserConcurrency 每个用户同时进行的查询数。
	UserConcurrency int32 `json:"user_concurrency"`
	// ExportMaxRows 一次导出的总行数上限（前端按它停止翻页）。
	ExportMaxRows int32 `json:"export_max_rows"`
	// AuditRetentionDays 查询审计的保留天数。
	AuditRetentionDays int32 `json:"audit_retention_days"`
	// TailMaxMinutes 实时追踪最长持续多久（分钟）。
	TailMaxMinutes int32 `json:"tail_max_minutes"`
}

// DefaultSettings 设置的缺省值。
func DefaultSettings() Settings {
	return Settings{
		DefaultRangeMinutes: 15, QueryTimeoutSeconds: 30, UserConcurrency: 3,
		ExportMaxRows: 50000, AuditRetentionDays: 180, TailMaxMinutes: 30,
	}
}

// WithDefaults 把非正值换成缺省值，查询超时夹紧到 30 秒。
func (s Settings) WithDefaults() Settings {
	d := DefaultSettings()
	if s.DefaultRangeMinutes <= 0 {
		s.DefaultRangeMinutes = d.DefaultRangeMinutes
	}
	if s.QueryTimeoutSeconds <= 0 {
		s.QueryTimeoutSeconds = d.QueryTimeoutSeconds
	}
	if s.QueryTimeoutSeconds > MaxTimeoutMs/1000 {
		s.QueryTimeoutSeconds = MaxTimeoutMs / 1000
	}
	if s.UserConcurrency <= 0 {
		s.UserConcurrency = d.UserConcurrency
	}
	if s.ExportMaxRows <= 0 {
		s.ExportMaxRows = d.ExportMaxRows
	}
	if s.AuditRetentionDays <= 0 {
		s.AuditRetentionDays = d.AuditRetentionDays
	}
	if s.TailMaxMinutes <= 0 {
		s.TailMaxMinutes = d.TailMaxMinutes
	}
	return s
}

// SettingID telemetry_setting 单行的固定主键。
const SettingID = "00000000-0000-7000-8000-000000000001"

// LinkMatch 关联规则的一个匹配条件：上下文键 key 的值在 values 之内（telemetry_link_rule.match 的元素）。
type LinkMatch struct {
	Key    string   `json:"key"`
	Values []string `json:"values"`
}

// LinkMatches 报告上下文是否满足全部匹配条件；空条件 = 兜底规则，恒命中。
func LinkMatches(match []LinkMatch, ctx map[string]string) bool {
	for _, m := range match {
		v, ok := ctx[m.Key]
		if !ok || !slices.Contains(m.Values, v) {
			return false
		}
	}
	return true
}

// 关联规则的边界。
const (
	MaxLinkMatches   = 10
	MaxLinkValues    = 50
	MaxLinkFieldMaps = 20
	// MaxLinkContext ResolveTelemetryLink 的上下文键个数上限。
	MaxLinkContext = 20
)

// ---------------------------------------------------------------------------
// 内部路由（core → 数据面）
// ---------------------------------------------------------------------------

// InternalPrefix 数据面内部接口前缀：POST InternalPrefix + <op>，请求体 Envelope，响应体是各操作的结果 JSON；
// 失败时是 ErrorBody（状态码 = ErrorBody.Code）。只接受带 kit/planeid 身份头的请求，拒绝重放。
const InternalPrefix = "/internal/telemetry/v1/"

// 操作名（路径后缀）。
const (
	OpLogSearch       = "log.search"       // LogQuery → SearchLogsResult
	OpLogHistogram    = "log.histogram"    // LogQuery → HistogramResult
	OpLogFields       = "log.fields"       // LogFieldsQuery → FieldsResult
	OpLogFieldValues  = "log.field_values" // LogFieldValuesQuery → FieldValuesResult
	OpLogContext      = "log.context"      // LogContextQuery → SearchLogsResult
	OpTraceSearch     = "trace.search"     // TraceQuery → SearchTracesResult
	OpTraceGet        = "trace.get"        // GetTraceQuery → GetTraceResult
	OpTraceServices   = "trace.services"   // TraceServicesQuery → TraceServicesResult
	OpTraceOperations = "trace.operations" // TraceOperationsQuery → TraceOperationsResult
	OpDatasourceTest  = "datasource.test"  // 无 query → TestResult
	// OpStatus 数据面能力状态：GET InternalPrefix + status（带身份头，无请求体）→ PlaneStatus。
	OpStatus = "status"
)

// Ops 全部经 Envelope 调用的操作（不含 status）。
func Ops() []string {
	return []string{
		OpLogSearch, OpLogHistogram, OpLogFields, OpLogFieldValues, OpLogContext,
		OpTraceSearch, OpTraceGet, OpTraceServices, OpTraceOperations, OpDatasourceTest,
	}
}

// OpPath 操作的完整路径。
func OpPath(op string) string { return InternalPrefix + op }

// 探活与指标（数据面）。
const (
	InternalHealthzPath = "/healthz"
	InternalLivezPath   = "/livez"
	InternalMetricsPath = "/metrics"
)

// InlineDatasource 未保存的数据源配置（测试连接用）：spec + 明文凭据，只在 core → 数据面的这一次请求里出现。
//
// 沿用已保存的凭据（编辑数据源时不重输密码就测试）：core 只能加密不能解密，所以不带凭据、只带「沿用谁的」——
// ReuseFrom 指向已保存的数据源，数据面读库解密后并进来。沿用的前提由 core 判定（见 core 的 planCredentials），
// 数据面在合并时再核一遍：地址的协议、主机、端口须与已保存的一致，沿用密码 / 令牌时认证方式须一致——否则已保存的
// 凭据会被发到别的地址。
type InlineDatasource struct {
	Kind string         `json:"kind"`
	Spec DatasourceSpec `json:"spec"`
	// Secret Basic 密码 / Bearer 令牌明文；Headers 自定义请求头的明文值（不含沿用的那些）。
	Secret  string            `json:"secret,omitempty"`
	Headers map[string]string `json:"headers,omitempty"`
	// ReuseFrom 沿用哪个已保存数据源的凭据（数据源 ID）；空 = 不沿用，下面两项无意义。
	ReuseFrom string `json:"reuse_from,omitempty"`
	// ReuseSecret 沿用它的密码 / 令牌（此时 Secret 为空）。
	ReuseSecret bool `json:"reuse_secret,omitempty"`
	// ReuseHeaders 沿用它的这些请求头的值（请求头名；与 Headers 的键不重叠）。
	ReuseHeaders []string `json:"reuse_headers,omitempty"`
}

// Envelope core → 数据面的请求体。DatasourceID 与 Inline 二选一（Inline 只用于 datasource.test）。
type Envelope struct {
	DatasourceID string            `json:"datasource_id,omitempty"`
	Inline       *InlineDatasource `json:"inline_datasource,omitempty"`
	// Scope 本次查询的数据范围（core 算好并规整）；数据面注入查询并逐行复核。
	Scope Scope `json:"scope"`
	// Unmask true = 跳过脱敏（core 已判过 telemetry.unmask 权限）。
	Unmask bool `json:"unmask,omitempty"`
	// TimeoutMs 本次调用的超时毫秒（core 取设置里的 query_timeout_seconds）；0 = 取数据源的超时。
	TimeoutMs int32 `json:"timeout_ms,omitempty"`
	// Query 该操作的请求（见各 Op 常量的注释）；datasource.test 不带。
	Query json.RawMessage `json:"query,omitempty"`
}

// NewEnvelope 以查询结构体构造信封。
func NewEnvelope(datasourceID string, scope Scope, query any) (*Envelope, error) {
	env := &Envelope{DatasourceID: datasourceID, Scope: scope}
	if query != nil {
		raw, err := json.Marshal(query)
		if err != nil {
			return nil, err
		}
		env.Query = raw
	}
	return env, nil
}

// TestResult datasource.test 的结果：连接失败不报错，写在 OK / Error 里（Error 不含凭据）。
type TestResult struct {
	OK        bool   `json:"ok"`
	LatencyMs int32  `json:"latency_ms"`
	Error     string `json:"error,omitempty"`
}

// PlaneStatus 数据面的能力状态。
type PlaneStatus struct {
	// Kinds 已注册适配器的数据源类型 → 能力；没有适配器的类型不出现。
	Kinds map[string]Capabilities `json:"kinds"`
}

// ---------------------------------------------------------------------------
// 错误
// ---------------------------------------------------------------------------

// 错误 reason（数据面的错误体与 core 对外的错误码同一套）。
const (
	ReasonUnspecified              = "TELEMETRY_UNSPECIFIED"                // 500
	ReasonPlaneUnavailable         = "TELEMETRY_PLANE_UNAVAILABLE"          // 503：数据面未部署或不可达（仅 core 产生）
	ReasonDatasourceNotFound       = "TELEMETRY_DATASOURCE_NOT_FOUND"       // 404
	ReasonDatasourceNameExists     = "TELEMETRY_DATASOURCE_NAME_EXISTS"     // 409
	ReasonDatasourceInUse          = "TELEMETRY_DATASOURCE_IN_USE"          // 409
	ReasonDatasourceDisabled       = "TELEMETRY_DATASOURCE_DISABLED"        // 409
	ReasonDatasourceUnreachable    = "TELEMETRY_DATASOURCE_UNREACHABLE"     // 502
	ReasonDatasourceAddressBlocked = "TELEMETRY_DATASOURCE_ADDRESS_BLOCKED" // 400
	ReasonQueryInvalid             = "TELEMETRY_QUERY_INVALID"              // 400
	ReasonQueryTimeout             = "TELEMETRY_QUERY_TIMEOUT"              // 504
	ReasonRangeTooLarge            = "TELEMETRY_RANGE_TOO_LARGE"            // 400
	ReasonScopeDenied              = "TELEMETRY_SCOPE_DENIED"               // 403
	ReasonScopeTooComplex          = "TELEMETRY_SCOPE_TOO_COMPLEX"          // 400
	ReasonBusy                     = "TELEMETRY_BUSY"                       // 429
	ReasonVersionConflict          = "TELEMETRY_VERSION_CONFLICT"           // 409
	ReasonUnsupported              = "TELEMETRY_UNSUPPORTED"                // 400：适配器不支持该能力
	ReasonForbidden                = "TELEMETRY_FORBIDDEN"                  // 403
	// ReasonIdentityInvalid 身份头缺失、签名错误、过期或重放：401。只在 core ↔ 数据面之间出现，core 把它当成
	// 数据面不可用（密钥配置不一致），不透给浏览器。
	ReasonIdentityInvalid = "TELEMETRY_IDENTITY_INVALID"
)

// reasonStatus reason → HTTP 状态码。
var reasonStatus = map[string]int{
	ReasonUnspecified:              http.StatusInternalServerError,
	ReasonPlaneUnavailable:         http.StatusServiceUnavailable,
	ReasonDatasourceNotFound:       http.StatusNotFound,
	ReasonDatasourceNameExists:     http.StatusConflict,
	ReasonDatasourceInUse:          http.StatusConflict,
	ReasonDatasourceDisabled:       http.StatusConflict,
	ReasonDatasourceUnreachable:    http.StatusBadGateway,
	ReasonDatasourceAddressBlocked: http.StatusBadRequest,
	ReasonQueryInvalid:             http.StatusBadRequest,
	ReasonQueryTimeout:             http.StatusGatewayTimeout,
	ReasonRangeTooLarge:            http.StatusBadRequest,
	ReasonScopeDenied:              http.StatusForbidden,
	ReasonScopeTooComplex:          http.StatusBadRequest,
	ReasonBusy:                     http.StatusTooManyRequests,
	ReasonVersionConflict:          http.StatusConflict,
	ReasonUnsupported:              http.StatusBadRequest,
	ReasonForbidden:                http.StatusForbidden,
	ReasonIdentityInvalid:          http.StatusUnauthorized,
}

// ReasonStatus reason 对应的 HTTP 状态码；未知 reason 返回 (500, false)。
func ReasonStatus(reason string) (int, bool) {
	code, ok := reasonStatus[reason]
	if !ok {
		return http.StatusInternalServerError, false
	}
	return code, true
}

// ErrorBody 数据面的错误响应体（与 kratos 的错误 JSON 同形）。
type ErrorBody struct {
	Code    int    `json:"code"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
}

// Error 契约层的业务错误：带 reason，两端各自换成自己的传输层错误（core / 数据面都是 kratos 错误）。
// 适配器与纯函数返回它，用例层不必再猜错误属于哪一类。
type Error struct {
	Reason  string
	Message string
	// SlowQuery 后端明确答复「这条查询跑得太久被停掉了」（区别于后端没有应答的超时）：后端是活的，问题在这条查询，
	// 数据面的熔断不把它算作数据源故障。只在进程内使用，不随响应传出。
	SlowQuery bool
	// Connectivity 连接层面的失败（解析不到主机、连接被拒、TLS 握手失败、连接被重置、建连超时）：数据源整个不可达，
	// 数据面的熔断只认这一类。后端活着但对这条查询答复 5xx / 404、或这条查询跑到超时，都不算。只在进程内使用。
	Connectivity bool
}

// Error implements error.
func (e *Error) Error() string { return e.Reason + ": " + e.Message }

// Unreachablef 连接层面的失败（ReasonDatasourceUnreachable，Connectivity=true）。
func Unreachablef(format string, args ...any) *Error {
	return &Error{Reason: ReasonDatasourceUnreachable, Message: fmt.Sprintf(format, args...), Connectivity: true}
}

// SlowQueryf 后端自己报告的查询超时（ReasonQueryTimeout，SlowQuery=true）。
func SlowQueryf(format string, args ...any) *Error {
	return &Error{Reason: ReasonQueryTimeout, Message: fmt.Sprintf(format, args...), SlowQuery: true}
}

// Status 对应的 HTTP 状态码。
func (e *Error) Status() int {
	code, _ := ReasonStatus(e.Reason)
	return code
}

// Errorf 构造带 reason 的错误。
func Errorf(reason, format string, args ...any) *Error {
	return &Error{Reason: reason, Message: fmt.Sprintf(format, args...)}
}

// ReasonOf 取错误链上的 reason；不是契约错误返回空。
func ReasonOf(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Reason
	}
	return ""
}

// ---------------------------------------------------------------------------
// 字段名
// ---------------------------------------------------------------------------

// 标准字段键（std）：各后端的字段经 Mapping 归一到这九个键上，数据范围、关联跳转、检索页的固定列都只认它们。
const (
	StdTime      = "time"
	StdLevel     = "level"
	StdMessage   = "message"
	StdService   = "service"
	StdCluster   = "cluster"
	StdNamespace = "namespace"
	StdPod       = "pod"
	StdHost      = "host"
	StdTraceID   = "trace_id"
)

var stdKeys = []string{StdTime, StdLevel, StdMessage, StdService, StdCluster, StdNamespace, StdPod, StdHost, StdTraceID}

// StdKeys 全部标准字段键（固定顺序）。返回副本。
func StdKeys() []string { return slices.Clone(stdKeys) }

// IsStdKey 报告 name 是否标准字段键。
func IsStdKey(name string) bool { return slices.Contains(stdKeys, name) }

// MaxFieldNameLen 字段名长度上限。
const MaxFieldNameLen = 128

// ValidFieldName 报告 name 是否合法的字段名：标准字段键，或后端原始字段名
// （^[A-Za-z_@][A-Za-z0-9_.@/\-]{0,127}$）。手写判定而不是正则：两端每个过滤条件都要过它。
func ValidFieldName(name string) bool {
	if name == "" || len(name) > MaxFieldNameLen {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c == '_', c == '@':
		case i > 0 && (c >= '0' && c <= '9' || c == '.' || c == '/' || c == '-'):
		default:
			return false
		}
	}
	return true
}

// ResolveField 把过滤条件里的字段名换成后端字段名：标准字段键经 Mapping 取映射（未映射返回 ok=false），
// 其它合法字段名原样返回。std 是它对应的标准字段键（原始字段名恰好是某个标准字段的映射时也给出）。
func ResolveField(m Mapping, name string) (backend, std string, ok bool) {
	if !ValidFieldName(name) {
		return "", "", false
	}
	if IsStdKey(name) {
		f := m.Field(name)
		return f, name, f != ""
	}
	return name, m.Std(name), true
}

// trimmed 去首尾空白后是否与原值相同且非空（契约里的名字 / 取值不接受首尾空白）。
func trimmed(s string) bool { return s != "" && strings.TrimSpace(s) == s }
