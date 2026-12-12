// Package biz 是日志链路数据面的用例层：适配器接口与注册表（以后做插件时的接口边界）、查询用例
// （取数据源 → 校验 → 并发闸 → 熔断 → 适配器 → 复核 → 脱敏 → 截断）、数据源探活。
// 本包不 import 驱动与传输层：仓储与适配器都是接口，实现在 internal/data。
package biz

import (
	"context"
	"fmt"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// Target 一个已解密的数据源：适配器连接后端所需的全部信息。明文凭据只应驻留调用栈与出站请求里，
// 不得写入日志与错误信息。
type Target struct {
	// ID / Name / Version 数据源标识、名称与乐观锁版本；Inline 的（测试未保存的配置）ID 为空、Version 为 0。
	ID      string
	Name    string
	Version int32
	// Kind 数据源类型（tc.Kind*）；Signal 所属信号（tc.Signal*）。
	Kind   string
	Signal int32
	// Enabled 是否启用（停用的数据源只能做连接测试）。
	Enabled bool
	// Spec 数据源内容（连接、字段映射、限额、各类型专属段）。
	Spec tc.DatasourceSpec
	// Secret Basic 密码或 Bearer 令牌明文（按 Spec.Connection.AuthType 解释）；没有为空。
	Secret string
	// Headers 自定义请求头（名 → 明文值）。
	Headers map[string]string
	// Inline 来自信封里未保存的配置（不经并发闸与熔断，也没有健康状态）。
	Inline bool
}

// Mapping 生效的字段映射（tc.EffectiveMapping）：保存的映射加上该类型固定表结构的缺省来源，与 core 算数据范围用的
// 是同一个函数。凡是问「标准字段映射到哪个后端字段」都用它，不直接读 Spec.Mapping。
func (t *Target) Mapping() tc.Mapping { return tc.EffectiveMapping(t.Kind, t.Spec) }

// Request 一次适配器调用的公共入参。
type Request struct {
	// Target 数据源。
	Target *Target
	// Scope 本次查询的数据范围（core 算好并规整）。适配器必须把它编进后端查询（注入）；用例层还会对返回的
	// 每一行 / 每个 span 再复核一遍，但复核只能丢掉多给的行，补不回「没注入导致翻页、聚合结果不对」的问题。
	// Scope.Unrestricted 为真时不需要注入。条件里的字段是标准字段键，经 Target.Mapping().Field 换成后端字段名；
	// 没有映射的字段（core 已剔除这类 Grant，正常不会出现）必须让该 Grant 匹配不到任何行，不得忽略该条件。
	//
	// 数据面只按收到的范围强制，不做任何换算：「单集群数据源」（spec.k8s_cluster）省去 cluster 条件是 core 的事
	// （core 的 enforceableGrant，全链唯一一处），下发的范围里不会有这类数据源的 cluster 条件；适配器与复核都不要
	// 读 k8s_cluster，也不要自行给行补 cluster 值。
	Scope tc.Scope
	// Limits 生效的限额（已取缺省值）。MaxRows 由适配器在翻页游标里自行累计与截止。
	Limits tc.Limits
	// Timeout 本次调用的超时（= min(core 下发的超时, 数据源超时, 30s)）；ctx 已带同一个截止时间，
	// 这里再给出数值供适配器传给后端（如 ES 的 timeout 参数）。
	Timeout time.Duration
}

// 适配器的错误约定（LogAdapter / TraceAdapter 的全部方法）：
//   - 返回 *tc.Error（tc.Errorf(reason, …)）时用例层原样采用它的 reason：查询不合法 TELEMETRY_QUERY_INVALID、
//     不支持的能力 TELEMETRY_UNSUPPORTED、范围太复杂 TELEMETRY_SCOPE_TOO_COMPLEX、后端不可达
//     TELEMETRY_DATASOURCE_UNREACHABLE、超时 TELEMETRY_QUERY_TIMEOUT、地址被出站策略拒绝
//     TELEMETRY_DATASOURCE_ADDRESS_BLOCKED……internal/data 的出站工具（Client）返回的就是这种错误，直接向上返回即可。
//   - ctx 到期（context.DeadlineExceeded）按 504 TELEMETRY_QUERY_TIMEOUT；
//   - 其它任何错误按 502 TELEMETRY_DATASOURCE_UNREACHABLE，错误原文只进日志、不给调用方。
//   - 只有「不可达 / 超时」计入该数据源的熔断；查询不合法这类 4xx 不计。
//   - 错误信息里不得出现凭据（密码、令牌、自定义请求头的值、带 userinfo 的 URL）。
//
// 适配器只做三件事：把查询（连同数据范围）翻译成后端的请求、调用后端、把结果解析成契约里的结构。
// 鉴权、限流、熔断、审计、复核、脱敏、截断都在用例层，适配器里不要做。

// LogAdapter 日志后端适配器（elasticsearch / loki / clickhouse）。方法与 kit/telemetrycontract 的操作一一对应。
type LogAdapter interface {
	// Search 日志检索（log.search）。q 已通过形态校验，Limit 已取好（> 0），时间跨度在数据源限额内。
	// q.Tail（实时追踪的轮询，恒为升序）时遵守 tc.LogQuery.Tail 的契约：每次都返回非空的 NextCursor——没有新行
	// 也返回（传入的游标，或首次调用时时间范围起点的位置），下一次从那里能接着拿到后来写入的行；不累计 max_rows。
	// q.Native 非空时执行原生查询并忽略 Filters / Keyword——原生查询同样必须注入范围（ES：用户的 query_string 放
	// bool.must，范围放 bool.filter；Loki：往每个流选择器里注入匹配器并拒绝指标查询；ClickHouse：片段解析成 AST 后
	// 重新生成，原文不拼进语句）。返回的每一行都要填 Std（该数据源映射过且该行有值的标准字段）——复核只看它，
	// 没填的行在范围受限时会被丢弃。Rows 的顺序即展示顺序；NextCursor 为空表示没有更多。
	// Dropped / Truncated / TookMs 由用例层填写，适配器不用管。
	Search(ctx context.Context, req *Request, q *tc.LogQuery) (*tc.SearchLogsResult, error)
	// Histogram 数量分布（log.histogram）：与 Search 相同的条件，按 tc.HistogramInterval 的桶宽分桶。
	// 聚合结果无法逐行复核，范围只靠注入。
	Histogram(ctx context.Context, req *Request, q *tc.LogQuery) (*tc.HistogramResult, error)
	// Fields 字段列表（log.fields）。Std 可以不填（用例层按字段映射补）。
	Fields(ctx context.Context, req *Request, q *tc.LogFieldsQuery) (*tc.FieldsResult, error)
	// FieldValues 字段取值 Top N（log.field_values）：聚合结果，范围只靠注入。N 取 q.Top()（缺省 20，至多 500），
	// 按出现次数降序。取值会在用例层过脱敏。
	FieldValues(ctx context.Context, req *Request, q *tc.LogFieldValuesQuery) (*tc.FieldValuesResult, error)
	// Context 一行日志的上下文（log.context）：q.ContextKey 是本适配器在 Search 里生成的定位键。
	// 同样要注入范围并给每行填 Std；Rows 按时间升序。
	Context(ctx context.Context, req *Request, q *tc.LogContextQuery) (*tc.SearchLogsResult, error)
	// Test 连接测试（datasource.test 与探活）：发一次最轻的请求确认地址、认证与索引 / 表可用。不涉及数据范围。
	Test(ctx context.Context, req *Request) error
}

// TraceHit 链路检索命中的一条链路。
type TraceHit struct {
	// Summary 链路摘要。
	Summary tc.TraceSummary
	// SpanStd 这条链路里各 span 的标准字段值（SpanStd 函数的结果），用例层据此判断链路是否有范围内的 span。
	// 范围受限（!req.Scope.Unrestricted）时必须给出；给不出的链路按「没有范围内的 span」丢弃。
	// 后端的检索接口只返回摘要时（Tempo），适配器要么把范围编进查询并让后端带回判定所需的属性，
	// 要么逐条取详情——不得留空指望复核放行。
	SpanStd []map[string]string
}

// TraceAdapter 链路后端适配器（jaeger / tempo）。
type TraceAdapter interface {
	// Search 链路检索（trace.search）。q.Limit 已取好（> 0）。范围注入：Tempo 编进 TraceQL 条件；Jaeger 的检索接口
	// 只能按 service 过滤——q.Service 必须在允许集合内（可用 ServiceAllowed 判定），其余条件靠 SpanStd 复核。
	Search(ctx context.Context, req *Request, q *tc.TraceQuery) ([]TraceHit, error)
	// Get 链路详情（trace.get）：返回链路的 span（不必过滤范围——用例层逐 span 复核并隐藏范围外的）。至多返回
	// tc.MaxTraceSpans 个；后端的链路比这多时丢掉多出的并置 truncated=true——截断发生在复核之前，只有适配器知道
	// 丢没丢，所以由它显式报告，用例层不靠 span 数去猜。链路不存在返回空切片。
	Get(ctx context.Context, req *Request, q *tc.GetTraceQuery) (spans []tc.Span, truncated bool, err error)
	// Services 服务列表（trace.services）。用例层会按范围里的 service 条件再筛一遍。
	Services(ctx context.Context, req *Request, q *tc.TraceServicesQuery) ([]string, error)
	// Operations 某服务的操作列表（trace.operations）。q.Service 已判过在范围内。
	Operations(ctx context.Context, req *Request, q *tc.TraceOperationsQuery) ([]string, error)
	// Test 连接测试（datasource.test 与探活）。
	Test(ctx context.Context, req *Request) error
}

// Registry 适配器注册表（按数据源类型）。只在装配期写入（internal/data/adapters.NewRegistry），之后只读，
// 所以不加锁。
type Registry struct {
	logs   map[string]LogAdapter
	traces map[string]TraceAdapter
}

// NewRegistry 空注册表。
func NewRegistry() *Registry {
	return &Registry{logs: map[string]LogAdapter{}, traces: map[string]TraceAdapter{}}
}

// RegisterLog 登记一个日志适配器。kind 不是日志类型、重复登记或 a 为 nil 都是装配错误，直接 panic（启动失败）。
func (r *Registry) RegisterLog(kind string, a LogAdapter) {
	if sig, ok := tc.KindSignal(kind); !ok || sig != tc.SignalLog || a == nil {
		panic(fmt.Sprintf("telemetry: %q is not a log datasource kind or the adapter is nil", kind))
	}
	if _, dup := r.logs[kind]; dup {
		panic(fmt.Sprintf("telemetry: log adapter %q registered twice", kind))
	}
	r.logs[kind] = a
}

// RegisterTrace 登记一个链路适配器；规则同 RegisterLog。
func (r *Registry) RegisterTrace(kind string, a TraceAdapter) {
	if sig, ok := tc.KindSignal(kind); !ok || sig != tc.SignalTrace || a == nil {
		panic(fmt.Sprintf("telemetry: %q is not a trace datasource kind or the adapter is nil", kind))
	}
	if _, dup := r.traces[kind]; dup {
		panic(fmt.Sprintf("telemetry: trace adapter %q registered twice", kind))
	}
	r.traces[kind] = a
}

// Log 取日志适配器。
func (r *Registry) Log(kind string) (LogAdapter, bool) {
	a, ok := r.logs[kind]
	return a, ok
}

// Trace 取链路适配器。
func (r *Registry) Trace(kind string) (TraceAdapter, bool) {
	a, ok := r.traces[kind]
	return a, ok
}

// Capabilities 已登记适配器的类型 → 能力（没有适配器的类型不出现）。
func (r *Registry) Capabilities() map[string]tc.Capabilities {
	out := make(map[string]tc.Capabilities, len(r.logs)+len(r.traces))
	for kind := range r.logs {
		out[kind] = tc.CapabilitiesOf(kind)
	}
	for kind := range r.traces {
		out[kind] = tc.CapabilitiesOf(kind)
	}
	return out
}
