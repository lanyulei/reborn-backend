package biz

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/kit/breaker"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/kit/throttle"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/wire"
)

// ProviderSet is biz providers.
var ProviderSet = wire.NewSet(NewMaskCache, NewQueryUsecase, NewHealthUsecase)

// DatasourceRepo 数据源的读取（data 层实现：读库 + 解密 + 缓存）。
type DatasourceRepo interface {
	// Get 取一个未删除的数据源（含停用的）。不存在返回 ErrDatasourceNotFound。
	Get(ctx context.Context, id string) (*Target, error)
}

// Observer 查询指标钩子（server.Metrics 实现）。
type Observer interface {
	// Query 一次操作结束：outcome 是 ok 或错误 reason。
	Query(ctx context.Context, op, outcome string)
	// Dropped 复核丢弃了 n 行 / n 条链路 / n 个 span（范围由适配器注入的路径：非零说明注入有漏洞或字段映射不对）。
	Dropped(ctx context.Context, op string, n int)
	// Hidden 范围只靠复核的路径（链路详情、Jaeger 检索）隐藏了 n 条链路 / n 个 span：受限用户的正常现象。
	Hidden(ctx context.Context, op string, n int)
}

// ErrDatasourceNotFound 数据源不存在（或已删除）。
var ErrDatasourceNotFound = tc.Errorf(tc.ReasonDatasourceNotFound, "datasource not found")

// ErrResponseTooLarge 后端一次响应超过 tc.MaxResponseBytes：是这条查询的问题而不是数据源的故障（熔断不计）。
// 检索遇到它会把页大小减半重试（见 SearchLogs）。
var ErrResponseTooLarge = tc.Errorf(tc.ReasonQueryInvalid,
	"datasource response is larger than %d MiB; narrow the time range, add filters or reduce the page size", tc.MaxResponseBytes>>20)

// ErrTraceTooLarge 一条链路的响应超过 tc.MaxTraceResponseBytes，无法展示。
var ErrTraceTooLarge = tc.Errorf(tc.ReasonQueryInvalid, "trace is larger than %d MiB and cannot be displayed", tc.MaxTraceResponseBytes>>20)

// ErrTraceSearchTooLarge 链路检索一次响应超过 tc.MaxTraceResponseBytes（Jaeger 的检索接口返回完整链路，上限与链路
// 详情相同）。与 ErrResponseTooLarge 一样是这条查询的问题（熔断不计），检索遇到它会把条数减半重试（见 SearchTraces）。
var ErrTraceSearchTooLarge = tc.Errorf(tc.ReasonQueryInvalid,
	"trace search response is larger than %d MiB; narrow the time range, add conditions or request fewer traces", tc.MaxTraceResponseBytes>>20)

// minShrinkLimit 响应过大时页大小减半重试的下限：再小就不值得（行本身就超大），把错误交给用户。
const minShrinkLimit = 50

// minTraceShrinkLimit 链路检索响应过大时条数减半重试的下限（链路本身很大时，几条就能撑满上限）。
const minTraceShrinkLimit = 5

// tooLarge 报告适配器的错误是否「响应过大」（检索类操作据此缩小一页再试）。
func tooLarge(err error) bool {
	return errors.Is(err, ErrResponseTooLarge) || errors.Is(err, ErrTraceSearchTooLarge)
}

// contextWindow 日志上下文在锚点前后各找多远的缺省值。各适配器都要给后端一个时间范围（ES 据此跳过不相干的索引、
// ClickHouse 裁剪分区、Loki 的查询必须带范围），三者用同一个数，用户在不同类型的数据源上看到的上下文口径才一致：
// 同一来源两小时内没有相邻的日志，再远的也算不上「上下文」。
const contextWindow = 2 * time.Hour

// ContextWindow 本次上下文查询在锚点前后各找多远：min(contextWindow, 数据源的 max_range_hours)。
// 日志适配器的 Context 一律用它取时间范围，不各自定常量。
func ContextWindow(req *Request) time.Duration {
	window := contextWindow
	if h := req.Limits.MaxRangeHours; h > 0 {
		window = min(window, time.Duration(h)*time.Hour)
	}
	return window
}

// maxQueryTimeout 单次查询的硬上限。
const maxQueryTimeout = tc.MaxTimeoutMs * time.Millisecond

// tailLag 实时追踪每次轮询的结束时间比此刻至少早这么久：日志从产生到在后端可见有延迟（Elasticsearch 的 refresh、
// 采集端的批量发送、Loki 多个流的批次先后到达），游标是「最后一行之后」，一旦越过了晚到的行它们就永远不会再出现。
// 留出几秒让一批里的行都落齐，代价是追踪比实际晚这么几秒。
const tailLag = 5 * time.Second

// QueryUsecase 查询用例：取数据源 → 校验时间跨度与限额 → 每数据源并发闸 → 熔断 → 适配器（带超时）→ 复核 →
// 脱敏 → 截断。它不做鉴权与审计（core 做），只认信封里 core 算好的 Scope 与 Unmask。
type QueryUsecase struct {
	ds    DatasourceRepo
	masks *MaskCache
	reg   *Registry
	gates *datasourceGates
	brk   *breaker.Breaker
	obs   Observer
	log   *slog.Logger
}

// NewQueryUsecase new a QueryUsecase。熔断按数据源 ID：连续 5 次连接层面的失败（tc.Error.Connectivity：解析不到主机、
// 连接被拒、TLS 失败、建连超时）打开 30 秒，半开放一个探测。后端活着时的任何失败都不计：查询不合法、结果过大、
// 后端答复 5xx / 404、调用方期限内没等到结果（重查询）、后端自己报告「查询跑得太久」——否则一个写错的或太重的
// 查询反复点几次，或后端对某类查询一直报 500，就能把整个数据源对所有人熔断掉。
func NewQueryUsecase(ds DatasourceRepo, masks *MaskCache, reg *Registry, obs Observer, logger *slog.Logger) *QueryUsecase {
	cfg := breaker.Default()
	cfg.IsFailure = func(err error) bool {
		var te *tc.Error
		return errors.As(err, &te) && te.Connectivity
	}
	cfg.Observer = breaker.LogObserver(logger)
	return &QueryUsecase{ds: ds, masks: masks, reg: reg, gates: newDatasourceGates(), brk: breaker.New(cfg), obs: obs, log: logger}
}

// datasourceGates 每数据源的并发闸。kit/throttle.Gate 是「按键分闸、所有键同一个容量」，而各数据源的 concurrency
// 可以不同，所以按容量各建一个 Gate、键是数据源 ID。数据源改了 concurrency 后新请求进新容量的闸；改动瞬间旧闸里
// 在途的请求不计入新闸（短暂地可能略超），在途的结束后自然收敛。不排队：满了立即 429，由用户稍后重试——
// 排队只会让后端更慢的时候堆更多请求。
type datasourceGates struct {
	mu    sync.Mutex
	gates map[int32]*throttle.Gate
}

func newDatasourceGates() *datasourceGates {
	return &datasourceGates{gates: map[int32]*throttle.Gate{}}
}

func (g *datasourceGates) enter(ctx context.Context, datasourceID string, concurrency int32) (func(), error) {
	g.mu.Lock()
	gate := g.gates[concurrency]
	if gate == nil {
		gate = throttle.NewGate(throttle.GateOptions{MaxInflight: int(concurrency)})
		g.gates[concurrency] = gate
	}
	g.mu.Unlock()
	return gate.Enter(ctx, datasourceID)
}

// Status 数据面的能力状态：已登记适配器的类型与能力。
func (uc *QueryUsecase) Status() tc.PlaneStatus { return tc.PlaneStatus{Kinds: uc.reg.Capabilities()} }

// Do 按操作名分发（内部接口的入口）：解码信封里的查询、执行、记指标。返回值是该操作的结果结构体；
// 错误一律是带 TELEMETRY_* reason 的 kratos 错误（状态码取 tc.ReasonStatus）。
func (uc *QueryUsecase) Do(ctx context.Context, op string, env *tc.Envelope) (any, error) {
	out, err := uc.dispatch(ctx, op, env)
	if err != nil {
		te := uc.classify(ctx, op, err)
		uc.obs.Query(ctx, op, te.Reason)
		return nil, kerrors.New(te.Status(), te.Reason, te.Message)
	}
	uc.obs.Query(ctx, op, "ok")
	return out, nil
}

func (uc *QueryUsecase) dispatch(ctx context.Context, op string, env *tc.Envelope) (any, error) {
	switch op {
	case tc.OpLogSearch:
		return decodeAnd(env, func(q *tc.LogQuery) (any, error) { return uc.SearchLogs(ctx, env, q) })
	case tc.OpLogHistogram:
		return decodeAnd(env, func(q *tc.LogQuery) (any, error) { return uc.LogHistogram(ctx, env, q) })
	case tc.OpLogFields:
		return decodeAnd(env, func(q *tc.LogFieldsQuery) (any, error) { return uc.LogFields(ctx, env, q) })
	case tc.OpLogFieldValues:
		return decodeAnd(env, func(q *tc.LogFieldValuesQuery) (any, error) { return uc.LogFieldValues(ctx, env, q) })
	case tc.OpLogContext:
		return decodeAnd(env, func(q *tc.LogContextQuery) (any, error) { return uc.LogContext(ctx, env, q) })
	case tc.OpTraceSearch:
		return decodeAnd(env, func(q *tc.TraceQuery) (any, error) { return uc.SearchTraces(ctx, env, q) })
	case tc.OpTraceGet:
		return decodeAnd(env, func(q *tc.GetTraceQuery) (any, error) { return uc.GetTrace(ctx, env, q) })
	case tc.OpTraceServices:
		return decodeAnd(env, func(q *tc.TraceServicesQuery) (any, error) { return uc.TraceServices(ctx, env, q) })
	case tc.OpTraceOperations:
		return decodeAnd(env, func(q *tc.TraceOperationsQuery) (any, error) { return uc.TraceOperations(ctx, env, q) })
	case tc.OpDatasourceTest:
		return uc.TestDatasource(ctx, env)
	}
	return nil, tc.Errorf(tc.ReasonUnsupported, "unknown operation %q", op)
}

// decodeAnd 把信封里的查询解码成 T 后交给 fn。
func decodeAnd[T any](env *tc.Envelope, fn func(*T) (any, error)) (any, error) {
	q := new(T)
	if len(env.Query) == 0 {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "query is required")
	}
	if err := json.Unmarshal(env.Query, q); err != nil {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "malformed query")
	}
	return fn(q)
}

// classify 把用例层的错误归成契约错误：已经是契约错误的原样；调用方取消 / 超时按超时；其余（读库失败等）
// 按 500，原文只进日志。
func (uc *QueryUsecase) classify(ctx context.Context, op string, err error) *tc.Error {
	var te *tc.Error
	switch {
	case errors.As(err, &te):
		return te
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return tc.Errorf(tc.ReasonQueryTimeout, "query timed out or was canceled")
	}
	uc.log.ErrorContext(ctx, "telemetry operation failed", "op", op, "error", err)
	return tc.Errorf(tc.ReasonUnspecified, "internal error")
}

// adapterError 把适配器返回的错误归成契约错误（见 adapter.go 的错误约定）。原文可能带后端地址，只进日志。
func (uc *QueryUsecase) adapterError(ctx context.Context, t *Target, op string, err error) error {
	var te *tc.Error
	switch {
	case err == nil:
		return nil
	case errors.Is(ctx.Err(), context.Canceled):
		// 上层（core）取消了请求：原样返回，熔断不计。
		return context.Canceled
	case errors.As(err, &te):
		return te
	case errors.Is(err, context.DeadlineExceeded), errors.Is(ctx.Err(), context.DeadlineExceeded):
		return tc.Errorf(tc.ReasonQueryTimeout, "datasource did not answer in time")
	case errors.Is(err, netguard.ErrHostBlocked):
		return tc.Errorf(tc.ReasonDatasourceAddressBlocked, "datasource address is not allowed by the outbound policy")
	}
	uc.log.WarnContext(ctx, "telemetry adapter call failed", "datasource", t.ID, "kind", t.Kind, "op", op, "error", err)
	// 适配器没归类的错误（传输层、解析失败）：按连接失败计入熔断。
	return tc.Unreachablef("datasource is unreachable or returned an unexpected response")
}

// timeoutOf 本次调用的超时：min(core 下发的超时, 数据源超时, 30s)。
func timeoutOf(env *tc.Envelope, t *Target) time.Duration {
	ms := t.Spec.Connection.Timeout()
	if env.TimeoutMs > 0 && env.TimeoutMs < ms {
		ms = env.TimeoutMs
	}
	return min(time.Duration(ms)*time.Millisecond, maxQueryTimeout)
}

// prepare 取数据源并做与操作无关的把关：只接受已保存的数据源、无权 403、信号要对得上、停用 409。
// 范围在这里规整一次（normalizeScope），适配器与复核拿到的都是规整过的 Scope。
func (uc *QueryUsecase) prepare(ctx context.Context, env *tc.Envelope, signal int32) (*Request, error) {
	if env.Inline != nil {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "inline datasource is only accepted by datasource.test")
	}
	if !idgen.IsUUIDFold(env.DatasourceID) {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "datasource_id must be a uuid")
	}
	t, err := uc.ds.Get(ctx, env.DatasourceID)
	if err != nil {
		return nil, err
	}
	// core 不会把「无权」的范围发过来；真来了也不能当成不受限。先于数据源状态的判定（与 core 同一顺序）：
	// 没有范围的调用者看不出数据源是停用还是类型不符。
	scope, err := normalizeScope(env.Scope)
	if err != nil {
		return nil, err
	}
	if t.Signal != signal {
		return nil, tc.Errorf(tc.ReasonUnsupported, "datasource kind %s does not support this operation", t.Kind)
	}
	if !t.Enabled {
		return nil, tc.Errorf(tc.ReasonDatasourceDisabled, "datasource is disabled")
	}
	return &Request{Target: t, Scope: scope, Limits: t.Spec.Limits.WithDefaults(), Timeout: timeoutOf(env, t)}, nil
}

// normalizeScope 把信封里的范围规整成适配器要的形态（tc.NormalizeScope：空条件的 Grant = 不受限、取值去重排序、
// 去掉被包含的 Grant），让各适配器的注入与 MergeLokiGrants 这类要求规整输入的函数拿到同一份。「无权」照旧 403：
// 信封里本来就没有 Grant，或规整后一个都不剩（条件的取值全是空串、字段不是范围字段）——后者也不能当成不受限。
func normalizeScope(s tc.Scope) (tc.Scope, error) {
	if s.Unrestricted {
		return tc.Unrestricted(), nil
	}
	denied := tc.Errorf(tc.ReasonScopeDenied, "no data scope on this datasource")
	if s.Denied() {
		return tc.Scope{}, denied
	}
	norm, err := tc.NormalizeScope(s.Grants)
	if err != nil {
		return tc.Scope{}, err
	}
	if norm.Denied() {
		return tc.Scope{}, denied
	}
	return norm, nil
}

func (uc *QueryUsecase) logAdapter(ctx context.Context, env *tc.Envelope) (*Request, LogAdapter, tc.Capabilities, error) {
	req, err := uc.prepare(ctx, env, tc.SignalLog)
	if err != nil {
		return nil, nil, tc.Capabilities{}, err
	}
	a, ok := uc.reg.Log(req.Target.Kind)
	if !ok {
		return nil, nil, tc.Capabilities{}, tc.Errorf(tc.ReasonUnsupported, "no adapter is available for datasource kind %s", req.Target.Kind)
	}
	return req, a, tc.CapabilitiesOf(req.Target.Kind), nil
}

func (uc *QueryUsecase) traceAdapter(ctx context.Context, env *tc.Envelope) (*Request, TraceAdapter, tc.Capabilities, error) {
	req, err := uc.prepare(ctx, env, tc.SignalTrace)
	if err != nil {
		return nil, nil, tc.Capabilities{}, err
	}
	a, ok := uc.reg.Trace(req.Target.Kind)
	if !ok {
		return nil, nil, tc.Capabilities{}, tc.Errorf(tc.ReasonUnsupported, "no adapter is available for datasource kind %s", req.Target.Kind)
	}
	return req, a, tc.CapabilitiesOf(req.Target.Kind), nil
}

// masker 本次查询用的脱敏器：Unmask（core 判过权限）时为 nil。在调用后端之前取：规则读不出来就不查了。
func (uc *QueryUsecase) masker(ctx context.Context, env *tc.Envelope, t *Target) (*tc.Masker, error) {
	if env.Unmask {
		return nil, nil
	}
	return uc.masks.For(ctx, t.ID)
}

// run 在并发闸与熔断之内、带超时地调用适配器。
func (uc *QueryUsecase) run(ctx context.Context, req *Request, op string, fn func(ctx context.Context) error) error {
	t := req.Target
	leave, err := uc.gates.enter(ctx, t.ID, req.Limits.Concurrency)
	if err != nil {
		if errors.Is(err, throttle.ErrGateFull) {
			return tc.Errorf(tc.ReasonBusy, "too many concurrent queries on this datasource, retry later")
		}
		return err
	}
	defer leave()
	err = uc.brk.Do(ctx, t.ID, func(ctx context.Context) error {
		cctx, cancel := context.WithTimeout(ctx, req.Timeout)
		defer cancel()
		return uc.adapterError(cctx, t, op, fn(cctx))
	})
	if errors.Is(err, breaker.ErrOpen) {
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource is failing repeatedly; queries are paused for a short while")
	}
	return err
}

// warnDropped 复核丢了数据：说明适配器的范围注入有漏洞或后端数据的标准字段不全。只记数量，不记内容。
func (uc *QueryUsecase) warnDropped(ctx context.Context, t *Target, op string, n int32) {
	if n <= 0 {
		return
	}
	uc.obs.Dropped(ctx, op, int(n))
	uc.log.WarnContext(ctx, "telemetry recheck dropped results outside the data scope", "datasource", t.ID, "kind", t.Kind, "op", op, "dropped", n)
}

// noteHidden 范围只靠复核强制的路径（链路详情按契约不过滤范围、Jaeger 检索只能按 service 注入）隐藏了数据：
// 受限用户的正常现象，只计指标不告警，免得把「注入有漏洞」的信号淹没。
func (uc *QueryUsecase) noteHidden(ctx context.Context, op string, n int32) {
	if n > 0 {
		uc.obs.Hidden(ctx, op, int(n))
	}
}

// ---------------------------------------------------------------------------
// 日志
// ---------------------------------------------------------------------------

// checkLogQuery 日志检索条件的校验与缺省值：形态、时间跨度、原生查询能力、Limit 缺省取数据源的 page_size。
func checkLogQuery(req *Request, caps tc.Capabilities, q *tc.LogQuery) error {
	if err := q.Validate(); err != nil {
		return err
	}
	if err := tc.CheckRange(q.FromMs, q.ToMs, req.Limits.MaxRangeHours); err != nil {
		return err
	}
	if q.Native != "" && !caps.Native {
		return tc.Errorf(tc.ReasonUnsupported, "datasource kind %s does not support native queries", req.Target.Kind)
	}
	if q.Limit == 0 {
		q.Limit = req.Limits.PageSize
	}
	q.DatasourceID = req.Target.ID
	return nil
}

// finishRows 检索结果的后处理：复核 → 粗截 → 脱敏 → 精截。脱敏在截断之前（跨在截断点上的敏感内容截掉一半就
// 不再匹配规则，前半截会原样放出去），但先按「上限 + 余量」粗截一遍再脱敏：后端一次能回 16MiB，正则扫描的输入
// 必须有上界，否则几个大导出就把 CPU 打满；调用方走了（ctx 取消）就不再继续。
func (uc *QueryUsecase) finishRows(ctx context.Context, req *Request, op string, res *tc.SearchLogsResult, m *tc.Masker, limit int, start time.Time) (*tc.SearchLogsResult, error) {
	if res == nil {
		res = &tc.SearchLogsResult{}
	}
	if limit > 0 && len(res.Rows) > limit {
		res.Rows = res.Rows[:limit]
	}
	rows, dropped := recheckRows(req.Scope, res.Rows)
	uc.warnDropped(ctx, req.Target, op, dropped)
	pre := truncateRowsTo(rows, tc.MaxFieldValueBytes+maskSlack)
	if err := maskRows(ctx, m, rows); err != nil {
		return nil, err
	}
	res.Truncated = truncateRows(rows) || pre
	if rows == nil {
		rows = []tc.LogRow{}
	}
	res.Rows, res.Dropped = rows, dropped
	res.TookMs = tookMs(start)
	return res, nil
}

// prepareTail 实时追踪的轮询：结束时间收到「此刻 − tailLag」之前。收完范围为空（刚打开就追上了）时返回 false，
// 调用方直接回空结果并把游标原样还回去。
func prepareTail(q *tc.LogQuery, now time.Time) bool {
	if !q.Tail {
		return true
	}
	if edge := now.Add(-tailLag).UnixMilli(); q.ToMs > edge {
		q.ToMs = edge
	}
	return q.ToMs > q.FromMs
}

func tookMs(start time.Time) int32 {
	return int32(min(time.Since(start).Milliseconds(), 1<<30)) //nolint:gosec // 已夹紧
}

// SearchLogs 日志检索（log.search）。
func (uc *QueryUsecase) SearchLogs(ctx context.Context, env *tc.Envelope, q *tc.LogQuery) (*tc.SearchLogsResult, error) {
	req, a, caps, err := uc.logAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if err := checkLogQuery(req, caps, q); err != nil {
		return nil, err
	}
	m, err := uc.masker(ctx, env, req.Target)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	if !prepareTail(q, start) {
		return &tc.SearchLogsResult{Rows: []tc.LogRow{}, NextCursor: q.Cursor, TookMs: tookMs(start)}, nil
	}
	var res *tc.SearchLogsResult
	if err := uc.run(ctx, req, tc.OpLogSearch, func(ctx context.Context) (err error) {
		// 一页的响应超过上限（行特别大、或导出的 5000 行一页）：页大小减半再试，游标不变，调用方照常续取。
		for {
			res, err = a.Search(ctx, req, q)
			if err == nil || !tooLarge(err) || q.Limit < 2*minShrinkLimit || ctx.Err() != nil {
				return err
			}
			q.Limit /= 2
			uc.log.InfoContext(ctx, "telemetry search response too large, retrying with a smaller page", "datasource", req.Target.ID, "limit", q.Limit)
		}
	}); err != nil {
		return nil, err
	}
	return uc.finishRows(ctx, req, tc.OpLogSearch, res, m, int(q.Limit), start)
}

// LogHistogram 数量分布（log.histogram）。聚合结果无法逐行复核，范围靠适配器注入。
func (uc *QueryUsecase) LogHistogram(ctx context.Context, env *tc.Envelope, q *tc.LogQuery) (*tc.HistogramResult, error) {
	req, a, caps, err := uc.logAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if !caps.Histogram {
		return nil, tc.Errorf(tc.ReasonUnsupported, "datasource kind %s does not support histograms", req.Target.Kind)
	}
	if err := checkLogQuery(req, caps, q); err != nil {
		return nil, err
	}
	var res *tc.HistogramResult
	if err := uc.run(ctx, req, tc.OpLogHistogram, func(ctx context.Context) (err error) {
		res, err = a.Histogram(ctx, req, q)
		return err
	}); err != nil {
		return nil, err
	}
	if res == nil {
		res = &tc.HistogramResult{}
	}
	if res.IntervalMs <= 0 {
		res.IntervalMs = tc.HistogramInterval(q.FromMs, q.ToMs)
	}
	if res.Buckets == nil {
		res.Buckets = []tc.HistogramBucket{}
	}
	return res, nil
}

// LogFields 字段列表（log.fields）：至多 500 个，按字段映射补上对应的标准字段键。
func (uc *QueryUsecase) LogFields(ctx context.Context, env *tc.Envelope, q *tc.LogFieldsQuery) (*tc.FieldsResult, error) {
	req, a, caps, err := uc.logAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if !caps.Fields {
		return nil, tc.Errorf(tc.ReasonUnsupported, "datasource kind %s does not support field listing", req.Target.Kind)
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	if err := tc.CheckRange(q.FromMs, q.ToMs, req.Limits.MaxRangeHours); err != nil {
		return nil, err
	}
	q.DatasourceID = req.Target.ID
	var res *tc.FieldsResult
	if err := uc.run(ctx, req, tc.OpLogFields, func(ctx context.Context) (err error) {
		res, err = a.Fields(ctx, req, q)
		return err
	}); err != nil {
		return nil, err
	}
	if res == nil {
		res = &tc.FieldsResult{}
	}
	if len(res.Fields) > tc.MaxFieldCount {
		res.Fields = res.Fields[:tc.MaxFieldCount]
	}
	mapping := req.Target.Mapping()
	for i := range res.Fields {
		if res.Fields[i].Std == "" {
			res.Fields[i].Std = mapping.Std(res.Fields[i].Name)
		}
	}
	if res.Fields == nil {
		res.Fields = []tc.FieldInfo{}
	}
	return res, nil
}

// LogFieldValues 字段取值 Top N（log.field_values，N = q.Top()）：聚合结果靠注入约束范围；取值过脱敏。
func (uc *QueryUsecase) LogFieldValues(ctx context.Context, env *tc.Envelope, q *tc.LogFieldValuesQuery) (*tc.FieldValuesResult, error) {
	req, a, caps, err := uc.logAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if !caps.FieldValues {
		return nil, tc.Errorf(tc.ReasonUnsupported, "datasource kind %s does not support field values", req.Target.Kind)
	}
	if !tc.ValidFieldName(q.Field) {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "field %q is not a valid field name", q.Field)
	}
	if _, _, ok := tc.ResolveField(req.Target.Mapping(), q.Field); !ok {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "field %q is not mapped on this datasource", q.Field)
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	// Limit 在这里是取值个数（缺省 20，至多 500），不是行数：先取好，免得 checkLogQuery 把 0 换成数据源的 page_size。
	top := q.Top()
	if err := checkLogQuery(req, caps, &q.LogQuery); err != nil {
		return nil, err
	}
	q.Limit = int32(top) //nolint:gosec // Top() ≤ tc.MaxFieldValues
	m, err := uc.masker(ctx, env, req.Target)
	if err != nil {
		return nil, err
	}
	var res *tc.FieldValuesResult
	if err := uc.run(ctx, req, tc.OpLogFieldValues, func(ctx context.Context) (err error) {
		res, err = a.FieldValues(ctx, req, q)
		return err
	}); err != nil {
		return nil, err
	}
	if res == nil {
		res = &tc.FieldValuesResult{}
	}
	if len(res.Values) > top {
		res.Values = res.Values[:top]
	}
	// 标准字段的取值是标识（集群、命名空间、服务……），与行里的 Std 一样不脱敏；其余字段按规则脱敏。
	if !tc.IsStdKey(q.Field) || q.Field == tc.StdMessage {
		msg := req.Target.Mapping().Message
		// 映射成日志消息的后端字段，或它的子字段（log.keyword / log.raw）。
		isMessage := q.Field == tc.StdMessage || (msg != "" && (q.Field == msg || strings.HasPrefix(q.Field, msg+".") || strings.HasPrefix(msg, q.Field+".")))
		res.Values = maskFieldValues(m, q.Field, isMessage, res.Values)
	}
	for i := range res.Values {
		res.Values[i].Value, _ = truncateString(res.Values[i].Value, tc.MaxFieldValueBytes)
	}
	if res.Values == nil {
		res.Values = []tc.FieldValue{}
	}
	return res, nil
}

// LogContext 一行日志的上下文（log.context）。
func (uc *QueryUsecase) LogContext(ctx context.Context, env *tc.Envelope, q *tc.LogContextQuery) (*tc.SearchLogsResult, error) {
	req, a, caps, err := uc.logAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if !caps.Context {
		return nil, tc.Errorf(tc.ReasonUnsupported, "datasource kind %s does not support log context", req.Target.Kind)
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	q.DatasourceID = req.Target.ID
	m, err := uc.masker(ctx, env, req.Target)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	var res *tc.SearchLogsResult
	if err := uc.run(ctx, req, tc.OpLogContext, func(ctx context.Context) (err error) {
		res, err = a.Context(ctx, req, q)
		return err
	}); err != nil {
		return nil, err
	}
	// 上下文至多 before + after + 该行本身。
	return uc.finishRows(ctx, req, tc.OpLogContext, res, m, int(q.Before+q.After)+1, start)
}

// ---------------------------------------------------------------------------
// 链路
// ---------------------------------------------------------------------------

// SearchTraces 链路检索（trace.search）：只保留至少有一个范围内 span 的链路；耗时范围按链路总耗时再筛一遍
// （Jaeger 的 minDuration / maxDuration 是 span 级的）；摘要里的根操作名过脱敏。
func (uc *QueryUsecase) SearchTraces(ctx context.Context, env *tc.Envelope, q *tc.TraceQuery) (*tc.SearchTracesResult, error) {
	req, a, caps, err := uc.traceAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	if err := tc.CheckRange(q.FromMs, q.ToMs, req.Limits.MaxRangeHours); err != nil {
		return nil, err
	}
	if q.Service != "" && !ServiceAllowed(req.Scope, q.Service) {
		return nil, tc.Errorf(tc.ReasonScopeDenied, "service is outside your data scope")
	}
	if q.Limit == 0 {
		q.Limit = tc.DefaultTraceSize
	}
	q.DatasourceID = req.Target.ID
	m, err := uc.masker(ctx, env, req.Target)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	var hits []TraceHit
	if err := uc.run(ctx, req, tc.OpTraceSearch, func(ctx context.Context) (err error) {
		// 响应超过上限（Jaeger 的检索返回完整链路，几条大链路就能撑满）：条数减半再试，与日志检索同一个办法。
		for {
			hits, err = a.Search(ctx, req, q)
			if err == nil || !tooLarge(err) || q.Limit < 2*minTraceShrinkLimit || ctx.Err() != nil {
				return err
			}
			q.Limit /= 2
			uc.log.InfoContext(ctx, "telemetry trace search response too large, retrying with fewer traces", "datasource", req.Target.ID, "limit", q.Limit)
		}
	}); err != nil {
		return nil, err
	}
	hits = filterHitsByDuration(hits, q.MinDurationMs, q.MaxDurationMs)
	// 先复核再截到 limit：范围只靠复核强制的后端（Jaeger）会把范围外的链路也返回，先截的话受限用户的一页
	// 会被它们占掉、永远填不满。
	traces, dropped := recheckHits(req.Scope, hits)
	if len(traces) > int(q.Limit) {
		traces = traces[:q.Limit]
	}
	if caps.ScopedCatalog {
		uc.warnDropped(ctx, req.Target, tc.OpTraceSearch, dropped)
	} else {
		uc.noteHidden(ctx, tc.OpTraceSearch, dropped) // Jaeger 只能按 service 注入，其余条件靠复核：丢弃是正常现象
	}
	if !m.Empty() {
		for i := range traces {
			traces[i].RootOperation = m.Operation(traces[i].RootOperation)
		}
	}
	return &tc.SearchTracesResult{Traces: traces, Dropped: dropped, TookMs: tookMs(start)}, nil
}

// filterHitsByDuration 按链路总耗时筛（毫秒，含边界）；摘要里没有耗时的链路保留。
func filterHitsByDuration(hits []TraceHit, minMs, maxMs int64) []TraceHit {
	if minMs <= 0 && maxMs <= 0 {
		return hits
	}
	out := hits[:0]
	for _, h := range hits {
		ns, err := strconv.ParseInt(h.Summary.DurationNs, 10, 64)
		if err == nil {
			ms := ns / int64(time.Millisecond)
			if (minMs > 0 && ms < minMs) || (maxMs > 0 && ms > maxMs) {
				continue
			}
		}
		out = append(out, h)
	}
	return out
}

// GetTrace 链路详情（trace.get）：隐藏范围外的 span 并计数 → 截断 → 脱敏。截断标记 = 适配器报告的 || 这里截过的。
func (uc *QueryUsecase) GetTrace(ctx context.Context, env *tc.Envelope, q *tc.GetTraceQuery) (*tc.GetTraceResult, error) {
	req, a, _, err := uc.traceAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	q.DatasourceID = req.Target.ID
	m, err := uc.masker(ctx, env, req.Target)
	if err != nil {
		return nil, err
	}
	var spans []tc.Span
	// cut：后端的链路超过 span 上限、适配器丢掉了多出的。它发生在复核之前，所以不能靠复核之后剩下的 span 数判断——
	// 范围隐藏掉几个 span 之后数量落回上限以内，截断就会漏报。
	var cut bool
	if err := uc.run(ctx, req, tc.OpTraceGet, func(ctx context.Context) (err error) {
		spans, cut, err = a.Get(ctx, req, q)
		return err
	}); err != nil {
		return nil, err
	}
	spans, hidden := recheckSpans(req.Scope, req.Target.Mapping(), spans)
	uc.noteHidden(ctx, tc.OpTraceGet, hidden) // 详情按契约不过滤范围，隐藏是正常现象
	// 先脱敏再截断（与日志行同序）：反过来的话，跨在截断点上的敏感内容不再匹配规则，前半截会原样放出去。
	// 超出 span 上限的反正要丢，不必脱敏；脱敏前先按「上限 + 余量」粗截，正则扫描的输入要有上界。
	if len(spans) > tc.MaxTraceSpans {
		spans = spans[:tc.MaxTraceSpans]
		cut = true
	}
	pre := truncateSpanValues(spans, tc.MaxFieldValueBytes+maskSlack)
	if err := maskSpans(ctx, m, spans); err != nil {
		return nil, err
	}
	spans, truncated := truncateSpans(spans)
	truncated = truncated || pre
	if spans == nil {
		spans = []tc.Span{}
	}
	return &tc.GetTraceResult{TraceID: q.TraceID, Spans: spans, HiddenSpans: hidden, Truncated: truncated || cut}, nil
}

// TraceServices 服务列表（trace.services）：按范围里的 service 条件筛一遍（其余条件靠适配器注入），至多 500 个。
// 后端的服务列表接口注入不了其它条件（Jaeger）时，只按命名空间等授权的用户仍能看到全部服务名：服务名本身
// 不敏感，而且 Jaeger 的检索必须先选服务，不列就没法用；范围外链路的内容在检索与详情里仍看不到。
func (uc *QueryUsecase) TraceServices(ctx context.Context, env *tc.Envelope, q *tc.TraceServicesQuery) (*tc.TraceServicesResult, error) {
	req, a, caps, err := uc.traceAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if !caps.Services {
		return nil, tc.Errorf(tc.ReasonUnsupported, "datasource kind %s does not support service listing", req.Target.Kind)
	}
	if q.FromMs != 0 || q.ToMs != 0 {
		if err := tc.CheckRange(q.FromMs, q.ToMs, req.Limits.MaxRangeHours); err != nil {
			return nil, err
		}
	}
	q.DatasourceID = req.Target.ID
	var services []string
	if err := uc.run(ctx, req, tc.OpTraceServices, func(ctx context.Context) (err error) {
		services, err = a.Services(ctx, req, q)
		return err
	}); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(services))
	for _, s := range services {
		if s != "" && ServiceAllowed(req.Scope, s) {
			out = append(out, s)
		}
	}
	return &tc.TraceServicesResult{Services: sortedCapped(out, tc.MaxServices)}, nil
}

// TraceOperations 某服务的操作列表（trace.operations）：服务须在范围内，至多 500 个；操作名过脱敏。
// 操作名常带 URL 路径这类内容，比服务名敏感：后端注入不了 service 之外的条件（Jaeger）时，只有凭 service 条件就能
// 断定在范围内的服务（ServiceAllowedStrict）才列，带命名空间等条件的授权在这里不算数——返回空列表而不是 403，
// 检索仍可以不选操作。
func (uc *QueryUsecase) TraceOperations(ctx context.Context, env *tc.Envelope, q *tc.TraceOperationsQuery) (*tc.TraceOperationsResult, error) {
	req, a, caps, err := uc.traceAdapter(ctx, env)
	if err != nil {
		return nil, err
	}
	if !caps.Operations {
		return nil, tc.Errorf(tc.ReasonUnsupported, "datasource kind %s does not support operation listing", req.Target.Kind)
	}
	if err := q.Validate(); err != nil {
		return nil, err
	}
	if !ServiceAllowed(req.Scope, q.Service) {
		return nil, tc.Errorf(tc.ReasonScopeDenied, "service is outside your data scope")
	}
	if !caps.ScopedCatalog && !ServiceAllowedStrict(req.Scope, q.Service) {
		return &tc.TraceOperationsResult{Operations: []string{}}, nil
	}
	q.DatasourceID = req.Target.ID
	m, err := uc.masker(ctx, env, req.Target)
	if err != nil {
		return nil, err
	}
	var ops []string
	if err := uc.run(ctx, req, tc.OpTraceOperations, func(ctx context.Context) (err error) {
		ops, err = a.Operations(ctx, req, q)
		return err
	}); err != nil {
		return nil, err
	}
	ops = slices.Clone(ops)
	if !m.Empty() {
		for i := range ops {
			ops[i] = m.Operation(ops[i])
		}
	}
	return &tc.TraceOperationsResult{Operations: sortedCapped(ops, tc.MaxOperations)}, nil
}

// sortedCapped 排序、去重并截到至多 limit 个；nil 换成空切片（JSON 里是 [] 而不是 null）。
func sortedCapped(items []string, limit int) []string {
	slices.Sort(items)
	items = slices.Compact(items)
	if len(items) > limit {
		items = items[:limit]
	}
	if items == nil {
		items = []string{}
	}
	return items
}

// ---------------------------------------------------------------------------
// 连接测试与探活
// ---------------------------------------------------------------------------

// inlineTarget 把信封里未保存的配置换成 Target：类型须已知，地址须是不带 userinfo 的 http(s) 地址。
// 配置要求沿用已保存的凭据（ReuseFrom）时读出那个数据源并合并，见 mergeReuse。
func (uc *QueryUsecase) inlineTarget(ctx context.Context, in *tc.InlineDatasource) (*Target, error) {
	signal, ok := tc.KindSignal(in.Kind)
	if !ok {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "unknown datasource kind %q", in.Kind)
	}
	if signal != tc.SignalLink {
		u, err := url.Parse(in.Spec.Connection.URL)
		if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil {
			return nil, tc.Errorf(tc.ReasonQueryInvalid, "datasource url must be an http(s) address without credentials")
		}
	}
	if len(in.Headers)+len(in.ReuseHeaders) > tc.MaxHeaders {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "at most %d custom headers are supported", tc.MaxHeaders)
	}
	t := &Target{Kind: in.Kind, Signal: signal, Enabled: true, Spec: in.Spec, Secret: in.Secret, Headers: maps.Clone(in.Headers), Inline: true}
	if in.ReuseFrom == "" {
		if in.ReuseSecret || len(in.ReuseHeaders) > 0 {
			return nil, tc.Errorf(tc.ReasonQueryInvalid, "reuse_from is required to reuse saved credentials")
		}
		return t, nil
	}
	if !idgen.IsUUIDFold(in.ReuseFrom) {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "reuse_from must be a uuid")
	}
	saved, err := uc.ds.Get(ctx, in.ReuseFrom)
	if err != nil {
		return nil, err
	}
	return t, mergeReuse(t, in, saved)
}

// mergeReuse 把已保存数据源 saved 的凭据并进内联配置的 Target t（saved 在缓存里共享，只读）。core 已经判过沿用的
// 前提，这里独立再核一遍——这一步是把解密后的凭据交给一个调用者指定的地址，不能只信上游：
//   - 地址的协议、主机、端口必须与已保存的一致，类型必须相同；否则凭据会被发到别处；
//   - 沿用密码 / 令牌要求认证方式一致且确实保存过，且这次没有另传明文；
//   - 沿用的请求头必须确实保存过，且与这次传了明文的请求头不重名。
//
// 任何一项不满足都按请求不合法拒绝，不发出任何请求。
func mergeReuse(t *Target, in *tc.InlineDatasource, saved *Target) error {
	if saved.Kind != t.Kind || !netguard.SameOrigin(saved.Spec.Connection.URL, t.Spec.Connection.URL) {
		return tc.Errorf(tc.ReasonQueryInvalid, "saved credentials can only be reused for the same kind and the same address (scheme, host and port)")
	}
	if in.ReuseSecret {
		if in.Secret != "" || saved.Secret == "" || saved.Spec.Connection.AuthType != t.Spec.Connection.AuthType {
			return tc.Errorf(tc.ReasonQueryInvalid, "no saved credential matches this auth type")
		}
		t.Secret = saved.Secret
	}
	for _, name := range in.ReuseHeaders {
		value, ok := saved.Headers[name]
		if _, dup := t.Headers[name]; !ok || dup {
			return tc.Errorf(tc.ReasonQueryInvalid, "header %q has no saved value or is given twice", name)
		}
		if t.Headers == nil {
			t.Headers = make(map[string]string, len(in.ReuseHeaders))
		}
		t.Headers[name] = value
	}
	return nil
}

// TestDatasource 连接测试（datasource.test）：信封带 Inline 时测未保存的配置（可沿用某个已保存数据源的凭据），
// 否则测已保存的数据源（停用的也能测）。
// 连接失败不报错，写在结果的 OK / Error 里（不含凭据）；只有「地址被出站策略拒绝」「类型没有可测的后端」
// 这类配置问题才以错误返回。不经并发闸与熔断，也不改健康状态（健康状态只由探活循环写）。
func (uc *QueryUsecase) TestDatasource(ctx context.Context, env *tc.Envelope) (*tc.TestResult, error) {
	var t *Target
	var err error
	if env.Inline != nil {
		t, err = uc.inlineTarget(ctx, env.Inline)
	} else if !idgen.IsUUIDFold(env.DatasourceID) {
		err = tc.Errorf(tc.ReasonQueryInvalid, "datasource_id must be a uuid")
	} else {
		t, err = uc.ds.Get(ctx, env.DatasourceID)
	}
	if err != nil {
		return nil, err
	}
	if t.Signal == tc.SignalLink {
		return nil, tc.Errorf(tc.ReasonUnsupported, "link datasources have no backend to test")
	}
	latency, err := uc.probe(ctx, t, timeoutOf(env, t))
	res := &tc.TestResult{OK: err == nil, LatencyMs: latency}
	if err != nil {
		var te *tc.Error
		if !errors.As(err, &te) {
			return nil, err
		}
		if te.Reason == tc.ReasonDatasourceAddressBlocked {
			return nil, te
		}
		res.Error = te.Message
	}
	return res, nil
}

// probe 对数据源做一次连接测试，返回耗时毫秒；失败返回契约错误（或调用方取消的 ctx 错误）。
func (uc *QueryUsecase) probe(ctx context.Context, t *Target, timeout time.Duration) (int32, error) {
	req := &Request{Target: t, Scope: tc.Unrestricted(), Limits: t.Spec.Limits.WithDefaults(), Timeout: timeout}
	var test func(context.Context, *Request) error
	switch t.Signal {
	case tc.SignalLog:
		if a, ok := uc.reg.Log(t.Kind); ok {
			test = a.Test
		}
	case tc.SignalTrace:
		if a, ok := uc.reg.Trace(t.Kind); ok {
			test = a.Test
		}
	}
	if test == nil {
		return 0, tc.Errorf(tc.ReasonUnsupported, "adapter not available for datasource kind %s", t.Kind)
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	start := time.Now()
	err := uc.adapterError(cctx, t, tc.OpDatasourceTest, test(cctx, req))
	return tookMs(start), err
}
