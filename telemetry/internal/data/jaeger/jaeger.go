// Package jaeger 是 Jaeger 的链路适配器：经 Jaeger Query 服务的 HTTP JSON 接口检索（v1 与 v2 都保留的
// /api/services、/api/operations、/api/traces、/api/traces/{id}）。
//
// 数据范围的强制：Jaeger 的检索接口只能按 service 加等值 tag 过滤，表达不了范围里的多值条件与多个 Grant 的析取，
// 所以这里只保证「查的 service 在允许集合内」并把能表达的单值条件下推成 tag；其余全靠用例层的复核——检索返回的是
// 完整链路，每个 span 的 service 与进程标签都如实带回（SpanStd），范围外的链路 / span 由用例层丢弃。
// 服务列表与操作列表只有名字，没有可复核的字段：用例层按范围里的 service 条件筛，命名空间 / 集群这类条件
// 对这两个列表不起作用（Jaeger 没有按标签过滤服务列表的接口）。
package jaeger

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sync"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracekit"
)

// fanoutConcurrency 逐个服务检索时同时在途的请求数。
const fanoutConcurrency = 4

// Adapter Jaeger 链路适配器。
type Adapter struct {
	client *data.Client
}

// New new a Jaeger adapter。
func New(client *data.Client) *Adapter { return &Adapter{client: client} }

var _ biz.TraceAdapter = (*Adapter)(nil)

// Search 链路检索：GET /api/traces。Jaeger 返回完整链路，摘要与各 span 的标准字段在这里由完整 span 算出。
func (a *Adapter) Search(ctx context.Context, req *biz.Request, q *tc.TraceQuery) ([]biz.TraceHit, error) {
	services, err := searchServices(req.Scope, q.Service)
	if err != nil {
		return nil, err
	}
	pushdown := pushdownTags(req.Scope, req.Target.Mapping())

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		hits     []biz.TraceHit
		firstErr error
		sem      = make(chan struct{}, fanoutConcurrency)
	)
	for _, service := range services {
		params, ok := searchParams(q, service, pushdown)
		if !ok {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			got, err := a.searchOne(ctx, req, params)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				return
			}
			hits = append(hits, got...)
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	// 一条链路可能被多个服务各自命中：按 trace_id 去重后从新到旧排，截到 limit 由用例层做。
	return tracekit.SortHits(hits), nil
}

// searchOne 对一个服务发一次检索。检索返回的是完整链路（与按 ID 取详情同形），几条大链路就能超过普通响应的上限：
// 流式解码、上限放宽到 tc.MaxTraceResponseBytes，超过时报 biz.ErrTraceSearchTooLarge（用例层会减少条数重试）。
func (a *Adapter) searchOne(ctx context.Context, req *biz.Request, params url.Values) ([]biz.TraceHit, error) {
	status, body, err := a.client.Stream(ctx, req.Target, data.Call{Path: "/api/traces", Query: params}, tc.MaxTraceResponseBytes, biz.ErrTraceSearchTooLarge)
	if err != nil {
		return nil, err
	}
	defer func() { _ = body.Close() }()
	if status != http.StatusOK {
		return nil, statusError(status, data.ReadSnippet(body))
	}
	var hits []biz.TraceHit
	err = decodeTracesFrom(body, func(traceID string, spans []tc.Span, _ bool) {
		if len(spans) > 0 {
			hits = append(hits, tracekit.Hit(traceID, spans, req.Scope, req.Target.Mapping()))
		}
	})
	return hits, err
}

// Get 链路详情：GET /api/traces/{id}。链路不存在（404）返回空切片。span 超过上限时只留前 tc.MaxTraceSpans 个
// 并报告截断。
func (a *Adapter) Get(ctx context.Context, req *biz.Request, q *tc.GetTraceQuery) ([]tc.Span, bool, error) {
	// 一条链路取不了「下一页」：响应流式解码、上限放宽到 tc.MaxTraceResponseBytes，超过 span 上限的边读边丢。
	status, body, err := a.client.Stream(ctx, req.Target, data.Call{Path: "/api/traces/" + url.PathEscape(q.TraceID)}, tc.MaxTraceResponseBytes, biz.ErrTraceTooLarge)
	if err != nil {
		return nil, false, err
	}
	defer func() { _ = body.Close() }()
	if status == http.StatusNotFound {
		return nil, false, nil
	}
	if status != http.StatusOK {
		return nil, false, statusError(status, data.ReadSnippet(body))
	}
	var out []tc.Span
	truncated := false
	err = decodeTracesFrom(body, func(_ string, spans []tc.Span, cut bool) {
		// 按 ID 取只会有一条；真有多条时合在一起，仍守住 span 数上限。
		out = append(out, spans...)
		truncated = truncated || cut
		if len(out) > tracekit.MaxDecodeSpans {
			out, truncated = out[:tracekit.MaxDecodeSpans], true
		}
	})
	return out, truncated, err
}

// Services 服务列表：GET /api/services（Jaeger 不支持按时间或标签过滤）。按 service 条件的筛选由用例层做。
func (a *Adapter) Services(ctx context.Context, req *biz.Request, _ *tc.TraceServicesQuery) ([]string, error) {
	var resp struct {
		Data []string `json:"data"`
	}
	if err := a.getJSON(ctx, req, data.Call{Path: "/api/services"}, &resp); err != nil {
		return nil, err
	}
	return resp.Data, nil
}

// Operations 某服务的操作列表：GET /api/operations?service=…。与 /api/services/{service}/operations 等价，
// 用查询串传服务名是因为服务名里可以有 "/"，放在路径里 Jaeger 匹配不到路由。
func (a *Adapter) Operations(ctx context.Context, req *biz.Request, q *tc.TraceOperationsQuery) ([]string, error) {
	if !biz.ServiceAllowed(req.Scope, q.Service) {
		return nil, tc.Errorf(tc.ReasonScopeDenied, "service is outside your data scope")
	}
	var resp struct {
		Data []struct {
			Name string `json:"name"`
		} `json:"data"`
	}
	if err := a.getJSON(ctx, req, data.Call{Path: "/api/operations", Query: url.Values{"service": {q.Service}}}, &resp); err != nil {
		return nil, err
	}
	// 同一个操作名按 span 类型各出现一次；去重由用例层做。
	ops := make([]string, 0, len(resp.Data))
	for _, op := range resp.Data {
		if op.Name != "" {
			ops = append(ops, op.Name)
		}
	}
	return ops, nil
}

// Test 连接测试：取一次服务列表，确认地址是 Jaeger Query、认证通过。
func (a *Adapter) Test(ctx context.Context, req *biz.Request) error {
	var resp struct {
		Data json.RawMessage `json:"data"`
	}
	if err := a.getJSON(ctx, req, data.Call{Path: "/api/services"}, &resp); err != nil {
		return err
	}
	if resp.Data == nil {
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "the address answered but does not look like a Jaeger query service")
	}
	return nil
}

// getJSON 发一次请求并把 200 的响应体解码进 out。
func (a *Adapter) getJSON(ctx context.Context, req *biz.Request, call data.Call, out any) error {
	status, raw, err := a.client.Do(ctx, req.Target, call)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return statusError(status, raw)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return tracekit.ParseError()
	}
	return nil
}

// statusError 把 Jaeger 的非 200 响应换成契约错误。Jaeger 的错误体是
// {"errors":[{"code":400,"msg":"…"}]}：取出 msg 交给 data.StatusError（只有 400 会把它带给用户）。
func statusError(status int, raw []byte) error {
	var body struct {
		Errors []struct {
			Msg string `json:"msg"`
		} `json:"errors"`
	}
	if json.Unmarshal(raw, &body) == nil && len(body.Errors) > 0 && body.Errors[0].Msg != "" {
		raw = []byte(body.Errors[0].Msg)
	}
	return data.StatusError(status, raw)
}
