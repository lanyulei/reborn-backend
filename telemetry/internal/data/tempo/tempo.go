// Package tempo 是 Grafana Tempo 的链路适配器：经 Tempo 的 HTTP 接口检索（/api/search、/api/v2/traces/{id}、
// /api/v2/search/tag/{name}/values、/api/echo）。多租户部署用数据源的 spec.tempo.tenant 发 X-Scope-OrgID。
//
// 数据范围的强制：检索时把范围编成 TraceQL 条件，与用户条件写在同一个 span 选择器里（见 traceql.go）；
// 本期不做原生 TraceQL，整条查询由 builder 生成，没有用户文本直接进入查询。检索接口只返回摘要，复核所需的
// 属性由 select(…) 带回（见 search.go）。服务列表与操作列表是标签取值，没有可复核的字段，范围只靠注入。
package tempo

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data/tracekit"
)

// spansPerSpanSet 检索时每条链路带回的命中 span 数上限（Tempo 的 spss，缺省 3）。范围受限时用例层靠这些 span
// 判断摘要里哪些服务可见，取大一些能让服务分布更完整；再大只是白占响应体。
const spansPerSpanSet = 20

// Adapter Tempo 链路适配器。
type Adapter struct {
	client *data.Client
}

// New new a Tempo adapter。
func New(client *data.Client) *Adapter { return &Adapter{client: client} }

var _ biz.TraceAdapter = (*Adapter)(nil)

// header 每个请求都带的头：要 JSON（按 ID 取链路缺省可能给 protobuf）；配置了租户时带 X-Scope-OrgID。
func header(t *biz.Target) http.Header {
	h := http.Header{"Accept": {"application/json"}}
	if t.Spec.Tempo != nil && t.Spec.Tempo.Tenant != "" {
		h.Set("X-Scope-OrgID", t.Spec.Tempo.Tenant)
	}
	return h
}

// get 发一次 GET，返回状态码与响应体。
func (a *Adapter) get(ctx context.Context, req *biz.Request, path string, query url.Values) (int, []byte, error) {
	return a.client.Do(ctx, req.Target, data.Call{Path: path, Query: query, Header: header(req.Target)})
}

// stream 发一次 GET，响应体流式读取（链路详情：上限 tc.MaxTraceResponseBytes）。调用方必须 Close。
func (a *Adapter) stream(ctx context.Context, req *biz.Request, path string, query url.Values) (int, io.ReadCloser, error) {
	return a.client.Stream(ctx, req.Target, data.Call{Path: path, Query: query, Header: header(req.Target)}, tc.MaxTraceResponseBytes, biz.ErrTraceTooLarge)
}

// statusError 把 Tempo 的非 200 响应换成契约错误。401 / 403 单独说明：多租户的 Tempo 在租户头缺失或不被
// 接受时也是 401，光说「凭据被拒绝」会让人只去查密码。
func statusError(status int, raw []byte) error {
	if status == http.StatusUnauthorized || status == http.StatusForbidden {
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "Tempo rejected the credentials or the tenant (HTTP %d)", status)
	}
	return data.StatusError(status, raw)
}

// timeRange 毫秒时间范围 → Tempo 的 start / end（秒；end 向上取整，保证不丢最后一秒且 end > start）。
func timeRange(v url.Values, fromMs, toMs int64) {
	if fromMs <= 0 || toMs <= fromMs {
		return
	}
	v.Set("start", strconv.FormatInt(fromMs/1000, 10))
	v.Set("end", strconv.FormatInt((toMs+999)/1000, 10))
}

// Search 链路检索：GET /api/search?q=<TraceQL>。
func (a *Adapter) Search(ctx context.Context, req *biz.Request, q *tc.TraceQuery) ([]biz.TraceHit, error) {
	mapping := req.Target.Mapping()
	traceql, ok := searchQuery(q, req.Scope, mapping)
	if !ok {
		// 范围里的 Grant 都用到了未映射的字段：什么都匹配不到。
		return nil, nil
	}
	params := url.Values{
		"q":     {traceql},
		"limit": {strconv.FormatInt(int64(q.Limit), 10)},
		"spss":  {strconv.Itoa(spansPerSpanSet)},
	}
	timeRange(params, q.FromMs, q.ToMs)
	status, raw, err := a.get(ctx, req, "/api/search", params)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, statusError(status, raw)
	}
	hits, err := decodeSearch(raw, req.Scope, mapping)
	if err != nil {
		return nil, err
	}
	return tracekit.SortHits(hits), nil
}

// Get 链路详情：GET /api/v2/traces/{id}，没有 v2 接口的旧版本退到 /api/traces/{id}。链路不存在返回空切片
// （v2 是 200 加空的 trace，v1 是 404）。span 超过上限时只留前 tc.MaxTraceSpans 个并报告截断。
func (a *Adapter) Get(ctx context.Context, req *biz.Request, q *tc.GetTraceQuery) ([]tc.Span, bool, error) {
	params := url.Values{}
	timeRange(params, q.FromMs, q.ToMs)
	id := url.PathEscape(q.TraceID)
	status, body, err := a.stream(ctx, req, "/api/v2/traces/"+id, params)
	if err == nil && status == http.StatusNotFound {
		// 404 可能是旧版本没有这个路由，也可能是链路不存在：用 v1 再问一次才能分清。
		_ = body.Close()
		status, body, err = a.stream(ctx, req, "/api/traces/"+id, params)
	}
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
	return decodeTraceFrom(body)
}

// Services 服务列表：resource.service.name 的取值，按范围过滤。
func (a *Adapter) Services(ctx context.Context, req *biz.Request, q *tc.TraceServicesQuery) ([]string, error) {
	return a.tagValues(ctx, req, serviceAttr, nil, q.FromMs, q.ToMs)
}

// Operations 某服务的操作列表：span 名（name）的取值，限定服务并按范围过滤。
func (a *Adapter) Operations(ctx context.Context, req *biz.Request, q *tc.TraceOperationsQuery) ([]string, error) {
	// 服务名带空白时标签取值接口会悄悄丢掉这个条件、返回所有服务的操作（见 tagValueGrantSafe）：不查，返回空。
	if !tagValueLiteralSafe(q.Service) {
		return nil, nil
	}
	return a.tagValues(ctx, req, "name", []string{serviceAttr + " = " + quote(q.Service)}, 0, 0)
}

// tagValues 取一个标签的取值：GET /api/v2/search/tag/{tag}/values?q=…。范围里每个（合并后的）Grant 各查一次，
// 结果取并集——原因见 tagValueQueries。
func (a *Adapter) tagValues(ctx context.Context, req *biz.Request, tag string, base []string, fromMs, toMs int64) ([]string, error) {
	queries, err := tagValueQueries(req.Scope, req.Target.Mapping(), base)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	var out []string
	for _, query := range queries {
		params := url.Values{}
		if query != "" {
			params.Set("q", query)
		}
		timeRange(params, fromMs, toMs)
		status, raw, err := a.get(ctx, req, "/api/v2/search/tag/"+tag+"/values", params)
		if err != nil {
			return nil, err
		}
		if status != http.StatusOK {
			return nil, statusError(status, raw)
		}
		var resp struct {
			TagValues []struct {
				Value string `json:"value"`
			} `json:"tagValues"`
		}
		if err := json.Unmarshal(raw, &resp); err != nil {
			return nil, tracekit.ParseError()
		}
		for _, tv := range resp.TagValues {
			if _, dup := seen[tv.Value]; !dup && tv.Value != "" {
				seen[tv.Value] = struct{}{}
				out = append(out, tv.Value)
			}
		}
	}
	return out, nil
}

// Test 连接测试：GET /api/echo（查询入口上最轻的接口）。区分三种失败：连不上（出站工具报的错）、
// 认证或租户被拒绝（401 / 403）、地址不是 Tempo（404 等）。
func (a *Adapter) Test(ctx context.Context, req *biz.Request) error {
	status, raw, err := a.get(ctx, req, "/api/echo", nil)
	if err != nil {
		return err
	}
	switch status {
	case http.StatusOK:
		return nil
	case http.StatusNotFound:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "the address answered but does not look like a Tempo query endpoint (HTTP 404)")
	}
	return statusError(status, raw)
}
