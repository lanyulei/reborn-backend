// Package loki 是 Grafana Loki（2.9+ / 3.x）的日志适配器：把检索条件连同数据范围翻译成 LogQL，调用 Loki 的
// HTTP 接口，把结果解析成契约里的结构。
//
// 文件分工：logql.go 字面量与匹配器；lexer.go 原生查询的词法扫描与范围注入（安全关键）；scope.go 数据范围 →
// 查询计划；builder.go 过滤条件 → LogQL；cursor.go 翻页游标；merge.go 多计划归并；rows.go 结果行解析；
// search.go / histogram.go / fields.go / context.go 各操作；本文件是适配器本体、出站调用与错误归类。
package loki

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

// Loki 的接口路径。
const (
	pathQueryRange     = "/loki/api/v1/query_range"
	pathQuery          = "/loki/api/v1/query"
	pathLabels         = "/loki/api/v1/labels"
	pathLabelValues    = "/loki/api/v1/label/%s/values"
	pathDetectedFields = "/loki/api/v1/detected_fields"
)

// Adapter Loki 适配器。无状态，除了一份流标签名的短缓存。
type Adapter struct {
	client *data.Client
	labels labelCache
}

var _ biz.LogAdapter = (*Adapter)(nil)

// New new an Adapter。
func New(client *data.Client) *Adapter {
	return &Adapter{client: client, labels: labelCache{entries: map[string]labelEntry{}}}
}

// do 调一次 Loki 的接口，返回 2xx 的响应体；非 2xx 换成契约错误。查询类接口用 POST 表单：
// 范围里取值多的时候查询文本很长，放在 URL 里会超长。
func (a *Adapter) do(ctx context.Context, t *biz.Target, method, path string, params url.Values) ([]byte, error) {
	c := data.Call{Method: method, Path: path, Header: http.Header{}}
	if t.Spec.Loki != nil && t.Spec.Loki.Tenant != "" {
		c.Header.Set("X-Scope-OrgID", t.Spec.Loki.Tenant)
	}
	// 让 Loki 3.x 把流标签、结构化元数据、解析出的字段分开返回；老版本不认这个头，照旧混在一起。
	c.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
	if method == http.MethodPost {
		c.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		c.Body = []byte(params.Encode())
	} else {
		c.Query = params
	}
	status, raw, err := a.client.Do(ctx, t, c)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, statusError(status, raw)
	}
	return raw, nil
}

// call 调一个响应是 {status, data} 包装的接口，把 data 解码进 out（out 可为 nil）。
func (a *Adapter) call(ctx context.Context, t *biz.Target, method, path string, params url.Values, out any) error {
	raw, err := a.do(ctx, t, method, path, params)
	if err != nil || out == nil {
		return err
	}
	var env struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return errUnparsable
	}
	if len(env.Data) == 0 || string(env.Data) == "null" {
		// 没有数据时 Loki 的标签接口只回 {"status":"success"}。
		return nil
	}
	if err := json.Unmarshal(env.Data, out); err != nil {
		return errUnparsable
	}
	return nil
}

var errUnparsable = tc.Errorf(tc.ReasonDatasourceUnreachable, "Loki returned a response that cannot be parsed")

// statusError 把 Loki 的非 2xx 响应换成契约错误。Loki 的错误体是纯文本，不含我们的地址与凭据；
// 400 的文本（截断）原样给用户——他要靠它改查询。其余状态交给出站工具的通用归类。
func statusError(status int, body []byte) error {
	text := strings.ToLower(string(body[:min(len(body), 2048)]))
	has := func(subs ...string) bool {
		for _, s := range subs {
			if strings.Contains(text, s) {
				return true
			}
		}
		return false
	}
	switch {
	case has("too many outstanding requests"):
		// 查询队列满了（老版本回 500，新版本回 429）。
		return tc.Errorf(tc.ReasonBusy, "Loki is overloaded (too many outstanding requests), retry later")
	case has("context deadline exceeded", "request timed out", "timeout exceeded") || status == http.StatusGatewayTimeout:
		return tc.SlowQueryf("Loki did not finish the query in time; narrow the time range or add filters")
	case status == http.StatusBadRequest && has("the query time range exceeds the limit", "exceeds the limit (query length"):
		return tc.Errorf(tc.ReasonRangeTooLarge, "time range exceeds Loki's max_query_length limit")
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return tc.Errorf(tc.ReasonDatasourceUnreachable,
			"Loki rejected the request (HTTP %d): check the credentials and the tenant (X-Scope-OrgID)", status)
	case status == http.StatusNotFound:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "the address answered HTTP 404: it is not a Loki API endpoint, check the URL")
	}
	// 400（解析错误、max entries limit、序列数超限……）→ TELEMETRY_QUERY_INVALID 并附 Loki 的说明。
	return data.StatusError(status, body)
}

// maxEntries 匹配 Loki 的「max entries limit per query exceeded, limit > max_entries_limit (6000 > 5000)」。
var maxEntries = regexp.MustCompile(`max entries limit per query exceeded.*\(\d+ > (\d+)\)`)

// maxEntriesOf 从错误里取 Loki 的 max_entries_limit_per_query；不是这种错误返回 0。
func maxEntriesOf(err error) int {
	if tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		return 0
	}
	m := maxEntries.FindStringSubmatch(err.Error())
	if m == nil {
		return 0
	}
	n, _ := strconv.Atoi(m[1])
	return n
}

// Test 连接测试：列一次标签名。它同时验证地址、认证与租户——连不上、认证 / 租户不对（401 / 403）、
// 地址不是 Loki（404）分别给出不同的说明。
func (a *Adapter) Test(ctx context.Context, req *biz.Request) error {
	return a.call(ctx, req.Target, http.MethodGet, pathLabels, url.Values{}, nil)
}

// ---------------------------------------------------------------------------
// 流标签名缓存
// ---------------------------------------------------------------------------

// labelTTL 流标签名的缓存时长。标签名决定过滤条件进流选择器还是进管道，变化很慢，短缓存即可。
const labelTTL = 30 * time.Second

type labelEntry struct {
	names   map[string]bool
	fromMs  int64
	toMs    int64
	expires time.Time
}

// labelCache 按数据源缓存流标签名。键带数据源版本：配置改了就不再命中。
type labelCache struct {
	mu      sync.Mutex
	entries map[string]labelEntry
}

// labelNames 数据源在 [fromMs, toMs) 内出现过的流标签名。缓存的时间窗覆盖本次查询时直接用缓存。
func (a *Adapter) labelNames(ctx context.Context, t *biz.Target, fromMs, toMs int64) (map[string]bool, error) {
	key := t.ID + "/" + strconv.Itoa(int(t.Version))
	now := time.Now()
	if !t.Inline {
		a.labels.mu.Lock()
		e, ok := a.labels.entries[key]
		a.labels.mu.Unlock()
		if ok && now.Before(e.expires) && e.fromMs <= fromMs && toMs <= e.toMs {
			return e.names, nil
		}
	}
	// 结束时间往后多取一分钟：实时追踪每几秒把 to 往后推一点，缓存期内不必每次都重取。
	e := labelEntry{fromMs: fromMs, toMs: toMs + 60_000, expires: now.Add(labelTTL)}
	list, err := a.fetchLabels(ctx, t, e.fromMs, e.toMs, "")
	if err != nil {
		return nil, err
	}
	e.names = make(map[string]bool, len(list))
	for _, l := range list {
		e.names[l] = true
	}
	if !t.Inline {
		a.labels.mu.Lock()
		for k, old := range a.labels.entries {
			if now.After(old.expires) {
				delete(a.labels.entries, k)
			}
		}
		a.labels.entries[key] = e
		a.labels.mu.Unlock()
	}
	return e.names, nil
}

// fetchLabels 列流标签名；selector 非空时只看它选中的流（Loki 3.x 支持，老版本忽略这个参数）。
func (a *Adapter) fetchLabels(ctx context.Context, t *biz.Target, fromMs, toMs int64, selector string) ([]string, error) {
	params := rangeParams(fromMs*nsPerMs, toMs*nsPerMs)
	if selector != "" {
		params.Set("query", selector)
	}
	var list []string
	if err := a.call(ctx, t, http.MethodGet, pathLabels, params, &list); err != nil {
		return nil, err
	}
	return list, nil
}

const nsPerMs = int64(time.Millisecond)

// rangeParams start / end 参数（Unix 纳秒；Loki 的区间是左闭右开）。
func rangeParams(startNs, endNs int64) url.Values {
	return url.Values{"start": {strconv.FormatInt(startNs, 10)}, "end": {strconv.FormatInt(endNs, 10)}}
}

// ---------------------------------------------------------------------------
// 并发
// ---------------------------------------------------------------------------

// fanOutLimit 一次操作里同时发给 Loki 的请求数上限（范围计划至多 tc.LokiMaxGrants 个）。
const fanOutLimit = tc.LokiMaxGrants

// fanOut 对每个 item 并发执行 fn，结果按 items 的顺序返回；任何一个失败就取消其余的并返回第一个错误。
// 整体受 ctx 的截止时间约束（用例层给的请求超时）。
func fanOut[P, R any](ctx context.Context, items []P, fn func(context.Context, P) (R, error)) ([]R, error) {
	out := make([]R, len(items))
	if len(items) == 1 {
		var err error
		out[0], err = fn(ctx, items[0])
		return out, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var (
		wg    sync.WaitGroup
		once  sync.Once
		first error
		slots = make(chan struct{}, fanOutLimit)
	)
	for i := range items {
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()
			// 轮到自己时 ctx 已经到点 / 被取消：要记成错误——悄悄跳过的话，这一份结果是空的，整体却按成功返回。
			if err := ctx.Err(); err != nil {
				once.Do(func() { first = err })
				return
			}
			r, err := fn(ctx, items[i])
			if err != nil {
				once.Do(func() { first = err; cancel() })
				return
			}
			out[i] = r
		}()
	}
	wg.Wait()
	if first != nil {
		return nil, first
	}
	return out, nil
}
