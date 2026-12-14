package clickhouse

import (
	"bytes"
	"context"
	"mime/multipart"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

// 出站调用：一次查询 = 一个 POST。语句与绑定参数放在 multipart 表单里（query、param_<name>），不进 URL——
// 数据范围的取值可以很多，URL 放不下，也不该出现在后端的访问日志里。保护性设置是 ClickHouse 的会话设置，
// 只能走查询串。

// 每个查询都带的保护性设置（保守值）。超时取本次调用的超时；结果行数超限时截断而不是报错（语句自己都有 LIMIT，
// 这一条只是兜底）。
const (
	settingMaxResultRows = "20000"
	settingMaxMemory     = "1073741824" // 1 GiB
)

// 缓存的规模与寿命。
const (
	tableCacheTTL      = time.Minute
	tableCacheSize     = 256
	noSettingsCacheTTL = 10 * time.Minute
	noSettingsSize     = 256
)

// Adapter ClickHouse 日志适配器。
type Adapter struct {
	c *data.Client
	// tables 表结构（system.columns 的结果算出来的）缓存，键是数据源 ID + 版本。
	tables *ttlCache[*table]
	// noSettings 「这个数据源的账号是只读的，不允许改设置」的结论：命中后查询不再带保护性设置。
	// 会过期：账号的权限改了之后，至多十分钟重新带上设置。
	noSettings *ttlCache[bool]
	// warned 已为「退化为不带保护性设置」告警过的数据源 ID（每进程每数据源只告警一次，不随 noSettings 过期重复）。
	warned sync.Map
}

// New new an Adapter。
func New(c *data.Client) *Adapter {
	return &Adapter{
		c:          c,
		tables:     newTTLCache[*table](tableCacheTTL, tableCacheSize),
		noSettings: newTTLCache[bool](noSettingsCacheTTL, noSettingsSize),
	}
}

var _ biz.LogAdapter = (*Adapter)(nil)

// cacheKey 数据源的缓存键：ID + 版本（改了配置就换键）。未保存的数据源（连接测试）不缓存。
func cacheKey(t *biz.Target) string {
	if t.Inline || t.ID == "" {
		return ""
	}
	return t.ID + "/" + strconv.FormatInt(int64(t.Version), 10)
}

// requestParams 查询串：wait_end_of_query 让 ClickHouse 把结果缓冲完再回（出错时状态码与响应体才是完整的异常，
// 而不是 200 加半截数据）；withSettings 时带保护性设置。
func requestParams(timeout time.Duration, withSettings bool) url.Values {
	v := url.Values{"wait_end_of_query": {"1"}}
	if !withSettings {
		return v
	}
	secs := int64((timeout + time.Second - 1) / time.Second)
	if secs < 1 {
		secs = 1
	}
	v.Set("readonly", "1")
	v.Set("max_execution_time", strconv.FormatInt(secs, 10))
	v.Set("max_result_rows", settingMaxResultRows)
	v.Set("result_overflow_mode", "break")
	v.Set("max_memory_usage", settingMaxMemory)
	return v
}

// encodeForm 把语句与参数编码成 multipart 表单。
func encodeForm(sql string, b *binder) ([]byte, string, error) {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	if err := w.WriteField("query", sql); err != nil {
		return nil, "", err
	}
	for _, p := range b.params {
		if err := w.WriteField("param_"+p.name, p.value); err != nil {
			return nil, "", err
		}
	}
	if err := w.Close(); err != nil {
		return nil, "", err
	}
	return buf.Bytes(), w.FormDataContentType(), nil
}

// query 执行一条语句，返回响应体。只读账号（readonly=1）不允许改设置：遇到「Cannot modify … setting in readonly
// mode」就去掉设置重试一次，并按数据源记住这个结论。
func (a *Adapter) query(ctx context.Context, req *biz.Request, sql string, b *binder) ([]byte, error) {
	body, contentType, err := encodeForm(sql, b)
	if err != nil {
		return nil, err
	}
	key := cacheKey(req.Target)
	_, bare := a.noSettings.get(key)
	for {
		status, raw, err := a.c.Do(ctx, req.Target, data.Call{
			Method: http.MethodPost,
			Query:  requestParams(req.Timeout, !bare),
			Header: http.Header{"Content-Type": {contentType}},
			Body:   body,
		})
		if err != nil {
			return nil, err
		}
		if status == http.StatusOK {
			return raw, nil
		}
		if !bare && isSettingsRefused(raw) {
			a.noSettings.put(key, true)
			a.warnBare(ctx, req.Target)
			bare = true
			continue
		}
		return nil, exceptionError(status, raw)
	}
}

// warnBare 只读账号不许改设置、查询退化为不带保护性设置：告警一次让运维知道 max_execution_time / max_result_rows /
// max_memory_usage 这几道保护在这个数据源上不生效（只剩 ClickHouse 用户 profile 里的限制兜底）。每进程每数据源一次，
// 不随 noSettings 的过期重复；查询行为不变。
func (a *Adapter) warnBare(ctx context.Context, t *biz.Target) {
	id := t.ID
	if t.Inline || id == "" {
		id = "inline"
	}
	if _, seen := a.warned.LoadOrStore(id, struct{}{}); seen {
		return
	}
	a.c.Logger().WarnContext(ctx, "clickhouse account refuses query settings in readonly mode; queries on this datasource run without max_execution_time, max_result_rows and max_memory_usage guards",
		"datasource", t.ID, "name", t.Name)
}

// table 取数据源的表结构（带缓存）。
func (a *Adapter) table(ctx context.Context, req *biz.Request) (*table, error) {
	key := cacheKey(req.Target)
	if t, ok := a.tables.get(key); ok {
		return t, nil
	}
	t, _, err := a.loadTable(ctx, req)
	if err != nil {
		return nil, err
	}
	a.tables.put(key, t)
	return t, nil
}

// loadTable 查 system.columns 并算出表结构；unresolved 见 buildTable。
func (a *Adapter) loadTable(ctx context.Context, req *biz.Request) (*table, []string, error) {
	spec := req.Target.Spec.ClickHouse
	if spec == nil || !validName(spec.Database) || !validName(spec.Table) {
		// 交给 buildTable 报具体原因；名字不合法时不必发查询。
		return buildTable(spec, req.Target.Spec.Mapping, nil)
	}
	b := &binder{}
	raw, err := a.query(ctx, req, columnsSQL(b, spec.Database, spec.Table), b)
	if err != nil {
		return nil, nil, err
	}
	infos, err := decodeColumns(raw)
	if err != nil {
		return nil, nil, err
	}
	return buildTable(spec, req.Target.Spec.Mapping, infos)
}
