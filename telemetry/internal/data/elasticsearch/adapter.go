// Package elasticsearch 是 Elasticsearch / OpenSearch 的日志适配器（biz.LogAdapter）。只用两者共同支持的 HTTP 接口
// （_search、_field_caps），请求形态不随 spec.es.flavor 变化。
//
// 文件按职责拆分：query.go 把检索条件与数据范围翻译成 bool 查询；caps.go 用 _field_caps 判定字段类型
// （精确匹配该落在字段本身还是 .keyword 子字段）；cursor.go 翻页游标与上下文定位键；result.go 解析命中并扁平化；
// histogram.go / fields.go / context.go 各对应一个操作。
//
// 几个贯穿全包的决定：
//   - 数据范围永远在最外层 bool.filter 里（时间范围之后的第二项），用户输入（原生 query_string、关键字、过滤条件）
//     只进 bool.must / 其后的 filter / must_not，且全部以 JSON 值传递，没有任何字符串拼接出来的查询结构。
//   - 排序与翻页：ES 8 默认禁止对 _id 排序，_shard_doc 需要 PIT（OpenSearch 1.x 没有，PIT 标识也放不进 4KB 的游标），
//     所以排序键用 [时间, _index, _seq_no]——三者都有 doc values、各版本都能排。它只在「同一索引的不同分片上、
//     时间与 _seq_no 都相同」时才会并列，并列的行数不超过该索引的主分片数；游标里记下页尾并列的那几行的 _id，
//     下一页用「从这个排序键起（含）+ 排除已给出的 _id」续上，做到不重不漏。
package elasticsearch

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

// Adapter Elasticsearch / OpenSearch 日志适配器。
type Adapter struct {
	client *data.Client
	caps   *capsCache
}

var _ biz.LogAdapter = (*Adapter)(nil)

// New new an Adapter。
func New(client *data.Client) *Adapter {
	return &Adapter{client: client, caps: newCapsCache()}
}

// lenientIndices 检索类请求的索引选项：索引模式暂时匹配不到索引（还没有日志、当天索引未建）时返回空结果而不是 404。
var lenientIndices = url.Values{"ignore_unavailable": {"true"}, "allow_no_indices": {"true"}}

// plan 一次操作的公共准备结果。
type plan struct {
	index     string
	timeField string
	// nanos 时间字段（在某些索引里）是 date_nanos：排序值统一成纳秒。
	nanos bool
	b     builder
}

// plan 校验数据源配置、取回本次要用到的字段的类型。fields 是除时间字段与范围字段之外还要判定类型的后端字段名。
func (a *Adapter) plan(ctx context.Context, req *biz.Request, fields ...string) (*plan, error) {
	t := req.Target
	index, err := indexOf(t)
	if err != nil {
		return nil, err
	}
	m := t.Spec.Mapping
	if !tc.ValidFieldName(m.Time) {
		return nil, tc.Errorf(tc.ReasonQueryInvalid, "datasource has no usable time field mapping")
	}
	names := append([]string{m.Time}, fields...)
	for _, f := range req.Scope.Fields() {
		names = append(names, m.Field(f))
	}
	caps, err := a.caps.lookup(ctx, a, t, index, names)
	if err != nil {
		return nil, err
	}
	nanos, err := timeFieldKind(m.Time, caps)
	if err != nil {
		return nil, err
	}
	return &plan{index: index, timeField: m.Time, nanos: nanos, b: builder{m: m, caps: caps}}, nil
}

// timeFieldKind 时间字段必须是 date / date_nanos（还没有任何索引映射它时放行：查询会返回空）。
func timeFieldKind(field string, caps capsView) (nanos bool, err error) {
	for typ := range caps[field].types {
		switch typ {
		case "date":
		case "date_nanos":
			nanos = true
		default:
			return false, tc.Errorf(tc.ReasonQueryInvalid, "time field %q is mapped as %s; it must be a date or date_nanos field", field, typ)
		}
	}
	return nanos, nil
}

// indexOf 取索引模式并校验：它要拼进请求路径，只接受索引名 / 通配 / 逗号分隔 / 跨集群前缀会用到的字符，
// 且每一段不得以 _ 开头（那是 ES 的接口名，如 _all、_search）。
func indexOf(t *biz.Target) (string, error) {
	if t.Spec.ES == nil || t.Spec.ES.Index == "" {
		return "", tc.Errorf(tc.ReasonQueryInvalid, "datasource has no index pattern")
	}
	index := t.Spec.ES.Index
	if len(index) > 1024 {
		return "", tc.Errorf(tc.ReasonQueryInvalid, "datasource index pattern is too long")
	}
	for part := range strings.SplitSeq(index, ",") {
		if !validIndexPart(part) {
			return "", tc.Errorf(tc.ReasonQueryInvalid, "datasource index pattern is not valid")
		}
	}
	return index, nil
}

func validIndexPart(s string) bool {
	if s == "" || s[0] == '_' || strings.Trim(s, ".") == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '_', c == '-', c == '.', c == '*', c == ':', c == '@', c == '+':
		default:
			return false
		}
	}
	return true
}

// esTimeout 传给 ES 的 timeout：比本次调用的截止时间略短，让 ES 先于我们的 ctx 收尾并如实报告 timed_out。
func esTimeout(d time.Duration) string {
	ms := max(d-500*time.Millisecond, d/2).Milliseconds()
	return fmt.Sprintf("%dms", max(ms, 1))
}

// do 发一次请求并把 2xx 的响应体解码进 out（数字保留为 json.Number：排序值与纳秒时间戳超出 float64 的精度）。
func (a *Adapter) do(ctx context.Context, t *biz.Target, call data.Call, out any) error {
	status, raw, err := a.client.Do(ctx, t, call)
	if err != nil {
		return err
	}
	if status < 200 || status > 299 {
		return statusError(status, raw)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(out); err != nil {
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "datasource returned a response that cannot be parsed")
	}
	return nil
}

// search 发一次 _search，并把「部分成功」当作失败：超时或有分片失败时 ES 仍返回 200 与不完整的结果，
// 照单全收会让翻页漏行、聚合少算而用户无从得知。分片失败的归类见 shardFailure。
func (a *Adapter) search(ctx context.Context, req *biz.Request, index string, body obj) (*searchResponse, error) {
	body["timeout"] = esTimeout(req.Timeout)
	var resp searchResponse
	call := data.Call{Method: http.MethodPost, Path: "/" + index + "/_search", Query: lenientIndices, JSON: body}
	if err := a.do(ctx, req.Target, call, &resp); err != nil {
		return nil, err
	}
	if resp.TimedOut {
		return nil, tc.SlowQueryf("datasource did not finish the query in time; narrow the time range or add filters")
	}
	if resp.Shards.Failed > 0 {
		return nil, shardFailure(&resp)
	}
	return &resp, nil
}

// invalidShardTypes 分片失败里「查询本身写得不对」的异常类型：解析错误、非法参数、字段类型不支持这种操作
// （regexp 落在 text 字段上、query_string 的语法错误都包在 query_shard_exception 里）。
var invalidShardTypes = map[string]bool{
	"query_shard_exception":      true,
	"query_parsing_exception":    true,
	"search_parse_exception":     true,
	"parse_exception":            true,
	"x_content_parse_exception":  true,
	"illegal_argument_exception": true,
	"number_format_exception":    true,
	"too_many_clauses":           true,
}

// shardFailure 分片失败 → 契约错误。只有「全部分片都失败、且失败原因都是查询不合法」才是用户的问题
// （400 TELEMETRY_QUERY_INVALID，用户改查询就能好）；部分分片失败、分片不可用、节点断开、断路器拦截这类集群自己的
// 问题按后端异常（502 TELEMETRY_DATASOURCE_UNREACHABLE；后端还在应答，不计入熔断），免得把临时故障报成「查询写错了」。
// 两种都带 ES 给的原因摘要（ES 按原因归并失败，failures 里每种原因一条）。
func shardFailure(resp *searchResponse) error {
	s := &resp.Shards
	reason := ""
	if len(s.Failures) > 0 {
		reason = s.Failures[0].Reason.Reason
	}
	invalid := s.Failed >= s.Total && len(s.Failures) > 0
	for _, f := range s.Failures {
		if !invalidShardTypes[f.Reason.Type] {
			invalid = false
			break
		}
	}
	if invalid {
		return tc.Errorf(tc.ReasonQueryInvalid, "datasource rejected the query on all %d shards: %s", s.Total, clip(reason))
	}
	return tc.Errorf(tc.ReasonDatasourceUnreachable, "%d of %d shards failed the query: %s", s.Failed, s.Total, clip(reason))
}

// statusError 非 2xx → 契约错误。400 取 ES 给的 error.root_cause[0].reason 作说明（用户要靠它改查询；
// 里面是查询文本与索引名，不含凭据与地址）；404 是索引不存在；其余交给 data.StatusError 的既有映射。
func statusError(status int, raw []byte) error {
	switch status {
	case http.StatusBadRequest:
		if reason := errorReason(raw); reason != "" {
			return tc.Errorf(tc.ReasonQueryInvalid, "datasource rejected the query: %s", reason)
		}
	case http.StatusNotFound:
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "index not found (HTTP 404)")
	}
	return data.StatusError(status, raw)
}

// errorReason 从 ES 的错误体里取 error.root_cause[0].reason（没有则取 error.reason），截断成单行摘要。
func errorReason(raw []byte) string {
	var body struct {
		Error struct {
			RootCause []struct {
				Reason string `json:"reason"`
			} `json:"root_cause"`
			Reason string `json:"reason"`
		} `json:"error"`
	}
	// ES 6 以前与部分代理把 error 写成字符串：解不出来就当没有。
	if json.Unmarshal(raw, &body) != nil {
		return ""
	}
	if len(body.Error.RootCause) > 0 && body.Error.RootCause[0].Reason != "" {
		return clip(body.Error.RootCause[0].Reason)
	}
	return clip(body.Error.Reason)
}

// clipBytes 错误摘要的长度上限。
const clipBytes = 300

// clip 压成单行并截到 clipBytes（不切断 UTF-8 字符）。
func clip(s string) string {
	s = strings.ToValidUTF8(strings.Join(strings.Fields(s), " "), "")
	if len(s) <= clipBytes {
		return s
	}
	cut := clipBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "…"
}

// Search 日志检索（log.search）。
//
// 游标的给法：整页取满（后面可能还有）且没到 max_rows 时给。实时追踪（q.Tail，恒为升序）按 tc.LogQuery.Tail 的
// 契约：每次都给——有行时是最后一行的位置，没有行时把传入的游标原样还回去，首次调用还没有游标时给「起点」游标
// （cursor.Origin：从时间范围起点取）；不累计 max_rows。
func (a *Adapter) Search(ctx context.Context, req *biz.Request, q *tc.LogQuery) (*tc.SearchLogsResult, error) {
	asc := q.Asc()
	tail := q.Tail && asc
	cur, err := decodeCursor(q.Cursor, asc)
	if err != nil {
		return nil, err
	}
	// MaxRows：一次检索（含翻页）最多取到的行数，由游标里的累计值截止。实时追踪没有「一次检索」的终点，不计。
	done, size := int32(0), q.Limit
	if !tail {
		if cur != nil {
			done = cur.N
		}
		size = min(q.Limit, req.Limits.MaxRows-done)
	}
	if size <= 0 {
		return &tc.SearchLogsResult{}, nil
	}
	p, err := a.plan(ctx, req, p0Fields(req.Target.Spec.Mapping, q)...)
	if err != nil {
		return nil, err
	}
	parts, err := p.b.logQuery(req.Scope, q)
	if err != nil {
		return nil, err
	}
	resp, err := a.search(ctx, req, p.index, p.searchBody(parts, int(size), asc, cur.after()))
	if err != nil {
		return nil, err
	}
	rows, keys, err := p.rows(resp.Hits.Hits)
	if err != nil {
		return nil, err
	}
	res := &tc.SearchLogsResult{Rows: rows}
	total := done + int32(len(rows)) //nolint:gosec // 行数不超过 size（≤ 5000）
	switch {
	case tail && len(rows) > 0:
		res.NextCursor = nextCursor(cur, keys, resp.Hits.Hits, asc, total)
	case tail && q.Cursor != "":
		res.NextCursor = q.Cursor
	case tail:
		res.NextCursor = originCursor()
	case len(rows) == int(size) && total < req.Limits.MaxRows:
		res.NextCursor = nextCursor(cur, keys, resp.Hits.Hits, asc, total)
	}
	return res, nil
}

// p0Fields 检索条件里要判定类型的后端字段：过滤条件的字段与消息字段。不合法 / 未映射的字段在翻译时报错，这里跳过。
func p0Fields(m tc.Mapping, q *tc.LogQuery) []string {
	if q.Native != "" {
		return nil
	}
	fields := []string{m.Message}
	for _, f := range q.Filters {
		if field, _, ok := tc.ResolveField(m, f.Field); ok {
			fields = append(fields, field)
		}
	}
	return fields
}

// Test 连接测试：对索引模式取时间字段的 _field_caps（只读元数据，不扫数据）。传输层失败 = 连不上；
// 401 / 403 = 认证失败；404 = 索引模式匹配不到任何索引。
func (a *Adapter) Test(ctx context.Context, req *biz.Request) error {
	t := req.Target
	index, err := indexOf(t)
	if err != nil {
		return err
	}
	timeField := t.Spec.Mapping.Time
	if !tc.ValidFieldName(timeField) {
		return tc.Errorf(tc.ReasonQueryInvalid, "datasource has no usable time field mapping")
	}
	status, raw, err := a.client.Do(ctx, t, data.Call{
		Path:  "/" + index + "/_field_caps",
		Query: url.Values{"fields": {timeField}, "allow_no_indices": {"false"}},
	})
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "index pattern %q matches no index", index)
	}
	if status < 200 || status > 299 {
		return statusError(status, raw)
	}
	var resp capsResponse
	if json.Unmarshal(raw, &resp) != nil || resp.Fields == nil {
		return tc.Errorf(tc.ReasonDatasourceUnreachable, "the address did not answer like Elasticsearch / OpenSearch")
	}
	_, err = timeFieldKind(timeField, resp.view())
	return err
}
