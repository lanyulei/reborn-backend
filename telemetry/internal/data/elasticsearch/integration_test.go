//go:build integration

package elasticsearch

// 真机集成测试：对一个真实的 Elasticsearch / OpenSearch 贯通适配器的全部方法。
//
//	TELEMETRY_ES_URL=http://127.0.0.1:19200 go test -tags integration -run Integration ./internal/data/elasticsearch/
//
// 测试数据在 tel-logs-app / tel-logs-sys 两个索引里（共 720 条），不存在时自动灌入，跑完保留（联调要用）；
// TELEMETRY_ES_RESEED=1 时删掉重灌。期望值不靠适配器自己的查询翻译：把两个索引的全部文档直接取回来，
// 在内存里按同样的条件筛，再与适配器的结果比对。

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
	"github.com/lanyulei/reborn/backend/telemetry/internal/biz"
	"github.com/lanyulei/reborn/backend/telemetry/internal/data"
)

const (
	itApp     = "tel-logs-app"
	itSys     = "tel-logs-sys"
	itPattern = "tel-logs-*"
	itAppDocs = 480
	itSysDocs = 240
)

// itMapping 测试数据的字段映射。
var itMapping = tc.Mapping{
	Time: "@timestamp", Level: "level", Message: "message", Service: "service",
	Cluster: "cluster", Namespace: "namespace", Pod: "pod", Host: "host", TraceID: "trace_id",
}

type itEnv struct {
	t   *testing.T
	url string
	a   *Adapter
	// docs 直接从 ES 取回的全部文档（期望值的来源）；fromMs / toMs 覆盖全部文档的时间范围。
	docs         []itDoc
	fromMs, toMs int64
}

type itDoc struct {
	id  string
	src map[string]any
	ms  int64
}

func (d itDoc) str(field string) string {
	s, _ := d.src[field].(string)
	return s
}

// std 文档的标准字段值（与适配器无关的另一份实现：测试数据的这些字段都是顶层字符串）。
func (d itDoc) std() map[string]string {
	out := map[string]string{}
	for _, k := range []string{tc.StdCluster, tc.StdNamespace, tc.StdPod, tc.StdHost, tc.StdService, tc.StdLevel} {
		if v := d.str(itMapping.Field(k)); v != "" {
			out[k] = v
		}
	}
	return out
}

// raw 直接对 ES 发请求（不经适配器与出站工具）。
func (e *itEnv) raw(method, path string, body []byte) (int, []byte) {
	e.t.Helper()
	req, err := http.NewRequest(method, e.url+path, bytes.NewReader(body))
	if err != nil {
		e.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatalf("elasticsearch is not reachable at %s: %v", e.url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

func (e *itEnv) mustRaw(method, path string, body string) []byte {
	e.t.Helper()
	status, out := e.raw(method, path, []byte(body))
	if status < 200 || status > 299 {
		e.t.Fatalf("%s %s = %d: %.500s", method, path, status, out)
	}
	return out
}

// seed 灌入测试数据。两个索引故意做得不一样，把适配器要处理的差异都摆出来：
//   - tel-logs-app：2 个分片（同一毫秒的文档会落在不同分片上、_seq_no 相同，排序键并列），字段显式映射成 keyword，
//     时间是 date（毫秒）；容器日志，带 cluster / namespace / pod / host / service / level / trace_id。
//   - tel-logs-sys：1 个分片，除时间（date_nanos，带纳秒）与 level（keyword）外全靠动态映射（字符串是
//     text + .keyword）；主机日志，没有 pod / namespace。于是 cluster / host / service 在两个索引里类型不一致。
func (e *itEnv) seed() {
	e.t.Helper()
	e.raw(http.MethodDelete, "/"+itApp+","+itSys+"?ignore_unavailable=true", nil)
	e.mustRaw(http.MethodPut, "/"+itApp, `{"settings":{"number_of_shards":2,"number_of_replicas":0},"mappings":{"properties":{
		"@timestamp":{"type":"date"},"cluster":{"type":"keyword"},"namespace":{"type":"keyword"},"pod":{"type":"keyword"},
		"host":{"type":"keyword"},"service":{"type":"keyword"},"level":{"type":"keyword"},"trace_id":{"type":"keyword"},
		"message":{"type":"text"},"status":{"type":"long"},
		"kubernetes":{"properties":{"labels":{"properties":{"app":{"type":"keyword"}}}}}}}}`)
	e.mustRaw(http.MethodPut, "/"+itSys, `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{
		"@timestamp":{"type":"date_nanos"},"level":{"type":"keyword"}}}}`)

	base := time.Now().Add(-2 * time.Hour).Truncate(time.Minute).UTC()
	clusters := []string{"prod", "staging", "dev"}
	namespaces := []string{"pay", "order", "kube-system", "default"}
	services := []string{"api", "worker", "gateway"}
	var bulk bytes.Buffer
	add := func(index string, doc map[string]any) {
		line, _ := json.Marshal(doc)
		fmt.Fprintf(&bulk, "{\"index\":{\"_index\":%q}}\n%s\n", index, line)
	}
	for i := range itAppDocs {
		ns, svc := namespaces[i%4], services[i%3]
		level, msg, status := "info", fmt.Sprintf("request %d handled in %dms", i, 10+i%90), 200
		switch i % 10 {
		case 9:
			level, msg, status = "error", fmt.Sprintf("connection timeout to db-%d after 3 retries", i%4), 500
		case 4:
			level, msg = "warn", fmt.Sprintf("slow request %d took %dms", i, 900+i)
		}
		doc := map[string]any{
			// 每 8 条同一毫秒，每分钟一组：一小时的数据。
			"@timestamp": base.Add(time.Duration(i/8) * time.Minute).Format("2006-01-02T15:04:05.000Z"),
			"cluster":    clusters[i%3], "namespace": ns, "pod": fmt.Sprintf("%s-%s-%d", ns, svc, i%2),
			"host": fmt.Sprintf("node-%d", i%6), "service": svc, "level": level, "message": msg, "status": status,
			"kubernetes": map[string]any{"labels": map[string]any{"app": svc}},
			"tags":       []string{"k8s", svc},
		}
		if i%2 == 1 {
			doc["trace_id"] = fmt.Sprintf("%032x", i+1)
		}
		add(itApp, doc)
	}
	for i := range itSysDocs {
		level := "info"
		if i%6 == 5 {
			level = "error"
		}
		// 每 5 条有一条的集群名是两个词：text 字段分词后含有词元 prod，不精确的匹配会把它当成 prod 放进来。
		cluster := clusters[i%3]
		if i%5 == 0 {
			cluster = "prod east"
		}
		add(itSys, map[string]any{
			// 每 4 条同一分钟，纳秒各不相同。
			"@timestamp": base.Add(time.Duration(i/4)*time.Minute + time.Duration(i*1001)*time.Nanosecond + 500*time.Millisecond).Format("2006-01-02T15:04:05.000000000Z"),
			"cluster":    cluster, "host": fmt.Sprintf("vm-%d", i%4), "service": "systemd", "level": level,
			"message": fmt.Sprintf("kernel: device eth%d link state change %d", i%2, i),
		})
	}
	out := e.mustRaw(http.MethodPost, "/_bulk?refresh=true", bulk.String())
	var res struct {
		Errors bool `json:"errors"`
	}
	if json.Unmarshal(out, &res) != nil || res.Errors {
		e.t.Fatalf("bulk indexing reported errors: %.500s", out)
	}
}

func newITEnv(t *testing.T) *itEnv {
	t.Helper()
	url := os.Getenv("TELEMETRY_ES_URL")
	if url == "" {
		t.Skip("TELEMETRY_ES_URL is not set")
	}
	e := &itEnv{t: t, url: strings.TrimRight(url, "/"), a: New(data.NewClient(netguard.Policy{}, nil))}
	count := func() int64 {
		status, out := e.raw(http.MethodGet, "/"+itApp+","+itSys+"/_count", nil)
		var res struct {
			Count int64 `json:"count"`
		}
		if status != http.StatusOK || json.Unmarshal(out, &res) != nil {
			return -1
		}
		return res.Count
	}
	if os.Getenv("TELEMETRY_ES_RESEED") != "" || count() != itAppDocs+itSysDocs {
		e.seed()
	}
	// 取回全部文档作为期望值的来源。sort 里的时间用 date_nanos 统一成纳秒。
	out := e.mustRaw(http.MethodPost, "/"+itPattern+"/_search", `{"size":5000,"sort":[{"@timestamp":{"order":"asc","numeric_type":"date_nanos"}}]}`)
	var res struct {
		Hits struct {
			Hits []struct {
				Index  string         `json:"_index"`
				ID     string         `json:"_id"`
				Source map[string]any `json:"_source"`
				Sort   []json.Number  `json:"sort"`
			} `json:"hits"`
		} `json:"hits"`
	}
	if err := json.Unmarshal(out, &res); err != nil {
		t.Fatal(err)
	}
	for _, h := range res.Hits.Hits {
		ns, _ := h.Sort[0].Int64()
		e.docs = append(e.docs, itDoc{id: h.Index + "/" + h.ID, src: h.Source, ms: ns / 1e6})
	}
	if len(e.docs) != itAppDocs+itSysDocs {
		t.Fatalf("expected %d seeded docs, found %d", itAppDocs+itSysDocs, len(e.docs))
	}
	e.fromMs, e.toMs = e.docs[0].ms, e.docs[len(e.docs)-1].ms+1
	return e
}

func (e *itEnv) req(scope tc.Scope) *biz.Request {
	return &biz.Request{
		Target: &biz.Target{
			ID: "it-es", Version: 1, Kind: tc.KindElasticsearch, Signal: tc.SignalLog, Enabled: true,
			Spec: tc.DatasourceSpec{
				Connection: tc.Connection{URL: e.url, AuthType: tc.AuthNone},
				Mapping:    itMapping,
				ES:         &tc.ESSpec{Index: itPattern},
			},
		},
		Scope: scope, Limits: tc.Limits{}.WithDefaults(), Timeout: 15 * time.Second,
	}
}

func (e *itEnv) query() tc.LogQuery { return tc.LogQuery{FromMs: e.fromMs, ToMs: e.toMs, Limit: 100} }

// expect 内存里筛出的期望文档：在范围内且满足 keep。
func (e *itEnv) expect(scope tc.Scope, keep func(itDoc) bool) map[string]itDoc {
	out := map[string]itDoc{}
	for _, d := range e.docs {
		if scope.Allows(d.std()) && (keep == nil || keep(d)) {
			out[d.id] = d
		}
	}
	return out
}

// collect 翻页到底，断言不重复、顺序正确，返回全部行。
func (e *itEnv) collect(req *biz.Request, q tc.LogQuery) []tc.LogRow {
	e.t.Helper()
	var rows []tc.LogRow
	seen := map[string]bool{}
	for page := 0; ; page++ {
		if page > 2000 {
			e.t.Fatal("pagination does not terminate")
		}
		res, err := e.a.Search(context.Background(), req, &q)
		if err != nil {
			e.t.Fatalf("search page %d: %v", page, err)
		}
		if len(res.Rows) > int(q.Limit) {
			e.t.Fatalf("page %d has %d rows, limit %d", page, len(res.Rows), q.Limit)
		}
		for _, r := range res.Rows {
			if seen[r.ID] {
				e.t.Fatalf("row %s returned twice (page %d)", r.ID, page)
			}
			seen[r.ID] = true
			rows = append(rows, r)
		}
		if res.NextCursor == "" {
			break
		}
		q.Cursor = res.NextCursor
	}
	for i := 1; i < len(rows); i++ {
		prev, _ := strconv.ParseInt(rows[i-1].TsNs, 10, 64)
		cur, _ := strconv.ParseInt(rows[i].TsNs, 10, 64)
		if q.Asc() && cur < prev || !q.Asc() && cur > prev {
			e.t.Fatalf("rows out of order at %d: %d then %d", i, prev, cur)
		}
	}
	return rows
}

// same 断言适配器给出的行与期望的文档集合完全一致（不多不少），且每一行的标准字段都满足范围。
func (e *itEnv) same(name string, scope tc.Scope, rows []tc.LogRow, want map[string]itDoc) {
	e.t.Helper()
	if len(rows) != len(want) {
		e.t.Errorf("%s: got %d rows, want %d", name, len(rows), len(want))
	}
	for _, r := range rows {
		if _, ok := want[r.ID]; !ok {
			e.t.Errorf("%s: unexpected row %s std=%v", name, r.ID, r.Std)
		}
		if !scope.Allows(r.Std) {
			e.t.Errorf("%s: row %s is outside the scope (std=%v)", name, r.ID, r.Std)
		}
	}
}

var itScopes = []struct {
	name  string
	scope tc.Scope
}{
	{"unrestricted", tc.Unrestricted()},
	// 单 Grant：cluster 在 app 索引是 keyword、在 sys 索引是 text + .keyword（类型不一致的落点）。
	{"single grant", tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{
		{Field: tc.StdCluster, Values: []string{"prod"}}, {Field: tc.StdNamespace, Values: []string{"pay", "order"}},
	}}}}},
	// 只按集群：sys 索引里有集群名是 "prod east" 的行（text 字段分词后含词元 prod），它们不在范围内。
	{"cluster only", tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdCluster, Values: []string{"prod"}}}}}}},
	// 多 Grant：一个按集群 + 命名空间（只有容器日志），一个按主机（只有主机日志），一个按集群（两边都有）。
	{"multi grant", tc.Scope{Grants: []tc.Grant{
		{Conds: []tc.Cond{{Field: tc.StdCluster, Values: []string{"staging"}}, {Field: tc.StdNamespace, Values: []string{"kube-system"}}}},
		{Conds: []tc.Cond{{Field: tc.StdHost, Values: []string{"vm-1", "vm-3"}}}},
		{Conds: []tc.Cond{{Field: tc.StdCluster, Values: []string{"dev"}}, {Field: tc.StdService, Values: []string{"gateway", "systemd"}}}},
	}}},
}

func TestIntegration(t *testing.T) {
	e := newITEnv(t)
	ctx := context.Background()

	t.Run("test", func(t *testing.T) {
		if err := e.a.Test(ctx, e.req(tc.Unrestricted())); err != nil {
			t.Fatalf("Test = %v", err)
		}
		// 索引不存在。
		req := e.req(tc.Unrestricted())
		req.Target.Spec.ES = &tc.ESSpec{Index: "tel-none-*"}
		if err := e.a.Test(ctx, req); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || !strings.Contains(err.Error(), "matches no index") {
			t.Errorf("missing index = %v", err)
		}
		// 连不上。
		req = e.req(tc.Unrestricted())
		req.Target.Spec.Connection.URL = "http://127.0.0.1:1"
		if err := e.a.Test(ctx, req); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || !strings.Contains(err.Error(), "cannot reach") {
			t.Errorf("unreachable = %v", err)
		}
		// 认证失败（测试用的 ES 没开安全，用一个只会回 401 的假后端）；错误里不带凭据。
		deny := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
		defer deny.Close()
		req = e.req(tc.Unrestricted())
		req.Target.Spec.Connection = tc.Connection{URL: deny.URL, AuthType: tc.AuthBasic, Username: "reader"}
		req.Target.Secret = "s3cr3t-pass"
		err := e.a.Test(ctx, req)
		if tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || !strings.Contains(err.Error(), "credentials") || strings.Contains(err.Error(), "s3cr3t") {
			t.Errorf("auth failure = %v", err)
		}
		// 时间字段不是日期类型。
		req = e.req(tc.Unrestricted())
		req.Target.Spec.Mapping.Time = "status"
		if err := e.a.Test(ctx, req); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("non-date time field = %v", err)
		}
	})

	// 翻页到底：不重（collect 里断言）不漏（与期望集合一致）。页大小故意取得与「每 8 条同一毫秒」不整除，
	// 让页边界落在排序键并列的行中间。
	t.Run("pagination", func(t *testing.T) {
		for _, c := range []struct {
			dir   string
			limit int32
		}{{tc.DirectionDesc, 7}, {tc.DirectionAsc, 13}, {tc.DirectionDesc, 1}, {tc.DirectionAsc, 500}} {
			q := e.query()
			q.Direction, q.Limit = c.dir, c.limit
			rows := e.collect(e.req(tc.Unrestricted()), q)
			e.same(fmt.Sprintf("%s/%d", c.dir, c.limit), tc.Unrestricted(), rows, e.expect(tc.Unrestricted(), nil))
		}
		// max_rows：累计到上限就不再给游标。
		req := e.req(tc.Unrestricted())
		req.Limits.MaxRows = 20
		q := e.query()
		q.Limit = 7
		if rows := e.collect(req, q); len(rows) != 20 {
			t.Errorf("max_rows=20 returned %d rows", len(rows))
		}
		// 畸形游标。
		q.Cursor = "bm90LWEtY3Vyc29y"
		if _, err := e.a.Search(ctx, e.req(tc.Unrestricted()), &q); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("malformed cursor = %v", err)
		}
	})

	t.Run("rows", func(t *testing.T) {
		q := e.query()
		q.Filters = []tc.Filter{{Field: "trace_id", Op: tc.OpExists}, {Field: "level", Op: tc.OpEq, Values: []string{"error"}}}
		res, err := e.a.Search(ctx, e.req(tc.Unrestricted()), &q)
		if err != nil || len(res.Rows) == 0 {
			t.Fatalf("search = %v, %v", res, err)
		}
		r := res.Rows[0]
		ms, _ := strconv.ParseInt(r.TsNs, 10, 64)
		if !strings.HasPrefix(r.ID, itApp+"/") || r.Level != "error" || !strings.Contains(r.Message, "connection timeout") ||
			ms/1e6 < e.fromMs || ms/1e6 >= e.toMs || r.ContextKey == "" {
			t.Errorf("row = %+v", r)
		}
		for _, k := range []string{tc.StdLevel, tc.StdService, tc.StdCluster, tc.StdNamespace, tc.StdPod, tc.StdHost, tc.StdTraceID} {
			if r.Std[k] == "" {
				t.Errorf("std[%s] is empty: %v", k, r.Std)
			}
		}
		if r.Fields["kubernetes.labels.app"] != r.Std[tc.StdService] || r.Fields["status"] != "500" || !strings.HasPrefix(r.Fields["tags"], `["k8s",`) {
			t.Errorf("fields = %v", r.Fields)
		}
		if _, ok := r.Fields["message"]; ok {
			t.Error("message must not be duplicated in fields")
		}
		// date_nanos：时间戳保留纳秒。
		q = e.query()
		q.Filters = []tc.Filter{{Field: "service", Op: tc.OpEq, Values: []string{"systemd"}}}
		q.Limit = 5
		res, err = e.a.Search(ctx, e.req(tc.Unrestricted()), &q)
		if err != nil || len(res.Rows) != 5 {
			t.Fatalf("sys search = %v, %v", res, err)
		}
		for _, r := range res.Rows {
			if ns, _ := strconv.ParseInt(r.TsNs, 10, 64); ns%1e6 == 0 || !strings.HasPrefix(r.ID, itSys+"/") {
				t.Errorf("sys row lost nanosecond precision or has a wrong id: %s %s", r.ID, r.TsNs)
			}
		}
	})

	isError := func(d itDoc) bool { return d.str("level") == "error" }
	// 三种范围 × 构造器 / 原生：返回的行全部在范围内，且与「直接取回全部文档再在内存里筛」的结果一致。
	t.Run("scope", func(t *testing.T) {
		for _, sc := range itScopes {
			req := e.req(sc.scope)
			q := e.query()
			q.Limit = 37
			e.same(sc.name+"/all", sc.scope, e.collect(req, q), e.expect(sc.scope, nil))

			q.Filters = []tc.Filter{{Field: tc.StdLevel, Op: tc.OpEq, Values: []string{"error"}}}
			e.same(sc.name+"/builder", sc.scope, e.collect(req, q), e.expect(sc.scope, isError))

			q.Filters, q.Native = nil, "level:error"
			e.same(sc.name+"/native", sc.scope, e.collect(req, q), e.expect(sc.scope, isError))

			if len(e.expect(sc.scope, isError)) == 0 || len(e.expect(sc.scope, nil)) == len(e.docs) != sc.scope.Unrestricted {
				t.Errorf("%s: test data does not exercise this scope", sc.name)
			}
		}
	})

	// 构造器的各种条件，在受限范围下与内存里的同义筛选一致。
	t.Run("filters", func(t *testing.T) {
		sc := itScopes[3].scope
		cases := []struct {
			name    string
			filters []tc.Filter
			keyword string
			keep    func(itDoc) bool
		}{
			{
				"in on mixed mapping",
				[]tc.Filter{{Field: "cluster", Op: tc.OpIn, Values: []string{"dev", "staging"}}},
				"", func(d itDoc) bool { return d.str("cluster") == "dev" || d.str("cluster") == "staging" },
			},
			{
				"ne",
				[]tc.Filter{{Field: "service", Op: tc.OpNe, Values: []string{"systemd"}}},
				"", func(d itDoc) bool { return d.str("service") != "systemd" },
			},
			{
				"contains on keyword",
				[]tc.Filter{{Field: "pod", Op: tc.OpContains, Values: []string{"system-gate"}}},
				"", func(d itDoc) bool { return strings.Contains(d.str("pod"), "system-gate") },
			},
			{
				"contains is literal",
				[]tc.Filter{{Field: "pod", Op: tc.OpContains, Values: []string{"*"}}},
				"", func(itDoc) bool { return false },
			},
			{
				"regex on text+keyword",
				[]tc.Filter{{Field: "host", Op: tc.OpRegex, Values: []string{"vm-[13]"}}},
				"", func(d itDoc) bool { return d.str("host") == "vm-1" || d.str("host") == "vm-3" },
			},
			{
				"not_exists",
				[]tc.Filter{{Field: "pod", Op: tc.OpNotExists}},
				"", func(d itDoc) bool { return d.str("pod") == "" },
			},
			{
				"raw nested field",
				[]tc.Filter{{Field: "kubernetes.labels.app", Op: tc.OpEq, Values: []string{"gateway"}}},
				"", func(d itDoc) bool { return d.str("service") == "gateway" },
			},
			{"keyword phrase", nil, "connection timeout", func(d itDoc) bool { return strings.Contains(d.str("message"), "connection timeout") }},
			{
				"message contains",
				[]tc.Filter{{Field: tc.StdMessage, Op: tc.OpContains, Values: []string{"link state change"}}},
				"", func(d itDoc) bool { return strings.Contains(d.str("message"), "link state change") },
			},
		}
		for _, c := range cases {
			q := e.query()
			q.Filters, q.Keyword = c.filters, c.keyword
			e.same(c.name, sc, e.collect(e.req(sc), q), e.expect(sc, c.keep))
		}
	})

	// 尝试绕过：原生查询里写什么都拿不到范围外的行。
	t.Run("bypass", func(t *testing.T) {
		sc := itScopes[1].scope
		for _, c := range []struct {
			native string
			keep   func(itDoc) bool
		}{
			{"*", nil},
			{"*:*", nil},
			{"_exists_:cluster", nil},
			{"cluster:staging OR cluster:dev OR namespace:kube-system", func(itDoc) bool { return false }},
			{"NOT cluster:prod", func(itDoc) bool { return false }},
			{"level:error OR (cluster:* AND namespace:*)", nil},
			{"_index:tel-logs-sys OR _index:*", nil},
		} {
			q := e.query()
			q.Native = c.native
			e.same("native "+c.native, sc, e.collect(e.req(sc), q), e.expect(sc, c.keep))
		}
		// 语法错误：400，说明取自 ES 的 root_cause，范围之外的东西一行也不返回。
		for _, native := range []string{") OR (cluster:*", "(((", `message:"unterminated`} {
			q := e.query()
			q.Native = native
			res, err := e.a.Search(ctx, e.req(sc), &q)
			if tc.ReasonOf(err) != tc.ReasonQueryInvalid || res != nil || !strings.Contains(err.Error(), "Failed to parse query") {
				t.Errorf("native %q = %v, %v", native, res, err)
			}
		}
		// 范围字段没有映射：该 Grant 匹配不到任何行。
		req := e.req(sc)
		req.Target.ID, req.Target.Spec.Mapping.Namespace = "it-es-nons", ""
		if rows := e.collect(req, e.query()); len(rows) != 0 {
			t.Errorf("unmapped scope field returned %d rows", len(rows))
		}
		// 范围字段只有 text、没有 .keyword：拒绝执行。
		req = e.req(sc)
		req.Target.ID, req.Target.Spec.Mapping.Cluster, req.Target.Spec.ES = "it-es-text", "message", &tc.ESSpec{Index: itApp}
		q := e.query()
		if _, err := e.a.Search(ctx, req, &q); tc.ReasonOf(err) != tc.ReasonUnsupported {
			t.Errorf("text-only scope field = %v", err)
		}
	})

	t.Run("histogram", func(t *testing.T) {
		for _, sc := range itScopes {
			for _, native := range []string{"", "level:error OR level:warn"} {
				q := e.query()
				q.Native = native
				var keep func(itDoc) bool
				if native != "" {
					keep = func(d itDoc) bool { return d.str("level") != "info" }
				}
				want := e.expect(sc.scope, keep)
				res, err := e.a.Histogram(ctx, e.req(sc.scope), &q)
				if err != nil {
					t.Fatalf("%s: %v", sc.name, err)
				}
				if res.IntervalMs != tc.HistogramInterval(q.FromMs, q.ToMs) || len(res.Buckets) == 0 || len(res.Buckets) > tc.HistogramBuckets+2 {
					t.Errorf("%s: interval %d, %d buckets", sc.name, res.IntervalMs, len(res.Buckets))
				}
				var total int64
				levels := map[string]int64{}
				for i, b := range res.Buckets {
					if i > 0 && b.TsMs != res.Buckets[i-1].TsMs+res.IntervalMs {
						t.Errorf("%s: buckets are not contiguous at %d", sc.name, i)
					}
					total += b.Total
					for lv, n := range b.ByLevel {
						levels[lv] += n
					}
				}
				wantLevels := map[string]int64{}
				for _, d := range want {
					wantLevels[d.str("level")]++
				}
				if total != int64(len(want)) || fmt.Sprint(levels) != fmt.Sprint(wantLevels) {
					t.Errorf("%s native=%q: total %d levels %v, want %d %v", sc.name, native, total, levels, len(want), wantLevels)
				}
			}
		}
	})

	t.Run("fields", func(t *testing.T) {
		res, err := e.a.Fields(ctx, e.req(tc.Unrestricted()), &tc.LogFieldsQuery{FromMs: e.fromMs, ToMs: e.toMs})
		if err != nil {
			t.Fatal(err)
		}
		got := map[string]tc.FieldInfo{}
		for _, f := range res.Fields {
			got[f.Name] = f
		}
		for name, want := range map[string]tc.FieldInfo{
			"@timestamp":            {Type: "date,date_nanos", Std: tc.StdTime},
			"cluster":               {Type: "keyword,text", Std: tc.StdCluster},
			"namespace":             {Type: "keyword", Std: tc.StdNamespace},
			"message":               {Type: "text", Std: tc.StdMessage},
			"status":                {Type: "long"},
			"kubernetes.labels.app": {Type: "keyword"},
		} {
			if f := got[name]; f.Type != want.Type || f.Std != want.Std {
				t.Errorf("field %s = %+v, want %+v", name, f, want)
			}
		}
		for _, name := range []string{"_id", "_index", "_source", "cluster.keyword", "message.keyword", "kubernetes", "kubernetes.labels"} {
			if _, ok := got[name]; ok {
				t.Errorf("field %s should not be listed", name)
			}
		}
	})

	t.Run("field values", func(t *testing.T) {
		for _, sc := range itScopes {
			for _, field := range []string{tc.StdNamespace, tc.StdLevel, "kubernetes.labels.app"} {
				q := &tc.LogFieldValuesQuery{LogQuery: e.query(), Field: field}
				q.Filters = []tc.Filter{{Field: tc.StdLevel, Op: tc.OpNe, Values: []string{"warn"}}}
				res, err := e.a.FieldValues(ctx, e.req(sc.scope), q)
				if err != nil {
					t.Fatalf("%s %s: %v", sc.name, field, err)
				}
				want := map[string]int64{}
				for _, d := range e.expect(sc.scope, func(d itDoc) bool { return d.str("level") != "warn" }) {
					v := d.str(field)
					if field == "kubernetes.labels.app" && d.src["kubernetes"] != nil {
						v = d.str("service")
					}
					if v != "" {
						want[v]++
					}
				}
				got := map[string]int64{}
				for i, v := range res.Values {
					got[v.Value] = v.Count
					if i > 0 && v.Count > res.Values[i-1].Count {
						t.Errorf("%s %s: values are not sorted by count", sc.name, field)
					}
				}
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("%s %s: values %v, want %v", sc.name, field, got, want)
				}
			}
		}
		// text + .keyword（动态映射）：只看 sys 索引时 host 走 host.keyword。
		req := e.req(itScopes[3].scope)
		req.Target.ID, req.Target.Spec.ES = "it-es-sys", &tc.ESSpec{Index: itSys}
		res, err := e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: e.query(), Field: tc.StdHost})
		if err != nil {
			t.Fatalf("host values on the sys index: %v", err)
		}
		want, got := map[string]int64{}, map[string]int64{}
		for _, d := range e.expect(itScopes[3].scope, func(d itDoc) bool { return strings.HasPrefix(d.id, itSys+"/") }) {
			want[d.str("host")]++
		}
		for _, v := range res.Values {
			got[v.Value] = v.Count
		}
		if len(want) != 4 || fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("host values on the sys index = %v, want %v", got, want)
		}
		// 类型在各索引里不一致（app 是 keyword，sys 是 text）：不支持，而不是只给一半。
		for _, field := range []string{tc.StdCluster, tc.StdHost} {
			q := &tc.LogFieldValuesQuery{LogQuery: e.query(), Field: field}
			if _, err := e.a.FieldValues(ctx, e.req(tc.Unrestricted()), q); tc.ReasonOf(err) != tc.ReasonUnsupported {
				t.Errorf("values of %s (conflicting types) = %v", field, err)
			}
		}
		// text 字段没有 .keyword（app 索引的 message）：不支持。
		req = e.req(tc.Unrestricted())
		req.Target.ID, req.Target.Spec.ES = "it-es-app", &tc.ESSpec{Index: itApp}
		q := &tc.LogFieldValuesQuery{LogQuery: e.query(), Field: tc.StdMessage}
		if _, err := e.a.FieldValues(ctx, req, q); tc.ReasonOf(err) != tc.ReasonUnsupported {
			t.Errorf("text field values = %v", err)
		}
	})

	t.Run("context", func(t *testing.T) {
		for _, c := range []struct {
			name   string
			filter tc.Filter
			source []string
		}{
			{"pod", tc.Filter{Field: tc.StdPod, Op: tc.OpEq, Values: []string{"pay-api-0"}}, []string{tc.StdPod, tc.StdNamespace, tc.StdCluster}},
			{"host", tc.Filter{Field: tc.StdHost, Op: tc.OpEq, Values: []string{"vm-1"}}, []string{tc.StdHost}},
		} {
			for _, sc := range []tc.Scope{tc.Unrestricted(), {Grants: []tc.Grant{
				{Conds: []tc.Cond{{Field: tc.StdCluster, Values: []string{"prod"}}}},
				{Conds: []tc.Cond{{Field: tc.StdHost, Values: []string{"vm-1"}}}},
			}}} {
				// 取该来源的全部行（升序），拿中间一行当锚点：上下文应当正好是它前后相邻的那几行。
				q := e.query()
				q.Direction, q.Filters, q.Limit = tc.DirectionAsc, []tc.Filter{c.filter}, 500
				all := e.collect(e.req(sc), q)
				mid := len(all) / 2
				var same []tc.LogRow
				for _, r := range all {
					match := true
					for _, k := range c.source {
						match = match && r.Std[k] == all[mid].Std[k]
					}
					if match {
						same = append(same, r)
					}
				}
				at := slices.IndexFunc(same, func(r tc.LogRow) bool { return r.ID == all[mid].ID })
				if at < 4 || at+4 >= len(same) {
					t.Fatalf("%s: not enough rows around the anchor (%d of %d)", c.name, at, len(same))
				}
				anchor := same[at]
				res, err := e.a.Context(ctx, e.req(sc), &tc.LogContextQuery{ContextKey: anchor.ContextKey, TsNs: anchor.TsNs, ID: anchor.ID, Before: 3, After: 4})
				if err != nil {
					t.Fatalf("%s: %v", c.name, err)
				}
				var got, want []string
				for _, r := range res.Rows {
					got = append(got, r.ID)
					if !sc.Allows(r.Std) {
						t.Errorf("%s: context row %s is outside the scope", c.name, r.ID)
					}
				}
				for _, r := range same[at-3 : at+5] {
					want = append(want, r.ID)
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s: context = %v\nwant %v", c.name, got, want)
				}
			}
		}
		// 锚点在范围之外（定位键是别人给的）：上下文里没有范围外的行。
		q := e.query()
		q.Filters, q.Limit = []tc.Filter{{Field: tc.StdCluster, Op: tc.OpEq, Values: []string{"dev"}}, {Field: tc.StdPod, Op: tc.OpExists}}, 1
		res, err := e.a.Search(ctx, e.req(tc.Unrestricted()), &q)
		if err != nil || len(res.Rows) != 1 {
			t.Fatalf("anchor search = %v, %v", res, err)
		}
		anchor := res.Rows[0]
		sc := itScopes[1].scope
		out, err := e.a.Context(ctx, e.req(sc), &tc.LogContextQuery{ContextKey: anchor.ContextKey, TsNs: anchor.TsNs, ID: anchor.ID, Before: 10, After: 10})
		if err != nil || len(out.Rows) != 0 {
			t.Errorf("context of an out-of-scope anchor = %+v, %v", out, err)
		}
		if _, err := e.a.Context(ctx, e.req(sc), &tc.LogContextQuery{ContextKey: "bm9wZQ", TsNs: anchor.TsNs, ID: anchor.ID}); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("malformed context key = %v", err)
		}
	})

	// 索引模式匹配不到索引：各操作返回空结果而不是报错（Test 才报「索引不存在」）。
	t.Run("no index yet", func(t *testing.T) {
		req := e.req(itScopes[1].scope)
		req.Target.ID, req.Target.Spec.ES = "it-es-none", &tc.ESSpec{Index: "tel-none-*"}
		q := e.query()
		if res, err := e.a.Search(ctx, req, &q); err != nil || len(res.Rows) != 0 || res.NextCursor != "" {
			t.Errorf("search = %+v, %v", res, err)
		}
		if res, err := e.a.Histogram(ctx, req, &q); err != nil || len(res.Buckets) == 0 {
			t.Errorf("histogram = %+v, %v", res, err)
		}
		if res, err := e.a.Fields(ctx, req, &tc.LogFieldsQuery{FromMs: q.FromMs, ToMs: q.ToMs}); err != nil || len(res.Fields) != 0 {
			t.Errorf("fields = %+v, %v", res, err)
		}
		if res, err := e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: q, Field: tc.StdCluster}); err != nil || len(res.Values) != 0 {
			t.Errorf("field values = %+v, %v", res, err)
		}
	})
}

// 实时追踪的契约（tc.LogQuery.Tail）：每次都给游标（没有行也给），不受 max_rows 约束，追到头后再写入的数据能接着拿到。
// 用独立的索引，不动其它用例依赖的那批数据。
func TestIntegrationTailContract(t *testing.T) {
	e := newITEnv(t)
	index := fmt.Sprintf("tel-tail-%d", time.Now().UnixNano())
	t.Cleanup(func() { e.raw(http.MethodDelete, "/"+index, nil) })
	e.mustRaw(http.MethodPut, "/"+index, `{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":{"properties":{
		"@timestamp":{"type":"date"},"message":{"type":"text"}}}}`)
	base := time.Now().Add(-time.Minute).UnixMilli()
	n := 0
	put := func(count int) {
		t.Helper()
		var bulk bytes.Buffer
		for range count {
			fmt.Fprintf(&bulk, "{\"index\":{}}\n{\"@timestamp\":%d,\"message\":\"tail-%d\"}\n", base+int64(n), n)
			n++
		}
		e.mustRaw(http.MethodPost, "/"+index+"/_bulk?refresh=true", bulk.String())
	}
	req := e.req(tc.Unrestricted())
	req.Target.Spec.ES = &tc.ESSpec{Index: index}
	req.Limits.MaxRows = 4 // 追踪不累计 max_rows：下面一共要取 9 行
	q := tc.LogQuery{FromMs: base - 1000, ToMs: base + 60_000, Limit: 3, Direction: tc.DirectionAsc, Tail: true}
	var got []string
	poll := func(want int) {
		t.Helper()
		res, err := e.a.Search(context.Background(), req, &q)
		if err != nil {
			t.Fatal(err)
		}
		if res.NextCursor == "" {
			t.Fatalf("tail poll returned no cursor (rows = %d)", len(res.Rows))
		}
		if len(res.Rows) != want {
			t.Fatalf("tail poll rows = %d, want %d", len(res.Rows), want)
		}
		for _, r := range res.Rows {
			got = append(got, r.Message)
		}
		q.Cursor = res.NextCursor
	}
	poll(0) // 首次轮询还没有数据：给起点游标
	poll(0) // 拿着起点游标再问一次：仍然可用
	put(5)
	poll(3)
	poll(2)
	poll(0) // 追到头：游标原样返回
	put(4)
	poll(3)
	poll(1)
	poll(0)
	for i, m := range got {
		if m != fmt.Sprintf("tail-%d", i) {
			t.Fatalf("row %d = %q; all = %v", i, m, got)
		}
	}
	if len(got) != 9 {
		t.Fatalf("got %d rows, want 9", len(got))
	}
}
