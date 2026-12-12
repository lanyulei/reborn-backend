//go:build integration

package loki

// 真机集成测试：对着一个真实的 Loki（验证环境是 tel-loki 容器，grafana/loki:3.3.2）贯通适配器的全部操作。
//
//	TELEMETRY_LOKI_URL=http://127.0.0.1:13100 go test -tags integration ./internal/data/loki/ -run Integration -v
//
// 测试数据由 ensureSeed 灌入并保留（供整体联调）：标签 job="tel-seed"、seed_batch=<灌入时刻的 Unix 秒>，
// 25 分钟内已有一批就复用，不重复灌。

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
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

const seedJob = "tel-seed"

var (
	seedClusters   = []string{"c1", "c2"}
	seedNamespaces = []string{"prod", "staging", "kube-system"}
	seedApps       = []string{"api", "web"}
	seedLevels     = []string{"info", "warn", "error"}
)

const (
	seedLinesPerStream = 10
	seedTieLines       = 12 // 三条流各 12 行，全部落在同一个纳秒上
)

// env 一次测试用的环境。
type env struct {
	t      *testing.T
	base   string // Loki 地址
	batch  string // seed_batch 标签值
	fromMs int64
	toMs   int64
	tieNs  int64 // 并列行所在的纳秒
	a      *Adapter
}

func newEnv(t *testing.T) *env {
	t.Helper()
	base := os.Getenv("TELEMETRY_LOKI_URL")
	if base == "" {
		t.Skip("TELEMETRY_LOKI_URL is not set")
	}
	e := &env{t: t, base: strings.TrimRight(base, "/"), a: New(data.NewClient(netguard.Policy{}, nil))}
	e.ensureSeed()
	return e
}

// ensureSeed 复用 25 分钟内灌过的一批数据，没有就灌一批新的。
func (e *env) ensureSeed() {
	now := time.Now()
	var vals struct {
		Data []string `json:"data"`
	}
	e.get("/loki/api/v1/label/seed_batch/values", url.Values{"start": {strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10)}}, &vals)
	slices.Sort(vals.Data)
	sec := now.Add(-time.Minute).Unix()
	fresh := true
	if n := len(vals.Data); n > 0 {
		if last, err := strconv.ParseInt(vals.Data[n-1], 10, 64); err == nil && now.Unix()-last < 25*60 {
			sec, fresh = last, false
		}
	}
	e.batch = strconv.FormatInt(sec, 10)
	e.fromMs, e.toMs = (sec-15*60)*1000+1234, (sec+60)*1000+567 // 故意不对齐到桶宽
	e.tieNs = (sec - 5*60) * int64(time.Second)
	if !fresh {
		return
	}
	type pushStream struct {
		Stream map[string]string `json:"stream"`
		Values [][]any           `json:"values"`
	}
	var streams []pushStream
	idx := 0
	for _, c := range seedClusters {
		for _, ns := range seedNamespaces {
			for _, app := range seedApps {
				for _, lvl := range seedLevels {
					s := pushStream{Stream: map[string]string{
						"job": seedJob, "seed_batch": e.batch, "cluster": c, "namespace": ns, "app": app,
						"pod": app + "-" + c + "-" + ns + "-0", "level": lvl,
					}}
					for k := 0; k < seedLinesPerStream; k++ {
						ts := strconv.FormatInt(sec*int64(time.Second)-int64(k)*int64(50*time.Second)-int64(idx)*int64(13*time.Millisecond), 10)
						id := fmt.Sprintf("%02d%02d", idx, k)
						switch {
						case k%2 == 0:
							status := 200
							if lvl == "error" {
								status = 500
							}
							line, _ := json.Marshal(map[string]any{
								"msg": "request done", "trace_id": "aaaabbbbccccdddd" + id, "user": "u" + strconv.Itoa(k%5),
								"status": status, "latency_ms": 10 + k, "http": map[string]any{"method": "GET"},
							})
							s.Values = append(s.Values, []any{ts, string(line)})
						case k%4 == 1:
							// 纯文本行，trace_id 放在结构化元数据里。
							s.Values = append(s.Values, []any{ts, "GET /api/items/" + id + " took 12ms", map[string]string{"trace_id": "sm" + id}})
						default:
							s.Values = append(s.Values, []any{ts, `plain text with {braces} and "quotes" ` + id})
						}
					}
					tie := c == "c1" && ns == "prod" && lvl == "info" || c == "c2" && ns == "staging" && app == "api" && lvl == "error"
					for k := 0; tie && k < seedTieLines; k++ {
						s.Values = append(s.Values, []any{strconv.FormatInt(e.tieNs, 10), fmt.Sprintf("tie line %s-%s-%s %02d", c, ns, app, k)})
					}
					streams = append(streams, s)
					idx++
				}
			}
		}
	}
	body, _ := json.Marshal(map[string]any{"streams": streams})
	resp, err := http.Post(e.base+"/loki/api/v1/push", "application/json", bytes.NewReader(body))
	if err != nil {
		e.t.Fatalf("push seed: %v", err)
	}
	msg, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		e.t.Fatalf("push seed: HTTP %d %s", resp.StatusCode, msg)
	}
	// 等写入可查。
	for i := 0; i < 50 && e.direct(e.sel()) < e.total(); i++ {
		time.Sleep(200 * time.Millisecond)
	}
}

func (e *env) total() int {
	streams := len(seedClusters) * len(seedNamespaces) * len(seedApps) * len(seedLevels)
	return streams*seedLinesPerStream + 3*seedTieLines
}

func (e *env) get(path string, params url.Values, out any) {
	e.t.Helper()
	resp, err := http.Get(e.base + path + "?" + params.Encode())
	if err != nil {
		e.t.Fatalf("GET %s: %v", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode/100 != 2 {
		e.t.Fatalf("GET %s: HTTP %d %s", path, resp.StatusCode, raw)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		e.t.Fatalf("GET %s: %v", path, err)
	}
}

// sel 本批测试数据的流选择器，extra 是追加的匹配器。
func (e *env) sel(extra ...string) string {
	return `{` + strings.Join(append([]string{`job="` + seedJob + `"`, `seed_batch="` + e.batch + `"`}, extra...), ", ") + `}`
}

// direct 不经适配器、直接问 Loki：这条 LogQL 在测试时间窗内有多少行。
func (e *env) direct(expr string) int {
	e.t.Helper()
	var out struct {
		Data struct {
			Result []struct {
				Values [][]any `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	e.get("/loki/api/v1/query_range", url.Values{
		"query": {expr}, "limit": {"5000"},
		"start": {strconv.FormatInt(e.fromMs*nsPerMs, 10)}, "end": {strconv.FormatInt(e.toMs*nsPerMs, 10)},
	}, &out)
	n := 0
	for _, s := range out.Data.Result {
		n += len(s.Values)
	}
	return n
}

func (e *env) target(parser string) *biz.Target {
	return &biz.Target{
		ID: "00000000-0000-7000-8000-00000000it01", Name: "it-loki", Version: 1, Kind: tc.KindLoki, Signal: tc.SignalLog, Enabled: true,
		Spec: tc.DatasourceSpec{
			Connection: tc.Connection{URL: e.base, AuthType: tc.AuthNone},
			Mapping:    tc.Mapping{Level: "level", Service: "app", Cluster: "cluster", Namespace: "namespace", Pod: "pod", TraceID: "trace_id"},
			Loki:       &tc.LokiSpec{Parser: parser},
		},
	}
}

func (e *env) req(scope tc.Scope) *biz.Request {
	t := e.target(tc.LokiParserJSON)
	return &biz.Request{Target: t, Scope: scope, Limits: t.Spec.Limits.WithDefaults(), Timeout: 30 * time.Second}
}

// query 一条限定在本批数据内的 builder 查询。
func (e *env) query(limit int32, dir string, filters ...tc.Filter) *tc.LogQuery {
	fs := append([]tc.Filter{flt("job", tc.OpEq, seedJob), flt("seed_batch", tc.OpEq, e.batch)}, filters...)
	return &tc.LogQuery{FromMs: e.fromMs, ToMs: e.toMs, Filters: fs, Limit: limit, Direction: dir}
}

func (e *env) native(limit int32, expr string) *tc.LogQuery {
	return &tc.LogQuery{FromMs: e.fromMs, ToMs: e.toMs, Native: expr, Limit: limit}
}

// collect 用游标把一条查询翻到头：断言每页不超过 limit、时间单调、行标识不重复、每一行都在范围内
// （即用例层的复核一行都不会丢）。
func (e *env) collect(req *biz.Request, q *tc.LogQuery) []tc.LogRow {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var all []tc.LogRow
	seen := map[string]bool{}
	qq := *q
	for page := 0; ; page++ {
		if page > 500 {
			e.t.Fatal("paging does not terminate")
		}
		res, err := e.a.Search(ctx, req, &qq)
		if err != nil {
			e.t.Fatalf("Search(%+v): %v", qq, err)
		}
		if len(res.Rows) > int(q.Limit) {
			e.t.Fatalf("page has %d rows, limit %d", len(res.Rows), q.Limit)
		}
		for _, r := range res.Rows {
			if seen[r.ID] {
				e.t.Fatalf("row %s (%s %q) returned twice", r.ID, r.TsNs, r.Message)
			}
			seen[r.ID] = true
			if !req.Scope.Allows(r.Std) {
				e.t.Fatalf("row outside the scope: std=%v message=%q", r.Std, r.Message)
			}
			if n := len(all); n > 0 {
				prev, _ := strconv.ParseInt(all[n-1].TsNs, 10, 64)
				cur, _ := strconv.ParseInt(r.TsNs, 10, 64)
				if q.Asc() && cur < prev || !q.Asc() && cur > prev {
					e.t.Fatalf("rows out of order: %d then %d", prev, cur)
				}
			}
			all = append(all, r)
		}
		if res.NextCursor == "" {
			return all
		}
		qq.Cursor = res.NextCursor
	}
}

func scopeOf(grants ...tc.Grant) tc.Scope {
	s, err := tc.NormalizeScope(grants)
	if err != nil {
		panic(err)
	}
	return s
}

func TestIntegrationSearch(t *testing.T) {
	e := newEnv(t)
	free := e.req(tc.Unrestricted())

	// 全量翻页（正、倒序，不同页大小）：数量与直接查 Loki 一致。
	total := e.direct(e.sel())
	if total != e.total() {
		t.Fatalf("seed has %d rows in Loki, want %d", total, e.total())
	}
	for _, dir := range []string{tc.DirectionDesc, tc.DirectionAsc} {
		for _, limit := range []int32{37, 500} {
			if rows := e.collect(free, e.query(limit, dir)); len(rows) != total {
				t.Fatalf("dir=%s limit=%d: %d rows, want %d", dir, limit, len(rows), total)
			}
		}
	}

	// 同一纳秒上的几十行（跨三条流：36 行并列的，加上恰好落在这一纳秒的一行普通日志），小页翻完：不重不漏。
	wantTie := 0
	for _, r := range e.collect(free, e.query(500, "")) {
		if r.TsNs == strconv.FormatInt(e.tieNs, 10) {
			wantTie++
		}
	}
	tie := e.query(7, tc.DirectionDesc)
	tie.FromMs, tie.ToMs = e.tieNs/nsPerMs, e.tieNs/nsPerMs+1
	for _, dir := range []string{tc.DirectionDesc, tc.DirectionAsc} {
		tie.Direction = dir
		if rows := e.collect(free, tie); len(rows) != wantTie || wantTie < 3*seedTieLines {
			t.Fatalf("ties dir=%s: %d rows, want %d", dir, len(rows), wantTie)
		}
	}

	// builder 的各类条件，与手写 LogQL 的结果数对比。
	cases := []struct {
		name    string
		filters []tc.Filter
		keyword string
		direct  string
	}{
		{"label eq + in", []tc.Filter{flt("namespace", tc.OpEq, "prod"), flt("level", tc.OpIn, "error", "warn")}, "", e.sel(`namespace="prod"`, `level=~"error|warn"`)},
		{
			"label ne / not_in / regex",
			[]tc.Filter{flt("cluster", tc.OpNe, "c1"), flt("service", tc.OpNotIn, "web"), flt("pod", tc.OpRegex, "api-.*-kube-system-0")},
			"",
			e.sel(`cluster!="c1"`, `app!="web"`, `pod=~"api-.*-kube-system-0"`),
		},
		{"keyword with quotes and braces", nil, `{braces} and "quotes"`, e.sel() + " |= `{braces} and \"quotes\"`"},
		{"parsed field", []tc.Filter{flt("status", tc.OpEq, "500"), flt("user", tc.OpIn, "u0", "u2")}, "", e.sel() + ` | json | status="500" | user=~"u0|u2"`},
		{"nested parsed field", []tc.Filter{flt("http.method", tc.OpEq, "GET"), flt("namespace", tc.OpEq, "staging")}, "", e.sel(`namespace="staging"`) + ` | json | http_method="GET"`},
		{"trace_id in the JSON line", []tc.Filter{flt("trace_id", tc.OpEq, "aaaabbbbccccdddd0304")}, "", e.sel() + ` |= "aaaabbbbccccdddd0304"`},
		{"trace_id in structured metadata", []tc.Filter{flt("trace_id", tc.OpEq, "sm0705")}, "", e.sel() + ` | trace_id="sm0705"`},
		{"message contains", []tc.Filter{flt("message", tc.OpContains, "took 12ms"), flt("level", tc.OpEq, "info")}, "", e.sel(`level="info"`) + ` |= "took 12ms"`},
	}
	for _, c := range cases {
		want := e.direct(c.direct)
		q := e.query(60, tc.DirectionDesc, c.filters...)
		q.Keyword = c.keyword
		if rows := e.collect(free, q); len(rows) != want || want == 0 {
			t.Fatalf("%s: %d rows, direct query has %d", c.name, len(rows), want)
		}
	}

	// 行的内容：标准字段、级别、解析出的字段、定位键。
	rows := e.collect(free, e.query(10, "", flt("trace_id", tc.OpEq, "aaaabbbbccccdddd0304")))
	r := rows[0]
	if r.Std["cluster"] != "c1" || r.Std["namespace"] != "prod" || r.Std["service"] != "web" || r.Std["trace_id"] != "aaaabbbbccccdddd0304" ||
		r.Level != "info" || r.Fields["user"] != "u4" || r.Fields["http_method"] != "GET" || r.ContextKey == "" || len(r.ID) != 32 ||
		!strings.Contains(r.Message, `"msg":"request done"`) {
		t.Fatalf("row = %+v", r)
	}

	// parser = none 的数据源：结构化元数据里的 trace_id 能直接过滤，解析字段不行。
	none := &biz.Request{Target: e.target(tc.LokiParserNone), Scope: tc.Unrestricted(), Limits: free.Limits, Timeout: free.Timeout}
	if rows := e.collect(none, e.query(10, "", flt("trace_id", tc.OpEq, "sm0705"))); len(rows) != 1 || rows[0].Std["trace_id"] != "sm0705" {
		t.Fatalf("structured metadata filter = %+v", rows)
	}
	if _, err := e.a.Search(context.Background(), none, e.query(10, "", flt("user", tc.OpEq, "u1"))); tc.ReasonOf(err) != tc.ReasonUnsupported {
		t.Fatalf("parsed field without a parser = %v", err)
	}

	// 原生查询。
	nat := e.sel(`namespace=~"prod|staging"`) + " |= `request` | json | status = \"500\" # trailing comment"
	want := e.direct(e.sel(`namespace=~"prod|staging"`) + ` |= "request" | json | status="500"`)
	if rows := e.collect(free, e.native(11, nat)); len(rows) != want || want == 0 {
		t.Fatalf("native: %d rows, direct query has %d", len(rows), want)
	}
	// 写错的查询：Loki 的说明原样带回。
	if _, err := e.a.Search(context.Background(), free, e.native(10, e.sel()+` | json | status >`)); tc.ReasonOf(err) != tc.ReasonQueryInvalid || !strings.Contains(err.Error(), "parse error") {
		t.Fatalf("bad native query = %v", err)
	}
	// 请求的行数超过 Loki 的单次上限（默认 5000）：按它给的上限重发，而不是报错。
	rm := &rowMaker{spec: &free.Target.Spec, labels: func() map[string]bool { return nil }}
	if pg, err := e.a.queryRows(context.Background(), free.Target, rm, e.sel(), e.fromMs*nsPerMs, e.toMs*nsPerMs, 6000, false); err != nil || len(pg.rows) != total || pg.full {
		t.Fatalf("over the max entries limit: %d rows, full=%v, %v", len(pg.rows), pg.full, err)
	}
	// 实时追踪：正序、带游标轮询；追到头之后游标保持，再轮询不重复。
	tail := e.query(100, tc.DirectionAsc, flt("namespace", tc.OpEq, "prod"), flt("level", tc.OpEq, "warn"))
	tail.Tail = true
	got := 0
	for i := 0; i < 20; i++ {
		res, err := e.a.Search(context.Background(), free, tail)
		if err != nil || res.NextCursor == "" {
			t.Fatalf("tail poll %d = %+v, %v", i, res, err)
		}
		got += len(res.Rows)
		tail.Cursor = res.NextCursor
	}
	if want := e.direct(e.sel(`namespace="prod"`, `level="warn"`)); got != want {
		t.Fatalf("tail: %d rows over 20 polls, want %d", got, want)
	}
}

func TestIntegrationScope(t *testing.T) {
	e := newEnv(t)
	all := e.collect(e.req(tc.Unrestricted()), e.query(500, ""))
	expect := func(s tc.Scope) int {
		n := 0
		for _, r := range all {
			if s.Allows(r.Std) {
				n++
			}
		}
		return n
	}
	single := scopeOf(grant("cluster", "c1", "namespace", "prod,staging"))
	mergeable := scopeOf(grant("cluster", "c1", "namespace", "prod"), grant("cluster", "c1", "namespace", "staging"))
	// 三个 Grant 合并不了，且第三个与前两个有重叠。
	split := scopeOf(grant("cluster", "c1", "namespace", "prod"), grant("cluster", "c2", "namespace", "kube-system"), grant("service", "api", "namespace", "staging"))
	overlap := scopeOf(grant("cluster", "c1"), grant("namespace", "prod"))

	cases := []struct {
		name   string
		scope  tc.Scope
		plans  int
		direct int
	}{
		{"single grant", single, 1, e.direct(e.sel(`cluster="c1"`, `namespace=~"prod|staging"`))},
		{"mergeable grants", mergeable, 1, e.direct(e.sel(`cluster="c1"`, `namespace=~"prod|staging"`))},
		{"unmergeable grants", split, 3, e.direct(e.sel(`cluster="c1"`, `namespace="prod"`)) + e.direct(e.sel(`cluster="c2"`, `namespace="kube-system"`)) +
			e.direct(e.sel(`app="api"`, `namespace="staging"`))},
		{"overlapping grants", overlap, 2, e.direct(e.sel(`cluster="c1"`)) + e.direct(e.sel(`cluster!="c1"`, `namespace="prod"`))},
		{"unrestricted", tc.Unrestricted(), 1, e.direct(e.sel())},
	}
	for _, c := range cases {
		req := e.req(c.scope)
		plans, err := scopePlans(&req.Target.Spec, c.scope)
		if err != nil || len(plans) != c.plans {
			t.Fatalf("%s: %d plans (%v), want %d", c.name, len(plans), err, c.plans)
		}
		if c.direct == 0 || c.direct != expect(c.scope) {
			t.Fatalf("%s: direct count %d, rows allowed by the scope %d", c.name, c.direct, expect(c.scope))
		}
		for _, dir := range []string{tc.DirectionDesc, tc.DirectionAsc} {
			for _, limit := range []int32{23, 500} {
				// collect 里已断言每一行都在范围内。
				if rows := e.collect(req, e.query(limit, dir)); len(rows) != c.direct {
					t.Fatalf("%s dir=%s limit=%d: %d rows, want %d", c.name, dir, limit, len(rows), c.direct)
				}
			}
		}
		// 原生查询：同样的范围、同样的数量。
		if rows := e.collect(req, e.native(41, e.sel())); len(rows) != c.direct {
			t.Fatalf("%s native: %d rows, want %d", c.name, len(rows), c.direct)
		}
		// 并列的行在多计划归并下照样不重不漏。
		tie := e.query(5, tc.DirectionDesc)
		tie.FromMs, tie.ToMs = e.tieNs/nsPerMs, e.tieNs/nsPerMs+1
		wantTie := 0
		for _, r := range all {
			if r.TsNs == strconv.FormatInt(e.tieNs, 10) && c.scope.Allows(r.Std) {
				wantTie++
			}
		}
		if rows := e.collect(req, tie); len(rows) != wantTie {
			t.Fatalf("%s ties: %d rows, want %d", c.name, len(rows), wantTie)
		}
	}

	// 范围里的字段没有映射 → 什么都查不到（不是忽略条件）。
	if rows := e.collect(e.req(scopeOf(grant("host", "h1"))), e.query(100, "")); len(rows) != 0 {
		t.Fatalf("unenforceable scope returned %d rows", len(rows))
	}
	var many []tc.Grant
	for i := 0; i < 9; i++ {
		many = append(many, grant("cluster", fmt.Sprintf("x%d", i), "namespace", fmt.Sprintf("y%d", i)))
	}
	if _, err := e.a.Search(context.Background(), e.req(scopeOf(many...)), e.query(10, "")); tc.ReasonOf(err) != tc.ReasonScopeTooComplex {
		t.Fatalf("9 grants = %v", err)
	}

	// 原生查询里试图越权：只授权 prod，下面每一条都拿不到 prod 之外的数据。
	prod := e.req(scopeOf(grant("namespace", "prod")))
	prodTotal := e.direct(e.sel(`namespace="prod"`))
	inProd := func(name string, rows []tc.LogRow) {
		t.Helper()
		for _, r := range rows {
			// pod 名里带命名空间：即便 namespace 标签被查询改写 / 丢掉，也能看出这一行真正来自哪里。
			pod := r.Std["pod"] + r.Fields["pod"]
			if !strings.Contains(pod, "-prod-") && !strings.Contains(r.Message, "-prod-") && !strings.Contains(r.Message, `"msg"`) && !strings.Contains(r.Message, "0") {
				t.Fatalf("%s: cannot attribute row %+v", name, r)
			}
			if pod != "" && !strings.Contains(pod, "-prod-") {
				t.Fatalf("%s: row from pod %q leaked through the scope", name, pod)
			}
		}
	}
	bypass := []struct {
		name string
		expr string
		want int // -1 = 不比较数量
	}{
		{"other namespace", e.sel(`namespace="kube-system"`), 0},
		{"regex on the scoped label", e.sel(`namespace=~".+"`), prodTotal},
		{"negative matcher on the scoped label", e.sel(`namespace!="prod"`), 0},
		{"empty-compatible matcher", e.sel(`namespace=~".*"`), prodTotal},
		{"selector text in a string", e.sel() + ` |= "{namespace=\"kube-system\"}"`, 0},
		{"selector text in a raw string", e.sel() + " != `} or {namespace=\"kube-system\"`", prodTotal},
		{"selector text in a comment", e.sel() + " # } or {namespace=\"kube-system\"}\n |= \"\"", prodTotal},
		{"line_format template braces", e.sel() + ` | line_format "{{.namespace}} {{.pod}} {{__line__}}"`, prodTotal},
		{"label_format rewrites the scoped label", e.sel() + ` | label_format namespace="prod"`, prodTotal},
		{"drop the scoped label", e.sel() + ` | drop namespace`, prodTotal},
		{"parenthesised", `((` + e.sel(`namespace="staging"`) + ` | json))`, 0},
	}
	for _, b := range bypass {
		q := e.native(500, b.expr)
		res, err := e.a.Search(context.Background(), prod, q)
		if err != nil {
			t.Fatalf("%s: %v", b.name, err)
		}
		if b.want >= 0 && len(res.Rows) != b.want {
			t.Fatalf("%s: %d rows, want %d", b.name, len(res.Rows), b.want)
		}
		inProd(b.name, res.Rows)
	}
	// label_format / drop 把流标签动过之后，行里不再有可信的 namespace：复核会把这些行丢掉（宁可少给）。
	res, err := e.a.Search(context.Background(), prod, e.native(500, e.sel()+` | label_format namespace="prod"`))
	if err != nil || len(res.Rows) == 0 {
		t.Fatalf("label_format = %v", err)
	}
	for _, r := range res.Rows {
		if r.Std["namespace"] != "" {
			t.Fatalf("a rewritten namespace label was trusted: %+v", r.Std)
		}
	}
	// 指标查询与多选择器一律拒绝。
	for _, expr := range []string{
		`sum(count_over_time(` + e.sel() + `[5m]))`, `rate(` + e.sel() + `[1m])`, `sum by (namespace) (count_over_time(` + e.sel() + ` [1h]))`,
		e.sel() + ` or {namespace="kube-system"}`, `topk(1, sum by (pod) (rate(` + e.sel() + `[1m])))`,
	} {
		if _, err := e.a.Search(context.Background(), prod, e.native(10, expr)); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Fatalf("metric query %q = %v", expr, err)
		}
	}
	// 多计划下的越权尝试：数量仍等于范围内的行数。
	if rows := e.collect(e.req(split), e.native(500, e.sel(`namespace=~".+"`, `cluster=~".+"`))); len(rows) != expect(split) {
		t.Fatalf("bypass under split scope: %d rows, want %d", len(rows), expect(split))
	}
}

func TestIntegrationHistogramFieldsContext(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	free := e.req(tc.Unrestricted())
	sum := func(h *tc.HistogramResult) (total int64, byLevel map[string]int64) {
		byLevel = map[string]int64{}
		for _, b := range h.Buckets {
			total += b.Total
			for l, n := range b.ByLevel {
				byLevel[l] += n
			}
		}
		return total, byLevel
	}

	// 直方图：总数、各级别的数量与直接查询一致；时间范围没有对齐桶宽，首尾的桶也不多不少。
	h, err := e.a.Histogram(ctx, free, e.query(0, ""))
	if err != nil {
		t.Fatal(err)
	}
	total, byLevel := sum(h)
	if int(total) != e.direct(e.sel()) || h.IntervalMs != tc.HistogramInterval(e.fromMs, e.toMs) || len(h.Buckets) < 30 || len(h.Buckets) > 70 {
		t.Fatalf("histogram total %d (want %d), interval %d, %d buckets", total, e.direct(e.sel()), h.IntervalMs, len(h.Buckets))
	}
	for _, l := range seedLevels {
		if int(byLevel[l]) != e.direct(e.sel(`level="`+l+`"`)) {
			t.Fatalf("histogram level %s = %d, want %d", l, byLevel[l], e.direct(e.sel(`level="`+l+`"`)))
		}
	}
	for i, b := range h.Buckets {
		if b.TsMs%h.IntervalMs != 0 || i > 0 && b.TsMs != h.Buckets[i-1].TsMs+h.IntervalMs {
			t.Fatalf("bucket %d at %d is not aligned / contiguous", i, b.TsMs)
		}
	}
	// 截在数据中间的窗口：与检索的行数逐一对上。
	for _, cut := range []int64{3*60_000 + 17, 7*60_000 + 31_000, 9*60_000 + 59_999} {
		q := e.query(500, "")
		q.FromMs, q.ToMs = e.fromMs+cut, e.toMs-cut/3
		h, err := e.a.Histogram(ctx, free, q)
		if err != nil {
			t.Fatal(err)
		}
		if total, _ := sum(h); int(total) != len(e.collect(free, q)) {
			t.Fatalf("cut %d: histogram total %d, search has %d rows", cut, total, len(e.collect(free, q)))
		}
	}
	// 带条件、带范围、原生查询。
	q := e.query(0, "", flt("status", tc.OpEq, "500"))
	q.Keyword = "request"
	if h, err = e.a.Histogram(ctx, free, q); err != nil {
		t.Fatal(err)
	}
	if total, _ = sum(h); int(total) != e.direct(e.sel()+` |= "request" | json | status="500"`) || total == 0 {
		t.Fatalf("filtered histogram total %d", total)
	}
	disjoint := scopeOf(grant("cluster", "c1", "namespace", "prod"), grant("cluster", "c2", "namespace", "kube-system"))
	if h, err = e.a.Histogram(ctx, e.req(disjoint), e.query(0, "")); err != nil {
		t.Fatal(err)
	}
	want := e.direct(e.sel(`cluster="c1"`, `namespace="prod"`)) + e.direct(e.sel(`cluster="c2"`, `namespace="kube-system"`))
	if total, _ = sum(h); int(total) != want {
		t.Fatalf("scoped histogram total %d, want %d", total, want)
	}
	if h, err = e.a.Histogram(ctx, e.req(scopeOf(grant("namespace", "prod"))), e.native(0, e.sel(`namespace=~".+"`)+` |= "tie line" # comment`)); err != nil {
		t.Fatal(err)
	}
	if total, byLevel = sum(h); int(total) != 2*seedTieLines || int(byLevel["info"]) != 2*seedTieLines {
		t.Fatalf("native scoped histogram total %d %v, want %d", total, byLevel, 2*seedTieLines)
	}
	// 级别不是流标签的数据源：退到 detected_level，仍有分级别的数量。
	noLevel := e.req(tc.Unrestricted())
	noLevel.Target.Spec.Mapping.Level = "lvl"
	noLevel.Target.Spec.Loki.Parser = tc.LokiParserNone
	noLevel.Target.ID = "00000000-0000-7000-8000-00000000it02"
	if h, err = e.a.Histogram(ctx, noLevel, e.query(0, "")); err != nil {
		t.Fatal(err)
	}
	if total, byLevel = sum(h); int(total) != e.total() || len(byLevel) == 0 {
		t.Fatalf("detected_level histogram total %d %v", total, byLevel)
	}

	// 字段列表：流标签 + 探测到的字段。
	fields, err := e.a.Fields(ctx, free, &tc.LogFieldsQuery{FromMs: e.fromMs, ToMs: e.toMs})
	if err != nil {
		t.Fatal(err)
	}
	types := map[string]string{}
	for _, f := range fields.Fields {
		types[f.Name] = f.Type + "/" + f.Std
	}
	if types["cluster"] != "label/cluster" || types["app"] != "label/service" || types["level"] != "label/level" || types["seed_batch"] != "label/" {
		t.Fatalf("fields = %v", types)
	}
	if _, ok := types["user"]; !ok {
		t.Fatalf("detected fields are missing: %v", types)
	}
	if _, ok := types["__error__"]; ok {
		t.Fatalf("error labels leaked into fields: %v", types)
	}
	if _, err := e.a.Fields(ctx, e.req(scopeOf(grant("namespace", "prod"), grant("cluster", "c2", "service", "api"))), &tc.LogFieldsQuery{FromMs: e.fromMs, ToMs: e.toMs}); err != nil {
		t.Fatal(err)
	}

	// 字段取值。
	values := func(req *biz.Request, field string, q *tc.LogQuery) string {
		t.Helper()
		res, err := e.a.FieldValues(ctx, req, &tc.LogFieldValuesQuery{LogQuery: *q, Field: field})
		if err != nil {
			t.Fatalf("FieldValues(%s): %v", field, err)
		}
		out := make([]string, len(res.Values))
		for i, v := range res.Values {
			out[i] = v.Value
		}
		return strings.Join(out, ",")
	}
	if got := values(free, "namespace", e.query(0, "")); got != "kube-system,prod,staging" {
		t.Fatalf("namespace values = %s", got)
	}
	if got := values(free, "pod", e.query(0, "", flt("cluster", tc.OpEq, "c2"), flt("namespace", tc.OpEq, "prod"))); got != "api-c2-prod-0,web-c2-prod-0" {
		t.Fatalf("pod values under filters = %s", got)
	}
	scoped := e.req(scopeOf(grant("cluster", "c1", "namespace", "prod"), grant("cluster", "c2", "namespace", "kube-system")))
	if got := values(scoped, "namespace", e.query(0, "")); got != "kube-system,prod" {
		t.Fatalf("namespace values under scope = %s", got)
	}
	if got := values(scoped, "pod", e.query(0, "")); got != "api-c1-prod-0,api-c2-kube-system-0,web-c1-prod-0,web-c2-kube-system-0" {
		t.Fatalf("pod values under scope = %s", got)
	}
	if got := values(scoped, "pod", e.native(0, e.sel(`namespace=~".+"`, `app="web"`)+` |= "x"`)); got != "web-c1-prod-0,web-c2-kube-system-0" {
		t.Fatalf("pod values under scope (native) = %s", got)
	}
	if _, err := e.a.FieldValues(ctx, free, &tc.LogFieldValuesQuery{LogQuery: *e.query(0, ""), Field: "user"}); tc.ReasonOf(err) != tc.ReasonUnsupported {
		t.Fatalf("values of a parsed field = %v", err)
	}

	// 上下文：取一条流中间的一行，前后各两行，与直接按时间查这条流的结果一致。
	stream := []tc.Filter{flt("pod", tc.OpEq, "api-c1-prod-0"), flt("level", tc.OpEq, "warn")}
	rows := e.collect(free, e.query(100, tc.DirectionAsc, stream...))
	if len(rows) != seedLinesPerStream {
		t.Fatalf("stream has %d rows", len(rows))
	}
	anchor := rows[4]
	cq := &tc.LogContextQuery{ContextKey: anchor.ContextKey, TsNs: anchor.TsNs, ID: anchor.ID, Before: 2, After: 2}
	got, err := e.a.Context(ctx, free, cq)
	if err != nil || len(got.Rows) != 5 {
		t.Fatalf("context = %+v, %v", got, err)
	}
	for i, r := range got.Rows {
		if r.ID != rows[2+i].ID || r.Std["pod"] != "api-c1-prod-0" || r.Level != "warn" {
			t.Fatalf("context row %d = %+v, want %+v", i, r, rows[2+i])
		}
	}
	// 流的两端：前面 / 后面不够时有多少给多少。
	cq.TsNs, cq.ID, cq.Before, cq.After = rows[0].TsNs, rows[0].ID, 5, 100
	if got, err = e.a.Context(ctx, free, cq); err != nil || len(got.Rows) != seedLinesPerStream || got.Rows[0].ID != rows[0].ID {
		t.Fatalf("context at the head = %d rows, %v", len(got.Rows), err)
	}
	// 并列的行：锚点排在同一纳秒的行的最前面，之前的行都更早。
	ties := e.collect(free, e.query(100, tc.DirectionAsc, flt("pod", tc.OpEq, "api-c1-prod-0"), flt("level", tc.OpEq, "info"), flt("message", tc.OpContains, "tie line")))
	a := ties[len(ties)/2]
	if got, err = e.a.Context(ctx, free, &tc.LogContextQuery{ContextKey: a.ContextKey, TsNs: a.TsNs, ID: a.ID, Before: 3, After: 3}); err != nil || len(got.Rows) != 7 || got.Rows[3].ID != a.ID {
		t.Fatalf("context among ties = %+v, %v", got, err)
	}
	for i, r := range got.Rows {
		if i < 3 && r.TsNs >= a.TsNs || i > 3 && r.TsNs < a.TsNs {
			t.Fatalf("context row %d at %s is on the wrong side of %s", i, r.TsNs, a.TsNs)
		}
	}
	// 范围：流在范围内照常；不在范围内、或定位键是伪造的（声称自己在 prod），都拿不到范围外的行。
	cq = &tc.LogContextQuery{ContextKey: anchor.ContextKey, TsNs: anchor.TsNs, ID: anchor.ID, Before: 2, After: 2}
	if got, err = e.a.Context(ctx, e.req(scopeOf(grant("namespace", "prod"), grant("cluster", "c2", "service", "web"))), cq); err != nil || len(got.Rows) != 5 {
		t.Fatalf("context in scope = %+v, %v", got, err)
	}
	if got, err = e.a.Context(ctx, e.req(scopeOf(grant("namespace", "staging"))), cq); err != nil || len(got.Rows) != 0 {
		t.Fatalf("context out of scope = %+v, %v", got, err)
	}
	forged := contextKey(map[string]string{"job": seedJob, "seed_batch": e.batch, "cluster": "c1"})
	cq.ContextKey = forged
	if got, err = e.a.Context(ctx, e.req(scopeOf(grant("namespace", "prod"))), cq); err != nil || len(got.Rows) != 0 {
		t.Fatalf("forged context key without the scoped label = %d rows, %v", len(got.Rows), err)
	}
	cq.ContextKey = contextKey(map[string]string{"job": seedJob, "seed_batch": e.batch, "namespace": "prod", "pod": "api-c1-staging-0"})
	if got, err = e.a.Context(ctx, e.req(scopeOf(grant("namespace", "prod"))), cq); err != nil || len(got.Rows) != 0 {
		t.Fatalf("forged context key with contradicting labels = %d rows, %v", len(got.Rows), err)
	}

	// 连接测试：正常、连不上、地址不是 Loki。
	if err := e.a.Test(ctx, free); err != nil {
		t.Fatalf("Test = %v", err)
	}
	down := e.req(tc.Unrestricted())
	down.Target.Spec.Connection.URL = "http://127.0.0.1:1"
	if err := e.a.Test(ctx, down); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || !strings.Contains(err.Error(), "cannot reach") {
		t.Fatalf("Test(down) = %v", err)
	}
	wrong := e.req(tc.Unrestricted())
	wrong.Target.Spec.Connection.URL = e.base + "/not-loki"
	if err := e.a.Test(ctx, wrong); tc.ReasonOf(err) != tc.ReasonDatasourceUnreachable || !strings.Contains(err.Error(), "404") {
		t.Fatalf("Test(wrong path) = %v", err)
	}
}

// push 往 Loki 写几行（一条流）。
func (e *env) push(stream map[string]string, lines ...string) {
	e.t.Helper()
	values := make([][]string, 0, len(lines))
	now := time.Now().UnixNano()
	for i, line := range lines {
		values = append(values, []string{strconv.FormatInt(now+int64(i), 10), line})
	}
	body, _ := json.Marshal(map[string]any{"streams": []map[string]any{{"stream": stream, "values": values}}})
	resp, err := http.Post(e.base+"/loki/api/v1/push", "application/json", bytes.NewReader(body))
	if err != nil {
		e.t.Fatalf("push: %v", err)
	}
	msg, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		e.t.Fatalf("push: HTTP %d %s", resp.StatusCode, msg)
	}
}

// 实时追踪的契约（tc.LogQuery.Tail）：每次轮询都给出非空的游标——首次调用还没有数据时也给；追到头之后再写入的
// 行，拿着游标接着轮询能拿到，不重不漏；不受 max_rows 的累计限制。数据写在单独的流里（job="tel-tail"），
// 不影响 ensureSeed 的那批。
func TestIntegrationTailContract(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	stream := map[string]string{"job": "tel-tail", "pod": "tail-" + strconv.FormatInt(time.Now().UnixNano(), 10)}
	req := e.req(tc.Unrestricted())
	req.Limits.MaxRows = 4 // 追踪累计拿到的行数会超过它
	fromMs := time.Now().Add(-time.Minute).UnixMilli()
	cursor := ""
	seen := map[string]bool{}
	// poll 轮询到拿满 want 行（写入到可查有延迟）或超时；每次都断言游标非空、行不重复。
	poll := func(want int) []string {
		t.Helper()
		var lines []string
		for i := 0; i < 50; i++ {
			q := &tc.LogQuery{
				FromMs: fromMs, ToMs: time.Now().Add(time.Second).UnixMilli(), Limit: 100, Direction: tc.DirectionAsc, Tail: true, Cursor: cursor,
				Filters: []tc.Filter{flt("job", tc.OpEq, stream["job"]), flt("pod", tc.OpEq, stream["pod"])},
			}
			res, err := e.a.Search(ctx, req, q)
			if err != nil {
				t.Fatalf("tail poll: %v", err)
			}
			if res.NextCursor == "" {
				t.Fatalf("tail poll returned no cursor (rows=%d)", len(res.Rows))
			}
			cursor = res.NextCursor
			for _, r := range res.Rows {
				if seen[r.ID] {
					t.Fatalf("row %q returned twice", r.Message)
				}
				seen[r.ID] = true
				lines = append(lines, r.Message)
			}
			if len(lines) >= want {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		return lines
	}
	if got := poll(0); len(got) != 0 {
		t.Fatalf("first poll on an empty stream = %v", got)
	}
	e.push(stream, "a1", "a2", "a3")
	if got := poll(3); !slices.Equal(got, []string{"a1", "a2", "a3"}) {
		t.Fatalf("after the first append = %v", got)
	}
	if got := poll(0); len(got) != 0 {
		t.Fatalf("caught up, nothing new = %v", got)
	}
	e.push(stream, "b1", "b2")
	if got := poll(2); !slices.Equal(got, []string{"b1", "b2"}) {
		t.Fatalf("after the second append = %v (5 rows in total must pass max_rows=4)", got)
	}
}
