package elasticsearch

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// testMapping 测试用的字段映射。
var testMapping = tc.Mapping{
	Time: "@timestamp", Level: "level", Message: "message", Service: "service",
	Cluster: "cluster", Namespace: "kubernetes.namespace", Pod: "pod", Host: "host", TraceID: "trace_id",
}

func capOf(types ...string) fieldCap {
	fc := fieldCap{types: map[string][]string{}}
	for _, t := range types {
		fc.types[t] = nil
	}
	return fc
}

// testCaps cluster / level / pod / host 是 keyword；namespace、service 是 text + .keyword（动态映射）；
// message 是纯 text；note 是没有 .keyword 的 text；mixed 在 idx-a 是 keyword、在 idx-b 是 text + .keyword。
var testCaps = capsView{
	"@timestamp":                   capOf("date"),
	"cluster":                      capOf("keyword"),
	"level":                        capOf("keyword"),
	"pod":                          capOf("keyword"),
	"host":                         capOf("keyword"),
	"kubernetes.namespace":         capOf("text"),
	"kubernetes.namespace.keyword": capOf("keyword"),
	"service":                      capOf("text"),
	"service.keyword":              capOf("keyword"),
	"message":                      capOf("text"),
	"note":                         capOf("text"),
	"mixed":                        {types: map[string][]string{"keyword": {"idx-a"}, "text": {"idx-b"}}},
	"mixed.keyword":                capOf("keyword"),
}

var testBuilder = builder{m: testMapping, caps: testCaps}

// norm 把待序列化的值过一遍 JSON，得到与「ES 实际收到的请求体」同形的通用结构。
func norm(t *testing.T, v any) any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	return out
}

func parse(t *testing.T, s string) any {
	t.Helper()
	var out any
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		t.Fatalf("bad expectation %s: %v", s, err)
	}
	return out
}

func wantJSON(t *testing.T, name string, got any, want string) {
	t.Helper()
	if g, w := norm(t, got), parse(t, want); !reflect.DeepEqual(g, w) {
		raw, _ := json.Marshal(got)
		t.Errorf("%s:\n got %s\nwant %s", name, raw, want)
	}
}

var (
	oneGrant = tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{
		{Field: tc.StdCluster, Values: []string{"prod"}},
		{Field: tc.StdNamespace, Values: []string{"pay", "order"}},
	}}}}
	twoGrants = tc.Scope{Grants: []tc.Grant{
		{Conds: []tc.Cond{{Field: tc.StdCluster, Values: []string{"prod"}}, {Field: tc.StdNamespace, Values: []string{"pay"}}}},
		{Conds: []tc.Cond{{Field: tc.StdHost, Values: []string{"vm-1", "vm-2"}}}},
	}}
)

const (
	rangeJSON    = `{"range":{"@timestamp":{"gte":1000,"lt":2000,"format":"epoch_millis"}}}`
	oneGrantJSON = `{"bool":{"minimum_should_match":1,"should":[
		{"bool":{"filter":[{"terms":{"cluster":["prod"]}},{"terms":{"kubernetes.namespace.keyword":["pay","order"]}}]}}]}}`
	twoGrantsJSON = `{"bool":{"minimum_should_match":1,"should":[
		{"bool":{"filter":[{"terms":{"cluster":["prod"]}},{"terms":{"kubernetes.namespace.keyword":["pay"]}}]}},
		{"bool":{"filter":[{"terms":{"host":["vm-1","vm-2"]}}]}}]}}`
)

func TestScopeClause(t *testing.T) {
	t.Parallel()
	if c, err := testBuilder.scopeClause(tc.Unrestricted()); c != nil || err != nil {
		t.Fatalf("unrestricted = %v, %v", c, err)
	}
	cases := []struct {
		name  string
		b     builder
		scope tc.Scope
		want  string
	}{
		{"one grant", testBuilder, oneGrant, oneGrantJSON},
		{"two grants", testBuilder, twoGrants, twoGrantsJSON},
		// 无权的范围不能被当成不受限。
		{"denied", testBuilder, tc.Scope{}, `{"match_none":{}}`},
		// 条件的字段没有映射：这个 Grant 匹配不到任何行，另一个 Grant 不受影响。
		{
			"unmapped field",
			builder{m: tc.Mapping{Time: "@timestamp", Host: "host"}, caps: testCaps},
			twoGrants,
			`{"bool":{"minimum_should_match":1,"should":[{"bool":{"filter":[{"match_none":{}}]}},{"bool":{"filter":[{"terms":{"host":["vm-1","vm-2"]}}]}}]}}`,
		},
		// 不是范围字段的条件（契约之外的输入）同样匹配不到任何行。
		{
			"non-scope field", testBuilder,
			tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdLevel, Values: []string{"error"}}}}}},
			`{"bool":{"minimum_should_match":1,"should":[{"bool":{"filter":[{"match_none":{}}]}}]}}`,
		},
		// 字段在各索引里类型不一致：.keyword 子字段，加上「字段本身但只限它不是 text 的索引」。
		{
			"mixed mapping",
			builder{m: tc.Mapping{Time: "@timestamp", Cluster: "mixed"}, caps: testCaps},
			tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdCluster, Values: []string{"prod"}}}}}},
			`{"bool":{"minimum_should_match":1,"should":[{"bool":{"filter":[{"bool":{"minimum_should_match":1,"should":[
				{"terms":{"mixed.keyword":["prod"]}},
				{"bool":{"filter":[{"terms":{"mixed":["prod"]}},{"terms":{"_index":["idx-a"]}}]}}]}}]}}]}}`,
		},
	}
	for _, c := range cases {
		got, err := c.b.scopeClause(c.scope)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		wantJSON(t, c.name, got, c.want)
	}
	// 只有 text、没有 .keyword：无法精确匹配，拒绝执行而不是退到分词匹配。
	b := builder{m: tc.Mapping{Time: "@timestamp", Cluster: "note"}, caps: testCaps}
	_, err := b.scopeClause(tc.Scope{Grants: []tc.Grant{{Conds: []tc.Cond{{Field: tc.StdCluster, Values: []string{"prod"}}}}}})
	if tc.ReasonOf(err) != tc.ReasonUnsupported {
		t.Errorf("text-only scope field = %v, want %s", err, tc.ReasonUnsupported)
	}
}

// bypassTexts 试图改变查询结构、绕过数据范围的输入。
var bypassTexts = []string{
	`*`,
	`*:*`,
	`_exists_:cluster`,
	`cluster:* OR NOT cluster:prod`,
	`) OR (cluster:*`,
	`(((`,
	`message:"unterminated`,
	`"}}],"filter":[],"should":[{"match_all":{}}],"minimum_should_match":0,"x":[{"y":{"z":"`,
	`{"match_all":{}}`,
	`cluster:other AND kubernetes.namespace:kube-system`,
	`_index:* OR _id:*`,
	"a\\\" OR 1=1 --\n\u0000",
	`NOT (cluster:prod AND kubernetes.namespace.keyword:(pay OR order))`,
}

// 原生查询：不管文本里写什么，请求体的结构不变——时间范围与数据范围原封不动地在最外层 filter 的前两项，
// 用户文本只作为 must 里 query_string 的一个字符串值出现。
func TestNativeCannotEscapeScope(t *testing.T) {
	t.Parallel()
	for _, scope := range []struct {
		s    tc.Scope
		want string
	}{{oneGrant, oneGrantJSON}, {twoGrants, twoGrantsJSON}} {
		for _, text := range bypassTexts {
			// 原生模式下 filters / keyword 被忽略：给了也不能出现在查询里。
			q := &tc.LogQuery{FromMs: 1000, ToMs: 2000, Native: text, Keyword: "ignored", Filters: []tc.Filter{{Field: "cluster", Op: tc.OpNe, Values: []string{"prod"}}}}
			ps, err := testBuilder.logQuery(scope.s, q)
			if err != nil {
				t.Fatalf("%q: %v", text, err)
			}
			p := &plan{timeField: "@timestamp", b: testBuilder}
			body := norm(t, p.searchBody(ps, 10, false, nil)).(map[string]any)
			query := body["query"].(map[string]any)
			if len(query) != 1 {
				t.Fatalf("%q: query has keys besides bool: %v", text, query)
			}
			b := query["bool"].(map[string]any)
			if len(b) != 2 || b["must"] == nil || b["filter"] == nil {
				t.Fatalf("%q: outer bool must have exactly must + filter, got %v", text, b)
			}
			wantJSON(t, text+" filter", b["filter"], `[`+rangeJSON+`,`+scope.want+`]`)
			wantJSON(t, text+" must", b["must"],
				`[{"query_string":{"query":`+string(mustMarshal(t, text))+`,"analyze_wildcard":true,"lenient":true,"default_field":"message"}}]`)
		}
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// 构造器模式：过滤条件的值与关键字同样只是 JSON 字符串值；范围仍在 filter 的前两项，用户条件只能追加在后面。
func TestBuilderCannotEscapeScope(t *testing.T) {
	t.Parallel()
	for _, text := range bypassTexts {
		q := &tc.LogQuery{FromMs: 1000, ToMs: 2000, Keyword: text, Filters: []tc.Filter{
			{Field: "cluster", Op: tc.OpIn, Values: []string{text, "other"}},
			{Field: "namespace", Op: tc.OpNe, Values: []string{text}},
			{Field: "labels.app", Op: tc.OpContains, Values: []string{text}},
			{Field: "pod", Op: tc.OpRegex, Values: []string{text}},
			{Field: "host", Op: tc.OpNotExists},
		}}
		ps, err := testBuilder.logQuery(oneGrant, q)
		if err != nil {
			t.Fatalf("%q: %v", text, err)
		}
		b := norm(t, ps.query()).(map[string]any)["bool"].(map[string]any)
		filter := b["filter"].([]any)
		if len(filter) != 5 {
			t.Fatalf("%q: filter has %d clauses, want range + scope + 3 user filters", text, len(filter))
		}
		wantJSON(t, text+" filter[:2]", filter[:2], `[`+rangeJSON+`,`+oneGrantJSON+`]`)
		js := string(mustMarshal(t, text))
		wantJSON(t, text+" user filters", filter[2:], `[
			{"terms":{"cluster":[`+js+`,"other"]}},
			{"wildcard":{"labels.app":{"value":`+string(mustMarshal(t, "*"+escapeWildcard(text)+"*"))+`}}},
			{"regexp":{"pod":{"value":`+js+`}}}]`)
		wantJSON(t, text+" must_not", b["must_not"], `[{"terms":{"kubernetes.namespace.keyword":[`+js+`]}},{"exists":{"field":"host"}}]`)
		wantJSON(t, text+" must", b["must"], `[{"match_phrase":{"message":{"query":`+js+`}}}]`)
	}
}

// 字段名只接受契约校验过的名字；标准字段键未映射时报错。
func TestFilterFieldNames(t *testing.T) {
	t.Parallel()
	for _, field := range []string{``, `a b`, `a"b`, `a*`, `_id`, `a,b`, `a:b`, `{"x":1}`, `1abc`, strings.Repeat("a", 129)} {
		_, _, err := testBuilder.filterClause(tc.Filter{Field: field, Op: tc.OpEq, Values: []string{"v"}})
		// _id 是合法字段名（下划线开头），其余都必须被拒绝。
		if (tc.ReasonOf(err) == tc.ReasonQueryInvalid) == (field == "_id") {
			t.Errorf("field %q: err = %v", field, err)
		}
	}
	b := builder{m: tc.Mapping{Time: "@timestamp"}, caps: testCaps}
	if _, _, err := b.filterClause(tc.Filter{Field: tc.StdCluster, Op: tc.OpEq, Values: []string{"v"}}); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		t.Errorf("unmapped std field: err = %v", err)
	}
	if _, _, err := testBuilder.filterClause(tc.Filter{Field: "cluster", Op: "like", Values: []string{"v"}}); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		t.Errorf("unknown operator: err = %v", err)
	}
}

func TestFilterTranslation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		f      tc.Filter
		negate bool
		want   string
	}{
		{tc.Filter{Field: "cluster", Op: tc.OpEq, Values: []string{"prod"}}, false, `{"terms":{"cluster":["prod"]}}`},
		// 标准字段键换成后端字段；text 字段落到 .keyword。
		{tc.Filter{Field: "service", Op: tc.OpIn, Values: []string{"a", "b"}}, false, `{"terms":{"service.keyword":["a","b"]}}`},
		{tc.Filter{Field: "service", Op: tc.OpNotIn, Values: []string{"a"}}, true, `{"terms":{"service.keyword":["a"]}}`},
		// 没有任何索引映射的字段：对它自己做 terms（匹配不到）。
		{tc.Filter{Field: "nope", Op: tc.OpEq, Values: []string{"x"}}, false, `{"terms":{"nope":["x"]}}`},
		// 只有 text、没有 .keyword：退到 match_phrase。
		{tc.Filter{Field: "note", Op: tc.OpEq, Values: []string{"disk full"}}, false, `{"match_phrase":{"note":{"query":"disk full"}}}`},
		{
			tc.Filter{Field: "note", Op: tc.OpIn, Values: []string{"a", "b"}},
			false,
			`{"bool":{"minimum_should_match":1,"should":[{"match_phrase":{"note":{"query":"a"}}},{"match_phrase":{"note":{"query":"b"}}}]}}`,
		},
		{tc.Filter{Field: "message", Op: tc.OpContains, Values: []string{"time*out"}}, false, `{"match_phrase":{"message":{"query":"time*out"}}}`},
		{tc.Filter{Field: "message", Op: tc.OpNotContains, Values: []string{"x"}}, true, `{"match_phrase":{"message":{"query":"x"}}}`},
		{tc.Filter{Field: "pod", Op: tc.OpContains, Values: []string{`a*b?c\d`}}, false, `{"wildcard":{"pod":{"value":"*a\\*b\\?c\\\\d*"}}}`},
		{tc.Filter{Field: "service", Op: tc.OpContains, Values: []string{"pay"}}, false, `{"wildcard":{"service.keyword":{"value":"*pay*"}}}`},
		{tc.Filter{Field: "note", Op: tc.OpContains, Values: []string{"pay"}}, false, `{"match_phrase":{"note":{"query":"pay"}}}`},
		{tc.Filter{Field: "service", Op: tc.OpRegex, Values: []string{"pay-.*"}}, false, `{"regexp":{"service.keyword":{"value":"pay-.*"}}}`},
		{tc.Filter{Field: "note", Op: tc.OpNotRegex, Values: []string{"a.*"}}, true, `{"regexp":{"note":{"value":"a.*"}}}`},
		{tc.Filter{Field: "trace_id", Op: tc.OpExists}, false, `{"exists":{"field":"trace_id"}}`},
	}
	for _, c := range cases {
		got, negate, err := testBuilder.filterClause(c.f)
		if err != nil || negate != c.negate {
			t.Errorf("%+v: negate = %v, err = %v", c.f, negate, err)
			continue
		}
		wantJSON(t, c.f.Field+" "+c.f.Op, got, c.want)
	}
}

func TestKeywordAndNative(t *testing.T) {
	t.Parallel()
	wantJSON(t, "text message", testBuilder.keyword("conn reset"), `{"match_phrase":{"message":{"query":"conn reset"}}}`)
	kw := builder{m: tc.Mapping{Time: "@timestamp", Message: "cluster"}, caps: testCaps}
	wantJSON(t, "keyword message", kw.keyword("a*b"), `{"wildcard":{"cluster":{"value":"*a\\*b*"}}}`)
	none := builder{m: tc.Mapping{Time: "@timestamp"}, caps: testCaps}
	wantJSON(t, "no message field", none.keyword("x"), `{"multi_match":{"query":"x","type":"phrase","lenient":true}}`)
	wantJSON(t, "native without message field", none.native("a:b"), `{"query_string":{"query":"a:b","analyze_wildcard":true,"lenient":true}}`)
	// 只有空白的原生查询 / 关键字 = 不加条件（范围照旧）。
	for _, q := range []*tc.LogQuery{{FromMs: 1000, ToMs: 2000, Native: "  "}, {FromMs: 1000, ToMs: 2000, Keyword: " \t"}} {
		ps, err := testBuilder.logQuery(oneGrant, q)
		if err != nil {
			t.Fatal(err)
		}
		wantJSON(t, "blank", ps.query(), `{"bool":{"filter":[`+rangeJSON+`,`+oneGrantJSON+`]}}`)
	}
}

// 翻页与排序：排除已给出的行放在 must_not（只会收窄），不动 filter。
func TestSearchBody(t *testing.T) {
	t.Parallel()
	p := &plan{timeField: "@timestamp", nanos: true, b: testBuilder}
	ps, _ := testBuilder.logQuery(oneGrant, &tc.LogQuery{FromMs: 1000, ToMs: 2000})
	cur := &cursor{V: 1, sortKey: sortKey{T: "1797069600000123456", I: "logs-1", Q: 7}, Seen: []string{"a", "b"}, N: 2}
	wantJSON(t, "desc page 2", p.searchBody(ps, 50, false, cur.after()), `{
		"size":50,"track_total_hits":false,"_source":true,
		"sort":[{"@timestamp":{"order":"desc","unmapped_type":"date","numeric_type":"date_nanos"}},{"_index":{"order":"desc"}},{"_seq_no":{"order":"desc"}}],
		"search_after":[1797069600000123456,"logs-1",8],
		"query":{"bool":{"filter":[`+rangeJSON+`,`+oneGrantJSON+`],
			"must_not":[{"bool":{"filter":[{"term":{"_index":"logs-1"}},{"ids":{"values":["a","b"]}}]}}]}}}`)
	// 纳秒排序值超出 float64 的精度：必须原样进请求体。
	if raw := string(mustMarshal(t, p.searchBody(ps, 1, false, cur.after()))); !strings.Contains(raw, `"search_after":[1797069600000123456,"logs-1",8]`) {
		t.Errorf("search_after lost precision: %s", raw)
	}
}
