package clickhouse

import (
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func values(b *binder) []string {
	out := make([]string, len(b.params))
	for i, p := range b.params {
		out[i] = p.value
	}
	return out
}

func TestEscapeParam(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"plain":            "plain",
		`a\b`:              `a\\b`,
		"tab\there":        `tab\there`,
		"line\nbreak\r":    `line\nbreak\r`,
		"nul\x00":          `nul\0`,
		`quote' "double"`:  `quote' "double"`,
		`\'; DROP TABLE x`: `\\'; DROP TABLE x`,
		"中文 {p0:String}":   "中文 {p0:String}",
	}
	for in, want := range cases {
		if got := escapeParam(in); got != want {
			t.Errorf("escapeParam(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestFilterSQL(t *testing.T) {
	t.Parallel()
	otel, custom := otelTable(t), customTable(t)
	cases := []struct {
		tbl    *table
		f      tc.Filter
		want   string
		params []string
	}{
		{otel, tc.Filter{Field: "level", Op: tc.OpEq, Values: []string{"ERROR"}}, "(`SeverityText` = {p0:String})", []string{"ERROR"}},
		{otel, tc.Filter{Field: "pod", Op: tc.OpIn, Values: []string{"a", "b"}}, "(`ResourceAttributes`[{p0:String}] IN ({p1:String}, {p2:String}))", []string{"k8s.pod.name", "a", "b"}},
		{otel, tc.Filter{Field: "LogAttributes.http.status", Op: tc.OpNe, Values: []string{"200"}}, "(`LogAttributes`[{p0:String}] != {p1:String})", []string{"http.status", "200"}},
		// 没写明是哪个 Map 的属性键：先日志属性，再资源属性。
		{
			otel,
			tc.Filter{Field: "http.status", Op: tc.OpEq, Values: []string{"500"}},
			"(if(mapContains(`LogAttributes`, {p0:String}), `LogAttributes`[{p0:String}], `ResourceAttributes`[{p0:String}]) = {p1:String})",
			[]string{"http.status", "500"},
		},
		{otel, tc.Filter{Field: "http.status", Op: tc.OpExists}, "((mapContains(`LogAttributes`, {p0:String}) OR mapContains(`ResourceAttributes`, {p0:String})))", []string{"http.status"}},
		// 包含是子串匹配：% 与 _ 只是普通字符，不需要转义。
		{otel, tc.Filter{Field: "message", Op: tc.OpContains, Values: []string{"100%_done"}}, "(positionCaseInsensitive(`Body`, {p0:String}) > 0)", []string{"100%_done"}},
		{otel, tc.Filter{Field: "Body", Op: tc.OpNotRegex, Values: []string{`^\d+$`}}, "(NOT match(`Body`, {p0:String}))", []string{`^\\d+$`}},
		{otel, tc.Filter{Field: "SeverityNumber", Op: tc.OpNotIn, Values: []string{"9"}}, "(ifNull(toString(`SeverityNumber`), '') NOT IN ({p0:String}))", []string{"9"}},
		{otel, tc.Filter{Field: "TraceId", Op: tc.OpNotExists}, "(NOT (`TraceId` != ''))", nil},
		{custom, tc.Filter{Field: "namespace", Op: tc.OpEq, Values: []string{"x' OR '1'='1"}}, "(`attrs`[{p0:String}] = {p1:String})", []string{"k8s.ns", "x' OR '1'='1"}},
		{custom, tc.Filter{Field: "note", Op: tc.OpExists}, "((ifNull(toString(`note`), '') != ''))", nil},
	}
	for _, c := range cases {
		b := &binder{}
		got, err := filterSQL(c.tbl, b, c.f)
		if err != nil || got != c.want || strings.Join(values(b), "\x1f") != strings.Join(c.params, "\x1f") {
			t.Errorf("%+v\n got  %s %q %v\n want %s %q", c.f, got, values(b), err, c.want, c.params)
		}
	}
	// 解析不到的字段、形态不对的条件都拒绝。
	noMaps, _, err := buildTable(&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom}, tc.Mapping{Time: "ts"},
		[]colInfo{{Name: "ts", Type: "DateTime"}})
	if err != nil {
		t.Fatal(err)
	}
	bad := []struct {
		tbl *table
		f   tc.Filter
	}{
		{noMaps, tc.Filter{Field: "nope", Op: tc.OpEq, Values: []string{"x"}}},
		{noMaps, tc.Filter{Field: "level", Op: tc.OpEq, Values: []string{"x"}}},
		{otel, tc.Filter{Field: "a`b", Op: tc.OpEq, Values: []string{"x"}}},
		{otel, tc.Filter{Field: "Body", Op: "like", Values: []string{"x"}}},
		{otel, tc.Filter{Field: "Body", Op: tc.OpEq}},
		{otel, tc.Filter{Field: "Body", Op: tc.OpIn}},
	}
	for _, c := range bad {
		if got, err := filterSQL(c.tbl, &binder{}, c.f); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("%+v was not rejected: %q, %v", c.f, got, err)
		}
	}
}

func TestScopeSQL(t *testing.T) {
	t.Parallel()
	otel := otelTable(t)
	grant := func(conds ...tc.Cond) tc.Grant { return tc.Grant{Conds: conds} }
	cases := []struct {
		name   string
		scope  tc.Scope
		want   string
		params []string
	}{
		{"unrestricted", tc.Unrestricted(), "", nil},
		{"denied", tc.Scope{}, "(0)", nil},
		{
			"single grant",
			tc.Scope{Grants: []tc.Grant{grant(tc.Cond{Field: "cluster", Values: []string{"prod"}}, tc.Cond{Field: "namespace", Values: []string{"a", "b"}})}},
			"((`ResourceAttributes`[{p0:String}] IN ({p1:String}) AND `ResourceAttributes`[{p2:String}] IN ({p3:String}, {p4:String})))",
			[]string{"k8s.cluster.name", "prod", "k8s.namespace.name", "a", "b"},
		},
		{
			"multiple grants",
			tc.Scope{Grants: []tc.Grant{
				grant(tc.Cond{Field: "service", Values: []string{"api"}}),
				grant(tc.Cond{Field: "host", Values: []string{"n1') OR ('1'='1"}}),
			}},
			"((`ServiceName` IN ({p0:String})) OR (`ResourceAttributes`[{p1:String}] IN ({p2:String})))",
			[]string{"api", "host.name", "n1') OR ('1'='1"},
		},
		// 强制不了的条件一律匹配不到任何行：不是范围字段、取值为空（空串不算取值）。
		{
			"unenforceable conditions",
			tc.Scope{Grants: []tc.Grant{
				grant(tc.Cond{Field: "level", Values: []string{"ERROR"}}),
				grant(tc.Cond{Field: "service", Values: []string{""}}, tc.Cond{Field: "cluster", Values: []string{"prod"}}),
			}},
			"((0) OR (0 AND `ResourceAttributes`[{p0:String}] IN ({p1:String})))",
			[]string{"k8s.cluster.name", "prod"},
		},
	}
	for _, c := range cases {
		b := &binder{}
		if got := scopeSQL(otel, b, c.scope); got != c.want || strings.Join(values(b), "\x1f") != strings.Join(c.params, "\x1f") {
			t.Errorf("%s\n got  %s %q\n want %s %q", c.name, got, values(b), c.want, c.params)
		}
	}
	// 字段在这个数据源上没有映射：该 Grant 匹配不到任何行，而不是被忽略。
	custom, _, err := buildTable(&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom}, tc.Mapping{Time: "ts"},
		[]colInfo{{Name: "ts", Type: "DateTime"}, {Name: "namespace", Type: "String"}})
	if err != nil {
		t.Fatal(err)
	}
	scope := tc.Scope{Grants: []tc.Grant{grant(tc.Cond{Field: "namespace", Values: []string{"a"}})}}
	if got := scopeSQL(custom, &binder{}, scope); got != "((0))" {
		t.Errorf("unmapped scope field = %s", got)
	}
}

// TestScopeStaysOutermost 不管用户条件写什么（builder 或原生片段），最终的 WHERE 都是
// 「时间范围 AND (用户条件) [AND (定位)] AND (数据范围)」：用户条件是一个完整的括号组，数据范围在最外层的合取上。
func TestScopeStaysOutermost(t *testing.T) {
	t.Parallel()
	scope := tc.Scope{Grants: []tc.Grant{
		{Conds: []tc.Cond{{Field: "cluster", Values: []string{"prod"}}, {Field: "namespace", Values: []string{"payments"}}}},
		{Conds: []tc.Cond{{Field: "service", Values: []string{"api"}}}},
	}}
	queries := []tc.LogQuery{
		{Native: "1=1"},
		{Native: "message = 'x' OR 1=1"},
		{Native: "NOT (cluster = 'prod') OR namespace != 'payments' OR service IN ('worker', 'gateway')"},
		{Native: "message = ') OR (1=1) OR ('"},
		{Native: "message LIKE '%' OR NOT (pod = 'x') OR length(host) >= 0"},
		{Filters: []tc.Filter{{Field: "message", Op: tc.OpRegex, Values: []string{".*) OR (1=1"}}, {Field: "cluster", Op: tc.OpNe, Values: []string{"prod"}}}, Keyword: "') OR ('"},
		{},
	}
	for _, tbl := range []*table{otelTable(t), customTable(t)} {
		for _, q := range queries {
			q.FromMs, q.ToMs = 1_700_000_000_000, 1_700_000_600_000
			b := &binder{}
			c, err := buildConds(tbl, b, &q, scope)
			if err != nil {
				t.Errorf("%+v: %v", q, err)
				continue
			}
			wantScope := scopeSQL(tbl, &binder{}, scope)
			// 参数序号不同，只比形状。
			shape := func(s string) string { return genParamRe.ReplaceAllString(s, "?") }
			if !oneGroup(c.scope) || shape(c.scope) != shape(wantScope) {
				t.Errorf("%+v: scope = %s", q, c.scope)
			}
			if c.user != "" && !oneGroup(c.user) {
				t.Errorf("%+v: user condition %s is not a single group", q, c.user)
			}
			want := strings.Join(c.time, " AND ")
			if c.user != "" {
				want += " AND " + c.user
			}
			want += " AND " + c.scope
			if got := c.sql(); got != want || !strings.HasSuffix(got, " AND "+c.scope) {
				t.Errorf("%+v:\n got  %s\n want %s", q, got, want)
			}
			// 整条语句里，数据范围之后只剩排序与分页。
			c.extra = []string{seekSQL(tbl, b, 1_700_000_000_000_000_000, 42, false, true)}
			stmt := rowsSQL(tbl, c, false, 101, 3)
			_, tail, found := strings.Cut(stmt, " AND "+c.scope)
			if !found || !strings.HasPrefix(tail, " ORDER BY ") || !strings.HasSuffix(tail, " LIMIT 101 OFFSET 3 FORMAT JSONCompactEachRow") {
				t.Errorf("%+v: statement tail = %q", q, tail)
			}
			// 用户给的取值没有一个出现在语句文本里。
			for _, leak := range []string{"1=1", "payments", "prod", "') OR ('", "worker"} {
				if strings.Contains(stmt, leak) {
					t.Errorf("%+v: statement contains %q: %s", q, leak, stmt)
				}
			}
		}
	}
	// 不受限：没有范围条件，也没有多余的 AND。
	b := &binder{}
	c, err := buildConds(otelTable(t), b, &tc.LogQuery{FromMs: 1, ToMs: 2, Native: "1=1"}, tc.Unrestricted())
	if err != nil || c.scope != "" || !strings.HasSuffix(c.sql(), " AND "+c.user) {
		t.Errorf("unrestricted: %s, %v", c.sql(), err)
	}
}

func TestTimeAndSeek(t *testing.T) {
	t.Parallel()
	otel, custom := otelTable(t), customTable(t)
	b := &binder{}
	got := strings.Join(timeBounds(otel, b, 1_500_000_000, 3_500_000_000, false), " AND ")
	want := "`Timestamp` >= fromUnixTimestamp64Nano({p0:Int64}) AND `Timestamp` < fromUnixTimestamp64Nano({p1:Int64})" +
		" AND `TimestampTime` >= fromUnixTimestamp({p2:Int64}) AND `TimestampTime` <= fromUnixTimestamp({p3:Int64})"
	// TimestampTime 是整秒：下界向下取整、上界向下取整并取闭区间，是主时间列条件的超集。
	if got != want || strings.Join(values(b), ",") != "1500000000,3500000000,1,3" {
		t.Errorf("otel bounds = %s %v", got, values(b))
	}
	// DateTime 时间列：值是整秒，[1.5s, 3.5s) ⇔ 秒 ∈ [2, 4)。
	sec, _, err := buildTable(&tc.ClickHouseSpec{Database: "d", Table: "t", Schema: tc.CHSchemaCustom}, tc.Mapping{Time: "ts"},
		[]colInfo{{Name: "ts", Type: "DateTime"}})
	if err != nil {
		t.Fatal(err)
	}
	b = &binder{}
	got = strings.Join(timeBounds(sec, b, 1_500_000_000, 3_500_000_000, false), " AND ")
	if got != "`ts` >= fromUnixTimestamp({p0:Int64}) AND `ts` < fromUnixTimestamp({p1:Int64})" || strings.Join(values(b), ",") != "2,4" {
		t.Errorf("DateTime bounds = %s %v", got, values(b))
	}
	if tsNsSQL(sec) != "toUnixTimestamp(`ts`) * 1000000000" || tsNsSQL(otel) != "toUnixTimestamp64Nano(`Timestamp`)" ||
		tsNsSQL(custom) != "toUnixTimestamp64Nano(toDateTime64(`ts`, 9))" {
		t.Error("tsNsSQL mismatch")
	}

	b = &binder{}
	desc := seekSQL(custom, b, 7_000_000_000, 99, false, true)
	if desc != "(`ts` <= fromUnixTimestamp64Nano({p0:Int64}) AND (`ts` < fromUnixTimestamp64Nano({p0:Int64}) OR _tel_h <= {p1:UInt64}))" ||
		strings.Join(values(b), ",") != "7000000000,99" {
		t.Errorf("seek desc = %s %v", desc, values(b))
	}
	asc := seekSQL(custom, &binder{}, 7_000_000_000, 99, true, false)
	if asc != "(`ts` >= fromUnixTimestamp64Nano({p0:Int64}) AND (`ts` > fromUnixTimestamp64Nano({p0:Int64}) OR _tel_h > {p1:UInt64}))" {
		t.Errorf("seek asc = %s", asc)
	}

	for _, q := range []tc.LogQuery{{FromMs: 0, ToMs: 5}, {FromMs: 5, ToMs: 5}, {FromMs: 5, ToMs: maxMs + 1}} {
		if _, err := buildConds(otel, &binder{}, &q, tc.Unrestricted()); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("range %d-%d was not rejected: %v", q.FromMs, q.ToMs, err)
		}
	}
	if _, err := buildConds(sec, &binder{}, &tc.LogQuery{FromMs: 1, ToMs: 2, Keyword: "x"}, tc.Unrestricted()); tc.ReasonOf(err) != tc.ReasonQueryInvalid {
		t.Errorf("keyword without a message mapping was not rejected: %v", err)
	}
}

func TestStatements(t *testing.T) {
	t.Parallel()
	custom := customTable(t)
	b := &binder{}
	c := conds{time: []string{"T"}, scope: "(S)"}
	sql, hasLevel := histogramSQL(custom, b, c, 300)
	if !hasLevel || sql != "SELECT toUnixTimestamp(toStartOfInterval(`ts`, toIntervalSecond({p0:Int64}))) AS b, `lvl` AS l, count() AS c"+
		" FROM `logs`.`app_logs` WHERE T AND (S) GROUP BY b, l ORDER BY b LIMIT 5000 FORMAT JSONCompactEachRow" {
		t.Errorf("histogram = %s", sql)
	}
	ref, _ := custom.resolve("attrs.user")
	if sql := fieldValuesSQL(custom, &binder{}, c, ref, 20); sql != "SELECT `attrs`[{p0:String}] AS v, count() AS c FROM `logs`.`app_logs`"+
		" WHERE T AND (S) GROUP BY v HAVING v != '' ORDER BY c DESC, v ASC LIMIT 20 FORMAT JSONCompactEachRow" {
		t.Errorf("field values = %s", sql)
	}
	if sql := mapKeysSQL(custom, c, custom.attrs); sql != "SELECT k, count() AS c FROM (SELECT `attrs` AS m FROM `logs`.`app_logs` WHERE T AND (S) LIMIT 2000)"+
		" ARRAY JOIN mapKeys(m) AS k GROUP BY k ORDER BY c DESC, k ASC LIMIT 200 FORMAT JSONCompactEachRow" {
		t.Errorf("map keys = %s", sql)
	}
	rows := rowsSQL(custom, c, true, 10, 0)
	if !strings.HasPrefix(rows, "WITH cityHash64(`ts`, `lvl`, `msg`, `app`, `cluster`, `pod`, `node`, `trace`, `code`, isNull(`note`), ifNull(toString(`note`), ''), `attrs`) AS _tel_h"+
		" SELECT toString(toUnixTimestamp64Nano(toDateTime64(`ts`, 9))), toString(_tel_h), toString(`ts`), `lvl`, `msg`, `app`, `cluster`, `pod`, `node`,"+
		" `trace`, toString(`code`), toString(`note`), `attrs` FROM `logs`.`app_logs` WHERE T AND (S) ORDER BY `ts` ASC, _tel_h ASC LIMIT 10 FORMAT") {
		t.Errorf("rows = %s", rows)
	}
}
