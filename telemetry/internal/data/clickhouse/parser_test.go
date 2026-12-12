package clickhouse

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

var (
	genIdentRe = regexp.MustCompile("`([A-Za-z0-9_.@/-]+)`")
	genParamRe = regexp.MustCompile(`\{p\d+:(String|Int64|Float64)\}`)
	genRestRe  = regexp.MustCompile(`^[A-Za-z0-9 (),\[\]=!<>]*$`)
	genWordRe  = regexp.MustCompile(`[A-Za-z0-9]+`)
)

// oneGroup 报告 s 是否恰好是一个括号组：以 ( 开头、以与之配对的 ) 结尾，中途深度不归零。
func oneGroup(s string) bool {
	if !strings.HasPrefix(s, "(") || !strings.HasSuffix(s, ")") {
		return false
	}
	depth := 0
	for i, c := range s {
		switch c {
		case '(':
			depth++
		case ')':
			depth--
			if depth < 0 || (depth == 0 && i != len(s)-1) {
				return false
			}
		}
	}
	return depth == 0
}

// assertGenerated 检查从片段生成的条件只由这些东西组成：表里真实存在的列（反引号引用）、参数占位符、
// 白名单函数名、片段语法的关键字、比较运算符与括号——也就是说用户的原文没有任何一段原样进入语句。
func assertGenerated(t *testing.T, tbl *table, src, sql string) {
	t.Helper()
	if !oneGroup(sql) {
		t.Errorf("%q → %q is not a single parenthesised group", src, sql)
	}
	for _, m := range genIdentRe.FindAllStringSubmatch(sql, -1) {
		if tbl.byName[m[1]] == nil {
			t.Errorf("%q → %q refers to %q, which is not a column", src, sql, m[1])
		}
	}
	rest := genParamRe.ReplaceAllString(genIdentRe.ReplaceAllString(sql, ""), "")
	if !genRestRe.MatchString(rest) {
		t.Errorf("%q → %q has unexpected characters: %q", src, sql, rest)
	}
	allowed := append([]string{"AND", "OR", "NOT", "LIKE", "ILIKE", "IN", "if", "mapContains"}, NativeFunctions()...)
	for _, w := range genWordRe.FindAllString(rest, -1) {
		if !slices.Contains(allowed, w) {
			t.Errorf("%q → %q has unexpected word %q", src, sql, w)
		}
	}
}

func TestNativeAccepted(t *testing.T) {
	t.Parallel()
	tbl := otelTable(t)
	cases := []struct {
		src    string
		want   string
		params []string
	}{
		{"SeverityText = 'ERROR'", "(`SeverityText` = {p0:String})", []string{"ERROR"}},
		{
			"level='error' and (Body like '%timeout%' or Body ILIKE 'x')",
			"((`SeverityText` = {p0:String}) AND ((`Body` LIKE {p1:String}) OR (`Body` ILIKE {p2:String})))",
			[]string{"error", "%timeout%", "x"},
		},
		{
			"ResourceAttributes['k8s.pod.name'] IN ('a','b') AND NOT SeverityNumber >= 17",
			"((`ResourceAttributes`[{p0:String}] IN ({p1:String}, {p2:String})) AND (NOT (`SeverityNumber` >= {p3:Int64})))",
			[]string{"k8s.pod.name", "a", "b", "17"},
		},
		// 标准字段键落在 Map 键上。
		{"namespace != 'kube-system'", "(`ResourceAttributes`[{p0:String}] != {p1:String})", []string{"k8s.namespace.name", "kube-system"}},
		// 函数名大小写变体：按白名单匹配，生成规范写法。
		{`LOWER(Body) = 'x' AND Match(Body, '^a\\d+$')`, "((lower(`Body`) = {p0:String}) AND match(`Body`, {p1:String}))", []string{"x", `^a\\d+$`}},
		{"JSONEXTRACTSTRING(Body, 'a', 'b') == 'c'", "(JSONExtractString(`Body`, {p0:String}, {p1:String}) = {p2:String})", []string{"a", "b", "c"}},
		{"mapContains(LogAttributes, 'k')", "(mapContains(`LogAttributes`, {p0:String}))", []string{"k"}},
		// 恒真条件本身合法：它只在用户条件的括号里，松动不了外层的数据范围。
		{"1=1", "({p0:Int64} = {p1:Int64})", []string{"1", "1"}},
		{"TraceFlags NOT IN (1, -2, 3.5, 1e3)", "(`TraceFlags` NOT IN ({p0:Int64}, {p1:Int64}, {p2:Float64}, {p3:Float64}))", []string{"1", "-2", "3.5", "1000"}},
		{"`Body` <> 'it''s' or \"Body\" not like 'a\\%'", "((`Body` != {p0:String}) OR (`Body` NOT LIKE {p1:String}))", []string{"it's", `a\\%`}},
		// 引号、注释记号、关键字出现在字符串里：只是取值，整个进参数。
		{"Body = 'x'' OR 1=1 --'", "(`Body` = {p0:String})", []string{"x' OR 1=1 --"}},
		{`Body = 'abc\' OR 1=1 --'`, "(`Body` = {p0:String})", []string{"abc' OR 1=1 --"}},
		{"Body = '’ OR ‘1’=‘1; DROP TABLE x /* */'", "(`Body` = {p0:String})", []string{"’ OR ‘1’=‘1; DROP TABLE x /* */"}},
		{"Body = '{p9:String}\tx\ny'", "(`Body` = {p0:String})", []string{`{p9:String}\tx\ny`}},
		{"((((Body = 'a'))))", "(`Body` = {p0:String})", []string{"a"}},
	}
	for _, c := range cases {
		b := &binder{}
		got, err := nativeSQL(tbl, b, c.src)
		if err != nil {
			t.Errorf("%q: %v", c.src, err)
			continue
		}
		var params []string
		for _, p := range b.params {
			params = append(params, p.value)
		}
		if got != c.want || !slices.Equal(params, c.params) {
			t.Errorf("%q\n got  %s %q\n want %s %q", c.src, got, params, c.want, c.params)
		}
		assertGenerated(t, tbl, c.src, got)
	}
}

func TestNativeRejected(t *testing.T) {
	t.Parallel()
	tbl := otelTable(t)
	deep := func(open, body, closing string, n int) string {
		return strings.Repeat(open, n) + body + strings.Repeat(closing, n)
	}
	cases := []string{
		// 括号逃逸、多语句、注释
		"1=1) OR (1=1", "(1=1", "1=1)", "Body = 'a') OR ('1'='1",
		"SeverityText = 'a'; DROP TABLE otel_logs", "Body = 'a' ;", ";",
		"Body = 'a' /* c */", "Body = 'a' /*", "Body = 'a' -- c", "Body = 'a' --", "Body = 'a' # c",
		// 子查询与语句关键字
		"Body IN (SELECT Body FROM otel_logs)", "(SELECT 1) = 1", "Body = (SELECT 'x')", "select", "SELECT 1",
		"1=1 UNION SELECT 1", "1=1 UNION ALL SELECT name FROM system.users", "Body = 'a' OR EXISTS (SELECT 1)",
		"Body = 'a' FORMAT JSON", "Body = 'a' SETTINGS readonly = 0", "Body = 'a' INTO OUTFILE 'x'", "1=1 LIMIT 10",
		"1=1 ORDER BY 1", "Body = 'a' GROUP BY Body", "WITH 1 AS x", "CASE WHEN 1=1 THEN 1 END", "Body IS NULL",
		"Body BETWEEN 'a' AND 'b'",
		// 引号：未闭合、反斜杠收尾、Unicode 引号、其它引用方式
		"Body = 'abc", `Body = 'abc\'`, `Body = '\`, "Body = ’x’", "Body = ‘x’ OR 1=1", "Body = ＇x＇", "Body = $$a$$",
		"Body = `abc", `Body = "abc`, "Body = 'a'\x00", "Body = '\xff' \xff",
		// 别的表 / 库的引用、未知列
		"system.tables.name = 'x'", "name IN (system.one)", "otel.otel_logs.Body = 'x'", "`system.users` = 'x'",
		"Unknown = 1", `"nope" = 'x'`, "`select` = 1", "Computed = 'x'", "`bad``name` = 'x'",
		// 白名单之外的函数（含大小写变体）
		"sleep(3) = 0", "SLEEP(3)", "Sleep(3) = 0", "file('/etc/passwd') = ''", "url('http://x', CSV) = ''",
		"remote('h', system.one) = 1", "currentUser() = 'x'", "getSetting('readonly') = 1", "dictGet('a', 'b', 1) = 1",
		"throwIf(1=1)", "toString(sleep(1)) = '0'", "lower(file('x')) = ''", "in(1, 2)", "and(1, 1)",
		// 函数的参数个数、下标的用法
		"lower() = ''", "lower(Body, Body) = ''", "match(Body) = 1", "Body[1] = 'x'", "LogAttributes[Body] = 'x'",
		"SeverityNumber['a'] = 'x'", "Body['a'] = 'x'", "LogAttributes['a']['b'] = 'x'",
		// 嵌套过深、过长、空
		deep("(", "1=1", ")", 40), deep("NOT ", "1=1", "", 40), deep("lower(", "Body", ")", 40) + " = 'x'",
		"Body = '" + strings.Repeat("a", tc.MaxNativeBytes) + "'", "", "   ",
		// 语法残缺、算术、占位符、其它记号
		"Body = 'a' AND", "AND Body = 'a'", "Body = = 'a'", "Body = 'a' Body = 'b'", "Body LIKE", "Body NOT 'a'",
		"Body = 'a' NOT", "1 + 1 = 2", "Body || 'x' = 'y'", "0x1F = 31", "1abc = 1", "1. = 1", "- Body = 1", "1 - 1 = 0",
		"Body = {p0:String}", "Body = 'a' OR {x:String} = 'b'", "Body = 'a' ? 1 : 2", "Body::String = 'a'", "*", "Body = *",
		"Body IN ()", "Body IN ('a',)", "Body IN (Body)", "Body IN 'a'", "Body IN (('a'))",
		"Body IN (" + strings.Repeat("1,", 250) + "1)",
	}
	for _, src := range cases {
		b := &binder{}
		got, err := nativeSQL(tbl, b, src)
		if tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Errorf("%q was not rejected: %q, %v", clip(src), got, err)
		}
	}
}

// TestNativeNeverLeaksSource 任取一些带危险内容的片段：要么被拒绝，要么生成的条件通过 assertGenerated。
func TestNativeNeverLeaksSource(t *testing.T) {
	t.Parallel()
	tbl := otelTable(t)
	fragments := []string{
		"Body", "'x'", "1", "=", "OR", "AND", "NOT", "(", ")", "IN", "LIKE", "lower", ",", "[", "]", "'; DROP TABLE x; --'",
		"SELECT", "UNION", ";", "--", "/*", "LogAttributes", "['k']", "system", ".", "`Body`", "\"Body\"", "’", "-", "1e9",
	}
	// 确定性的伪随机组合（线性同余），不依赖随机种子。
	seed := uint32(20261212)
	next := func(n int) int {
		seed = seed*1664525 + 1013904223
		return int(seed>>8) % n
	}
	accepted := 0
	for i := 0; i < 20000; i++ {
		var sb strings.Builder
		for j, n := 0, 1+next(9); j < n; j++ {
			sb.WriteString(fragments[next(len(fragments))])
			sb.WriteByte(' ')
		}
		src := sb.String()
		got, err := nativeSQL(tbl, &binder{}, src)
		if err != nil {
			if tc.ReasonOf(err) != tc.ReasonQueryInvalid {
				t.Fatalf("%q: unexpected error %v", src, err)
			}
			continue
		}
		accepted++
		assertGenerated(t, tbl, src, got)
	}
	if accepted == 0 {
		t.Fatal("no combination was accepted; the test exercises nothing")
	}
}
