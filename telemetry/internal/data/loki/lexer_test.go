package loki

import (
	"strings"
	"testing"
	"text/scanner"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// testScope 测试里注入的范围匹配器。
const testScope = `namespace=~"a|b"`

// lokiSelectors 用 Loki 词法分析器所用的同一个扫描器（text/scanner，缺省的 Go 记号模式）加上它对 # 注释
// 与 [ ] 的处理，独立地找出查询里的全部流选择器。它是本包扫描器的「对照组」：两者对花括号的判断必须一致。
// ok=false 表示花括号不成对。扫描器自己报的错（如不合法的数字字面量——Loki 会拒绝整条查询）不影响它
// 继续切记号，这里不管：要对照的只是「哪里是花括号」。
func lokiSelectors(src string) (selectors []string, ok bool) {
	var s scanner.Scanner
	s.Init(strings.NewReader(src))
	ok = true
	s.Error = func(*scanner.Scanner, string) {}
	open := -1
	for tok := s.Scan(); tok != scanner.EOF; tok = s.Scan() {
		switch tok {
		case '#':
			for next := s.Peek(); next != '\n' && next != scanner.EOF; next = s.Next() {
			}
		case '[':
			for r := s.Next(); r != ']' && r != scanner.EOF; r = s.Next() {
			}
		case '{':
			if open >= 0 {
				ok = false
			}
			open = s.Offset
		case '}':
			if open < 0 {
				return nil, false
			}
			selectors = append(selectors, src[open:s.Offset+1])
			open = -1
		}
	}
	return selectors, ok && open < 0
}

// assertScoped 断言 out 里（按 Loki 的扫描器看）恰有 want 个流选择器，且每一个都以范围匹配器结尾。
func assertScoped(t *testing.T, in, out string, want int) {
	t.Helper()
	sels, ok := lokiSelectors(out)
	if !ok || len(sels) != want {
		t.Fatalf("input %q → %q: Loki's scanner sees selectors %q (ok=%v), want %d", in, out, sels, ok, want)
	}
	for _, sel := range sels {
		if !strings.HasSuffix(sel, testScope+"}") {
			t.Fatalf("input %q → %q: selector %q does not carry the scope", in, out, sel)
		}
	}
}

func TestInjectScope(t *testing.T) {
	t.Parallel()
	const s = testScope
	cases := []struct{ in, want string }{
		{`{app="x"}`, `{app="x", ` + s + `}`},
		{`{}`, `{` + s + `}`},
		{`{ app = "x" }`, `{ app = "x", ` + s + `}`},
		// 字符串里的花括号、选择器样的文本不是选择器。
		{`{app="x"} |= "{evil=\"1\"}"`, `{app="x", ` + s + `} |= "{evil=\"1\"}"`},
		{"{app=\"x\"} |= `{namespace=\"kube-system\"}`", `{app="x", ` + s + "} |= `{namespace=\"kube-system\"}`"},
		{"{app=\"x\"} |= `\"` |= `}{`", `{app="x", ` + s + "} |= `\"` |= `}{`"},
		{`{app="x"} | line_format "{{.x}}"`, `{app="x", ` + s + `} | line_format "{{.x}}"`},
		{`{app="a}"} |= "b"`, `{app="a}", ` + s + `} |= "b"`},
		{`{app="x\"}"} != "}{"`, `{app="x\"}", ` + s + `} != "}{"`},
		{`{app="x\\"} |= "\\\"{"`, `{app="x\\", ` + s + `} |= "\\\"{"`},
		{`{app="{\x7d\175"}`, `{app="{\x7d\175", ` + s + `}`},
		// 用户自己写的同名匹配器（含反向的）保留，范围照样追加：合取之下只会更少。
		{`{app="x", namespace!="a", namespace="kube-system"}`, `{app="x", namespace!="a", namespace="kube-system", ` + s + `}`},
		{`{namespace=~".*"}`, `{namespace=~".*", ` + s + `}`},
		// 注释被丢掉：注释里的花括号不算，注入的匹配器也不会落进注释。
		{"{app=\"x\"} # {evil=\"1\"}\n|= \"a\" # trailing }", `{app="x", ` + s + `} |= "a"`},
		{"{app=\"x\" # }\n}", `{app="x", ` + s + `}`},
		{"{app=\"x\"} |= \"a\" # \" {", `{app="x", ` + s + `} |= "a"`},
		// 成对的外层括号去掉；管道里的括号保留。
		{`(({app="x"} | json | (a="1" or (b="2" and c!="3"))))`, `{app="x", ` + s + `} | json | (a="1" or (b="2" and c!="3"))`},
		{"{app=\"x\"}|logfmt --strict|line_format `{{.msg}}`", `{app="x", ` + s + "}|logfmt --strict|line_format `{{.msg}}`"},
		{`{app=~"a|b",pod!~"x.*"} !~ "foo" | json | latency > 10ms | size >= 1.5KB`, `{app=~"a|b",pod!~"x.*", ` + s + `} !~ "foo" | json | latency > 10ms | size >= 1.5KB`},
		{"{app=\"x\"}\n\t|> \"<_> error <_>\"\n\t| drop a, b=\"1\"", `{app="x", ` + s + `} |> "<_> error <_>" | drop a, b="1"`},
		{`{app="x"} |= "é 中文 \\"`, `{app="x", ` + s + `} |= "é 中文 \\"`},
	}
	for _, c := range cases {
		n, err := compileNative(c.in)
		if err != nil {
			t.Fatalf("compileNative(%q) = %v", c.in, err)
		}
		got := n.render(s)
		if got != c.want {
			t.Fatalf("render(%q)\n got %q\nwant %q", c.in, got, c.want)
		}
		assertScoped(t, c.in, got, 1)
		if sel := n.selector(s); !strings.HasPrefix(got, sel) || !strings.HasSuffix(sel, s+"}") {
			t.Fatalf("selector(%q) = %q", c.in, sel)
		}
		// 不受限时不注入，但照样归一。
		if plain := n.render(""); strings.Contains(plain, s) {
			t.Fatalf("render(%q, no scope) = %q", c.in, plain)
		}
	}
}

func TestRejectNonLogQueries(t *testing.T) {
	t.Parallel()
	cases := []string{
		// 指标查询的各种写法。
		`rate({app="x"}[5m])`,
		`count_over_time({app="x"} |= "a" [1m])`,
		`sum by (app) (rate({app="x"}[1m]))`,
		`sum(count_over_time({app="x"}[1m])) by (app)`,
		`topk(5, sum by (a) (rate({a="b"}[1m])))`,
		`quantile_over_time(0.9, {a="b"} | unwrap x [1m]) by (a)`,
		`label_replace(rate({a="b"}[1m]), "a", "b", "c", "d")`,
		`(rate({app="x"}[5m]))`,
		`{app="x"}[5m]`,
		`{app="x"} | unwrap latency [1m]`,
		`{app="x"} > 1`,
		`{app="x"} == 1`,
		`{app="x"} + 1`,
		`{app="x"} or {app="y"}`,
		`{app="x"} |= "a" or {b="c"}`,
		`{app="x"} {app="y"}`,
		`{app="x"} offset 5m`,
		`{app="x"} @ 1`,
		`({app="x"}) |= "a"`,
		`vector(1)`, `1 + 1`, `-1`, `app`, `|= "a"`, `"{app=\"x\"}"`,
		// 解析不了、或可能与 Loki 的词法产生分歧的输入。
		``, `   `, `# only a comment`, `()`,
		`{app="x"`, `{app="x"}}`, `}{`, `{{app="x"}}`, `{app="x"} | json | {`, `{app="x"} | json }`,
		`{app="x" |= "a"}`, `{app}`, `{app="x",}`, `{,app="x"}`, `{app=x}`, `{app=="x"}`, `{"app"="x"}`, `{app="x" pod="y"}`,
		`{app="x"} |= "unterminated`,
		"{app=\"x\"} |= \"a\nb\"",
		"{app=\"x\"} |= \"a\\\nb\"",
		`{app="x"} |= "\q"`, `{app="x"} |= "\'"`, `{app="x"} |= "\x4"`, `{app="x"} |= "\u12"`, `{app="x"} |= "\8"`, `{app="x"} |= "\`,
		"{app=\"x\"} |= `open",
		"{app=\"x\"} |= \"a\x00\"",
		`{app="x"} |= 'a'`,
		"{app=\"x\"} // \"\n |= \"a\" # \"",
		`{app="x"} /* { */`,
		`{app="x"} | é="1"`,
		"{app=\"x\"} |= \"a\"\u00a0",
		"\ufeff{app=\"x\"}",
		"{app=\"x\"} |= \"\xff\"",
		`{app="x"} |= "a" ; drop`,
		`{app="x"} | (a="1"`,
		`{app="x"} | a="1")`,
		`{app="x"} | a="1") | (b="2"`,
	}
	for _, in := range cases {
		if n, err := compileNative(in); err == nil {
			t.Fatalf("compileNative(%q) accepted → %q", in, n.render(testScope))
		} else if tc.ReasonOf(err) != tc.ReasonQueryInvalid {
			t.Fatalf("compileNative(%q) = %v, want %s", in, err, tc.ReasonQueryInvalid)
		}
	}
}

// 注入对任何通过扫描的输入都覆盖全部选择器——即便它不是日志查询（那样的查询随后会被 checkLog 拒绝，
// 这里验证的是「就算没拒绝，也没有选择器漏掉」）。
func TestInjectCoversEverySelector(t *testing.T) {
	t.Parallel()
	cases := map[string]int{
		`{a="1"} or {b="2"}`:                              2,
		`{a="1"} {} {c=~"d"}`:                             3,
		`sum(rate({a="1"} |= "{x}")) + sum(rate({}))`:     2,
		"{a=\"1\"} |= `{` unless {b=\"2\"} # {c=\"3\"}":   2,
		`({a="1"}) |= "}" and on (a) ({b="2", c!="3"})`:   2,
		`{a="1"}{b="2"}{c="3"}{d="4"}`:                    4,
		`count_over_time({a="1"} | line_format "{{.a}}")`: 1,
	}
	for in, want := range cases {
		n, err := parseNative(in)
		if err != nil {
			t.Fatalf("parseNative(%q) = %v", in, err)
		}
		if len(n.opens) != want {
			t.Fatalf("parseNative(%q) found %d selectors, want %d", in, len(n.opens), want)
		}
		assertScoped(t, in, n.render(testScope), want)
	}
}

// FuzzInjectScope 不变式：凡是被接受的原生查询，
//  1. Loki 的扫描器在原文里看到的也恰好是一个流选择器（两边对「哪里是选择器」没有分歧）；
//  2. 注入后的文本里恰有一个流选择器，且带范围匹配器；
//  3. 注入后的文本再过一遍仍被接受，且归一结果不变。
func FuzzInjectScope(f *testing.F) {
	for _, seed := range []string{
		`{app="x"}`, `{}`, `{app="x"} |= "{evil=\"1\"}"`, "{app=\"x\"} |= `{`", `{app="x"} | line_format "{{.x}}"`,
		"{app=\"x\"} # {\n|= \"a\"", `(({app="x"} | (a="1")))`, `rate({app="x"}[5m])`, `{a="1"} or {b="2"}`,
		`{app="x\\"} |= "\\\"{"`, "{app=\"x\"} // \"\n |= \"a\" # \"", `{app="x"} |= '{'`, `{app="x"} /* { */ |= "a"`,
		"{app=\"x\"} |= \"\\\n{\"", `{app="x"} |= "\x7b" | json`, "{a=`b`}", `{app="x"}|logfmt --strict`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		n, err := compileNative(in)
		if err != nil {
			return
		}
		if sels, ok := lokiSelectors(in); !ok || len(sels) != 1 {
			t.Fatalf("accepted %q but Loki's scanner sees selectors %q (ok=%v)", in, sels, ok)
		}
		out := n.render(testScope)
		assertScoped(t, in, out, 1)
		again, err := compileNative(out)
		if err != nil {
			t.Fatalf("output %q of %q is not accepted: %v", out, in, err)
		}
		if again.render("") != out {
			t.Fatalf("output %q of %q is not stable: %q", out, in, again.render(""))
		}
	})
}
