package notifycontract

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// 沙箱的绕过载荷：要么解析期被拒，要么执行期在限额内报错返回（而不是跑完或占满内存）。
func TestSandbox_Bypasses(t *testing.T) {
	t.Parallel()
	doubling := func(stmt string, n int) string {
		return `{{$a := "44444444"}}` + strings.Repeat(stmt, n) + `{{len $a}}`
	}
	var defines strings.Builder
	defines.WriteString(`{{define "t0"}}{{end}}`)
	for i := 1; i <= 40; i++ {
		defines.WriteString(`{{define "t` + string(rune('0'+i/10)) + string(rune('0'+i%10)) + `"}}{{template "t` +
			string(rune('0'+(i-1)/10)) + string(rune('0'+(i-1)%10)) + `" .}}{{template "t` +
			string(rune('0'+(i-1)/10)) + string(rune('0'+(i-1)%10)) + `" .}}{{end}}`)
	}
	defines.WriteString(`{{template "t40" .}}`)
	items := make([]any, 5000)
	// 分钟为 44：布局里的 "4" 每套一层翻一倍。
	at := time.Date(2026, 12, 7, 10, 44, 44, 0, time.UTC)
	data := map[string]any{
		"Count": 2_000_000_000, "EventTime": at,
		"Payload": map[string]any{"items": items, "boom": true, "big": strings.Repeat("x", 32<<10)},
	}
	nest := func(open, leaf, closing string, n int) string {
		return "{{len (" + strings.Repeat(open, n) + leaf + strings.Repeat(closing, n) + ")}}"
	}
	cases := []struct {
		name, text string
		parseErr   error // 非 nil：解析期必须以它拒绝
		execErr    error // 非 nil：执行期必须以它中止
	}{
		{name: "define doubling", text: defines.String(), parseErr: ErrTemplateDefine},
		{name: "self recursion", text: `{{template "t" .}}`, parseErr: ErrTemplateDefine},
		{name: "block", text: `{{block "b" .}}x{{end}}`, parseErr: ErrTemplateDefine},
		{name: "nested range through template", text: `{{define "r"}}{{range .Payload.items}}{{end}}{{end}}{{range .Payload.items}}{{template "r" $}}{{end}}`, parseErr: ErrTemplateDefine},
		{name: "template inside if", text: `{{if .Payload.boom}}{{template "t" .}}{{end}}`, parseErr: ErrTemplateDefine},
		{name: "nested range", text: `{{range .Payload.items}}{{range $.Payload.items}}{{end}}{{end}}`, parseErr: ErrNestedRange},
		{name: "huge literal range", text: `{{range 9000000000000000000}}{{end}}`, parseErr: ErrRangeCount},
		{name: "method call with args", text: `{{.EventTime.Format "2006"}}`, parseErr: ErrTemplateMethodCall},
		{name: "method call via variable", text: `{{$t := .EventTime}}{{$a := "4"}}{{$a = $t.Format $a}}`, parseErr: ErrTemplateMethodCall},
		{name: "method call via pipe", text: `{{"4" | .EventTime.Format}}`, parseErr: ErrTemplateMethodCall},
		{name: "method call in parens", text: `{{len (.EventTime.Format "4")}}`, parseErr: ErrTemplateMethodCall},
		{name: "method call chained", text: `{{(.EventTime.UTC).Format "4"}}`, parseErr: ErrTemplateMethodCall},
		{name: "method call in if", text: `{{if .EventTime.Format "4"}}x{{end}}`, parseErr: ErrTemplateMethodCall},
		{name: "long pipeline", text: `{{.Payload.big` + strings.Repeat(`|upper|lower`, 1250) + `}}`, parseErr: ErrTemplateActionTooLong},
		{name: "deep nesting", text: nest(`trunc (json `, `.Payload.big`, `) 99999`, 1200), parseErr: ErrTemplateActionTooLong},
		{name: "fmtTime layout nesting", text: nest(`fmtTime .EventTime (`, `fmtTime .EventTime "4"`, `)`, 12), execErr: errors.New("layout longer than")},
		{name: "fmtTime layout via variable", text: doubling(`{{$a = fmtTime $.EventTime $a}}`, 28), execErr: errors.New("layout longer than")},
		{name: "printf self concat", text: doubling(`{{$a = printf "%s%s" $a $a}}`, 32), execErr: ErrTemplateValueTooLarge},
		{name: "print self concat", text: doubling(`{{$a = print $a $a}}`, 32), execErr: ErrTemplateValueTooLarge},
		{name: "html self concat", text: doubling(`{{$a = html $a $a}}`, 32), execErr: ErrTemplateValueTooLarge},
		{name: "json self nesting", text: `{{$a := "\\\\\\\\"}}` + strings.Repeat(`{{$a = json $a}}`, 40), execErr: ErrTemplateValueTooLarge},
		{name: "printf width", text: `{{printf "%999999d" 1}}`, execErr: errors.New("width")},
		{name: "printf star", text: `{{printf "%*d" 999999 1}}`, execErr: errors.New("'*'")},
		{name: "printf arg index", text: `{{printf "%[1]v%[1]v" .Payload}}`, execErr: errors.New("argument indexes")},
		{name: "guarded bomb", text: `{{if .Payload.boom}}` + doubling(`{{$a = printf "%s%s" $a $a}}`, 32) + `{{end}}`, execErr: ErrTemplateValueTooLarge},
		{name: "silent range over data count", text: `{{range .Count}}{{end}}`, execErr: ErrTemplateTimeout},
		{name: "silent range body", text: `{{range .Count}}{{$x := 1}}{{end}}`, execErr: ErrTemplateTimeout},
		{name: "output cap", text: `{{range .Payload.items}}` + strings.Repeat("x", 100) + `{{end}}`, execErr: ErrTemplateOutputTooLarge},
	}
	for _, c := range cases {
		for _, engine := range []string{"text", "html"} {
			var (
				exec TemplateExecutor
				err  error
			)
			if engine == "html" {
				exec, err = ParseSandboxedHTML("t", c.text, "zero", TemplateFuncs())
			} else {
				exec, err = ParseSandboxedText("t", c.text, "zero", TemplateFuncs())
			}
			if c.parseErr != nil {
				if !errors.Is(err, c.parseErr) {
					t.Errorf("%s (%s): parse error = %v, want %v", c.name, engine, err, c.parseErr)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s (%s): parse: %v", c.name, engine, err)
				continue
			}
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			start := time.Now()
			_, err = ExecuteSandboxed(ctx, exec, data, 64<<10)
			cancel()
			if elapsed := time.Since(start); elapsed > 5*time.Second {
				t.Errorf("%s (%s): took %s, the limits did not stop it", c.name, engine, elapsed)
			}
			if err == nil || (!errors.Is(err, c.execErr) && !strings.Contains(err.Error(), c.execErr.Error())) {
				t.Errorf("%s (%s): exec error = %v, want %v", c.name, engine, err, c.execErr)
			}
		}
	}
}

// 合法模板不受沙箱影响：输出与不插检查点时一致。
func TestSandbox_LegitTemplates(t *testing.T) {
	t.Parallel()
	data := map[string]any{
		"Title": "t<b>", "Count": 2, "Severity": int32(2),
		"Samples": []map[string]any{{"title": "a"}, {"title": "b"}},
		"Payload": map[string]any{"host": "h1", "value": 3.14159},
	}
	cases := []struct{ text, want, wantHTML string }{
		{`{{.Title}}`, "t<b>", "t&lt;b&gt;"},
		{`{{if gt .Count 1}}{{range .Samples}}- {{.title}}
{{end}}{{end}}`, "- a\n- b\n", "- a\n- b\n"},
		{`{{range $i, $s := .Samples}}{{if $i}}, {{end}}{{$s.title}}{{else}}none{{end}}`, "a, b", "a, b"},
		{`{{printf "%.2f" .Payload.value}} {{severity .Severity | upper}}`, "3.14 WARNING", "3.14 WARNING"},
		{`{{with .Payload}}{{.host}}{{end}}{{$n := len .Samples}}{{$n}}`, "h12", "h12"},
		{`{{trunc (json .Payload) 9}}`, `{"host":"…`, `{&#34;host&#34;:&#34;…`},
		{`{{range .Samples}}{{if eq .title "a"}}{{continue}}{{end}}{{.title}}{{break}}{{end}}`, "b", "b"},
		{`<a href="/x?q={{.Payload.host}}">{{.Missing}}</a>`, `<a href="/x?q=h1"><no value></a>`, `<a href="/x?q=h1"></a>`},
	}
	for _, c := range cases {
		textT, err := ParseSandboxedText("t", c.text, "zero", TemplateFuncs())
		if err != nil {
			t.Fatalf("%s: parse: %v", c.text, err)
		}
		if got, err := ExecuteSandboxed(context.Background(), textT, data, 64<<10); err != nil || got != c.want {
			t.Errorf("%s (text) = %q, %v; want %q", c.text, got, err, c.want)
		}
		htmlT, err := ParseSandboxedHTML("t", c.text, "zero", TemplateFuncs())
		if err != nil {
			t.Fatalf("%s: html parse: %v", c.text, err)
		}
		if got, err := ExecuteSandboxed(context.Background(), htmlT, data, 64<<10); err != nil || got != c.wantHTML {
			t.Errorf("%s (html) = %q, %v; want %q", c.text, got, err, c.wantHTML)
		}
	}
}
