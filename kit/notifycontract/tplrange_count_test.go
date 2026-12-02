package notifycontract

import (
	"errors"
	"testing"
	"text/template"
)

// range 可以对整数迭代：能流进 range 的大数字面量（直接写、经变量、经 with、经 template 实参）一律拒绝；
// 小的字面量、以数据为界的整数、以及比较 / 截断里的普通数字不受影响。
func TestCheckRangeNesting_UnboundedCount(t *testing.T) {
	t.Parallel()
	parse := func(text string) *template.Template {
		t.Helper()
		tpl, err := template.New("t").Funcs(TemplateFuncs()).Parse(text)
		if err != nil {
			t.Fatalf("parse %q: %v", text, err)
		}
		return tpl
	}
	for _, text := range []string{
		`{{range 9000000000000000000}}{{end}}`,
		`{{range 9e18}}{{end}}`,
		`{{range (1001)}}x{{end}}`,
		`{{$n := 5000000}}{{range $n}}{{end}}`,
		`{{$n := 1}}{{$n = 5000000}}{{range $n}}{{end}}`,
		`{{with 5000000}}{{range .}}{{end}}{{end}}`,
		`{{define "r"}}{{range .}}{{end}}{{end}}{{template "r" 5000000}}`,
		`{{if $n := 5000000}}{{range $n}}{{end}}{{end}}`,
		`{{range $i := 2000}}{{end}}`,
	} {
		if err := CheckRangeNesting(TextTrees(parse(text))); !errors.Is(err, ErrRangeCount) {
			t.Errorf("%s: error = %v, want ErrRangeCount", text, err)
		}
	}
	for _, text := range []string{
		`{{range 3}}x{{end}}`,
		`{{range .Samples}}{{.}}{{end}}`,
		`{{range .Count}}x{{end}}`,
		`{{range len .Samples}}x{{end}}`,
		`{{if gt .Count 5000000}}many{{end}}`,
		`{{trunc .Title 200}}{{trunc .Title 20000}}`,
		`{{$n := 100}}{{range $n}}x{{end}}`,
		`{{with .Payload}}{{.}}{{end}}`,
	} {
		if err := CheckRangeNesting(TextTrees(parse(text))); err != nil {
			t.Errorf("%s: error = %v, want it accepted", text, err)
		}
	}
}
