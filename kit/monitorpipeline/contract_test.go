// 契约向量：固定输入 → 固定输出，锁定 monitorpipeline 对外的全部语义。
//
// core 的模拟触发（biz）与监控数据面（backend/monitor）共用这一个引擎，两端都依赖这里的每一个结论：
// 改写结果进指纹、关联 / 条件丢弃 / 资源范围决定事件是否产生、抑制与升级决定是否通知。任何一个向量
// 失败都意味着行为发生了变化，必须两端一起评估、协调后再动，不能只改向量让测试通过；确需改变语义时
// 再有意地更新对应向量。向量只用导出 API（黑盒），与各文件的单元测试有少量重叠是有意的：这里是一份
// 集中、稳定的黄金集。
package monitorpipeline_test

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
	mp "github.com/lanyulei/reborn/backend/kit/monitorpipeline"
)

type labelSet = map[string]string

// contractIndex 共用的资源索引：h2 / vm1 同名（消歧靠模型）、h2 处于维护态、sw1 没有环境与负责人。
func contractIndex() *mp.CIIndex {
	return mp.NewCIIndex([]mp.CI{
		{ID: "h1", ModelCode: "host", Name: "web-01", Env: "prod", Owner: "u1", Tags: []string{"core", "dmz zone"}, Attrs: map[string][]string{"ip": {"10.0.0.1", "192.168.0.1"}, "sn": {"SN-1"}}, UpstreamIDs: []string{"sw1"}},
		{ID: "h2", ModelCode: "host", Name: "web-02", Env: "test", Status: mc.CIStatusMaintenance, Attrs: map[string][]string{"ip": {"10.0.0.2"}}},
		{ID: "vm1", ModelCode: "vm", Name: "web-02", Env: "prod", Owner: "u2", Tags: []string{"edge"}, Attrs: map[string][]string{"ip": {"10.0.0.3"}}},
		{ID: "sw1", ModelCode: "switch", Name: "core-sw", Attrs: map[string][]string{"ip": {"10.0.0.254"}}},
		{ID: "h1", ModelCode: "dup", Name: "dup"}, // 重复 ID：只保留先出现的
		{ModelCode: "noid", Name: "noid"},         // 空 ID：不入索引
	})
}

func ciID(c *mp.CI) string {
	if c == nil {
		return ""
	}
	return c.ID
}

func TestContractRelabel(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		steps    []mc.RelabelStep
		in, want labelSet
	}{
		{"replace: capture group into a new label", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"instance"}, Regex: `(.+):\d+`, TargetLabel: "host"}}, labelSet{"instance": "10.0.0.1:9100"}, labelSet{"instance": "10.0.0.1:9100", "host": "10.0.0.1"}},
		{"replace: no match leaves labels alone", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"instance"}, Regex: `(.+):\d+`, TargetLabel: "host"}}, labelSet{"instance": "web"}, labelSet{"instance": "web"}},
		{"replace: regex is fully anchored", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"a"}, Regex: "foo", TargetLabel: "b", Replacement: "hit"}}, labelSet{"a": "xfoox"}, labelSet{"a": "xfoox"}},
		{"replace: defaults (.*) / $1 copy the source", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"a"}, TargetLabel: "b"}}, labelSet{"a": "v"}, labelSet{"a": "v", "b": "v"}},
		{"replace: sources joined by ';' by default", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"job", "env"}, TargetLabel: "key"}}, labelSet{"job": "node", "env": "prod"}, labelSet{"job": "node", "env": "prod", "key": "node;prod"}},
		{"replace: custom separator and named groups", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"a", "b"}, Separator: "/", Regex: `(?P<l>.+)/(?P<r>.+)`, TargetLabel: "c", Replacement: "${r}-${l}"}}, labelSet{"a": "x", "b": "y"}, labelSet{"a": "x", "b": "y", "c": "y-x"}},
		{"replace: constant without sources", []mc.RelabelStep{{Action: "replace", TargetLabel: "team", Replacement: "ops"}}, labelSet{"a": "x"}, labelSet{"a": "x", "team": "ops"}},
		{"replace: missing source is the empty string", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"nope"}, TargetLabel: "b", Replacement: "set"}}, labelSet{"a": "x"}, labelSet{"a": "x", "b": "set"}},
		{"replace: empty result deletes the target", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"nope"}, TargetLabel: "b"}}, labelSet{"a": "x", "b": "old"}, labelSet{"a": "x"}},
		{"replace: NUL is stripped from the value", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"a"}, TargetLabel: "b"}}, labelSet{"a": "x\x00y"}, labelSet{"a": "x\x00y", "b": "xy"}},
		{"labeldrop: anchored on the label name", []mc.RelabelStep{{Action: "labeldrop", Regex: "tmp_.*"}}, labelSet{"tmp_a": "1", "tmp_b": "2", "tmp": "3", "job": "x"}, labelSet{"tmp": "3", "job": "x"}},
		{"labelkeep", []mc.RelabelStep{{Action: "labelkeep", Regex: "job|env"}}, labelSet{"job": "x", "env": "p", "tmp": "3"}, labelSet{"job": "x", "env": "p"}},
		{"labelmap: copies under the new name", []mc.RelabelStep{{Action: "labelmap", Regex: "k8s_(.+)", Replacement: "pod_$1"}}, labelSet{"k8s_app": "web", "other": "1"}, labelSet{"k8s_app": "web", "other": "1", "pod_app": "web"}},
		{"labelmap: invalid or __ names are never produced", []mc.RelabelStep{{Action: "labelmap", Regex: "x_(.+)"}, {Action: "labelmap", Regex: "y_(.+)", Replacement: "__$1"}}, labelSet{"x_1a": "v", "y_a": "w"}, labelSet{"x_1a": "v", "y_a": "w"}},
		{"labelmap: collisions resolve by sorted source name", []mc.RelabelStep{{Action: "labelmap", Regex: "[ab]_(.+)"}}, labelSet{"b_x": "from_b", "a_x": "from_a"}, labelSet{"b_x": "from_b", "a_x": "from_a", "x": "from_b"}},
		{"steps run in order; rename = replace + labeldrop", []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"old"}, TargetLabel: "new", Replacement: "${1}!"}, {Action: "labeldrop", Regex: "old"}}, labelSet{"old": "v", "k": "1"}, labelSet{"new": "v!", "k": "1"}},
	} {
		r, err := mp.CompileRelabel(tc.steps)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		got := maps.Clone(tc.in)
		r.Apply(got)
		if !maps.Equal(got, tc.want) {
			t.Errorf("%s:\n got %v\nwant %v", tc.name, got, tc.want)
		}
	}
	// 1024 字节截断且不切断字符（"好" 3 字节：1024 → 1023）。
	r, _ := mp.CompileRelabel([]mc.RelabelStep{{Action: "replace", SourceLabels: []string{"a"}, TargetLabel: "b"}})
	long := labelSet{"a": strings.Repeat("好", 400)}
	r.Apply(long)
	if len(long["b"]) != 1023 || !strings.HasPrefix(long["a"], long["b"]) {
		t.Errorf("clipped value is %d bytes", len(long["b"]))
	}
	if r, err := mp.CompileRelabel(nil); r != nil || err != nil {
		t.Errorf("CompileRelabel(nil) = %v, %v", r, err)
	}
	for name, steps := range map[string][]mc.RelabelStep{
		"unknown action":             {{Action: "lowercase", TargetLabel: "a"}},
		"reserved target":            {{Action: "replace", TargetLabel: "__x"}},
		"labelmap without regex":     {{Action: "labelmap"}},
		"labeldrop with replacement": {{Action: "labeldrop", Regex: "a", Replacement: "b"}},
		"too many steps":             slices.Repeat([]mc.RelabelStep{{Action: "labeldrop", Regex: "a"}}, mc.MaxRelabelSteps+1),
		"too many source labels":     {{Action: "replace", SourceLabels: slices.Repeat([]string{"a"}, mc.MaxRelabelSourceLabels+1), TargetLabel: "b"}},
	} {
		if _, err := mp.CompileRelabel(steps); !errors.Is(err, mc.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestContractTemplate(t *testing.T) {
	t.Parallel()
	labels := labelSet{"env": "prod", "instance": "10.0.0.1:9100", "big": strings.Repeat("x", mp.MaxRenderBytes+1)}
	for _, tc := range []struct {
		src     string
		value   float64
		want    string
		wantErr error // nil = 成功；errAny = 任意错误
	}{
		{"{{ $labels.instance }} is {{ $value }}", 95.5, "10.0.0.1:9100 is 95.5", nil},
		{"{{ $value }}", 100, "100", nil},
		{"[{{ $labels.missing }}]", 0, "[]", nil}, // 不存在的标签渲染为空串
		{"{{ humanize $value }}", 1500, "1.5k", nil},
		{"{{ humanize $value }}", -2500, "-2.5k", nil},
		{"{{ humanize $value }}", 0.00012, "120u", nil},
		{"{{ humanize $value }}", 999, "999", nil},
		{`{{ humanize "2000" }}`, 0, "2k", nil}, // 数字字符串可转换
		{"{{ humanizePercentage $value }}", 0.5, "50%", nil},
		{"{{ humanizeDuration $value }}", 45, "45s", nil},
		{"{{ humanizeDuration $value }}", 3725, "1h 2m 5s", nil},
		{"{{ humanizeDuration $value }}", 86400, "1d 0h 0m 0s", nil},
		{"{{ humanizeDuration $value }}", 0.0015, "1.5ms", nil},
		{`{{ toUpper $labels.env }}-{{ toLower "ABC" }}-{{ title "host down" }}`, 0, "PROD-abc-Host Down", nil},
		{`{{ printf "%.2f%%/%s" $value $labels.env }}`, 12.5, "12.50%/prod", nil},
		{`{{ if eq $labels.env "prod" }}P{{ else }}N{{ end }}`, 0, "P", nil},
		{"{{ if gt $value 90.0 }}high{{ end }}", 95, "high", nil},
		{"{{ range $k, $v := $labels }}{{ if ne $k \"big\" }}{{ $k }}={{ $v }};{{ end }}{{ end }}", 0, "env=prod;instance=10.0.0.1:9100;", nil}, // 按键排序
		{strings.Repeat("x", mp.MaxRenderBytes+1), 0, "", mp.ErrRenderTooLarge},
		{`{{ printf "%s" $labels.big }}`, 0, "", mp.ErrRenderTooLarge}, // printf 先按实参估算
		{"{{ humanize $labels.env }}", 0, "", errAny},
	} {
		tpl, err := mp.CompileTemplate(tc.src)
		if err != nil {
			t.Fatalf("%q: %v", tc.src, err)
		}
		got, err := tpl.Render(labels, tc.value)
		switch {
		case tc.wantErr == nil && (err != nil || got != tc.want):
			t.Errorf("%q (%v) = %q, %v; want %q", tc.src, tc.value, got, err, tc.want)
		case tc.wantErr == errAny && err == nil, tc.wantErr != nil && tc.wantErr != errAny && !errors.Is(err, tc.wantErr):
			t.Errorf("%q: err = %v, want %v", tc.src, err, tc.wantErr)
		}
	}
	for name, src := range map[string]string{
		"disallowed builtin": "{{ len $labels }}",
		"printf star width":  `{{ printf "%*d" 1 2 }}`,
		"reserved variable":  "{{ $labels := 1 }}",
		"template call":      `{{ template "x" }}`,
		"too long":           strings.Repeat("x", mc.MaxTemplateBytes+1),
	} {
		if _, err := mp.CompileTemplate(src); !errors.Is(err, mc.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}

	// 条件丢弃：去首尾空白后恰为 "true" 才丢弃；渲染失败不丢弃并带回错误。
	for _, tc := range []struct {
		src     string
		labels  labelSet
		value   float64
		drop    bool
		wantErr bool
	}{
		{"  true  ", nil, 0, true, false},
		{"TRUE", nil, 0, false, false},
		{"true false", nil, 0, false, false},
		{"   ", nil, 0, false, false}, // 未配置
		{"{{ if gt $value 90.0 }}true{{ end }}", nil, 95, true, false},
		{"{{ if gt $value 90.0 }}true{{ end }}", nil, 50, false, false},
		{`{{ if eq $labels.ci_env "test" }}true{{ end }}`, labelSet{"ci_env": "test"}, 0, true, false},
		{"{{ humanize $labels.x }}", labelSet{"x": "abc"}, 0, false, true},
	} {
		d, err := mp.CompileDropExpr(tc.src)
		if err != nil {
			t.Fatalf("%q: %v", tc.src, err)
		}
		if drop, err := d.Drop(tc.labels, tc.value); drop != tc.drop || (err != nil) != tc.wantErr {
			t.Errorf("Drop(%q) = %v, %v; want %v, err=%v", tc.src, drop, err, tc.drop, tc.wantErr)
		}
	}
	if _, err := mp.CompileDropExpr(strings.Repeat("x", mc.MaxDropExprBytes+1)); !errors.Is(err, mc.ErrInvalid) {
		t.Errorf("long drop expr: err = %v, want ErrInvalid", err)
	}
}

var errAny = errors.New("any error")

func TestContractCIKey(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		" Web-01 ": "web-01", "10.0.0.1:9100": "10.0.0.1", "web-01.example.com:9100": "web-01.example.com",
		"[fe80::1]:9100": "fe80::1", "[fe80::1]": "fe80::1", "fe80::1": "fe80::1", "a:b": "a:b", ":9100": ":9100",
		"[x]y": "[x]y", "": "", "  ": "",
	} {
		if got := mp.CIKey(in); got != want {
			t.Errorf("CIKey(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestContractCILookup(t *testing.T) {
	t.Parallel()
	x := contractIndex()
	if x.Len() != 4 || x.Get("h1").ModelCode != "host" || x.Get("nope") != nil || (*mp.CIIndex)(nil).Len() != 0 {
		t.Errorf("index: Len=%d Get(h1)=%+v", x.Len(), x.Get("h1"))
	}
	for _, tc := range []struct {
		name   string
		index  *mp.CIIndex
		match  mc.CIMatch
		labels labelSet
		wantID string
		status mp.CIMatchStatus
	}{
		{"default: ident → name, case-insensitive", x, mc.CIMatch{}, labelSet{"ident": "WEB-01"}, "h1", mp.CIMatched},
		{"default: ident wins over instance", x, mc.CIMatch{}, labelSet{"ident": "core-sw", "instance": "10.0.0.1:9100"}, "sw1", mp.CIMatched},
		{"default: unknown ident falls back to instance → ip", x, mc.CIMatch{}, labelSet{"ident": "ghost", "instance": "10.0.0.254:161"}, "sw1", mp.CIMatched},
		{"default: secondary ip", x, mc.CIMatch{}, labelSet{"instance": "192.168.0.1:80"}, "h1", mp.CIMatched},
		{"default: no usable label", x, mc.CIMatch{}, labelSet{"job": "node"}, "", mp.CINoLabel},
		{"default: blank label value", x, mc.CIMatch{}, labelSet{"ident": " "}, "", mp.CINoLabel},
		{"default: label present, nothing found", x, mc.CIMatch{}, labelSet{"instance": "10.9.9.9:9100"}, "", mp.CINotFound},
		{"default: duplicate / empty-ID rows are not indexed", x, mc.CIMatch{}, labelSet{"ident": "dup", "instance": "noid"}, "", mp.CINotFound},
		{"default: ambiguous name stops the search", x, mc.CIMatch{}, labelSet{"ident": "web-02", "instance": "10.0.0.254"}, "", mp.CIAmbiguous},
		{"model filter disambiguates", x, mc.CIMatch{ModelCodes: []string{"vm"}}, labelSet{"ident": "web-02"}, "vm1", mp.CIMatched},
		{"model filter excludes everything", x, mc.CIMatch{ModelCodes: []string{"db"}}, labelSet{"ident": "web-01"}, "", mp.CINotFound},
		{"explicit: by name, port stripped", x, mc.CIMatch{Label: "host", By: mc.CIMatchByName}, labelSet{"host": "core-sw:22", "ident": "web-01"}, "sw1", mp.CIMatched},
		{"explicit: by attr defaults to ip", x, mc.CIMatch{Label: "addr", By: mc.CIMatchByAttr}, labelSet{"addr": "10.0.0.3"}, "vm1", mp.CIMatched},
		{"explicit: named attr, case-insensitive", x, mc.CIMatch{Label: "serial", By: mc.CIMatchByAttr, Attr: "sn"}, labelSet{"serial": "sn-1"}, "h1", mp.CIMatched},
		{"explicit: no fallback to defaults", x, mc.CIMatch{Label: "host", By: mc.CIMatchByName}, labelSet{"ident": "web-01"}, "", mp.CINoLabel},
		{"disabled", x, mc.CIMatch{Disabled: true}, labelSet{"ident": "web-01"}, "", mp.CIDisabled},
		{"nil index", nil, mc.CIMatch{}, labelSet{"ident": "web-01"}, "", mp.CIUnavailable},
		{"nil index, disabled wins", nil, mc.CIMatch{Disabled: true}, labelSet{"ident": "web-01"}, "", mp.CIDisabled},
	} {
		if ci, st := tc.index.Lookup(tc.match, tc.labels); ciID(ci) != tc.wantID || st != tc.status {
			t.Errorf("%s: = %q, %v; want %q, %v", tc.name, ciID(ci), st, tc.wantID, tc.status)
		}
	}
	for st, want := range map[mp.CIMatchStatus]string{
		mp.CIMatched: "matched", mp.CIDisabled: "disabled", mp.CINoLabel: "no_label", mp.CINotFound: "not_found",
		mp.CIAmbiguous: "ambiguous", mp.CIUnavailable: "unavailable", 0: "unknown",
	} {
		if st.String() != want {
			t.Errorf("CIMatchStatus(%d).String() = %q, want %q", st, st.String(), want)
		}
	}
}

func TestContractEnrichAndScope(t *testing.T) {
	t.Parallel()
	x := contractIndex()
	h1, h2, sw1 := x.Get("h1"), x.Get("h2"), x.Get("sw1")
	for tag, want := range map[string]string{"core": "ci_tag_core", "dmz zone": "ci_tag_dmz_x20_zone", "核心": "ci_tag__x6838__x5fc3_", "a-b": "ci_tag_a_x2d_b", "": "ci_tag_"} {
		if got := mp.TagLabel(tag); got != want {
			t.Errorf("TagLabel(%q) = %q, want %q", tag, got, want)
		}
	}
	stale := labelSet{"job": "node", "ci_env": "stale", "ci_owner": "stale", "ci_model": "stale", "ci_tag_core": "true", "ci_tag_edge": "true"}
	for _, tc := range []struct {
		name string
		ci   *mp.CI
		tags []string
		want labelSet
	}{
		{"h1: values overwrite, listed tags set or deleted, unlisted ci_tag_ kept", h1, []string{"core", "dmz zone", "k8s"}, labelSet{"job": "node", "ci_env": "prod", "ci_owner": "u1", "ci_model": "host", "ci_tag_core": "true", "ci_tag_edge": "true", "ci_tag_dmz_x20_zone": "true"}},
		{"sw1: empty env / owner delete the labels", sw1, []string{"edge"}, labelSet{"job": "node", "ci_model": "switch", "ci_tag_core": "true"}},
		{"nil resource leaves labels alone", nil, []string{"core"}, stale},
	} {
		got := maps.Clone(stale)
		mp.Enrich(got, tc.ci, tc.tags)
		if !maps.Equal(got, tc.want) {
			t.Errorf("%s:\n got %v\nwant %v", tc.name, got, tc.want)
		}
	}
	if !h2.Maintenance() || h1.Maintenance() || (*mp.CI)(nil).Maintenance() {
		t.Error("Maintenance() must be true only for status=maintenance")
	}
	for _, tc := range []struct {
		name  string
		scope mc.ResourceScope
		ci    *mp.CI
		want  bool
	}{
		{"disabled: always in scope, even without a resource", mc.ResourceScope{}, nil, true},
		{"disabled: conditions ignored", mc.ResourceScope{Envs: []string{"test"}}, h1, true},
		{"enabled: requires a resource", mc.ResourceScope{Enabled: true}, nil, false},
		{"enabled: no conditions", mc.ResourceScope{Enabled: true}, h1, true},
		{"model in list", mc.ResourceScope{Enabled: true, ModelCodes: []string{"vm", "host"}}, h1, true},
		{"model not in list", mc.ResourceScope{Enabled: true, ModelCodes: []string{"vm"}}, h1, false},
		{"env in list", mc.ResourceScope{Enabled: true, Envs: []string{"prod"}}, h1, true},
		{"resource without env", mc.ResourceScope{Enabled: true, Envs: []string{"prod"}}, sw1, false},
		{"any tag", mc.ResourceScope{Enabled: true, Tags: []string{"edge", "core"}}, h1, true},
		{"no tag", mc.ResourceScope{Enabled: true, Tags: []string{"edge"}}, h1, false},
		{"all conditions are ANDed", mc.ResourceScope{Enabled: true, ModelCodes: []string{"host"}, Envs: []string{"prod"}, Tags: []string{"edge"}}, h1, false},
	} {
		if got := mp.InScope(tc.scope, tc.ci); got != tc.want {
			t.Errorf("%s: InScope = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestContractPipeline(t *testing.T) {
	t.Parallel()
	x := contractIndex()
	p, err := mp.Compile(mp.Spec{
		Relabel:  []mc.RelabelStep{{Action: "replace", SourceLabels: []string{"instance"}, Regex: `(.+):\d+`, TargetLabel: "host_ip"}, {Action: "labeldrop", Regex: "tmp_.*"}},
		DropExpr: `{{ if eq $labels.ci_owner "u2" }}true{{ end }}`,
		CIMatch:  mc.CIMatch{Label: "host_ip", By: mc.CIMatchByAttr, EnrichTags: []string{"core"}},
		Scope:    mc.ResourceScope{Enabled: true, ModelCodes: []string{"host"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	dropErr, err := mp.Compile(mp.Spec{DropExpr: "{{ humanize $labels.ident }}"})
	if err != nil {
		t.Fatal(err)
	}
	type want struct {
		ci          string
		status      mp.CIMatchStatus
		verdict     mp.Verdict
		maintenance bool
		dropErr     bool
		labels      labelSet // nil = 不核对
	}
	for _, tc := range []struct {
		name  string
		p     *mp.Pipeline
		index *mp.CIIndex
		in    labelSet
		want  want
	}{
		{"keep: relabel → match → enrich → in scope", p, x, labelSet{"instance": "10.0.0.1:9100", "tmp_x": "1"}, want{"h1", mp.CIMatched, mp.Keep, false, false, labelSet{"instance": "10.0.0.1:9100", "host_ip": "10.0.0.1", "ci_env": "prod", "ci_owner": "u1", "ci_model": "host", "ci_tag_core": "true"}}},
		{"keep + maintenance: event still produced", p, x, labelSet{"instance": "10.0.0.2:9100"}, want{"h2", mp.CIMatched, mp.Keep, true, false, labelSet{"instance": "10.0.0.2:9100", "host_ip": "10.0.0.2", "ci_env": "test", "ci_model": "host"}}},
		{"dropped: expression reads enriched labels; wins over out-of-scope", p, x, labelSet{"instance": "10.0.0.3:9100"}, want{"vm1", mp.CIMatched, mp.Dropped, false, false, labelSet{"instance": "10.0.0.3:9100", "host_ip": "10.0.0.3", "ci_env": "prod", "ci_owner": "u2", "ci_model": "vm"}}},
		{"out of scope: matched but wrong model", p, x, labelSet{"instance": "10.0.0.254:161"}, want{"sw1", mp.CIMatched, mp.OutOfScope, false, false, nil}},
		{"out of scope: not matched", p, x, labelSet{"instance": "10.9.9.9:9100"}, want{"", mp.CINotFound, mp.OutOfScope, false, false, nil}},
		{"out of scope: relabel produced no match label", p, x, labelSet{"instance": "noport"}, want{"", mp.CINoLabel, mp.OutOfScope, false, false, labelSet{"instance": "noport"}}},
		{"out of scope: index not loaded", p, nil, labelSet{"instance": "10.0.0.1:9100"}, want{"", mp.CIUnavailable, mp.OutOfScope, false, false, nil}},
		{"drop error: kept, error reported", dropErr, x, labelSet{"ident": "web-01"}, want{"h1", mp.CIMatched, mp.Keep, false, true, nil}},
		{"nil pipeline = zero spec: defaults, no scope", nil, x, labelSet{"ident": "web-01", "tmp_x": "1"}, want{"h1", mp.CIMatched, mp.Keep, false, false, labelSet{"ident": "web-01", "tmp_x": "1", "ci_env": "prod", "ci_owner": "u1", "ci_model": "host"}}},
		{"nil pipeline, nil index: unavailable but kept", nil, nil, labelSet{"ident": "web-01"}, want{"", mp.CIUnavailable, mp.Keep, false, false, nil}},
	} {
		labels := maps.Clone(tc.in)
		tc.p.Relabel(labels)
		res := tc.p.Resolve(labels, 1, tc.index)
		if ciID(res.CI) != tc.want.ci || res.CIStatus != tc.want.status || res.Verdict != tc.want.verdict ||
			res.Maintenance != tc.want.maintenance || (res.DropErr != nil) != tc.want.dropErr {
			t.Errorf("%s: %+v", tc.name, res)
		}
		if tc.want.labels != nil && !maps.Equal(labels, tc.want.labels) {
			t.Errorf("%s labels:\n got %v\nwant %v", tc.name, labels, tc.want.labels)
		}
	}
	for name, spec := range map[string]mp.Spec{
		"bad relabel":           {Relabel: []mc.RelabelStep{{Action: "nope"}}},
		"bad drop expr":         {DropExpr: "{{ if }}"},
		"ci_match by w/o label": {CIMatch: mc.CIMatch{By: mc.CIMatchByName}},
		"enrich tag too long":   {CIMatch: mc.CIMatch{EnrichTags: []string{strings.Repeat("核", mc.MaxCodeLen/3)}}},
		"scope w/o enabled":     {Scope: mc.ResourceScope{Envs: []string{"prod"}}},
	} {
		if p, err := mp.Compile(spec); p != nil || !errors.Is(err, mc.ErrInvalid) {
			t.Errorf("%s: Compile = %v, %v; want ErrInvalid", name, p, err)
		}
	}
}

func TestContractInhibit(t *testing.T) {
	t.Parallel()
	hostDown := mc.InhibitSelector{Matchers: []mc.Matcher{{Label: "alertname", Op: mc.OpEqual, Value: "HostDown"}}}
	in := mp.CompileInhibits([]mp.InhibitRule{
		{ID: "r1", Source: hostDown, Equal: []string{"ident"}}, // 全部分组；目标不限
		{ID: "r2", Source: mc.InhibitSelector{Severities: []int32{4}}, Target: mc.InhibitSelector{Severities: []int32{1, 2}}, Equal: []string{"cluster"}}, // 按级别
		{ID: "r3", GroupPath: "/g1/", Source: mc.InhibitSelector{RuleIDs: []string{"up"}}, Target: mc.InhibitSelector{RuleIDs: []string{"down"}}},         // 按规则、限分组
		{ID: "bad", Target: hostDown, Equal: []string{"ident"}}, // 源为空：跳过
	})
	if in.Len() != 3 {
		t.Fatalf("Len() = %d, want 3", in.Len())
	}
	active := []mp.AlertRef{
		{ID: "a2", RuleID: "x", GroupPath: "/g1/", Severity: 3, Labels: labelSet{"alertname": "HostDown", "ident": "web-01"}, CIID: "sw1"},
		{ID: "a1", RuleID: "x", GroupPath: "/g2/", Severity: 3, Labels: labelSet{"alertname": "HostDown", "ident": "web-01"}},
		{ID: "a3", RuleID: "x", GroupPath: "/g2/", Severity: 4, Labels: labelSet{"cluster": "c1"}},
		{ID: "a6", RuleID: "x", GroupPath: "/g2/", Severity: 4, Labels: labelSet{}},
		{ID: "a5", RuleID: "up", GroupPath: "/g1/x/", Severity: 2, Labels: labelSet{}, CIID: "ci-core"},
		{ID: "a9", RuleID: "x", GroupPath: "/g1/", Severity: 1, Labels: labelSet{}, CIID: "sw1"},
	}
	snap := in.Snapshot(active)
	rule := func(id, alert string) mp.InhibitHit {
		return mp.InhibitHit{Kind: mc.InhibitRule, InhibitID: id, AlertID: alert}
	}
	for _, tc := range []struct {
		name   string
		target mp.AlertRef
		want   mp.InhibitHit
		hit    bool
	}{
		{"equal label match, any group; smallest source ID wins", mp.AlertRef{ID: "t", GroupPath: "/zzz/", Severity: 2, Labels: labelSet{"alertname": "CPUHigh", "ident": "web-01"}}, rule("r1", "a1"), true},
		{"different equal value", mp.AlertRef{ID: "t", GroupPath: "/g1/", Severity: 3, Labels: labelSet{"ident": "web-02"}}, mp.InhibitHit{}, false},
		{"sources matching both sides never inhibit each other", mp.AlertRef{ID: "a2", GroupPath: "/g1/", Severity: 3, Labels: labelSet{"alertname": "HostDown", "ident": "web-01"}}, mp.InhibitHit{}, false},
		{"severity rule", mp.AlertRef{ID: "t", GroupPath: "/g9/", Severity: 2, Labels: labelSet{"cluster": "c1"}}, rule("r2", "a3"), true},
		{"target severity outside the selector", mp.AlertRef{ID: "t", GroupPath: "/g9/", Severity: 3, Labels: labelSet{"cluster": "c1"}}, mp.InhibitHit{}, false},
		{"missing equal label on both sides compares as empty", mp.AlertRef{ID: "t", GroupPath: "/g9/", Severity: 1, Labels: labelSet{}}, rule("r2", "a6"), true},
		{"several rules hit: smallest rule ID", mp.AlertRef{ID: "t", GroupPath: "/g9/", Severity: 2, Labels: labelSet{"alertname": "CPUHigh", "ident": "web-01", "cluster": "c1"}}, rule("r1", "a1"), true},
		{"rule-scoped selectors inside the group (sub group)", mp.AlertRef{ID: "t", RuleID: "down", GroupPath: "/g1/y/", Severity: 3, Labels: labelSet{}}, rule("r3", "a5"), true},
		{"target outside the rule's group", mp.AlertRef{ID: "t", RuleID: "down", GroupPath: "/g2/", Severity: 3, Labels: labelSet{}}, mp.InhibitHit{}, false},
	} {
		if got, hit := snap.Match(&tc.target); got != tc.want || hit != tc.hit {
			t.Errorf("%s: Match = %+v, %v; want %+v, %v", tc.name, got, hit, tc.want, tc.hit)
		}
	}
	for _, tc := range []struct {
		name string
		ids  []string
		want mp.InhibitHit
		hit  bool
	}{
		{"first upstream with an active alert, smallest alert ID on the CI", []string{"none", "sw1", "ci-core"}, mp.InhibitHit{Kind: mc.InhibitTopology, AlertID: "a2"}, true},
		{"order of upstreamIDs decides", []string{"ci-core", "sw1"}, mp.InhibitHit{Kind: mc.InhibitTopology, AlertID: "a5"}, true},
		{"no upstream alert", []string{"none"}, mp.InhibitHit{}, false},
		{"no upstreams", nil, mp.InhibitHit{}, false},
	} {
		if got, hit := snap.Upstream(tc.ids); got != tc.want || hit != tc.hit {
			t.Errorf("%s: Upstream = %+v, %v; want %+v, %v", tc.name, got, hit, tc.want, tc.hit)
		}
	}
	// nil 抑制器的快照仍可做拓扑抑制；nil 快照什么都不抑制。
	nilSnap := (*mp.Inhibitor)(nil).Snapshot(active)
	if _, hit := nilSnap.Match(&mp.AlertRef{ID: "t", Severity: 2, Labels: labelSet{"ident": "web-01"}}); hit {
		t.Error("nil Inhibitor must not match rules")
	}
	if got, hit := nilSnap.Upstream([]string{"sw1"}); !hit || got.AlertID != "a2" {
		t.Errorf("nil Inhibitor topology = %+v, %v", got, hit)
	}
	if _, hit := (*mp.InhibitSnapshot)(nil).Upstream([]string{"sw1"}); hit {
		t.Error("nil snapshot must not inhibit")
	}
}

// 升级向量共用的策略：一级 10 分钟未认领、每 5 分钟重复、至多 2 次；二级 30 分钟未恢复、不重复。
func contractPolicy(mode int32) *mp.EscalationPolicy {
	return &mp.EscalationPolicy{Mode: mode, MinSeverity: mc.SeverityWarning, Levels: []mc.EscalationLevel{
		{Trigger: mc.EscalationTriggerUnacked, AfterM: 10, RepeatIntervalM: 5, MaxNotify: 2, Targets: mc.EscalationTargets{UserIDs: []string{"u"}}},
		{Trigger: mc.EscalationTriggerUnresolved, AfterM: 30, Targets: mc.EscalationTargets{UserIDs: []string{"u"}}},
	}}
}

func TestContractEscalate(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(m int) time.Time { return t0.Add(time.Duration(m) * time.Minute) }
	stack, takeover := contractPolicy(mc.EscalationModeStack), contractPolicy(mc.EscalationModeTakeover)
	type st = mp.EscalationLevelState
	type due = mp.EscalationNotify
	for _, tc := range []struct {
		name       string
		in         mp.EscalationInput
		due        []due
		level      int32
		ruleRepeat bool
	}{
		{"no policy", mp.EscalationInput{Now: at(99)}, nil, 0, true},
		{"no policy, acked: rule repeat stops", mp.EscalationInput{Now: at(99), Acked: true}, nil, 0, false},
		{"below min severity", mp.EscalationInput{Policy: stack, Now: at(99), Severity: 1}, nil, 0, true},
		{"before level 1", mp.EscalationInput{Policy: stack, Now: at(9), Severity: 3}, nil, 0, true},
		{"level 1 due exactly at after_m", mp.EscalationInput{Policy: stack, Now: at(10), Severity: 3}, []due{{Level: 1, Seq: 1}}, 1, true},
		{"repeat interval not elapsed", mp.EscalationInput{Policy: stack, Now: at(12), Severity: 3, Levels: []st{{NotifyCount: 1, LastNotifyTime: at(10)}}}, nil, 1, true},
		{"repeat due", mp.EscalationInput{Policy: stack, Now: at(15), Severity: 3, Levels: []st{{NotifyCount: 1, LastNotifyTime: at(10)}}}, []due{{Level: 1, Seq: 2}}, 1, true},
		{"max_notify reached", mp.EscalationInput{Policy: stack, Now: at(20), Severity: 3, Levels: []st{{NotifyCount: 2, LastNotifyTime: at(15)}}}, nil, 1, true},
		{"pending: nothing appended", mp.EscalationInput{Policy: stack, Now: at(10), Severity: 3, Levels: []st{{Pending: true}}}, nil, 1, true},
		{"stack: level 2 due, rule repeat continues", mp.EscalationInput{Policy: stack, Now: at(30), Severity: 3, Levels: []st{{NotifyCount: 2, LastNotifyTime: at(15)}}}, []due{{Level: 2, Seq: 1}}, 2, true},
		{"stack: both levels due at once, ascending", mp.EscalationInput{Policy: stack, Now: at(30), Severity: 3}, []due{{Level: 1, Seq: 1}, {Level: 2, Seq: 1}}, 2, true},
		{"level without repeat notifies once", mp.EscalationInput{Policy: stack, Now: at(40), Severity: 3, Levels: []st{{NotifyCount: 2}, {NotifyCount: 1, LastNotifyTime: at(30)}}}, nil, 2, true},
		{"acked: unacked level inactive, unresolved level still reached", mp.EscalationInput{Policy: stack, Now: at(40), Severity: 3, Acked: true, Levels: []st{{NotifyCount: 2}, {NotifyCount: 1, LastNotifyTime: at(30)}}}, nil, 2, false},
		{"acked before level 1: nothing", mp.EscalationInput{Policy: stack, Now: at(12), Severity: 3, Acked: true}, nil, 0, false},
		{"suppressed from the start", mp.EscalationInput{Policy: stack, Now: at(10), Severity: 3, Suppressed: true}, nil, 0, true},
		{"suppressed later: level reflects past notifications only", mp.EscalationInput{Policy: stack, Now: at(35), Severity: 3, Suppressed: true, Levels: []st{{NotifyCount: 2, LastNotifyTime: at(15)}}}, nil, 1, true},
		{"dropped row: wait one repeat interval, then rearm", mp.EscalationInput{Policy: stack, Now: at(14), Severity: 3, Levels: []st{{DroppedAt: at(10)}}}, nil, 1, true},
		{"dropped row rearmed", mp.EscalationInput{Policy: stack, Now: at(15), Severity: 3, Levels: []st{{DroppedAt: at(10)}}}, []due{{Level: 1, Seq: 1, Rearm: true}}, 1, true},
		{"dropped row without repeat: 10 minutes", mp.EscalationInput{Policy: stack, Now: at(39), Severity: 3, Levels: []st{{NotifyCount: 2}, {DroppedAt: at(30)}}}, nil, 2, true},
		{"dropped row without repeat rearmed", mp.EscalationInput{Policy: stack, Now: at(40), Severity: 3, Levels: []st{{NotifyCount: 2}, {DroppedAt: at(30)}}}, []due{{Level: 2, Seq: 1, Rearm: true}}, 2, true},
		{"takeover: level 1 stops rule repeat", mp.EscalationInput{Policy: takeover, Now: at(10), Severity: 3}, []due{{Level: 1, Seq: 1}}, 1, false},
		{"takeover: only the top level notifies", mp.EscalationInput{Policy: takeover, Now: at(30), Severity: 3, Levels: []st{{NotifyCount: 1, LastNotifyTime: at(10)}}}, []due{{Level: 2, Seq: 1}}, 2, false},
		{"takeover: acked, unresolved level still notifies", mp.EscalationInput{Policy: takeover, Now: at(30), Severity: 3, Acked: true, Levels: []st{{NotifyCount: 1, LastNotifyTime: at(10)}}}, []due{{Level: 2, Seq: 1}}, 2, false},
	} {
		in := tc.in
		in.FirstFire = t0
		res := mp.Escalate(in)
		if !slices.Equal(res.Due, tc.due) || res.Level != tc.level || res.RuleRepeat != tc.ruleRepeat {
			t.Errorf("%s: %+v; want due=%v level=%d ruleRepeat=%v", tc.name, res, tc.due, tc.level, tc.ruleRepeat)
		}
	}
}

func TestContractEstimateVolume(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		policy        *mp.EscalationPolicy
		repeatM, maxN int32
		rule          int32
		levels        []int32
	}{
		{"no policy, no repeat", nil, 0, 0, 1, nil},
		{"no policy, hourly", nil, 60, 0, 24, nil},
		{"no policy, capped", nil, 30, 5, 5, nil},
		{"stack, policy only", contractPolicy(mc.EscalationModeStack), 0, 0, 1, []int32{2, 1}},
		{"stack, hourly rule repeat", contractPolicy(mc.EscalationModeStack), 60, 0, 24, []int32{2, 1}},
		{"takeover: rule repeats only before level 1", contractPolicy(mc.EscalationModeTakeover), 5, 0, 2, []int32{2, 1}},
	} {
		est := mp.EstimateVolume(tc.policy, tc.repeatM, tc.maxN)
		total := tc.rule
		for _, c := range tc.levels {
			total += c
		}
		if est.Rule != tc.rule || !slices.Equal(est.Levels, tc.levels) || est.Total != total {
			t.Errorf("%s: %+v; want rule=%d levels=%v total=%d", tc.name, est, tc.rule, tc.levels, total)
		}
	}
}
