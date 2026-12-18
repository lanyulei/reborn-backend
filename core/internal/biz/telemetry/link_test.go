package biz

import (
	"context"
	"errors"
	"reflect"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

func TestMatchLinkRule(t *testing.T) {
	t.Parallel()
	// 仓储按 priority 降序给出：第一条启用且命中的生效；空条件是兜底。
	rules := []*LinkRule{
		{ID: "disabled", Enabled: false, Match: []tc.LinkMatch{{Key: "cluster", Values: []string{"prod"}}}},
		{ID: "prod-payments", Enabled: true, Match: []tc.LinkMatch{
			{Key: "cluster", Values: []string{"prod"}}, {Key: "namespace", Values: []string{"pay", "billing"}},
		}},
		{ID: "prod", Enabled: true, Match: []tc.LinkMatch{{Key: "cluster", Values: []string{"prod"}}}},
		{ID: "fallback", Enabled: true},
	}
	cases := []struct {
		ctx  map[string]string
		want string
	}{
		{map[string]string{"cluster": "prod", "namespace": "pay"}, "prod-payments"},
		{map[string]string{"cluster": "prod", "namespace": "web"}, "prod"},
		{map[string]string{"cluster": "test"}, "fallback"},
		{nil, "fallback"},
	}
	for _, c := range cases {
		if got := MatchLinkRule(rules, c.ctx); got == nil || got.ID != c.want {
			t.Errorf("ctx %v: got %v, want %s", c.ctx, got, c.want)
		}
	}
	if got := MatchLinkRule(rules[:3], map[string]string{"cluster": "test"}); got != nil {
		t.Errorf("no rule should match, got %s", got.ID)
	}
}

func TestLinkFilters(t *testing.T) {
	t.Parallel()
	mapping := tc.Mapping{Namespace: "k8s.ns", Pod: "k8s.pod", Service: "svc"}
	got := LinkFilters(
		map[string]string{"workload": "service", "node": "host", "app_id": "labels.app"},
		mapping,
		map[string]string{
			"namespace": "pay",    // 与标准字段同名：直接对应
			"pod":       "",       // 空值丢弃
			"cluster":   "prod",   // 标准字段但数据源没映射：丢弃
			"workload":  "api",    // field_map → 标准字段 service
			"service":   "other",  // 同名对应到 service，但 field_map 明确列出的优先
			"node":      "n1",     // field_map → 没映射的标准字段 host：丢弃
			"app_id":    "42",     // field_map → 后端原始字段名
			"unrelated": "x",      // 既不在 field_map 也不是标准字段：忽略
			"message":   "a: b\n", // 取值原样进 values，不参与任何拼接
		},
	)
	want := []tc.Filter{
		{Field: "labels.app", Op: tc.OpEq, Values: []string{"42"}},
		{Field: "namespace", Op: tc.OpEq, Values: []string{"pay"}},
		{Field: "service", Op: tc.OpEq, Values: []string{"api"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
}

func TestLinkTemplate(t *testing.T) {
	t.Parallel()
	valid := []string{
		"",
		"https://kibana.example.com/app/discover#/?q=ns:{ctx.namespace}&from={from}&to={to}",
		"http://jaeger.example.com:16686/trace/{traceId}",
	}
	for _, tpl := range valid {
		if err := ValidateLinkTemplate(tpl); err != nil {
			t.Errorf("%q rejected: %v", tpl, err)
		}
	}
	invalidTemplates := []string{
		"javascript:alert(1)",
		"//evil.example.com/{traceId}",
		"https://{ctx.host}/trace",            // 主机由上下文决定 = 开放重定向
		"https://user:{ctx.pw}@example.com/",  // 凭据
		"https://example.com/{unknown}",       // 未知占位符
		"https://example.com/{ctx.Bad-Key}",   // 上下文键形态不对
		"https://example.com/?q={\"a\":1}",    // 字面花括号要写成 %7B
		"https://example.com/{from",           // 不成对
		"https://example.com/a b",             // 空白
		"https://example.com/\nX-Injected: 1", // 控制字符
	}
	for _, tpl := range invalidTemplates {
		if err := ValidateLinkTemplate(tpl); err == nil {
			t.Errorf("%q must be rejected", tpl)
		}
	}

	// 取值一律 URL 编码：改不了地址的结构。
	got := RenderLinkURL("https://logs.example.com/search?ns={ctx.namespace}&pod={ctx.pod}&from={from}&to={to}&t={traceId}", LinkRequest{
		Context: map[string]string{"namespace": "pay&admin=1#frag", "pod": "a/b c?d"},
		FromMs:  1700000000000, TraceID: "abc123",
	})
	want := "https://logs.example.com/search?ns=pay%26admin%3D1%23frag&pod=a%2Fb%20c%3Fd&from=1700000000000&to=&t=abc123"
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

// memLinkRules 关联规则仓储桩：List 按给定顺序返回。
type memLinkRules struct {
	LinkRuleRepo
	rules []*LinkRule
}

func (m *memLinkRules) List(context.Context, int32) ([]*LinkRule, error) { return m.rules, nil }

func newLinkUsecase(rules []*LinkRule, ds *Datasource, scopeRules []*ScopeRule) *LinkUsecase {
	scopes := NewScopeCalculator(ScopeDeps{Roles: &fakeRoles{ids: []string{"r1"}}, Rules: &fakeRules{rules: scopeRules}, K8s: &fakeK8s{}})
	return NewLinkUsecase(&memLinkRules{rules: rules}, ruleTestDatasources{ds: ds}, scopes, ruleTestDir{}, nil)
}

// 关联解析：没有规则命中、命中的数据源已删除 / 停用 / 信号不符、调用者无范围、外链型没配对应模板，一律返回
// Matched=false 且不报错，也不往后找第二条规则；命中时过滤条件按数据源的映射翻译、外链型渲染地址。
func TestLinkResolveNone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	caller := Caller{UserID: gwUser}
	req := LinkRequest{Signal: tc.SignalLog, Context: map[string]string{"cluster": "prod", "namespace": "pay"}}
	match := []tc.LinkMatch{{Key: "cluster", Values: []string{"prod"}}}
	in := []*ScopeRule{rule("", cond(tc.StdNamespace, "pay"))}
	ds := ruleTestDatasource()
	link := &Datasource{
		ID: ruleTestDS, Name: "kibana", Kind: tc.KindLink, Signal: tc.SignalLink, Enabled: true,
		Spec: tc.DatasourceSpec{Link: &tc.LinkSpec{TraceURLTemplate: "https://j.example.com/{traceId}"}},
	}

	none := map[string]*LinkUsecase{
		"no rule matches": newLinkUsecase([]*LinkRule{{ID: "r", Enabled: true, DatasourceID: ruleTestDS, Match: []tc.LinkMatch{{Key: "cluster", Values: []string{"test"}}}}}, ds, in),
		"rule disabled":   newLinkUsecase([]*LinkRule{{ID: "r", Enabled: false, DatasourceID: ruleTestDS, Match: match}}, ds, in),
		"datasource gone": newLinkUsecase([]*LinkRule{{ID: "r", Enabled: true, DatasourceID: "0198a2b0-0000-7000-8000-00000000d999", Match: match}}, ds, in),
		"datasource disabled": newLinkUsecase([]*LinkRule{{ID: "r", Enabled: true, DatasourceID: ruleTestDS, Match: match}},
			scopeTestDS(func(d *Datasource) { *d = *ds; d.Enabled = false }), in),
		"signal mismatch": newLinkUsecase([]*LinkRule{{ID: "r", Enabled: true, DatasourceID: ruleTestDS, Match: match}},
			scopeTestDS(func(d *Datasource) { *d = *ds; d.Signal = tc.SignalTrace }), in),
		"no scope":                  newLinkUsecase([]*LinkRule{{ID: "r", Enabled: true, DatasourceID: ruleTestDS, Match: match}}, ds, nil),
		"link without log template": newLinkUsecase([]*LinkRule{{ID: "r", Enabled: true, DatasourceID: ruleTestDS, Match: match}}, link, in),
		// 命中的那条用不了时不往后找：第二条规则本可以命中。
		"no fallback to next rule": newLinkUsecase([]*LinkRule{
			{ID: "first", Enabled: true, DatasourceID: "0198a2b0-0000-7000-8000-00000000d999", Match: match},
			{ID: "second", Enabled: true, DatasourceID: ruleTestDS},
		}, ds, in),
	}
	for name, uc := range none {
		res, err := uc.Resolve(ctx, caller, req)
		if err != nil || res == nil || res.Matched {
			t.Errorf("%s: res = %+v, err = %v; want Matched=false without error", name, res, err)
		}
	}

	// 命中：按数据源映射翻译过滤条件（cluster 没映射，丢弃）。
	hit := newLinkUsecase([]*LinkRule{{ID: "r", Enabled: true, DatasourceID: ruleTestDS, Match: match}}, ds, in)
	res, err := hit.Resolve(ctx, caller, req)
	if err != nil || !res.Matched || res.DatasourceID != ruleTestDS || res.Kind != tc.KindElasticsearch {
		t.Fatalf("hit: %+v %v", res, err)
	}
	if want := []tc.Filter{{Field: "namespace", Op: tc.OpEq, Values: []string{"pay"}}}; !reflect.DeepEqual(res.Filters, want) {
		t.Fatalf("filters = %+v, want %+v", res.Filters, want)
	}
	// 外链型：配了这个信号的模板就渲染地址。外链型没有字段映射，带条件的规则在它上面强制不了，要有一条不带条件的规则。
	ext := newLinkUsecase([]*LinkRule{{ID: "r", Enabled: true, DatasourceID: ruleTestDS, Match: match}}, link, []*ScopeRule{rule("")})
	res, err = ext.Resolve(ctx, caller, LinkRequest{Signal: tc.SignalTrace, Context: req.Context, TraceID: "abc"})
	if err != nil || !res.Matched || res.ExternalURL != "https://j.example.com/abc" {
		t.Fatalf("external: %+v %v", res, err)
	}
	// 入参形态不对是 400。
	if _, err := hit.Resolve(ctx, caller, LinkRequest{Signal: 9}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("bad signal: err = %v, want ErrInvalidArgument", err)
	}
}
