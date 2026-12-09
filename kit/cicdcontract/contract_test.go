package cicdcontract

import (
	"errors"
	"testing"
)

func TestEval(t *testing.T) {
	t.Parallel()
	ctx := &ExprContext{
		Values: map[string]string{"event": "push", "branch": "main", "ref": "refs/heads/main"},
		Inputs: map[string]any{"skip_tests": true, "count": float64(3)},
		Vars:   map[string]string{"ENV": "dev"},
	}
	cases := map[string]bool{
		"":                                    true,
		"event == 'push'":                     true,
		"event == 'push' && branch == 'main'": true,
		"event == 'tag' || startsWith(ref, 'refs/')": true,
		"!inputs.skip_tests":                         false,
		"inputs.count >= 3":                          true,
		"inputs.count > '3'":                         false,
		"vars.ENV != 'prod'":                         true,
		"inputs.missing == null":                     true,
		"contains(branch, 'ai')":                     true,
		"always()":                                   true,
		"(event == 'push') && !(branch == 'dev')":    true,
	}
	for expr, want := range cases {
		got, err := Eval(expr, ctx)
		if err != nil {
			t.Fatalf("%s: %v", expr, err)
		}
		if got != want {
			t.Errorf("%s: got %v want %v", expr, got, want)
		}
	}
	for _, bad := range []string{"event ==", "foo(1)", "'unterminated", "a &&", "event == 'x' )"} {
		if _, err := Eval(bad, ctx); !errors.Is(err, ErrExprInvalid) {
			t.Errorf("%q: expected ErrExprInvalid, got %v", bad, err)
		}
	}
	if RunOnOf("failure()") != RunOnFailure || RunOnOf("always() && x") != RunOnAlways || RunOnOf("x") != RunOnSuccess {
		t.Error("RunOnOf")
	}
}

// 系统变量以大写登记（与 core 的 systemVars 同形）；表达式里小写、大写都要能取到。
func TestEvalTopLevelNamesCaseInsensitive(t *testing.T) {
	t.Parallel()
	system := func(event, branch, tag string) map[string]string {
		ref := "refs/heads/" + branch
		if tag != "" {
			ref = "refs/tags/" + tag
		}
		return map[string]string{
			"PIPELINE": "api", "PROJECT": "shop", "EVENT": event, "REF": ref, "BRANCH": branch, "TAG": tag,
			"COMMIT": "0123456789abcdef", "COMMIT_SHORT": "0123456", "SHA": "0123456789abcdef",
			"RUN_NUMBER": "7", "ACTOR": "u1", "VERSION": "main-20261209-0123456", "PIPELINE_SOURCE": "platform",
		}
	}
	push, mr, tag := system("push", "main", ""), system("merge_request", "feature/x", ""), system("tag", "", "v1.2.0")
	cases := []struct {
		expr   string
		values map[string]string
		want   bool
	}{
		{"event == 'push' && branch == 'main'", push, true},
		{"EVENT == 'push' && BRANCH == 'main'", push, true},
		{"Event == 'push'", push, true},
		{"event == 'push' && branch == 'main'", mr, false},
		{"event == 'push' && branch == 'main'", tag, false},
		{"event != 'merge_request'", push, true},
		{"event != 'merge_request'", mr, false},
		{"EVENT != 'merge_request'", mr, false},
		{"event == 'tag' && startsWith(tag, 'v')", tag, true},
		{"startsWith(ref, 'refs/heads/')", push, true},
		{"sha == commit && commit_short == '0123456'", push, true},
		{"run_number == 7", push, true},
		{"pipeline_source == 'platform'", push, true},
		// 未知名字仍是 null；带点的路径不走顶层变量。
		{"nosuch == null", push, true},
		{"nosuch == 'push'", push, false},
		{"event.name == null", push, true},
		// 空串的变量（非 tag 触发时的 TAG）是空串而不是 null。
		{"tag == ''", push, true},
		// 原样匹配优先于大写形式。
		{"event == 'exact'", map[string]string{"event": "exact", "EVENT": "upper"}, true},
		{"EVENT == 'upper'", map[string]string{"event": "exact", "EVENT": "upper"}, true},
		// vars.x 仍按原样匹配。
		{"vars.event == null", push, true},
	}
	for _, c := range cases {
		got, err := Eval(c.expr, &ExprContext{Values: c.values, Vars: map[string]string{"EVENT": "x"}})
		if err != nil {
			t.Fatalf("%s: %v", c.expr, err)
		}
		if got != c.want {
			t.Errorf("%s (EVENT=%s): got %v want %v", c.expr, c.values["EVENT"], got, c.want)
		}
	}
}

func TestMatchGlob(t *testing.T) {
	t.Parallel()
	cases := []struct {
		pats []string
		s    string
		want bool
	}{
		{nil, "anything", true},
		{[]string{"main"}, "main", true},
		{[]string{"release/*"}, "release/1.2", true},
		{[]string{"release/*"}, "release/1/2", false},
		{[]string{"release/**"}, "release/1/2", true},
		{[]string{"v*"}, "v1.2.3", true},
		{[]string{"services/api/**"}, "services/api/main.go", true},
		{[]string{"services/api/**"}, "services/web/main.go", false},
		{[]string{"**/*.md"}, "docs/a/b.md", true},
		{[]string{"**/*.md"}, "README.md", true},
	}
	for _, c := range cases {
		if got := MatchGlob(c.pats, c.s); got != c.want {
			t.Errorf("MatchGlob(%v, %q) = %v want %v", c.pats, c.s, got, c.want)
		}
	}
}

func TestSpecValidateAndOrder(t *testing.T) {
	t.Parallel()
	s := &Spec{Version: 1, Jobs: []JobSpec{
		{Name: "deploy", Uses: "platform/deploy@1", Needs: []string{"build", "scan"}},
		{Name: "scan", Image: "aquasec/trivy", Needs: []string{"build"}, Steps: []StepSpec{{Run: "trivy image x"}}},
		{Name: "build", Image: "golang:1.26", Steps: []StepSpec{{Run: "go test ./..."}, {Uses: "builtin/build-image@1"}}},
	}}
	s.Normalize()
	if err := s.Validate(); err != nil {
		t.Fatal(err)
	}
	if s.Jobs[0].Kind != JobKindPlatform || s.Jobs[1].Kind != JobKindRunner {
		t.Error("kind inference")
	}
	order, err := s.Order()
	if err != nil {
		t.Fatal(err)
	}
	if order[0] != "build" || order[2] != "deploy" {
		t.Errorf("order %v", order)
	}
	cyc := &Spec{Version: 1, Jobs: []JobSpec{
		{Name: "a", Image: "x", Needs: []string{"b"}, Steps: []StepSpec{{Run: "true"}}},
		{Name: "b", Image: "x", Needs: []string{"a"}, Steps: []StepSpec{{Run: "true"}}},
	}}
	cyc.Normalize()
	if err := cyc.Validate(); !errors.Is(err, ErrSpecInvalid) {
		t.Errorf("cycle: %v", err)
	}
	noImage := &Spec{Version: 1, Jobs: []JobSpec{{Name: "a", Steps: []StepSpec{{Run: "true"}}}}}
	noImage.Normalize()
	if err := noImage.Validate(); err == nil {
		t.Error("script step without image must fail")
	}
}

func TestParseUsesAndTokens(t *testing.T) {
	t.Parallel()
	scope, name, ver, ok := ParseUses("builtin/build-image@1")
	if !ok || scope != "builtin" || name != "build-image" || ver != 1 {
		t.Error("ParseUses")
	}
	if _, _, _, ok := ParseUses("github/checkout@v4"); ok {
		t.Error("ParseUses should reject unknown scope")
	}
	token, hash, err := NewRunnerToken("0193a9b0-1c2d-7e3f-8a4b-5c6d7e8f9a0b")
	if err != nil {
		t.Fatal(err)
	}
	id, secret, ok := ParseRunnerToken(token)
	if !ok || id != "0193a9b0-1c2d-7e3f-8a4b-5c6d7e8f9a0b" || !RunnerSecretMatches(secret, hash) {
		t.Error("runner token round trip")
	}
	if Expand("${IMAGE}:${VERSION}-${MISSING}", map[string]string{"IMAGE": "r/app", "VERSION": "v1"}) != "r/app:v1-" {
		t.Error("Expand")
	}
}
