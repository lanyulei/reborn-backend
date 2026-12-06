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
