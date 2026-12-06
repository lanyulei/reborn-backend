package biz

import (
	"strings"
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

func i32(v int32) *int32     { return &v }
func f64(v float64) *float64 { return &v }

func TestMergeGatesTightens(t *testing.T) {
	t.Parallel()
	got := mergeGates([]*policyGateParams{
		{MaxFailedTests: i32(5), MinCoverage: f64(60)},
		{MaxFailedTests: i32(0), MinCoverage: f64(80), MaxHigh: i32(3)},
		{MaxHigh: i32(10)},
	})
	if *got.MaxFailedTests != 0 || *got.MinCoverage != 80 || *got.MaxHigh != 3 || got.MaxCritical != nil {
		t.Fatalf("mergeGates = %+v, want max_failed 0 / min_cov 80 / max_high 3 / critical unset", got)
	}
}

func TestMergeSkipAndSteps(t *testing.T) {
	t.Parallel()
	if mergeSkip([]*policyRollbackParams{{SkipApproval: true}, {SkipApproval: false}}) {
		t.Fatal("skip approval must be false when any level requires approval")
	}
	if !mergeSkip([]*policyRollbackParams{{SkipApproval: true}, {SkipApproval: true}}) {
		t.Fatal("skip approval expected when all levels allow it")
	}
	steps := mergeSteps([]*policyStepParams{{Uses: "builtin/trivy@1"}, {Uses: "builtin/trivy@2"}, {Run: "echo hi", Image: "alpine"}})
	if len(steps) != 2 {
		t.Fatalf("mergeSteps = %d entries, want 2 (same builtin deduped regardless of version)", len(steps))
	}
}

func TestParsePolicyParams(t *testing.T) {
	t.Parallel()
	cases := []struct {
		kind   string
		params map[string]any
		ok     bool
	}{
		{cc.PolicyRequiredStep, map[string]any{"uses": "builtin/trivy@1"}, true},
		{cc.PolicyRequiredStep, map[string]any{"run": "lint"}, false},
		{cc.PolicyRequiredStep, map[string]any{"uses": "platform/deploy@1"}, false},
		{cc.PolicyImageAllowlist, map[string]any{"prefixes": []any{"registry.example.com/"}}, true},
		{cc.PolicyImageAllowlist, map[string]any{}, false},
		{cc.PolicyQualityGate, map[string]any{"min_coverage": 80}, true},
		{cc.PolicyQualityGate, map[string]any{"min_coverage": 180}, false},
		{cc.PolicyQualityGate, map[string]any{"typo": 1}, false},
		{cc.PolicySourceRestriction, map[string]any{"protected_branches": []any{"main"}, "env_classes": []any{"prod"}}, true},
		{cc.PolicySourceRestriction, map[string]any{"protected_branches": []any{"main"}, "env_classes": []any{"production"}}, false},
		{cc.PolicyReleaseWindow, map[string]any{"windows": []any{map[string]any{"days": []any{1, 2}, "start": "09:00", "end": "18:00"}}}, true},
		{cc.PolicyReleaseWindow, map[string]any{"windows": []any{map[string]any{"start": "9:00", "end": "18:00"}}}, false},
		{cc.PolicyAutoDeployScope, map[string]any{"env_classes": []any{"dev"}}, true},
		{cc.PolicyRollbackApproval, map[string]any{"skip_approval": true}, true},
		{cc.PolicyRequireSignature, map[string]any{}, true},
		{cc.PolicyRequireSignature, map[string]any{"env_classes": []any{"prod"}, "key_fingerprints": []any{"SHA256:" + strings.Repeat("AB", 32)}}, true},
		{cc.PolicyRequireSignature, map[string]any{"key_fingerprints": []any{"not-a-fingerprint"}}, false},
		{cc.PolicyRequireSBOM, map[string]any{"env_classes": []any{"prod", "staging"}}, true},
		{cc.PolicyRequireSBOM, map[string]any{"key_fingerprints": []any{}}, false},
	}
	for _, c := range cases {
		_, err := parsePolicyParams(c.kind, c.params)
		if (err == nil) != c.ok {
			t.Errorf("parsePolicyParams(%s, %v) err = %v, want ok=%v", c.kind, c.params, err, c.ok)
		}
	}
}

func TestWindowViolation(t *testing.T) {
	t.Parallel()
	loc, _ := time.LoadLocation("Asia/Shanghai")
	// 2026-12-07 是周一。
	mon10 := time.Date(2026, 12, 7, 10, 0, 0, 0, loc)
	sat10 := time.Date(2026, 12, 5, 10, 0, 0, 0, loc)
	mon23 := time.Date(2026, 12, 7, 23, 30, 0, 0, loc)
	tue01 := time.Date(2026, 12, 8, 1, 0, 0, 0, loc)
	workdays := &policyWindowParams{TZ: "Asia/Shanghai", Windows: []policyWindow{{Days: []int{1, 2, 3, 4, 5}, Start: "09:00", End: "18:00"}}}
	night := &policyWindowParams{TZ: "Asia/Shanghai", Windows: []policyWindow{{Days: []int{1}, Start: "22:00", End: "02:00"}}}
	frozen := &policyWindowParams{Freeze: []policyFreeze{{From: mon10.Add(-time.Hour), To: mon10.Add(time.Hour), Reason: "双十二封网"}}}
	cases := []struct {
		name string
		p    *policyWindowParams
		now  time.Time
		ok   bool
	}{
		{"workday inside", workdays, mon10, true},
		{"weekend outside", workdays, sat10, false},
		{"overnight start day", night, mon23, true},
		{"overnight next day", night, tue01, true},
		{"overnight wrong day", night, sat10, false},
		{"freeze", frozen, mon10, false},
		{"no windows", &policyWindowParams{}, sat10, true},
	}
	for _, c := range cases {
		msg := windowViolation(c.p, c.now)
		if (msg == "") != c.ok {
			t.Errorf("%s: windowViolation = %q, want ok=%v", c.name, msg, c.ok)
		}
	}
	if msg := windowViolation(frozen, mon10); !strings.Contains(msg, "双十二封网") {
		t.Errorf("freeze message should carry the reason: %q", msg)
	}
}

func TestInjectStepAndImages(t *testing.T) {
	t.Parallel()
	spec := &cc.Spec{Jobs: []cc.JobSpec{
		{Name: "deploy", Kind: cc.JobKindPlatform, Uses: "platform/deploy@1", With: map[string]string{"environment": "dev"}},
		{Name: "build", Kind: cc.JobKindRunner, Image: "${REG}/golang:1.22", Steps: []cc.StepSpec{{Uses: "builtin/checkout@1"}, {Run: "go build"}}, Services: []cc.ServiceSpec{{Name: "db", Image: "postgres:16"}}},
		{Name: "test", Kind: cc.JobKindRunner, Image: "golang:1.22", Steps: []cc.StepSpec{{Run: "go test"}}},
	}}
	rs := &policyStepParams{Uses: "builtin/trivy@1", Position: "first"}
	if hasStep(spec, rs) {
		t.Fatal("hasStep should be false before injection")
	}
	if job := injectStep(spec, rs); job != "build" {
		t.Fatalf("injectStep job = %q, want build", job)
	}
	if got := spec.Jobs[1].Steps[1].Uses; got != "builtin/trivy@1" || !strings.HasPrefix(spec.Jobs[1].Steps[1].Name, policyStepPrefix) {
		t.Fatalf("step should be injected right after checkout with the policy prefix; got %+v", spec.Jobs[1].Steps)
	}
	if !hasStep(spec, rs) {
		t.Fatal("hasStep should be true after injection")
	}
	last := &policyStepParams{Run: "echo audit", Image: "alpine", Position: "last"}
	if job := injectStep(spec, last); job != "test" || spec.Jobs[2].Steps[len(spec.Jobs[2].Steps)-1].Run != "echo audit" {
		t.Fatalf("position last should append to the last runner job; got %q", job)
	}
	vars := map[string]string{"REG": "registry.example.com"}
	bad := imagesOutside(spec, vars, []string{"registry.example.com/", "golang:"})
	if len(bad) != 2 || bad[0] != "postgres:16" || bad[1] != "alpine" {
		t.Fatalf("imagesOutside = %v, want [postgres:16 alpine]", bad)
	}
	if targets := deployTargets(spec, vars); len(targets) != 1 || targets[0] != "dev" {
		t.Fatalf("deployTargets = %v", targets)
	}
}

func TestGateAndSourceViolation(t *testing.T) {
	t.Parallel()
	gate := &policyGateParams{MaxFailedTests: i32(0), MinCoverage: f64(80), MaxHigh: i32(0)}
	if msg := gateViolation(gate, nil); !strings.Contains(msg, "缺少测试报告") {
		t.Errorf("missing report should fail: %q", msg)
	}
	ok := &cc.Reports{Tests: &cc.TestReport{Failed: 0}, Coverage: &cc.CoverageReport{Percent: 85}, Vulns: &cc.VulnReport{High: 0}}
	if msg := gateViolation(gate, ok); msg != "" {
		t.Errorf("passing report flagged: %q", msg)
	}
	ok.Vulns.High = 2
	if msg := gateViolation(gate, ok); !strings.Contains(msg, "高危漏洞 2") {
		t.Errorf("high vulns should fail: %q", msg)
	}
	src := &policySourceParams{ProtectedBranches: []string{"main", "release/*"}}
	if msg := sourceViolation(src, &Version{Name: "v1", Ref: "refs/heads/release/1.2"}); msg != "" {
		t.Errorf("protected branch flagged: %q", msg)
	}
	if msg := sourceViolation(src, &Version{Name: "v1", Ref: "refs/heads/feature/x"}); msg == "" {
		t.Error("feature branch should be rejected")
	}
	if msg := sourceViolation(src, &Version{Name: "v1", Ref: "refs/tags/v1"}); msg != "" {
		t.Errorf("tags allowed by default: %q", msg)
	}
	no := false
	src.AllowTags = &no
	if msg := sourceViolation(src, &Version{Name: "v1", Ref: "refs/tags/v1"}); msg == "" {
		t.Error("tags should be rejected when allow_tags=false")
	}
}
