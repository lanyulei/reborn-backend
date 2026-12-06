package biz

import (
	"strings"
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

func TestParseIncludeRef(t *testing.T) {
	t.Parallel()
	ref, err := parseIncludeRef("repo/gitlab/platform/ci-lib/jobs/go-lint.yaml@main")
	if err != nil {
		t.Fatal(err)
	}
	if ref.Source != "gitlab" || ref.Repo != "platform/ci-lib" || ref.Path != "jobs/go-lint.yaml" || ref.Ref != "main" {
		t.Fatalf("parseIncludeRef = %+v", ref)
	}
	for _, bad := range []string{"repo/gitlab/x@main", "repo/gitlab/g/p/job.yaml", "repo/gitlab/g/p/job.txt@main", "repo//g/p/job.yaml@main"} {
		if _, err := parseIncludeRef(bad); err == nil {
			t.Errorf("parseIncludeRef(%q) should fail", bad)
		}
	}
}

func TestParseIncludeDoc(t *testing.T) {
	t.Parallel()
	raw := []byte(`
image: golangci/golangci-lint:v1.60
inputs:
  args: "./..."
  strict: "false"
env:
  CGO_ENABLED: "0"
steps:
  - uses: builtin/checkout@1
  - run: golangci-lint run $INPUT_ARGS
`)
	job, err := parseIncludeDoc("platform/ci-lib/jobs/go-lint.yaml@main", raw, map[string]string{"args": "./cmd/..."})
	if err != nil {
		t.Fatal(err)
	}
	if job.Image != "golangci/golangci-lint:v1.60" || len(job.Steps) != 2 {
		t.Fatalf("job = %+v", job)
	}
	if job.Env["INPUT_ARGS"] != "./cmd/..." || job.Env["INPUT_STRICT"] != "false" || job.Env["CGO_ENABLED"] != "0" {
		t.Fatalf("env = %v", job.Env)
	}
	if _, err := parseIncludeDoc("f", raw, map[string]string{"nope": "1"}); err == nil || !strings.Contains(err.Error(), "unknown input") {
		t.Errorf("undeclared input should fail: %v", err)
	}
	if _, err := parseIncludeDoc("f", []byte("uses: repo/a/b/c/d.yaml@x\nsteps: [{run: x}]"), nil); err == nil || !strings.Contains(err.Error(), "depth 1") {
		t.Errorf("nested uses should fail: %v", err)
	}
	if _, err := parseIncludeDoc("f", []byte("image: x"), nil); err == nil {
		t.Error("missing steps should fail")
	}
	caller := &cc.JobSpec{Name: "lint", Stage: "verify", Needs: []string{"build"}, If: "branch == 'main'", Uses: "repo/gitlab/platform/ci-lib/jobs/go-lint.yaml@main", Env: map[string]string{"CGO_ENABLED": "1"}}
	inlineJob(caller, job)
	if caller.Uses != "" || caller.Kind != cc.JobKindRunner || caller.Stage != "verify" || caller.Needs[0] != "build" || caller.Env["CGO_ENABLED"] != "1" || caller.Image == "" {
		t.Fatalf("inlineJob = %+v", caller)
	}
}

func TestCompileYAMLWithResolver(t *testing.T) {
	t.Parallel()
	src := `
jobs:
  lint:
    uses: repo/gitlab/platform/ci-lib/jobs/go-lint.yaml@main
    with: {args: "./..."}
`
	if _, issues := CompileYAML(src); len(issues) == 0 || !strings.Contains(issues[0].Message, "repository access") {
		t.Fatalf("CompileYAML without resolver should fail: %v", issues)
	}
	spec, issues := CompileYAMLWith(src, func(j *cc.JobSpec) error {
		inc, err := parseIncludeDoc("f", []byte("image: golang:1.22\nsteps:\n  - run: go vet ./..."), j.With)
		if err != nil {
			return err
		}
		inlineJob(j, inc)
		return nil
	})
	if len(issues) > 0 {
		t.Fatalf("CompileYAMLWith: %v", issues)
	}
	if spec.Jobs[0].Kind != cc.JobKindRunner || spec.Jobs[0].Env["INPUT_ARGS"] != "./..." || spec.Jobs[0].Uses != "" {
		t.Fatalf("inlined job = %+v", spec.Jobs[0])
	}
}
