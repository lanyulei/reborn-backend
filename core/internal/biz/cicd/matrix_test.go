package biz

import (
	"slices"
	"strings"
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// matrixYAML 以给定的 strategy 段（已缩进 4 格）与作业体拼一条两阶段流水线：build → test（矩阵）→ report。
func matrixYAML(strategy, body string) string {
	return `
stages: [build, test, report]
jobs:
  build:
    stage: build
    image: golang:1.23
    steps: [{run: make}]
  test:
    stage: test
` + strategy + body + `
  report:
    stage: report
    image: alpine:3.20
    steps: [{run: echo done}]
`
}

const matrixBody = `
    image: golang:${{ matrix.go }}-${{matrix.os}}
    env: {TARGET: "${{ matrix.os }}"}
    steps:
      - name: test on ${{ matrix.os }}
        run: go test ./... -tags go${{ matrix.go }}
`

func TestMatrixExpansion(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		strategy string
		body     string
		// wantJobs 展开出的矩阵作业名（按顺序）；wantErr 非空时期望编译失败且消息含它。
		wantJobs []string
		wantErr  string
		check    func(t *testing.T, spec *cc.Spec)
	}{
		{
			name: "product in declared order with substitution, env and needs fan-in",
			strategy: `    strategy:
      matrix:
        go: ["1.22", 1.23]
        os: [alpine, debian]
`,
			body:     matrixBody,
			wantJobs: []string{"test (1.22, alpine)", "test (1.22, debian)", "test (1.23, alpine)", "test (1.23, debian)"},
			check: func(t *testing.T, spec *cc.Spec) {
				j := spec.Job("test (1.23, debian)")
				if j.Image != "golang:1.23-debian" || j.Env["TARGET"] != "debian" || j.Env["MATRIX_GO"] != "1.23" || j.Env["MATRIX_OS"] != "debian" {
					t.Errorf("substitution / env wrong: image %q env %v", j.Image, j.Env)
				}
				if st := j.Steps[0]; st.Name != "test on debian" || !strings.HasSuffix(st.Run, "-tags go1.23") {
					t.Errorf("step not substituted: %+v", st)
				}
				if j.MatrixOf != "test" || j.Matrix["go"] != "1.23" || !j.MatrixFailFast || !slices.Equal(j.Needs, []string{"build"}) {
					t.Errorf("matrix metadata / own needs wrong: %+v", j)
				}
				if got := spec.Job("report").Needs; len(got) != 4 || !slices.Contains(got, "test (1.22, alpine)") {
					t.Errorf("report should need every combination, got %v", got)
				}
			},
		},
		{
			name: "exclude then include (merge into a match, append otherwise)",
			strategy: `    strategy:
      fail_fast: false
      matrix:
        go: ["1.22", "1.23"]
        os: [alpine, debian]
        exclude: [{go: "1.22", os: debian}]
        include:
          - {go: "1.23", os: alpine, experimental: "true"}
          - {go: "1.24", os: alpine}
`,
			body:     matrixBody,
			wantJobs: []string{"test (1.22, alpine)", "test (1.23, alpine, true)", "test (1.23, debian)", "test (1.24, alpine)"},
			check: func(t *testing.T, spec *cc.Spec) {
				if j := spec.Job("test (1.23, alpine, true)"); j.Env["MATRIX_EXPERIMENTAL"] != "true" || j.MatrixFailFast {
					t.Errorf("include extras / fail_fast wrong: %+v", j)
				}
			},
		},
		{
			name: "if is rewritten per combination",
			strategy: `    strategy:
      matrix: {os: [alpine, debian]}
    if: matrix.os == 'alpine' || '${{ matrix.os }}' == "x"
`,
			body:     matrixBody[:strings.Index(matrixBody, "golang:")] + "golang:1.23-${{ matrix.os }}\n    steps: [{run: make}]\n",
			wantJobs: []string{"test (alpine)", "test (debian)"},
			check: func(t *testing.T, spec *cc.Spec) {
				j := spec.Job("test (debian)")
				if j.If != `'debian' == 'alpine' || 'debian' == "x"` {
					t.Errorf("if = %q", j.If)
				}
				if ok, err := cc.Eval(spec.Job("test (alpine)").If, &cc.ExprContext{}); err != nil || !ok {
					t.Errorf("alpine combination should pass its if: %v %v", ok, err)
				}
			},
		},
		{
			name: "max_parallel chains combinations into lanes",
			strategy: `    strategy:
      max_parallel: 2
      matrix: {n: [1, 2, 3, 4, 5]}
`,
			body:     "    image: alpine:3.20\n    steps:\n      - run: echo ${{ matrix.n }}\n",
			wantJobs: []string{"test (1)", "test (2)", "test (3)", "test (4)", "test (5)"},
			check: func(t *testing.T, spec *cc.Spec) {
				if got := spec.Job("test (5)").Needs; !slices.Equal(got, []string{"build", "test (3)"}) {
					t.Errorf("test (5) needs = %v, want build + test (3)", got)
				}
				if got := spec.Job("test (2)").Needs; !slices.Equal(got, []string{"build"}) {
					t.Errorf("test (2) needs = %v, want build only", got)
				}
			},
		},
		{
			name: "long values are truncated with a stable hash suffix",
			strategy: `    strategy:
      matrix:
        target: [` + strings.Repeat("a", 60) + `-x, ` + strings.Repeat("a", 60) + `-y]
`,
			body: "    image: alpine:3.20\n    steps:\n      - run: make ${{ matrix.target }}\n",
			check: func(t *testing.T, spec *cc.Spec) {
				a, b := spec.Jobs[1].Name, spec.Jobs[2].Name
				if a == b || len(a) > cc.MaxJobNameLen || len(b) > cc.MaxJobNameLen || !strings.HasPrefix(a, "test (aaaa") {
					t.Errorf("truncated names must be unique and within the limit: %q %q", a, b)
				}
			},
		},
		{name: "unknown key", strategy: "    strategy:\n      matrix: {os: [alpine]}\n", body: "    image: alpine:${{ matrix.version }}\n    steps: [{run: make}]\n", wantErr: "undefined matrix key"},
		{name: "reference outside a matrix job", strategy: "", body: matrixBody, wantErr: "has no strategy.matrix"},
		{name: "too many dimensions", strategy: "    strategy:\n      matrix: {a: [1], b: [1], c: [1], d: [1], e: [1], f: [1]}\n", body: matrixBody, wantErr: "at most 5 dimensions"},
		{name: "too many combinations", strategy: "    strategy:\n      matrix: {a: [1,2,3,4,5,6,7,8,9], b: [1,2,3,4,5,6,7,8]}\n", body: matrixBody, wantErr: "more than 64 combinations"},
		{name: "too many jobs", strategy: "    strategy:\n      matrix: {a: [1,2,3,4,5,6,7], b: [1,2,3,4,5,6,7]}\n", body: matrixBody, wantErr: "at most 50 jobs"},
		{name: "non-scalar value", strategy: "    strategy:\n      matrix: {a: [[1, 2]]}\n", body: matrixBody, wantErr: "must be scalars"},
		{name: "bad key", strategy: "    strategy:\n      matrix: {\"a-b\": [1]}\n", body: matrixBody, wantErr: "is invalid"},
		{name: "value too long", strategy: "    strategy:\n      matrix: {a: [" + strings.Repeat("x", 65) + "]}\n", body: matrixBody, wantErr: "exceeds 64 bytes"},
		{name: "exclude everything", strategy: "    strategy:\n      matrix: {a: [1], exclude: [{a: 1}]}\n", body: matrixBody, wantErr: "no combinations left"},
		{
			name:     "max_parallel with needs requires fail_fast",
			strategy: "    strategy:\n      fail_fast: false\n      max_parallel: 1\n      matrix: {go: [1, 2], os: [a]}\n",
			body:     matrixBody, wantErr: "requires fail_fast: true",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			spec, issues := CompileYAML(matrixYAML(c.strategy, c.body))
			if c.wantErr != "" {
				if len(issues) == 0 || !strings.Contains(issues[0].Message, c.wantErr) {
					t.Fatalf("issues = %v, want one containing %q", issues, c.wantErr)
				}
				return
			}
			if len(issues) > 0 {
				t.Fatalf("unexpected issues: %v", issues)
			}
			var got []string
			for _, j := range spec.Jobs {
				if j.MatrixOf == "test" {
					got = append(got, j.Name)
				}
			}
			if c.wantJobs != nil && !slices.Equal(got, c.wantJobs) {
				t.Fatalf("expanded jobs = %q, want %q", got, c.wantJobs)
			}
			// 冻结规格经 JSON 往返后仍须通过校验（重跑沿用冻结规格）。
			clone, err := cloneSpec(spec)
			if err != nil {
				t.Fatal(err)
			}
			clone.Normalize()
			if err := clone.Validate(); err != nil {
				t.Fatalf("expanded spec must stay valid after a JSON round trip: %v", err)
			}
			if c.check != nil {
				c.check(t, spec)
			}
		})
	}
}

// 必含步骤落到矩阵作业上时要注入它的每一条组合。
func TestInjectStepIntoMatrix(t *testing.T) {
	t.Parallel()
	spec, issues := CompileYAML(matrixYAML("    strategy:\n      matrix: {go: [1.22, 1.23], os: [alpine]}\n", matrixBody))
	if len(issues) > 0 {
		t.Fatal(issues)
	}
	spec.Jobs = spec.Jobs[1:3] // 只留矩阵的两条组合：它们既是首个也是最后一个 runner 作业
	if job := injectStep(spec, &policyStepParams{Uses: "builtin/trivy@1", Position: "last"}); job != "test" {
		t.Fatalf("injectStep job = %q, want the matrix name", job)
	}
	for _, j := range spec.Jobs {
		if last := j.Steps[len(j.Steps)-1]; last.Uses != "builtin/trivy@1" {
			t.Errorf("job %q: required step missing, steps = %+v", j.Name, j.Steps)
		}
	}
}
