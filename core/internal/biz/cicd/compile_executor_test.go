package biz

import (
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

func TestDefaultExecutors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		job  cc.JobSpec
		want string
	}{
		{"checkout only keeps empty", cc.JobSpec{Kind: cc.JobKindRunner, Steps: []cc.StepSpec{{Uses: "builtin/checkout@1"}, {Run: "make"}}}, ""},
		{"other builtin defaults to docker", cc.JobSpec{Kind: cc.JobKindRunner, Steps: []cc.StepSpec{{Uses: "builtin/checkout@1"}, {Uses: "builtin/build-image@1"}}}, cc.ExecutorNameDocker},
		{"explicit executor kept", cc.JobSpec{Kind: cc.JobKindRunner, RunsOn: cc.RunsOn{Executor: cc.ExecutorNameKubernetes}, Steps: []cc.StepSpec{{Uses: "builtin/cache@1"}}}, cc.ExecutorNameKubernetes},
		{"platform job untouched", cc.JobSpec{Kind: cc.JobKindPlatform, Uses: "platform/deploy@1"}, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			spec := &cc.Spec{Jobs: []cc.JobSpec{c.job}}
			defaultExecutors(spec)
			if got := spec.Jobs[0].RunsOn.Executor; got != c.want {
				t.Fatalf("executor = %q, want %q", got, c.want)
			}
		})
	}
}
