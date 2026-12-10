package biz

import (
	"strings"
	"testing"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// refGuardSpec 一份典型的仓库定义：build → approve（平台审批）→ deploy（平台发布到 test），develop 与 main 的推送都触发。
func refGuardSpec() *cc.Spec {
	return &cc.Spec{
		Triggers: cc.Triggers{Push: &cc.PushTrigger{Branches: []string{"main", "develop"}}, Tag: &cc.TagTrigger{Tags: []string{"v*"}}},
		Jobs: []cc.JobSpec{
			{Name: "build", Kind: cc.JobKindRunner},
			{Name: "approve", Kind: cc.JobKindPlatform, Uses: "platform/approval@1", With: map[string]string{"title": "go"}, Needs: []string{"build"}},
			{Name: "deploy", Kind: cc.JobKindPlatform, Uses: "platform/deploy@1", With: map[string]string{"environment": "test"}, Needs: []string{"approve"}},
		},
	}
}

func refGuardRun(trigger int32, branch, tag string, spec *cc.Spec) *Run {
	return &Run{Trigger: trigger, Spec: spec, Event: cc.Event{Branch: branch, Tag: tag}}
}

func refGuardJob(spec *cc.Spec, name string) *Job {
	for i := range spec.Jobs {
		if spec.Jobs[i].Name == name {
			return &Job{Name: name, Spec: spec.Jobs[i]}
		}
	}
	return &Job{Name: name}
}

// 分支上的定义与缺省分支一致：推 develop 自动发测试环境这类正常用法照常执行。
func TestRefDriftAllowsWhatTheDefaultBranchDefines(t *testing.T) {
	t.Parallel()
	trusted := refGuardSpec()
	for _, tc := range []struct {
		name    string
		trigger int32
		branch  string
		tag     string
	}{
		{"push to a branch the default branch lists", cc.TriggerPush, "develop", ""},
		{"tag the default branch lists", cc.TriggerTag, "", "v1.2.3"},
		{"manual run on any branch", cc.TriggerManual, "feature/x", ""},
		{"scheduled run", cc.TriggerSchedule, "develop", ""},
	} {
		branch := refGuardSpec()
		// 构建作业随分支变化不影响判定。
		branch.Jobs[0].Image = "golang:1.27"
		run := refGuardRun(tc.trigger, tc.branch, tc.tag, branch)
		if why := refDrift(run, refGuardJob(branch, "deploy"), trusted); why != "" {
			t.Errorf("%s: blocked: %s", tc.name, why)
		}
	}
}

// 分支上私自改的定义：扩大触发范围、改目标环境、加平台作业、摘掉审批关口，都不能执行。
func TestRefDriftBlocksUnreviewedPlatformActions(t *testing.T) {
	t.Parallel()
	trusted := refGuardSpec()
	cases := []struct {
		name    string
		trigger int32
		branch  string
		tag     string
		job     string
		mutate  func(s *cc.Spec)
		want    string
	}{
		{
			"branch widened its own push trigger", cc.TriggerPush, "feature/x", "", "deploy",
			func(s *cc.Spec) { s.Triggers.Push.Branches = []string{"**"} }, "没有让这个分支的推送触发",
		},
		{
			"tag outside the default branch's pattern", cc.TriggerTag, "", "evil", "deploy",
			func(s *cc.Spec) { s.Triggers.Tag.Tags = nil }, "没有让这个标签触发",
		},
		{
			"deploy retargeted to another environment", cc.TriggerPush, "develop", "", "deploy",
			func(s *cc.Spec) { s.Jobs[2].With = map[string]string{"environment": "prod"} }, "参数（with）",
		},
		{
			"platform job added on the branch", cc.TriggerPush, "develop", "", "pwn",
			func(s *cc.Spec) {
				s.Jobs = append(s.Jobs, cc.JobSpec{Name: "pwn", Kind: cc.JobKindPlatform, Uses: "platform/job@1", With: map[string]string{"template": "t"}})
			}, "没有作业",
		},
		{
			"approval gate dropped from needs", cc.TriggerPush, "develop", "", "deploy",
			func(s *cc.Spec) { s.Jobs[2].Needs = []string{"build"} }, "前置作业（needs）",
		},
		{
			"approval gate replaced by a runner job of the same name", cc.TriggerPush, "develop", "", "deploy",
			func(s *cc.Spec) {
				s.Jobs[1] = cc.JobSpec{Name: "approve", Kind: cc.JobKindRunner, Needs: []string{"build"}}
			}, "类型",
		},
		{
			"approval gate rewritten", cc.TriggerPush, "develop", "", "deploy",
			func(s *cc.Spec) { s.Jobs[1].With = map[string]string{"title": "auto"} }, "参数（with）",
		},
		{
			"run condition removed", cc.TriggerPush, "develop", "", "deploy",
			func(s *cc.Spec) { s.Jobs[2].If = "false || true" }, "运行条件（if）",
		},
		{
			"manual run with a changed platform job", cc.TriggerManual, "feature/x", "", "deploy",
			func(s *cc.Spec) { s.Jobs[2].Uses = "platform/job@1" }, "uses",
		},
	}
	for _, tc := range cases {
		branch := refGuardSpec()
		tc.mutate(branch)
		run := refGuardRun(tc.trigger, tc.branch, tc.tag, branch)
		why := refDrift(run, refGuardJob(branch, tc.job), trusted)
		if !strings.Contains(why, tc.want) {
			t.Errorf("%s: why = %q, want it to mention %q", tc.name, why, tc.want)
		}
	}
}

// 运行没有冻结规格时退回只核对作业本身；前置链成环不会死循环。
func TestRefDriftEdgeCases(t *testing.T) {
	t.Parallel()
	trusted := refGuardSpec()
	run := refGuardRun(cc.TriggerManual, "develop", "", nil)
	if why := refDrift(run, refGuardJob(trusted, "deploy"), trusted); why == "" {
		t.Error("without a frozen spec the needed approval job cannot be verified and must block")
	}
	loop := &cc.Spec{Jobs: []cc.JobSpec{
		{Name: "a", Kind: cc.JobKindPlatform, Uses: "platform/deploy@1", Needs: []string{"b"}},
		{Name: "b", Kind: cc.JobKindRunner, Needs: []string{"a"}},
	}}
	if why := refDrift(refGuardRun(cc.TriggerManual, "x", "", loop), refGuardJob(loop, "a"), loop); why != "" {
		t.Errorf("identical cyclic definitions: blocked: %s", why)
	}
}
