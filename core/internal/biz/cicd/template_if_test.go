package biz

import (
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// 内置模板作业上的 if 用小写的变量名（event / branch），系统变量以大写登记：两者必须对得上，
// 否则部署作业恒被跳过、「合并请求不构建镜像」的守卫恒为真。
func TestTemplateJobConditionsAgainstSystemVars(t *testing.T) {
	t.Parallel()
	uc := &RunUsecase{}
	vars := func(trigger int32, ev cc.Event) *cc.ExprContext {
		in := &CreateRunInput{
			Pipeline: &Pipeline{Name: "api"}, Project: &Project{Code: "shop"}, App: &Application{Name: "api"},
			Trigger: trigger, Event: ev,
		}
		return &cc.ExprContext{Values: uc.systemVars(in, 1, "registry.example.com/shop/api", time.Unix(0, 0))}
	}
	events := map[string]*cc.ExprContext{
		"push main":     vars(cc.TriggerPush, cc.Event{Ref: "refs/heads/main", Branch: "main", SHA: "0123456789abcdef"}),
		"push other":    vars(cc.TriggerPush, cc.Event{Ref: "refs/heads/dev", Branch: "dev", SHA: "0123456789abcdef"}),
		"tag":           vars(cc.TriggerTag, cc.Event{Ref: "refs/tags/v1.0.0", Tag: "v1.0.0", SHA: "0123456789abcdef"}),
		"merge request": vars(cc.TriggerMergeRequest, cc.Event{Ref: "refs/heads/feature", Branch: "feature", SHA: "0123456789abcdef"}),
		"manual main":   vars(cc.TriggerManual, cc.Event{Ref: "refs/heads/main", Branch: "main", SHA: "0123456789abcdef"}),
	}
	want := map[string]map[string]bool{ // 作业 → 事件 → 是否运行
		"build":  {"push main": true, "push other": true, "tag": true, "merge request": false, "manual main": true},
		"deploy": {"push main": true, "push other": false, "tag": false, "merge request": false, "manual main": false},
	}
	for _, tpl := range Templates() {
		if tpl.Release {
			continue
		}
		src, err := tpl.Render(nil)
		if err != nil {
			t.Fatalf("%s: render: %v", tpl.Key, err)
		}
		spec, issues := CompileYAML(src)
		if spec == nil {
			t.Fatalf("%s: compile: %v", tpl.Key, issues)
		}
		for name, byEvent := range want {
			job := spec.Job(name)
			if job == nil {
				t.Fatalf("%s: job %s missing", tpl.Key, name)
			}
			for event, run := range byEvent {
				got, err := cc.Eval(job.If, events[event])
				if err != nil {
					t.Fatalf("%s/%s: %v", tpl.Key, name, err)
				}
				if got != run {
					t.Errorf("%s: job %s on %s (if: %s): run = %v, want %v", tpl.Key, name, event, job.If, got, run)
				}
			}
		}
	}
}
