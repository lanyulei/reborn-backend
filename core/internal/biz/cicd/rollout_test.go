package biz

import (
	"strings"
	"testing"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

func TestJudgeRollout(t *testing.T) {
	t.Parallel()
	steps := []RolloutStep{{Kind: "setWeight", Weight: 20}, {Kind: "pause"}, {Kind: "setWeight", Weight: 50}, {Kind: "pause", PauseSeconds: 60}}
	tgt := func(phase string, step int32, paused bool) RolloutTarget {
		return RolloutTarget{Namespace: "ns", Name: "web", Strategy: cc.StrategyCanary, Phase: phase, Step: step, Steps: steps, Weight: 20, Paused: paused, Ready: 2, Desired: 2}
	}
	cases := []struct {
		name     string
		targets  []RolloutTarget
		want     rolloutVerdict
		phase    string // 快照顶层取自最需要关注的目标
		pauseKey string
		timed    bool
	}{
		{"all healthy", []RolloutTarget{tgt(cc.RolloutHealthy, 4, false), tgt(cc.RolloutHealthy, 4, false)}, rolloutDone, cc.RolloutHealthy, "", false},
		{"progressing", []RolloutTarget{tgt(cc.RolloutHealthy, 4, false), tgt(cc.RolloutProgressing, 0, false)}, rolloutProgressing, cc.RolloutProgressing, "", false},
		{"timed pause is not waiting for a human", []RolloutTarget{tgt(cc.RolloutPaused, 3, false)}, rolloutProgressing, cc.RolloutPaused, "", true},
		{"paused for a human", []RolloutTarget{tgt(cc.RolloutProgressing, 0, false), tgt(cc.RolloutPaused, 1, true)}, rolloutWaitingHuman, cc.RolloutPaused, "1@1", false},
		{"failure wins over a pause", []RolloutTarget{tgt(cc.RolloutPaused, 1, true), tgt(cc.RolloutDegraded, 1, false)}, rolloutFailed, cc.RolloutDegraded, "0@1", false},
	}
	for _, c := range cases {
		got, text := judgeRollout(c.targets)
		snap := buildRolloutSnapshot(c.targets, time.Unix(1, 0))
		if got != c.want || snap.Phase != c.phase || rolloutPauseKey(c.targets) != c.pauseKey || timedPause(c.targets) != c.timed {
			t.Errorf("%s: verdict=%d (%s) phase=%s pauseKey=%q timed=%v", c.name, got, text, snap.Phase, rolloutPauseKey(c.targets), timedPause(c.targets))
		}
		if (got == rolloutDone) != (text == "") {
			t.Errorf("%s: text = %q", c.name, text)
		}
	}
	// 快照比较不看时间与人工操作；进度变了才算不同。
	a := buildRolloutSnapshot([]RolloutTarget{tgt(cc.RolloutPaused, 1, true)}, time.Unix(1, 0))
	b := buildRolloutSnapshot([]RolloutTarget{tgt(cc.RolloutPaused, 1, true)}, time.Unix(99, 0))
	b.LastAction = &RolloutAction{Action: cc.RolloutActionPromote}
	if !rolloutEqual(a, b) || rolloutEqual(a, buildRolloutSnapshot([]RolloutTarget{tgt(cc.RolloutProgressing, 2, false)}, time.Unix(1, 0))) || rolloutEqual(nil, a) {
		t.Error("rolloutEqual must ignore time and last_action and detect progress")
	}
	// 推进只作用在等人的目标上；全量 / 中止作用在所有未完成且控制器已处理的目标上。
	paused, running, stale := &RolloutState{Phase: cc.RolloutPaused, Paused: true, Observed: true}, &RolloutState{Phase: cc.RolloutProgressing, Observed: true}, &RolloutState{Phase: cc.RolloutProgressing}
	healthy := &RolloutState{Phase: cc.RolloutHealthy, Observed: true}
	for _, c := range []struct {
		action string
		st     *RolloutState
		want   bool
	}{
		{cc.RolloutActionPromote, paused, true},
		{cc.RolloutActionPromote, running, false},
		{cc.RolloutActionPromote, healthy, false},
		{cc.RolloutActionPromoteFull, running, true},
		{cc.RolloutActionAbort, paused, true},
		{cc.RolloutActionAbort, healthy, false},
		{cc.RolloutActionAbort, stale, false},
	} {
		if rolloutWants(c.action, c.st) != c.want {
			t.Errorf("rolloutWants(%s, %+v) != %v", c.action, c.st, c.want)
		}
	}
}

func TestRenderFormRollout(t *testing.T) {
	t.Parallel()
	render := func(s *DeployStrategy) string {
		f := &FormDeploy{Replicas: 4, Port: 80, Strategy: s}
		if err := normalizeForm(f); err != nil {
			t.Fatalf("normalizeForm: %v", err)
		}
		out, err := renderFormManifests("web", "registry/app:1", f, nil)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	cases := []struct {
		name     string
		strategy *DeployStrategy
		want     []string
		absent   []string
	}{
		{"rolling", &DeployStrategy{}, []string{"kind: Deployment", "apiVersion: apps/v1"}, []string{"kind: Rollout", "strategy:"}},
		{
			"canary with default steps", &DeployStrategy{Kind: cc.StrategyCanary},
			[]string{"apiVersion: argoproj.io/v1alpha1", "kind: Rollout", "replicas: 4", "image: registry/app:1", "canary:", "setWeight: 20", "pause: {}", "setWeight: 50", "duration: 60", "setWeight: 100", "kind: Service"},
			[]string{"kind: Deployment", "web-preview"},
		},
		{
			"bluegreen with preview", &DeployStrategy{Kind: cc.StrategyBlueGreen, PreviewService: true},
			[]string{"kind: Rollout", "blueGreen:", "activeService: web", "previewService: web-preview", "autoPromotionEnabled: false", "name: web-preview"},
			[]string{"kind: Deployment", "canary:"},
		},
	}
	for _, c := range cases {
		out := render(c.strategy)
		for _, w := range c.want {
			if !strings.Contains(out, w) {
				t.Errorf("%s: manifest lacks %q:\n%s", c.name, w, out)
			}
		}
		for _, w := range c.absent {
			if strings.Contains(out, w) {
				t.Errorf("%s: manifest must not contain %q", c.name, w)
			}
		}
	}
	w, p := int32(150), int32(5)
	for i, bad := range []*DeployStrategy{
		{Kind: "shadow"},
		{Kind: cc.StrategyCanary, Steps: []StrategyStep{{SetWeight: &w}}},
		{Kind: cc.StrategyCanary, Steps: []StrategyStep{{}}},
		{Kind: cc.StrategyCanary, Steps: []StrategyStep{{SetWeight: &p, PauseSeconds: &p}}},
	} {
		if _, err := normalizeStrategy(bad); err == nil {
			t.Errorf("case %d: normalizeStrategy must reject %+v", i, bad)
		}
	}
	if ref, ok := rolloutWorkload(ReleaseConfig{Method: cc.DeployForm, Deploy: DeployConfig{Form: &FormDeploy{Strategy: &DeployStrategy{Kind: cc.StrategyCanary}}}}, "web"); !ok || ref.Name != "web" {
		t.Errorf("form with a strategy must be observed as a Rollout: %+v %v", ref, ok)
	}
	if _, ok := rolloutWorkload(ReleaseConfig{Method: cc.DeploySetImage, Deploy: DeployConfig{Workload: &WorkloadRef{Kind: "Deployment"}}}, "web"); ok {
		t.Error("a Deployment is not a Rollout")
	}
}
