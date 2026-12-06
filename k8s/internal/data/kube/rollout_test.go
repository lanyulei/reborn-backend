package kube

import (
	"testing"

	"github.com/lanyulei/reborn/backend/kit/k8scontract"

	"sigs.k8s.io/yaml"
)

func rolloutFixture(t *testing.T, doc string) map[string]any {
	t.Helper()
	var obj map[string]any
	if err := yaml.Unmarshal([]byte(doc), &obj); err != nil {
		t.Fatal(err)
	}
	return obj
}

const canarySpec = `
metadata: {generation: 3}
spec:
  replicas: 4
  strategy:
    canary:
      steps:
        - setWeight: 20
        - pause: {}
        - setWeight: 50
        - pause: {duration: 2m}
        - analysis: {}
`

func TestNormalizeRollout(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, doc  string
		phase      string
		step       int32
		weight     int32
		paused     bool
		indefinite bool
		observed   bool
		aborted    bool
	}{
		{
			name: "canary paused at an indefinite step", phase: k8scontract.RolloutPhasePaused, step: 1, weight: 20, paused: true, indefinite: true, observed: true,
			doc: canarySpec + `
status:
  observedGeneration: "3"
  phase: Paused
  currentStepIndex: 1
  stableRS: aaa
  currentPodHash: bbb
  controllerPause: true
  pauseConditions: [{reason: CanaryPauseStep, startTime: "2026-01-01T00:00:00Z"}]
`,
		},
		{
			name: "canary in a timed pause", phase: k8scontract.RolloutPhasePaused, step: 3, weight: 50, paused: true, observed: true,
			doc: canarySpec + `
status:
  observedGeneration: "3"
  phase: Paused
  currentStepIndex: 3
  stableRS: aaa
  currentPodHash: bbb
  pauseConditions: [{reason: CanaryPauseStep}]
`,
		},
		{
			// 推进之后、控制器调谐之前：phase 仍是 Paused，但暂停条件已清空 → 进行中。
			name: "promoted but not reconciled yet", phase: k8scontract.RolloutPhaseProgressing, step: 1, weight: 20, observed: true,
			doc: canarySpec + `
status: {observedGeneration: "3", phase: Paused, currentStepIndex: 1, stableRS: aaa, currentPodHash: bbb}
`,
		},
		{
			name: "bluegreen awaiting promotion", phase: k8scontract.RolloutPhasePaused, paused: true, indefinite: true, observed: true,
			doc: `
metadata: {generation: 2}
spec:
  replicas: 2
  strategy: {blueGreen: {activeService: web, previewService: web-preview, autoPromotionEnabled: false}}
status:
  observedGeneration: 2
  phase: Paused
  stableRS: aaa
  currentPodHash: bbb
  blueGreen: {activeSelector: aaa, previewSelector: bbb}
  pauseConditions: [{reason: BlueGreenPause}]
`,
		},
		{
			name: "healthy", phase: k8scontract.RolloutPhaseHealthy, step: 5, weight: 100, observed: true,
			doc: canarySpec + `
status: {observedGeneration: "3", phase: Healthy, currentStepIndex: 5, stableRS: bbb, currentPodHash: bbb, readyReplicas: 4, updatedReplicas: 4, availableReplicas: 4}
`,
		},
		{
			// Healthy 是上一个版本的：新版本还没成为稳定版本，不能当作完成。
			name: "healthy phase but new revision not stable", phase: k8scontract.RolloutPhaseProgressing, weight: 20, observed: true,
			doc: canarySpec + `
status: {observedGeneration: "3", phase: Healthy, currentStepIndex: 0, stableRS: aaa, currentPodHash: bbb}
`,
		},
		{
			name: "aborted", phase: k8scontract.RolloutPhaseDegraded, step: 1, aborted: true, observed: true,
			doc: canarySpec + `
status: {observedGeneration: "3", phase: Degraded, message: "RolloutAborted: aborted", abort: true, currentStepIndex: 1, stableRS: aaa, currentPodHash: bbb}
`,
		},
		{
			name: "degraded", phase: k8scontract.RolloutPhaseDegraded, weight: 20, observed: true,
			doc: canarySpec + `
status: {observedGeneration: "3", phase: Degraded, message: "ProgressDeadlineExceeded", currentStepIndex: 0, stableRS: aaa, currentPodHash: bbb}
`,
		},
		{
			// 中止后重试、控制器调谐之前：phase 与 message 还是中止时的，abort 已清 → 进行中。
			name: "retried but not reconciled yet", phase: k8scontract.RolloutPhaseProgressing, step: 1, weight: 20, observed: true,
			doc: canarySpec + `
status: {observedGeneration: "3", phase: Degraded, message: "RolloutAborted: Rollout aborted update to revision 3", abort: false, currentStepIndex: 1, stableRS: aaa, currentPodHash: bbb}
`,
		},
		{
			// 已要求全量、暂停条件还没被清掉 → 不算暂停。
			name: "promote-full requested", phase: k8scontract.RolloutPhaseProgressing, step: 1, weight: 20, observed: true,
			doc: canarySpec + `
status: {observedGeneration: "3", phase: Paused, promoteFull: true, currentStepIndex: 1, stableRS: aaa, currentPodHash: bbb, pauseConditions: [{reason: CanaryPauseStep}]}
`,
		},
		{
			// 刚换完镜像：status 还是上一次更新的（Healthy），控制器没处理过当前版本。
			name: "generation not observed", phase: k8scontract.RolloutPhaseProgressing, step: 5, weight: 100,
			doc: canarySpec + `
status: {observedGeneration: "2", phase: Healthy, currentStepIndex: 5, stableRS: aaa, currentPodHash: aaa}
`,
		},
	}
	for _, c := range cases {
		got := normalizeRollout(rolloutFixture(t, c.doc), nil)
		if got.Phase != c.phase || got.CurrentStepIndex != c.step || got.Weight != c.weight || got.Paused != c.paused ||
			got.PausedIndefinitely != c.indefinite || got.Observed != c.observed || got.Aborted != c.aborted {
			t.Errorf("%s: got phase=%s step=%d weight=%d paused=%v indefinite=%v observed=%v aborted=%v",
				c.name, got.Phase, got.CurrentStepIndex, got.Weight, got.Paused, got.PausedIndefinitely, got.Observed, got.Aborted)
		}
	}
	// 引用 Deployment 的 Rollout：Deployment 改过而控制器还没看到 → 未观察。
	ro := rolloutFixture(t, canarySpec+`
status: {observedGeneration: "3", workloadObservedGeneration: "6", phase: Healthy, currentStepIndex: 5, stableRS: aaa, currentPodHash: aaa}
`)
	if got := normalizeRollout(ro, map[string]any{"metadata": map[string]any{"generation": int64(7)}}); got.Observed || got.Phase != k8scontract.RolloutPhaseProgressing {
		t.Errorf("workloadRef not observed: %+v", got)
	}
}

func TestRolloutPatches(t *testing.T) {
	t.Parallel()
	paused := rolloutFixture(t, canarySpec+`
status: {currentStepIndex: 1, stableRS: aaa, currentPodHash: bbb, pauseConditions: [{reason: CanaryPauseStep}]}
`)
	running := rolloutFixture(t, canarySpec+`
status: {currentStepIndex: 2, stableRS: aaa, currentPodHash: bbb}
`)
	healthy := rolloutFixture(t, canarySpec+`
status: {currentStepIndex: 5, stableRS: bbb, currentPodHash: bbb}
`)
	cases := []struct {
		name   string
		ro     map[string]any
		action string
		want   string // 期望的 status 补丁（YAML）；空 = 空操作
	}{
		{"promote paused", paused, k8scontract.RolloutPromote, `{"status":{"pauseConditions":null}}`},
		{"promote twice is a no-op", running, k8scontract.RolloutPromote, ""},
		{"promote-full", running, k8scontract.RolloutPromoteFull, `{"status":{"promoteFull":true}}`},
		{"promote-full when already stable", healthy, k8scontract.RolloutPromoteFull, ""},
		{"abort", paused, k8scontract.RolloutAbort, `{"status":{"abort":true}}`},
		{"abort with nothing in progress", healthy, k8scontract.RolloutAbort, ""},
		{"retry when not aborted", running, k8scontract.RolloutRetry, ""},
	}
	for _, c := range cases {
		p, err := rolloutPatches(c.ro, c.action)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		got := ""
		if p.status != nil {
			raw, _ := yaml.Marshal(p.status)
			j, _ := yaml.YAMLToJSON(raw)
			got = string(j)
		}
		if got != c.want || p.noop() != (c.want == "") {
			t.Errorf("%s: status patch = %s, want %s", c.name, got, c.want)
		}
	}
	if _, err := rolloutPatches(paused, "skip"); err == nil {
		t.Error("unknown action must be rejected")
	}
}
