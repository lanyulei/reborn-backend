package kube

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/k8s/internal/biz"
	"github.com/lanyulei/reborn/backend/kit/k8scontract"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// 渐进式发布：Argo Rollouts 的 Rollout（契约见 kit/k8scontract/rollout.go）。一律经动态客户端、以用户身份访问；
// 不引入 argo-rollouts 的类型包，字段按 argoproj.io/v1alpha1 的结构直接读写。
//
// 推进 / 全量 / 中止 / 重试的做法与 kubectl argo rollouts 插件一致：改的是 status 里控制器约定的字段
// （pauseConditions / promoteFull / abort），控制器看到后接着调谐。v0.10 起 Rollout 的 CRD 启用了 status 子资源，
// 对主资源的补丁改不到 status；更早的版本没有子资源。所以先补 status 子资源，集群答 404（子资源不存在）再退回
// 对主资源补一份合并后的补丁。

// rolloutHashLabel 控制器打在 ReplicaSet / Pod 上的版本标签。
const rolloutHashLabel = "rollouts-pod-template-hash"

// 控制器写在 status.pauseConditions[].reason 里的暂停原因。
const (
	pauseReasonCanaryStep = "CanaryPauseStep"
	pauseReasonBlueGreen  = "BlueGreenPause"
)

// rolloutsMissing 把「资源目录里没有 rollouts」换成明确的错误：集群没有安装 Argo Rollouts。其它错误原样返回。
func rolloutsMissing(gvr k8scontract.GVR, err error) error {
	if gvr != k8scontract.GVRRollout {
		return err
	}
	if be := biz.AsError(err); be != nil && be.Code == http.StatusNotFound {
		return biz.NewError(http.StatusBadRequest, k8scontract.ReasonRolloutsNotInstalled,
			"Argo Rollouts is not installed in this cluster (CRD rollouts.argoproj.io not found)")
	}
	return err
}

func rolloutRef(namespace, name string) k8scontract.Ref {
	g := k8scontract.GVRRollout
	return k8scontract.Ref{Group: g.Group, Version: g.Version, Resource: g.Resource, Namespace: namespace, Name: name}
}

// dispatchRollout Rollout 专有的两个操作。handled = false 表示不是这里的操作。
func (u *userClients) dispatchRollout(op string, body []byte) (resp any, audits []*biz.AuditEvent, handled bool, err error) {
	switch op {
	case k8scontract.OpRolloutStatus:
		req, err := decode[k8scontract.ObjectRequest](body)
		if err != nil {
			return nil, nil, true, err
		}
		r, err := u.rolloutStatus(req.Ref)
		return r, nil, true, err
	case k8scontract.OpRolloutAction:
		req, err := decode[k8scontract.RolloutActionRequest](body)
		if err != nil {
			return nil, nil, true, err
		}
		audits, err := u.rolloutAction(req)
		return k8scontract.Empty{}, audits, true, err
	}
	return nil, nil, false, nil
}

// ---- 状态 ----

// rolloutWorkloadRef Rollout 用 spec.workloadRef 引用的 Deployment（Pod 模板在那里）；没有引用返回 nil。
// 只认 apps/v1 的 Deployment：控制器也接受 ReplicaSet / PodTemplate，但那两种不是「换镜像」的对象。
func rolloutWorkloadRef(ro map[string]any, namespace string) *k8scontract.Ref {
	w := nestedMap(ro, "spec", "workloadRef")
	if w == nil || str(w, "kind") != "Deployment" || str(w, "name") == "" {
		return nil
	}
	g := k8scontract.GVRDeployment
	return &k8scontract.Ref{Group: g.Group, Version: g.Version, Resource: g.Resource, Namespace: namespace, Name: str(w, "name")}
}

// pauseSeconds 解析 pause 步骤的 duration：整数 = 秒；字符串可带 s / m / h 后缀（不带后缀 = 秒）。没有或不合法 = 0。
func pauseSeconds(v any) int64 {
	switch d := v.(type) {
	case int64:
		return max(d, 0)
	case float64:
		return max(int64(d), 0)
	case string:
		d = strings.TrimSpace(d)
		if n, err := strconv.ParseInt(d, 10, 64); err == nil {
			return max(n, 0)
		}
		if dur, err := time.ParseDuration(d); err == nil {
			return max(int64(dur/time.Second), 0)
		}
	}
	return 0
}

// rolloutSteps 灰度的步骤（spec.strategy.canary.steps：每个元素是只有一个键的映射）。
func rolloutSteps(ro map[string]any) []k8scontract.RolloutStep {
	raw := nestedList(ro, "spec", "strategy", "canary", "steps")
	out := make([]k8scontract.RolloutStep, 0, len(raw))
	for _, s := range raw {
		m := asMap(s)
		step := k8scontract.RolloutStep{Kind: k8scontract.RolloutStepOther}
		if w, ok := num(m, "setWeight"); ok {
			step.Kind, step.Weight = k8scontract.RolloutStepSetWeight, int32(min(max(w, 0), 100))
		} else if p, ok := m["pause"]; ok {
			step.Kind, step.PauseSeconds = k8scontract.RolloutStepPause, pauseSeconds(asMap(p)["duration"])
		} else if _, ok := m["analysis"]; ok {
			step.Kind = k8scontract.RolloutStepAnalysis
		}
		out = append(out, step)
	}
	return out
}

// normalizeRollout 由 Rollout 对象算出进度。workload 是 spec.workloadRef 引用的 Deployment（没有引用为 nil）：
// 换镜像改的是它，控制器是否已看到这次改动要看 status.workloadObservedGeneration。
//
// 阶段的判定顺序：控制器还没处理当前版本 → progressing（此时 status 是上一次更新留下的，不能信）；已中止 →
// degraded；有暂停条件或 spec.paused → paused；其余按控制器给的 status.phase。暂停与否不看 status.phase：
// 推进之后、控制器调谐之前，phase 仍是 Paused 而暂停条件已清空，这时应算进行中。
func normalizeRollout(ro, workload map[string]any) k8scontract.RolloutStatusResponse {
	out := k8scontract.RolloutStatusResponse{Strategy: k8scontract.RolloutStrategyCanary, Steps: []k8scontract.RolloutStep{}}
	blueGreen := nestedMap(ro, "spec", "strategy", "blueGreen") != nil
	if blueGreen {
		out.Strategy = k8scontract.RolloutStrategyBlueGreen
	} else {
		out.Steps = rolloutSteps(ro)
	}
	out.StepCount = int32(len(out.Steps)) //nolint:gosec // 步骤数很小
	out.Replicas = k8scontract.RolloutReplicas{
		Desired: numOr(ro, 1, "spec", "replicas"), Ready: numOr(ro, 0, "status", "readyReplicas"),
		Updated: numOr(ro, 0, "status", "updatedReplicas"), Available: numOr(ro, 0, "status", "availableReplicas"),
	}
	stable, current := str(ro, "status", "stableRS"), str(ro, "status", "currentPodHash")
	out.StableRevision = stable
	out.Message = clipText(str(ro, "status", "message"), 500)
	out.Aborted = boolean(ro, "status", "abort")

	// status.observedGeneration 在 v1.x 是字符串，更早是整数；num 两种都认。
	gen, _ := num(ro, "metadata", "generation")
	seen, ok := num(ro, "status", "observedGeneration")
	out.Observed = ok && seen == gen
	if workload != nil && out.Observed {
		wgen, _ := num(workload, "metadata", "generation")
		wseen, wok := num(ro, "status", "workloadObservedGeneration")
		out.Observed = wok && wseen == wgen
	}

	step := int32(numOr(ro, 0, "status", "currentStepIndex")) //nolint:gosec // 步骤序号很小
	if blueGreen {
		active := str(ro, "status", "blueGreen", "activeSelector")
		out.PreviewRevision = str(ro, "status", "blueGreen", "previewSelector")
		if active != "" && active == current {
			out.Weight = 100
		}
	} else {
		out.CurrentStepIndex = min(max(step, 0), out.StepCount)
		if current != stable {
			out.CanaryRevision = current
		}
		out.Weight = canaryWeight(ro, out, stable == current)
	}

	pauses := nestedList(ro, "status", "pauseConditions")
	specPaused := boolean(ro, "spec", "paused")
	// 已要求全量（status.promoteFull）而控制器还没来得及清掉暂停条件：不算暂停。
	out.Paused = !out.Aborted && !boolean(ro, "status", "promoteFull") && (len(pauses) > 0 || specPaused)
	if out.Paused {
		reason := ""
		if len(pauses) > 0 {
			reason = str(asMap(pauses[0]), "reason")
		}
		// 有时限的暂停只有两种：灰度的 pause 步骤带 duration、蓝绿配置了 autoPromotionSeconds。其余
		// （无时限的步骤、蓝绿等待切流、分析结论不明、有人手工 spec.paused）都要等人。
		timed := false
		switch {
		case specPaused:
		case blueGreen:
			timed = reason == pauseReasonBlueGreen && numOr(ro, 0, "spec", "strategy", "blueGreen", "autoPromotionSeconds") > 0
		default:
			i := int(out.CurrentStepIndex)
			timed = reason == pauseReasonCanaryStep && i < len(out.Steps) && out.Steps[i].Kind == k8scontract.RolloutStepPause && out.Steps[i].PauseSeconds > 0
		}
		out.PausedIndefinitely = !timed
	}

	switch {
	case !out.Observed:
		out.Phase = k8scontract.RolloutPhaseProgressing
	case out.Aborted:
		out.Phase = k8scontract.RolloutPhaseDegraded
	case out.Paused:
		out.Phase = k8scontract.RolloutPhasePaused
	default:
		out.Phase = rolloutPhase(ro, stable == current && stable != "", out.Replicas)
	}
	if out.Phase == k8scontract.RolloutPhaseDegraded && out.Message == "" {
		if c := condition(ro, "Progressing"); c != nil {
			out.Message = clipText(str(c, "message"), 500)
		}
	}
	return out
}

// canaryWeight 灰度的新版本当前承接的比例：流量路由上报了实际权重就用它；否则与控制器的 GetCurrentSetWeight
// 同一规则——中止为 0，步骤走完（或新版本已是稳定版本）为 100，其余取当前步骤及之前最近的一个 setWeight。
func canaryWeight(ro map[string]any, st k8scontract.RolloutStatusResponse, promoted bool) int32 {
	if w, ok := num(ro, "status", "canary", "weights", "canary", "weight"); ok {
		return int32(min(max(w, 0), 100))
	}
	switch {
	case st.Aborted:
		return 0
	case promoted || st.CurrentStepIndex >= st.StepCount:
		return 100
	}
	for i := int(st.CurrentStepIndex); i >= 0; i-- {
		if st.Steps[i].Kind == k8scontract.RolloutStepSetWeight {
			return st.Steps[i].Weight
		}
	}
	return 0
}

// rolloutPhase 没有暂停、没有中止时的阶段：按控制器的 status.phase（v1.0 起有）；没有这个字段的老版本按
// Progressing 条件与副本数推断。promoted = 新版本已是稳定版本。
func rolloutPhase(ro map[string]any, promoted bool, r k8scontract.RolloutReplicas) string {
	switch str(ro, "status", "phase") {
	case "Healthy":
		if promoted {
			return k8scontract.RolloutPhaseHealthy
		}
	case "Degraded":
		// 中止后重试（status.abort 已清）而控制器还没调谐：phase 仍是中止时留下的 Degraded，算进行中。
		if !strings.HasPrefix(str(ro, "status", "message"), "RolloutAborted") {
			return k8scontract.RolloutPhaseDegraded
		}
	case "":
		if c := condition(ro, "Progressing"); c != nil && str(c, "reason") == "ProgressDeadlineExceeded" {
			return k8scontract.RolloutPhaseDegraded
		}
		if promoted && r.Updated >= r.Desired && r.Available >= r.Desired {
			return k8scontract.RolloutPhaseHealthy
		}
	}
	return k8scontract.RolloutPhaseProgressing
}

func (u *userClients) rolloutStatus(ref k8scontract.Ref) (k8scontract.RolloutStatusResponse, error) {
	var out k8scontract.RolloutStatusResponse
	if err := checkRef(ref, true); err != nil {
		return out, err
	}
	if err := supports(ref, []k8scontract.GVR{k8scontract.GVRRollout}); err != nil {
		return out, err
	}
	ro, _, err := u.getObject(ref)
	if err != nil {
		return out, err
	}
	var workload map[string]any
	if wr := rolloutWorkloadRef(ro.Object, ref.Namespace); wr != nil {
		dep, _, err := u.getObject(*wr)
		if err != nil {
			return out, err
		}
		workload = dep.Object
	}
	out = normalizeRollout(ro.Object, workload)
	// 两个版本的镜像从 ReplicaSet 取；列不出来（无权限等）不影响进度本身。
	if sets, err := u.owned(ro, k8scontract.GVRReplicaSet); err == nil {
		newHash := firstNonEmptyStr(out.CanaryRevision, out.PreviewRevision, str(ro.Object, "status", "currentPodHash"))
		for i := range sets {
			switch sets[i].GetLabels()[rolloutHashLabel] {
			case "":
			case out.StableRevision:
				out.StableImages = templateImages(sets[i].Object)
				if newHash == out.StableRevision {
					out.NewImages = out.StableImages
				}
			case newHash:
				out.NewImages = templateImages(sets[i].Object)
			}
		}
	}
	return out, nil
}

func firstNonEmptyStr(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// ---- 操作 ----

// rolloutPatch 一次操作要打的补丁（JSON Merge Patch）。status 打在 status 子资源上，spec 打在主资源上；
// 集群没有 status 子资源时改打 unified（两者合并）到主资源。三者都为 nil = 空操作。
type rolloutPatch struct {
	spec, status, unified map[string]any
}

func (p rolloutPatch) noop() bool { return p.spec == nil && p.status == nil }

// rolloutPatches 按操作与 Rollout 的现状算出补丁。与插件（pkg/kubectl-argo-rollouts/cmd/{promote,abort,retry}）的
// 对应关系：
//
//	promote      spec.paused 为真 → {"spec":{"paused":false}}；有暂停条件 → {"status":{"pauseConditions":null}}；
//	             暂停是因为步骤内的分析结论不明（Inconclusive）且由控制器暂停时，同时把 currentStepIndex 加一
//	             ——否则下一步若也是暂停，控制器会一直停在结论不明上。
//	             没有处于暂停时插件会把 currentStepIndex 加一（跳过正在跑的分析 / 当前步骤）；这里改为空操作，
//	             要跳过请用 promote-full。
//	promote-full 新版本还不是稳定版本时 {"status":{"promoteFull":true}}；已经是则空操作。
//	abort        {"status":{"abort":true}}。新版本已是稳定版本（没有进行中的更新）时空操作：对一个健康的
//	             Rollout 置 abort 只会把它标成 Degraded。
//	retry        {"status":{"abort":false}}。
func rolloutPatches(ro map[string]any, action string) (rolloutPatch, error) {
	var p rolloutPatch
	stable, current := str(ro, "status", "stableRS"), str(ro, "status", "currentPodHash")
	updating := stable != current
	switch action {
	case k8scontract.RolloutPromote:
		specPaused := boolean(ro, "spec", "paused")
		pauses := nestedList(ro, "status", "pauseConditions")
		if !specPaused && len(pauses) == 0 {
			return p, nil
		}
		status := map[string]any{"pauseConditions": nil}
		canary := nestedMap(ro, "spec", "strategy", "canary")
		if canary != nil && len(pauses) > 0 && boolean(ro, "status", "controllerPause") &&
			str(ro, "status", "canary", "currentStepAnalysisRunStatus", "status") == "Inconclusive" {
			steps := int64(len(nestedList(canary, "steps")))
			status["currentStepIndex"] = min(numOr(ro, 0, "status", "currentStepIndex")+1, steps)
		}
		if specPaused {
			p.spec = map[string]any{"spec": map[string]any{"paused": false}}
		}
		if len(pauses) > 0 {
			p.status = map[string]any{"status": status}
		}
		p.unified = map[string]any{"spec": map[string]any{"paused": false}, "status": status}
	case k8scontract.RolloutPromoteFull:
		if updating {
			p.status = map[string]any{"status": map[string]any{"promoteFull": true}}
			p.unified = p.status
		}
	case k8scontract.RolloutAbort:
		if updating && !boolean(ro, "status", "abort") {
			p.status = map[string]any{"status": map[string]any{"abort": true}}
			p.unified = p.status
		}
	case k8scontract.RolloutRetry:
		if boolean(ro, "status", "abort") {
			p.status = map[string]any{"status": map[string]any{"abort": false}}
			p.unified = p.status
		}
	default:
		return p, biz.ErrInvalid("unknown rollout action %q (promote, promote-full, abort or retry)", action)
	}
	return p, nil
}

// applyRolloutPatch 先补 status 子资源；集群答 404 说明这个版本的 CRD 没有 status 子资源，改把合并后的补丁打到
// 主资源（对象本身刚读到过，404 不会是对象不存在；真被删了，随后对主资源的补丁同样会报 404）。
func (u *userClients) applyRolloutPatch(rc resourceClient, name string, p rolloutPatch) error {
	patch := func(body map[string]any, sub ...string) error {
		raw, err := json.Marshal(body)
		if err != nil {
			return err
		}
		_, err = rc.Patch(u.ctx, name, types.MergePatchType, raw, metav1.PatchOptions{}, sub...)
		return err
	}
	spec := p.spec
	if p.status != nil {
		if err := patch(p.status, "status"); err != nil {
			if !apierrors.IsNotFound(err) {
				return err
			}
			spec = p.unified
		}
	}
	if spec != nil {
		return patch(spec)
	}
	return nil
}

func (u *userClients) rolloutAction(req k8scontract.RolloutActionRequest) ([]*biz.AuditEvent, error) {
	ref := rolloutRef(req.Namespace, req.Name)
	audit := &biz.AuditEvent{
		Ref: ref, Kind: k8scontract.RolloutKind, Action: k8scontract.RolloutAuditAction(req.Action), Patch: map[string]any{"action": req.Action},
	}
	audits := []*biz.AuditEvent{audit}
	fail := func(err error) ([]*biz.AuditEvent, error) {
		audit.Err = mapError(err)
		return audits, err
	}
	if audit.Action == "" {
		audit.Action = k8scontract.ActionUpdate
		return fail(biz.ErrInvalid("unknown rollout action %q (promote, promote-full, abort or retry)", req.Action))
	}
	if req.Namespace == "" || req.Name == "" {
		return fail(biz.ErrInvalid("namespace and name are required"))
	}
	rc, _, err := u.resource(ref)
	if err != nil {
		return fail(err)
	}
	ro, err := rc.Get(u.ctx, req.Name, metav1.GetOptions{})
	if err != nil {
		return fail(err)
	}
	p, err := rolloutPatches(ro.Object, req.Action)
	if err != nil {
		return fail(err)
	}
	if p.noop() {
		// 没有可做的（未暂停 / 已全量 / 没有进行中的更新）：重复点击与并发操作落到这里，按成功返回并留痕。
		audit.Patch = map[string]any{"action": req.Action, "noop": true}
		return audits, nil
	}
	audit.Patch = map[string]any{"action": req.Action, "step": numOr(ro.Object, 0, "status", "currentStepIndex"), "revision": str(ro.Object, "status", "currentPodHash")}
	if err := u.applyRolloutPatch(rc, req.Name, p); err != nil {
		return fail(err)
	}
	return audits, nil
}

// rolloutRestart 重启：置 spec.restartAt，控制器按策略逐个重建 Pod（插件的 restart 同此做法）。
func (u *userClients) rolloutRestart(ref k8scontract.Ref, at string) (any, []*biz.AuditEvent, error) {
	return u.patchOp(ref, k8scontract.ActionRestart, map[string]any{"restartedAt": at}, types.MergePatchType,
		map[string]any{"spec": map[string]any{"restartAt": at}}, []k8scontract.GVR{k8scontract.GVRRollout})
}

// setRolloutImage 更新 Rollout 的容器镜像。用 spec.workloadRef 引用 Deployment 的 Rollout 自己没有 Pod 模板：
// 改被引用的 Deployment（审计记在它上面）。自带模板的用 JSON Patch 按下标改——自定义资源不支持策略合并，
// 合并补丁又会把整个容器列表替换掉；test 操作保证下标上的容器仍是要改的那个。
func (u *userClients) setRolloutImage(req k8scontract.SetImageRequest) ([]*biz.AuditEvent, error) {
	audit := &biz.AuditEvent{
		Ref: req.Ref, Kind: k8scontract.RolloutKind, Action: k8scontract.ActionSetImage, Patch: map[string]any{"container": req.Container, "image": req.Image},
	}
	audits := []*biz.AuditEvent{audit}
	fail := func(err error) ([]*biz.AuditEvent, error) {
		audit.Err = mapError(err)
		return audits, err
	}
	rc, _, err := u.resource(req.Ref)
	if err != nil {
		return fail(err)
	}
	ro, err := rc.Get(u.ctx, req.Ref.Name, metav1.GetOptions{})
	if err != nil {
		return fail(err)
	}
	if wr := rolloutWorkloadRef(ro.Object, req.Ref.Namespace); wr != nil {
		return u.setImage(k8scontract.SetImageRequest{Ref: *wr, Container: req.Container, Image: req.Image})
	}
	for _, f := range []string{"containers", "initContainers"} {
		for i, c := range nestedList(ro.Object, "spec", "template", "spec", f) {
			m := asMap(c)
			if str(m, "name") != req.Container {
				continue
			}
			audit.Patch = map[string]any{"container": req.Container, "image": req.Image, "from": str(m, "image")}
			base := "/spec/template/spec/" + f + "/" + strconv.Itoa(i)
			raw, _ := json.Marshal([]map[string]any{
				{"op": "test", "path": base + "/name", "value": req.Container},
				{"op": "replace", "path": base + "/image", "value": req.Image},
			})
			if _, err := rc.Patch(u.ctx, req.Ref.Name, types.JSONPatchType, raw, metav1.PatchOptions{}); err != nil {
				return fail(err)
			}
			return audits, nil
		}
	}
	return fail(biz.ErrInvalid("container %q not found in %s", req.Container, req.Ref.Name))
}

// rolloutImageRef 换镜像实际要改的对象：Rollout 自己，或它用 workloadRef 引用的 Deployment（变更计划据此比对字段）。
func (u *userClients) rolloutImageRef(ref k8scontract.Ref) (k8scontract.Ref, error) {
	ro, _, err := u.getObject(ref)
	if err != nil {
		return ref, err
	}
	if wr := rolloutWorkloadRef(ro.Object, ref.Namespace); wr != nil {
		return *wr, nil
	}
	return ref, nil
}

// rolloutWorkloadGVRs 可以重启 / 换镜像的工作负载：三种内置工作负载加 Rollout。
var rolloutWorkloadGVRs = append(append([]k8scontract.GVR{}, workloadGVRs...), k8scontract.GVRRollout)

// rolloutActionPlan 需审批的集群上 Rollout 操作的变更计划：审批期间 Rollout 换了版本或走到了别的步骤即冲突
// （批准的是「在这一步推进 / 中止这个版本」，不是之后的某一步）。
func rolloutActionPlan(req k8scontract.RolloutActionRequest) (*quickPlan, error) {
	text := map[string]string{
		k8scontract.RolloutPromote: "推进到下一步", k8scontract.RolloutPromoteFull: "跳过剩余步骤直接全量",
		k8scontract.RolloutAbort: "中止本次更新", k8scontract.RolloutRetry: "重试已中止的更新",
	}[req.Action]
	action := k8scontract.RolloutAuditAction(req.Action)
	if action == "" {
		return nil, biz.ErrInvalid("unknown rollout action %q (promote, promote-full, abort or retry)", req.Action)
	}
	return &quickPlan{
		ref: rolloutRef(req.Namespace, req.Name), action: action, allowed: []k8scontract.GVR{k8scontract.GVRRollout},
		fields: []quickField{
			{path: []string{"status", "currentPodHash"}, after: "(unchanged)"},
			{path: []string{"status", "currentStepIndex"}, after: text},
		},
		summary: func(map[string]any) string { return text },
	}, nil
}
