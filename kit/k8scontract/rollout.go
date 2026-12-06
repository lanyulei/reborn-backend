package k8scontract

// 本文件：渐进式发布（Argo Rollouts 的 Rollout，argoproj.io/v1alpha1）。
//
// Rollout 作为一等工作负载：OpGet / OpSetImage / OpRestart / OpDiagnoseWorkload 都接受 GVRRollout。
//   - OpSetImage：改 spec.template 里的容器镜像；Rollout 用 spec.workloadRef 引用 Deployment 时镜像在那个
//     Deployment 上，数据面改被引用的 Deployment（审计记在实际被改的对象上）。
//   - OpRestart：置 spec.restartAt（控制器按策略逐个重建 Pod）。
//
// 集群没有安装 Argo Rollouts（CRD rollouts.argoproj.io 不存在）时，这些操作返回 400 ReasonRolloutsNotInstalled。

// GVRRollout Argo Rollouts 的 Rollout。
var GVRRollout = GVR{"argoproj.io", "v1alpha1", "rollouts"}

// RolloutKind Rollout 的 kind。
const RolloutKind = "Rollout"

// 操作名。
const (
	// OpRolloutStatus 读取 Rollout 的进度（只读，与 OpGet 同级）：ObjectRequest → RolloutStatusResponse。
	OpRolloutStatus = "rollout-status"
	// OpRolloutAction 推进 / 全量 / 中止 / 重试（写操作，治理口径与 OpRestart 相同：审计、数据范围、需审批的
	// 集群转变更单）：RolloutActionRequest → Empty。
	OpRolloutAction = "rollout-action"
)

// ReasonRolloutsNotInstalled 400：集群没有安装 Argo Rollouts。
const ReasonRolloutsNotInstalled = "K8S_ROLLOUTS_NOT_INSTALLED"

// 发布策略（RolloutStatusResponse.Strategy）。
const (
	RolloutStrategyCanary    = "canary"
	RolloutStrategyBlueGreen = "bluegreen"
)

// Rollout 的阶段（RolloutStatusResponse.Phase；与 kit/cicdcontract 的 Rollout* 同值）。
const (
	RolloutPhaseProgressing = "progressing"
	RolloutPhasePaused      = "paused"
	RolloutPhaseHealthy     = "healthy"
	RolloutPhaseDegraded    = "degraded"
)

// 灰度步骤的类型（RolloutStep.Kind）。
const (
	RolloutStepSetWeight = "setWeight"
	RolloutStepPause     = "pause"
	RolloutStepAnalysis  = "analysis"
	RolloutStepOther     = "other" // experiment / setCanaryScale / setHeaderRoute 等
)

// Rollout 操作（RolloutActionRequest.Action；与 kit/cicdcontract 的 RolloutAction* 同值）。语义与
// kubectl argo rollouts 插件一致，唯一的差别见 RolloutPromote。
const (
	// RolloutPromote 解除当前暂停（清 status.pauseConditions；spec.paused 为真时置假）。Rollout 没有处于暂停
	// 时是空操作——插件此时会跳过当前步骤，这里不这样做：重复点击不应越过下一个步骤。
	RolloutPromote = "promote"
	// RolloutPromoteFull 跳过剩余步骤（含分析）直接全量：status.promoteFull = true。
	RolloutPromoteFull = "promote-full"
	// RolloutAbort 中止本次更新，流量 / 副本回到稳定版本：status.abort = true。
	RolloutAbort = "abort"
	// RolloutRetry 中止后重试：status.abort = false。
	RolloutRetry = "retry"
)

// 审计动作（k8s_audit.action）。
const (
	ActionRolloutPromote     = "rollout_promote"
	ActionRolloutPromoteFull = "rollout_promote_full"
	ActionRolloutAbort       = "rollout_abort"
	ActionRolloutRetry       = "rollout_retry"
)

// RolloutAuditAction 操作 → 审计动作；未知操作返回空串。
func RolloutAuditAction(action string) string {
	switch action {
	case RolloutPromote:
		return ActionRolloutPromote
	case RolloutPromoteFull:
		return ActionRolloutPromoteFull
	case RolloutAbort:
		return ActionRolloutAbort
	case RolloutRetry:
		return ActionRolloutRetry
	}
	return ""
}

// RolloutActionRequest 对一个 Rollout 执行操作。
type RolloutActionRequest struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Action    string `json:"action"`
}

// RolloutStep 灰度的一个步骤。
type RolloutStep struct {
	Kind string `json:"kind"`
	// Weight setWeight 步骤的灰度权重（0-100）。
	Weight int32 `json:"weight,omitempty"`
	// PauseSeconds pause 步骤的时长；0 = 一直暂停到有人推进。
	PauseSeconds int64 `json:"pauseSeconds,omitempty"`
}

// RolloutReplicas Rollout 的副本数。
type RolloutReplicas struct {
	Desired   int64 `json:"desired"`
	Ready     int64 `json:"ready"`
	Updated   int64 `json:"updated"`
	Available int64 `json:"available"`
}

// RolloutStatusResponse Rollout 的进度。
type RolloutStatusResponse struct {
	// Strategy canary / bluegreen。
	Strategy string `json:"strategy"`
	// Phase 归一后的阶段；Message 控制器给出的说明。
	Phase   string `json:"phase"`
	Message string `json:"message,omitempty"`
	// CurrentStepIndex 灰度当前所在的步骤（从 0 起；等于 StepCount = 步骤已走完）；蓝绿没有步骤。
	CurrentStepIndex int32         `json:"currentStepIndex"`
	StepCount        int32         `json:"stepCount"`
	Steps            []RolloutStep `json:"steps"`
	// Weight 新版本当前承接的比例（0-100）：灰度取流量路由上报的实际权重，没有流量路由时取最近一个 setWeight；
	// 蓝绿在切流后为 100。
	Weight int32 `json:"weight"`
	// StableRevision / CanaryRevision / PreviewRevision 稳定版本、灰度的新版本、蓝绿的预览版本（pod-template-hash）。
	StableRevision  string `json:"stableRevision,omitempty"`
	CanaryRevision  string `json:"canaryRevision,omitempty"`
	PreviewRevision string `json:"previewRevision,omitempty"`
	// StableImages / NewImages 稳定版本与新版本的镜像（从 ReplicaSet 取；取不到为空）。
	StableImages []string        `json:"stableImages,omitempty"`
	NewImages    []string        `json:"newImages,omitempty"`
	Replicas     RolloutReplicas `json:"replicas"`
	// Aborted 本次更新已被中止。
	Aborted bool `json:"aborted,omitempty"`
	// Paused 处于暂停；PausedIndefinitely 且没有时限——要等人推进。
	Paused             bool `json:"paused,omitempty"`
	PausedIndefinitely bool `json:"pausedIndefinitely,omitempty"`
	// Observed 控制器已经处理过对象的当前版本（generation）；为假时其余状态可能还是上一次更新的。
	Observed bool `json:"observed"`
}
