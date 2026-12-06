package cicdcontract

import "regexp"

// ---------------------------------------------------------------------------
// P2 契约：制品、策略、发布单、分批、功能开关、上游触发。表结构见 core/migrations/0128_cicd_p2.up.sql。
// ---------------------------------------------------------------------------

// 制品（builtin/upload-artifact / builtin/download-artifact）：作业间传文件，运行级保留期。
// 协议与依赖缓存同构：请求头携带作业与租约，引擎据此把制品限定在作业所属运行内；
//
//	get：POST、无请求体 → 200 + application/octet-stream（CacheHeaderSha256 / Content-Length）；204 = 不存在
//	put：POST、请求体即 tar.gz 归档（须带 Content-Length 与 CacheHeaderSha256）→ 200；413 = 超过上限
const (
	RunnerPathArtifactGet = "/runner/v1/artifact/get"
	RunnerPathArtifactPut = "/runner/v1/artifact/put"
	// ArtifactHeaderName 制品名请求头；ArtifactHeaderEntries put 时节点声明的归档条目数（可选，只作展示）。
	ArtifactHeaderName    = "X-Reborn-Artifact-Name"
	ArtifactHeaderEntries = "X-Reborn-Artifact-Entries"
	// MaxArtifactNameLen 制品名长度上限；MaxArtifactBytes 单个制品归档上限；MaxArtifactsPerRun 一次运行的制品数上限。
	MaxArtifactNameLen = 64
	MaxArtifactBytes   = 1 << 30
	MaxArtifactsPerRun = 50
	// ArtifactRetentionDays 制品保留天数（运行级：到期由引擎清理，运行被清除时随之删除）。
	ArtifactRetentionDays = 7

	BuiltinUploadArtifact   = "upload-artifact"
	BuiltinDownloadArtifact = "download-artifact"
)

var artifactNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// ValidArtifactName 报告制品名是否合法（字母数字开头，只含字母、数字、点、下划线、连字符）。
func ValidArtifactName(s string) bool { return artifactNamePattern.MatchString(s) }

// 部署方式（cicd_app_env.method）的 P2 扩展：表单生成标准清单、主机（经 job 域作业模板）。
const (
	DeployForm int32 = 4 // 表单生成标准清单（Deployment + Service）后 manifest-apply
	DeployHost int32 = 5 // 主机应用：以应用负责人身份提交 job 域作业模板，等其结束
)

// 部署目标类型（cicd_environment.targets[].kind）。
const (
	TargetKindK8s  = "k8s"
	TargetKindHost = "host" // 主机：job 域作业模板 + 参数映射（P2）
)

// 策略（cicd_policy）：预置规则类型 + 参数，不开放脚本（§8.3）。
const (
	PolicyRequiredStep      = "required_step"      // 必含步骤：自动注入、不可去除
	PolicyQualityGate       = "quality_gate"       // 质量门禁：失败用例 / 覆盖率阈值 / 高危漏洞
	PolicyImageAllowlist    = "image_allowlist"    // 镜像白名单：步骤 / 服务镜像须匹配前缀
	PolicySourceRestriction = "source_restriction" // 来源限制：prod 只能部署受保护分支构建的版本
	PolicyReleaseWindow     = "release_window"     // 发布窗口与封网
	PolicyAutoDeployScope   = "auto_deploy_scope"  // 自动部署范围：platform/deploy 只能到这些环境类别
	PolicyRollbackApproval  = "rollback_approval"  // 回滚是否免审批
)

// ValidPolicyKind 报告策略规则类型是否受支持。
func ValidPolicyKind(k string) bool {
	switch k {
	case PolicyRequiredStep, PolicyQualityGate, PolicyImageAllowlist, PolicySourceRestriction, PolicyReleaseWindow, PolicyAutoDeployScope, PolicyRollbackApproval,
		PolicyRequireSignature, PolicyRequireSBOM:
		return true
	}
	return false
}

// 策略作用范围（cicd_policy.scope）：全局 / 项目 / 环境类别；下级只能收紧。
const (
	PolicyScopeGlobal   = "global"
	PolicyScopeProject  = "project"
	PolicyScopeEnvClass = "env_class"
)

// 策略模式（cicd_policy.mode）：拦截 / 仅提示（试运行，只记命中）。
const (
	PolicyModeEnforce = "enforce"
	PolicyModeAudit   = "audit"
)

// 策略命中结果（cicd_policy_hit.result）。
const (
	PolicyHitBlocked  = "blocked"  // 拦截
	PolicyHitAudited  = "audited"  // 试运行命中，只记录
	PolicyHitExempted = "exempted" // 命中但有豁免
)

// 发布单（cicd_release_train）状态。
const (
	TrainDraft           int32 = 1
	TrainPendingApproval int32 = 2
	TrainRunning         int32 = 3
	TrainPaused          int32 = 4 // 批间暂停，等人确认
	TrainSucceeded       int32 = 5
	TrainFailed          int32 = 6
	TrainCancelled       int32 = 7
	TrainRejected        int32 = 8
)

// TrainActive 报告发布单是否尚未结束。
func TrainActive(s int32) bool {
	return s == TrainDraft || s == TrainPendingApproval || s == TrainRunning || s == TrainPaused
}

// TrainApprovalBusinessType 发布单审批在流程引擎里的业务类型；business_id 为发布单 ID。
const TrainApprovalBusinessType = "cicd_release_train"

// 功能开关键（cicd_setting 的 features 值）。缺省全部开启；运维可关闭以隐藏入口并拒绝相关操作。
const (
	FeatureKubernetesExecutor = "kubernetes_executor"
	FeaturePolicy             = "policy"
	FeatureDebugTerminal      = "debug_terminal"
	FeatureFormManifest       = "form_manifest"
	FeatureReleaseTrain       = "release_train"
	FeatureAI                 = "ai"
	FeatureProbe              = "probe"
)

// Features 全部功能开关键（按展示顺序）。
var Features = []string{
	FeatureKubernetesExecutor, FeaturePolicy, FeatureDebugTerminal, FeatureFormManifest, FeatureReleaseTrain, FeatureAI, FeatureProbe,
	FeatureMatrix, FeatureSupplyChain, FeatureProgressive, FeatureGitOps, FeatureAutoRollback, FeatureMRCommand, FeatureDORA,
}

// SettingFeatures / SettingProbe cicd_setting 里功能开关与探针配置的键。
const (
	SettingFeatures = "features"
	SettingProbe    = "probe"
)

// 通知事件名（notify_event.event_type）的 P2 扩展。
const (
	EventBatchWaiting         = "cicd.batch.waiting"
	EventForkPending          = "cicd.fork.pending"
	EventTrainPendingApproval = "cicd.train.pending_approval"
	EventTrainFinished        = "cicd.train.finished"
	EventDriftDetected        = "cicd.drift.detected"
)

// 平台作业 platform/trigger@1 的参数：pipeline（流水线 ID 或同项目内的名字，必填）、ref（分支 / 标签，缺省下游应用缺省分支）、
// wait（true = 等下游运行结束并以其结果决定本作业成败）、inputs.<code>（下游手动输入）。输出 RUN_ID / RUN_STATUS。
const (
	TriggerWithPipeline = "pipeline"
	TriggerWithRef      = "ref"
	TriggerWithWait     = "wait"
	TriggerWithInputs   = "inputs."
)

// 平台作业 platform/job@1 的参数：template（job 域作业模板 ID，必填）、params.<code>（模板参数）、ci_ids（逗号分隔，空 = 模板全部目标）。
// 以运行触发人（手动）或应用负责人（自动）的身份提交；输出 EXECUTION_ID / EXECUTION_STATUS。
const (
	JobWithTemplate = "template"
	JobWithParams   = "params."
	JobWithCIIDs    = "ci_ids"
)

// 平台作业 platform/approval@1 的参数：template（审批工单模板 ID，必填）、title（可选）。审批通过作业成功，驳回 / 撤回失败（policy）。
const ApprovalWithTemplate = "template"

// 分批发布：cicd_environment.batch_size 为每批目标数（0 = 不分批）；batch_pause 为真时批间暂停等人确认
// （作业进入等待外部，external_ref = BatchExternalRefPrefix + 批号；ResumeCicdRelease 放行）。
const BatchExternalRefPrefix = "batch:"

// 按分支保留：合并请求触发的运行按 cicd_project.retention_days_mr 清理（缺省 30 天），其余按 retention_days。
const DefaultRetentionDaysMR int32 = 30
