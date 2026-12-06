package cicdcontract

// ---------------------------------------------------------------------------
// P3 契约：矩阵作业、供应链（SBOM / 签名 / 来源证明）、灰度 / 蓝绿（Argo Rollouts）、GitOps、发布后自动回滚、
// 合并请求评论命令、DORA。表结构见 core/migrations/0134_cicd_p3.up.sql。
// ---------------------------------------------------------------------------

// 矩阵作业（jobs.<name>.strategy.matrix）：编译期展开成多条作业，运行时与普通作业无异（引擎 / 节点不感知矩阵）。
// 展开后的作业名为「<原名> (<值1>, <值2>)」；JobSpec.MatrixOf 记原名、JobSpec.Matrix 记本条的取值。
const (
	// MaxMatrixDims 矩阵的维度数上限；MaxMatrixCombos 单个作业展开出的组合数上限（含 include 追加的）。
	MaxMatrixDims   = 5
	MaxMatrixCombos = 64
	// MaxMatrixValueLen 单个取值的长度上限（取值进作业名与环境变量）。
	MaxMatrixValueLen = 64
)

// 部署方式（cicd_app_env.method）的 P3 扩展。
const (
	// DeployGitOps 把新镜像提交到配置仓库的指定文件（Kustomize images / YAML 路径 / Helm values 键），由集群里的
	// GitOps 控制器（Argo CD / Flux）同步；平台只负责提交与（可选的）等待集群收敛，不直接写集群。
	DeployGitOps int32 = 6
)

// GitOps 更新方式（部署配置 gitops.kind）。
const (
	GitOpsKustomize = "kustomize"  // kustomization.yaml 的 images[].newTag / digest
	GitOpsYAMLPath  = "yaml_path"  // 任意 YAML 文件里用点路径指到的标量（如 spec.template.spec.containers.0.image）
	GitOpsHelmValue = "helm_value" // values 文件里的键（image.tag / image.repository）
)

// 渐进式发布策略（部署配置 strategy.kind）：工作负载是 Argo Rollouts 的 Rollout（argoproj.io/v1alpha1）时生效。
// 策略步骤写在 Rollout 对象里（或由表单清单生成），平台负责换镜像、展示进度、推进 / 中止。
const (
	StrategyRolling   = ""          // 缺省：Deployment 滚动更新
	StrategyCanary    = "canary"    // 灰度：按 steps 逐步放量，暂停步骤等人推进
	StrategyBlueGreen = "bluegreen" // 蓝绿：新版本就绪后等人切流
)

// Rollout 的阶段（cicd_release.rollout.phase；取自 Rollout 的 status.phase 并归一）。
const (
	RolloutProgressing = "progressing"
	RolloutPaused      = "paused"   // 停在暂停步骤 / 蓝绿等待切流：等人推进
	RolloutHealthy     = "healthy"  // 新版本已全量
	RolloutDegraded    = "degraded" // 失败或已中止
)

// Rollout 操作（PromoteCicdRelease / AbortCicdRelease 映射到数据面的 rollout-action）。
const (
	RolloutActionPromote     = "promote"      // 推进到下一步（解除当前暂停）
	RolloutActionPromoteFull = "promote-full" // 跳过剩余步骤直接全量
	RolloutActionAbort       = "abort"        // 中止：流量回到稳定版本
	RolloutActionRetry       = "retry"        // 中止后重试
)

// 供应链内置步骤与策略。
const (
	// BuiltinSBOM 为已推送的镜像生成 SBOM（CycloneDX JSON），作为运行制品保存并把摘要记到版本上。
	BuiltinSBOM = "sbom"
	// BuiltinSign 用项目凭据里的 cosign 私钥为镜像摘要签名（可同时把 SBOM / 来源证明作为 attestation 附上）。
	BuiltinSign = "sign"

	// PolicyRequireSignature 发布到这些环境类别的版本须已签名（且签名的摘要与版本摘要一致）。
	PolicyRequireSignature = "require_signature"
	// PolicyRequireSBOM 发布到这些环境类别的版本须带 SBOM。
	PolicyRequireSBOM = "require_sbom"

	// ProvenancePredicateType 来源证明（in-toto statement）的 predicateType：SLSA Provenance v1。
	ProvenancePredicateType = "https://slsa.dev/provenance/v1"
	// ProvenanceStatementType in-toto statement 的 _type。
	ProvenanceStatementType = "https://in-toto.io/Statement/v1"
	// ProvenanceBuildType 本平台的 buildType（URI 仅作标识，不要求可访问）。
	ProvenanceBuildType = "https://reborn.dev/cicd/build/v1"
)

// 版本的供应链信息（cicd_version.attestation）：由内置步骤的输出汇总，核心只存不验（验签在节点侧的 sign 步骤完成）。
type Attestation struct {
	// SBOM 已生成时非空。
	SBOM *SBOMInfo `json:"sbom,omitempty"`
	// Signature 已签名时非空。
	Signature *SignatureInfo `json:"signature,omitempty"`
}

// SBOMInfo SBOM 的摘要信息；正文作为运行制品保存（Artifact 为制品名）。
type SBOMInfo struct {
	Format     string `json:"format"` // cyclonedx-json
	Artifact   string `json:"artifact"`
	Sha256     string `json:"sha256"`
	Components int32  `json:"components"`
	// Attested SBOM 已作为 attestation 附到镜像上（sign 步骤 attest_sbom）。
	Attested bool `json:"attested,omitempty"`
}

// SignatureInfo 镜像签名的信息。
type SignatureInfo struct {
	// Digest 被签名的镜像摘要（sha256:…）；必须与版本摘要一致才算已签名。
	Digest string `json:"digest"`
	// KeyFingerprint 公钥指纹（sha256 十六进制）；Credential 签名用的凭据名。
	KeyFingerprint string `json:"key_fingerprint"`
	Credential     string `json:"credential"`
	// Provenance 来源证明已作为 attestation 附到镜像上。
	Provenance bool `json:"provenance,omitempty"`
	// SignedAt 签名时刻（RFC3339，节点时钟）。
	SignedAt string `json:"signed_at,omitempty"`
}

// 签名密钥：cosign 私钥（PEM）存为普通密文凭据（CredentialSecret），口令（可空）另存一条；sign 步骤按凭据名引用，
// 私钥只经引擎下发到节点、以文件形式挂进签名容器，不进命令行与日志。

// 发布后自动回滚（cicd_environment.auto_rollback）。
const (
	AutoRollbackOff     int32 = 0
	AutoRollbackFailure int32 = 1 // 部署 / 就绪观察 / 发布后作业失败时回滚
	AutoRollbackAlert   int32 = 2 // 另外：发布成功后的观察窗内该应用有新触发的告警时回滚
)

// 自动回滚观察窗（秒）的缺省与上限。
const (
	DefaultAutoRollbackWindowS int32 = 600
	MaxAutoRollbackWindowS     int32 = 7200
)

// 合并请求评论命令（评论首行以 / 开头）。
const (
	MRCommandRetest = "retest" // 重跑该合并请求最近一次运行里失败的作业（没有失败的则整次重跑）
	MRCommandDeploy = "deploy" // /deploy <环境名>：把该合并请求最近一次成功运行产出的版本发布到环境
	MRCommandCancel = "cancel" // 取消该合并请求进行中的运行
	MRCommandHelp   = "help"
)

// 评论命令的处理结果（cicd_mr_command.result）。
const (
	MRCommandAccepted = "accepted"
	MRCommandRejected = "rejected" // 无权 / 未映射账号 / 状态不允许
	MRCommandIgnored  = "ignored"  // 不是命令或未知命令
)

// 功能开关键的 P3 扩展（缺省开启）。
const (
	FeatureMatrix       = "matrix"
	FeatureSupplyChain  = "supply_chain"
	FeatureProgressive  = "progressive_delivery"
	FeatureGitOps       = "gitops"
	FeatureAutoRollback = "auto_rollback"
	FeatureMRCommand    = "mr_command"
	FeatureDORA         = "dora"
)

// 通知事件名的 P3 扩展。
const (
	EventRolloutPaused = "cicd.rollout.paused"        // 灰度 / 蓝绿停在暂停步骤，等人推进
	EventAutoRollback  = "cicd.release.auto_rollback" // 已自动发起回滚
)

// DORA 四项指标的分档（Accelerate 报告的口径）。
const (
	DoraElite  = "elite"
	DoraHigh   = "high"
	DoraMedium = "medium"
	DoraLow    = "low"
)
