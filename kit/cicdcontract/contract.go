// Package cicdcontract 是 core 管理面（cicd 域）、执行引擎与执行节点（backend/cicd）之间的数据契约：
// 三者互不 import 业务代码，共享的只有 cicd_* 表「落库长什么样」——jsonb 列结构（json 标签即落库格式）、
// 状态与枚举字面量——以及引擎与执行节点之间的 HTTP 协议、各方必须算出同一结果的纯函数（规格校验、DAG
// 结算、表达式求值、接入令牌）。任何一方改契约必须改这里，由编译器把漂移点全部暴露。
// 本包不 import 任何驱动与传输层，biz 层可用。
//
// 表结构见 core/migrations/0115_cicd_init.up.sql。
package cicdcontract

import (
	"crypto/rand"
	"encoding/base64"
	"regexp"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// 环境类别（cicd_environment.class）：决定缺省的保护策略（prod 必审批、staging 可配、dev / test 不审批）。
const (
	EnvDev     = "dev"
	EnvTest    = "test"
	EnvStaging = "staging"
	EnvProd    = "prod"
)

// ValidEnvClass 报告环境类别是否受支持。
func ValidEnvClass(c string) bool {
	return c == EnvDev || c == EnvTest || c == EnvStaging || c == EnvProd
}

// ApprovalDefault 环境类别的缺省审批要求：生产必审批，其余不审批（环境上可覆盖）。
func ApprovalDefault(class string) bool { return class == EnvProd }

// 数据范围档位（cicd_role_scope.level）。
const (
	LevelView    int32 = 1 // 查看
	LevelDevelop int32 = 2 // 开发：运行流水线、发布到非生产类环境
	LevelRelease int32 = 3 // 发布：含生产类环境
	LevelAdmin   int32 = 4 // 项目管理：环境、成员、凭据、专属节点
)

// ValidLevel 报告档位是否在取值范围内。
func ValidLevel(l int32) bool { return l >= LevelView && l <= LevelAdmin }

// 应用类型（cicd_application.kind）。
const (
	AppContainer int32 = 1 // 容器服务
	AppStatic    int32 = 2 // 前端静态站点
	AppHost      int32 = 3 // 主机应用（P2：经 job 域部署）
	AppLibrary   int32 = 4 // 纯制品（只构建不部署）
)

// ValidAppKind 报告应用类型是否受支持。
func ValidAppKind(k int32) bool { return k >= AppContainer && k <= AppLibrary }

// 代码源类型（cicd_scm_source.kind）。
const (
	SCMGitLab int32 = 1
	SCMGitHub int32 = 2
	SCMGitea  int32 = 3 // P2
	SCMGitee  int32 = 4 // P2
)

// ValidSCMKind 报告代码源类型是否受支持（P1 只实现 GitLab / GitHub，另两种登记即可、适配器后补）。
func ValidSCMKind(k int32) bool { return k >= SCMGitLab && k <= SCMGitee }

// 镜像仓库类型（cicd_registry.kind）。
const (
	RegistryGeneric int32 = 1 // 任何兼容 Registry v2 接口的仓库
	RegistryHarbor  int32 = 2 // Harbor 2.x（多出漏洞扫描结果、机器人账号等能力）
)

// ValidRegistryKind 报告镜像仓库类型是否受支持。
func ValidRegistryKind(k int32) bool { return k == RegistryGeneric || k == RegistryHarbor }

// 凭据类型（cicd_credential.kind）。
const (
	CredentialSecret   int32 = 1 // 单个密文（令牌、口令、密钥文件内容）
	CredentialUserPass int32 = 2 // 用户名 + 口令（镜像仓库、HTTP 认证）
)

// ValidCredentialKind 报告凭据类型是否受支持。
func ValidCredentialKind(k int32) bool { return k == CredentialSecret || k == CredentialUserPass }

// 执行器类型（cicd_runner.executor）。
const (
	ExecutorDocker     int32 = 1 // 节点所在机器的 Docker / Podman
	ExecutorKubernetes int32 = 2 // 节点运行在集群内，每个作业一个 Pod（P2）
)

// ValidExecutor 报告执行器类型是否受支持。
func ValidExecutor(e int32) bool { return e == ExecutorDocker || e == ExecutorKubernetes }

// 流水线定义来源（cicd_pipeline.source）。
const (
	SourcePlatform int32 = 1 // 平台编辑（阶段模型 / YAML 同源，落库为 yaml + 编译后的 spec）
	SourceRepo     int32 = 2 // 仓库文件（每次触发按提交读取并编译）
)

// ValidSource 报告定义来源是否受支持。
func ValidSource(s int32) bool { return s == SourcePlatform || s == SourceRepo }

// 部署方式（cicd_app_env.method）。
const (
	DeploySetImage int32 = 1 // 更新已有工作负载的镜像（k8s set-image）
	DeployManifest int32 = 2 // 仓库内清单目录（渲染变量后 manifest-apply）
	DeployHelm     int32 = 3 // Helm（Chart 来自仓库目录或 Helm 仓库）
)

// ValidDeployMethod 报告部署方式是否受支持。
func ValidDeployMethod(m int32) bool { return m >= DeploySetImage && m <= DeployGitOps }

// 触发来源（cicd_run.trigger）。
const (
	TriggerManual       int32 = 1
	TriggerPush         int32 = 2
	TriggerTag          int32 = 3
	TriggerMergeRequest int32 = 4
	TriggerSchedule     int32 = 5
	TriggerAPI          int32 = 6
	TriggerUpstream     int32 = 7
	TriggerRelease      int32 = 8 // 发布流水线的运行（发布 / 回滚 / 应用配置）
)

// ValidTrigger 报告触发来源是否在取值范围内。
func ValidTrigger(t int32) bool { return t >= TriggerManual && t <= TriggerRelease }

// TriggerEvent 触发来源对应的表达式里 event 变量的取值。
func TriggerEvent(t int32) string {
	switch t {
	case TriggerManual:
		return "manual"
	case TriggerPush:
		return "push"
	case TriggerTag:
		return "tag"
	case TriggerMergeRequest:
		return "merge_request"
	case TriggerSchedule:
		return "schedule"
	case TriggerAPI:
		return "api"
	case TriggerUpstream:
		return "upstream"
	case TriggerRelease:
		return "release"
	}
	return ""
}

// 运行状态（cicd_run.status）。
const (
	RunPending   int32 = 1 // 待编译 / 待策略判定（瞬态）
	RunQueued    int32 = 2 // 已入队，尚无作业开始
	RunRunning   int32 = 3
	RunSucceeded int32 = 4
	RunFailed    int32 = 5
	RunCancelled int32 = 6
	RunUnknown   int32 = 7 // 有作业因节点失联结果未知且未能重试
)

// RunActive 报告运行是否尚未结束。
func RunActive(s int32) bool { return s == RunPending || s == RunQueued || s == RunRunning }

// 作业状态（cicd_run_job.status）。
const (
	JobWaiting         int32 = 1 // 等待前置作业
	JobQueued          int32 = 2 // 可被领取（runner 作业）/ 可被 core 循环执行（平台作业）
	JobRunning         int32 = 3
	JobWaitingExternal int32 = 4 // 平台作业等待外部结果（审批 / k8s 变更 / 观察）
	JobSucceeded       int32 = 5
	JobFailed          int32 = 6
	JobCancelled       int32 = 7
	JobSkipped         int32 = 8 // 前置作业未成功（或 if 条件不满足）
	JobUnknown         int32 = 9 // 节点失联
)

// JobTerminal 报告作业是否已到终态。
func JobTerminal(s int32) bool { return s >= JobSucceeded }

// 步骤状态（JobSpec 运行时的 StepState.Status）。
const (
	StepPending   int32 = 0
	StepRunning   int32 = 1
	StepSucceeded int32 = 2
	StepFailed    int32 = 3
	StepSkipped   int32 = 4
	StepCancelled int32 = 5
)

// 失败分类（cicd_run.failure_class / cicd_run_job.failure_class）。
const (
	FailureUser   = "user"   // 用户步骤非零退出
	FailureConfig = "config" // 定义 / 参数 / 凭据 / 镜像引用不合法
	FailurePolicy = "policy" // 策略拦截
	FailureInfra  = "infra"  // 拉不到镜像、节点失联、仓库 / 集群不可达、引擎故障
)

// ValidFailureClass 报告失败分类是否为已知值。
func ValidFailureClass(c string) bool {
	return c == FailureUser || c == FailureConfig || c == FailurePolicy || c == FailureInfra
}

// 作业类型（cicd_run_job.kind）。
const (
	JobKindRunner   int32 = 1 // 在执行节点上运行步骤容器
	JobKindPlatform int32 = 2 // 由 core 执行的平台动作（uses: platform/*）
)

// 作业的运行条件（JobSpec.RunOn，由 if 表达式里的 always() / failure() 推出）。
const (
	RunOnSuccess = "success" // 缺省：全部前置成功才运行
	RunOnAlways  = "always"  // 前置到达终态即运行
	RunOnFailure = "failure" // 前置有失败才运行
)

// 平台动作（uses: platform/<name>@<ver>）的名字。
const (
	PlatformDeploy       = "deploy"        // 创建发布并等待其结束（流水线内的自动部署）
	PlatformDeployTarget = "deploy-target" // 发布流水线内部：把版本部署到环境的各目标
	PlatformObserve      = "observe"       // 发布流水线内部：观察工作负载就绪
	PlatformApproval     = "approval"      // P2
	PlatformJob          = "job"           // P2：提交 job 域作业
	PlatformTrigger      = "trigger"       // P2：触发另一条流水线
	PlatformWait         = "wait"          // 等待一段时间
)

// 内置步骤（uses: builtin/<name>@<ver>）的名字。镜像由引擎下发时按摘要锁定（BuiltinImages）。
const (
	BuiltinCheckout       = "checkout"
	BuiltinBuildImage     = "build-image"
	BuiltinCache          = "cache"
	BuiltinJUnitReport    = "junit-report"
	BuiltinCoverageReport = "coverage-report"
	BuiltinTrivy          = "trivy"
)

// 发布记录的类型（cicd_release.kind）。
const (
	ReleaseDeploy   int32 = 1 // 发布一个版本
	ReleaseRollback int32 = 2 // 回滚到历史发布
	ReleaseConfig   int32 = 3 // 只应用配置、不换版本
)

// 发布状态（cicd_release.status）。
const (
	ReleasePendingApproval int32 = 1
	ReleaseQueued          int32 = 2
	ReleaseRunning         int32 = 3
	ReleaseSucceeded       int32 = 4
	ReleaseFailed          int32 = 5
	ReleaseRejected        int32 = 6
	ReleaseCancelled       int32 = 7
)

// ReleaseActive 报告发布是否尚未结束（占着应用 × 环境的互斥位）。
func ReleaseActive(s int32) bool {
	return s == ReleasePendingApproval || s == ReleaseQueued || s == ReleaseRunning
}

// 版本的制品类型（cicd_version.kind）。
const (
	VersionImage    int32 = 1 // 容器镜像（引用 + 摘要）
	VersionArtifact int32 = 2 // 通用制品（P2）
)

// webhook 投递结果（cicd_webhook_delivery.result）。
const (
	DeliveryTriggered int32 = 1 // 已创建运行
	DeliverySkipped   int32 = 2 // 无匹配流水线 / 规则不触发 / [skip ci]
	DeliveryFailed    int32 = 3 // 编译失败、仓库不可达等
)

// 限额。
const (
	// MaxJobs 一条流水线的作业数上限。
	MaxJobs = 50
	// MaxSteps 一个作业的步骤数上限。
	MaxSteps = 50
	// MaxServices 一个作业的服务容器数上限。
	MaxServices = 5
	// MaxYAMLBytes 流水线定义的字节数上限。
	MaxYAMLBytes = 256 << 10
	// MaxScriptBytes 一个步骤脚本的字节数上限。
	MaxScriptBytes = 64 << 10
	// MaxVariables 变量个数上限（每一层）。
	MaxVariables = 100
	// MaxLogChunkBytes 单个日志块的字节数上限。
	MaxLogChunkBytes = 256 << 10
	// MaxLogChunks 一次上报携带的日志块数上限。
	MaxLogChunks = 32
	// MaxLogBytes 一个作业的日志总字节数上限；超出后内容丢弃并标记截断（序号照常确认）。
	MaxLogBytes = 64 << 20
	// MaxErrorLen cicd_run_job.error 的字符数上限。
	MaxErrorLen = 1024
	// MaxOutputs 一个作业的输出个数上限；MaxOutputBytes 单个输出值的字节数上限。
	MaxOutputs     = 50
	MaxOutputBytes = 4 << 10
	// MaxInfraRetries 基础设施类失败的自动重试次数。
	MaxInfraRetries = 1

	DefaultJobTimeoutS int32 = 3600
	MinJobTimeoutS     int32 = 60
	MaxJobTimeoutS     int32 = 4 * 3600
	DefaultRunTimeoutS int32 = 2 * 3600
	// DefaultObserveS 发布后观察工作负载就绪的时长上限。
	DefaultObserveS int32 = 300
)

// ---------------------------------------------------------------------------
// 校验（core 写入时、引擎派发前、执行节点使用前都按同一口径判定）
// ---------------------------------------------------------------------------

var (
	namePattern    = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)
	stagePattern   = regexp.MustCompile(`^[^\s/\\]{1,32}$`)
	envNamePattern = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)
	zonePattern    = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	labelPattern   = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	imagePattern   = regexp.MustCompile(`^[a-z0-9]([a-z0-9._-]*[a-z0-9])?(:[0-9]{1,5})?(/[a-z0-9]([a-z0-9._-]*[a-z0-9])?)*(:[A-Za-z0-9_][A-Za-z0-9._-]{0,127})?(@sha256:[a-f0-9]{64})?$`)
	refPattern     = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._/-]{0,255}$`)
	shaPattern     = regexp.MustCompile(`^[0-9a-f]{7,64}$`)
	usesPattern    = regexp.MustCompile(`^(builtin|platform)/([a-z][a-z0-9-]{0,31})@([0-9]{1,3})$`)
	digestPattern  = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
	repoPathPat    = regexp.MustCompile(`^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)+$`)
	subdirPattern  = regexp.MustCompile(`^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*$`)
	filePathPat    = regexp.MustCompile(`^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*\.ya?ml$`)
)

// ValidName 报告作业 / 流水线标识是否合法：小写字母开头，只含小写字母、数字、下划线、连字符，至多 64 字符。
func ValidName(s string) bool { return namePattern.MatchString(s) }

// ValidStage 报告阶段名是否合法（不含空白与斜杠，至多 32 字符；可以是中文）。
func ValidStage(s string) bool { return stagePattern.MatchString(s) }

// ValidEnvName 报告环境变量名是否合法。平台保留的前缀（REBORN_ / CI_）不允许用户定义。
func ValidEnvName(s string) bool {
	return envNamePattern.MatchString(s) && !strings.HasPrefix(s, "REBORN_") && !strings.HasPrefix(s, "CI_")
}

// ValidZone 报告区域名是否合法（空串 = 不分区域，亦合法）。
func ValidZone(z string) bool { return z == "" || zonePattern.MatchString(z) }

// ValidLabel 报告节点标签是否合法。
func ValidLabel(l string) bool { return labelPattern.MatchString(l) }

// ValidImage 报告镜像引用是否合法（可带仓库地址、标签、摘要；不接受空白与引号）。
func ValidImage(s string) bool { return len(s) <= 512 && imagePattern.MatchString(s) }

// ValidRef 报告分支 / 标签名是否合法（不以 - 开头、不含 .. 与空白）。
func ValidRef(ref string) bool {
	return refPattern.MatchString(ref) && !strings.Contains(ref, "..") && !strings.HasSuffix(ref, "/") && !strings.HasSuffix(ref, ".lock")
}

// ValidSHA 报告提交号是否合法（7-64 位十六进制）。
func ValidSHA(s string) bool { return shaPattern.MatchString(s) }

// ValidDigest 报告镜像摘要是否合法（sha256:<64 hex>）。
func ValidDigest(s string) bool { return digestPattern.MatchString(s) }

// ValidRepoPath 报告代码平台里的仓库路径是否合法（group/project 形式，至少两段）。
func ValidRepoPath(s string) bool {
	return len(s) <= 255 && repoPathPat.MatchString(s) && !strings.Contains(s, "..")
}

// ValidSubdir 报告 monorepo 子目录是否合法（相对路径，不含 .. 段；空 = 仓库根）。
func ValidSubdir(s string) bool {
	if s == "" {
		return true
	}
	if len(s) > 255 || !subdirPattern.MatchString(s) {
		return false
	}
	for seg := range strings.SplitSeq(s, "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// ValidFilePath 报告仓库内的流水线文件路径是否合法（.yml / .yaml，不含 .. 段）。
func ValidFilePath(s string) bool {
	if len(s) > 255 || !filePathPat.MatchString(s) {
		return false
	}
	for seg := range strings.SplitSeq(s, "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// ParseUses 拆解 uses 引用（builtin/<name>@<ver> 或 platform/<name>@<ver>）；格式不对返回 ok = false。
func ParseUses(s string) (scope, name string, ver int, ok bool) {
	m := usesPattern.FindStringSubmatch(s)
	if m == nil {
		return "", "", 0, false
	}
	v := 0
	for _, c := range m[3] {
		v = v*10 + int(c-'0')
	}
	return m[1], m[2], v, true
}

// ---------------------------------------------------------------------------
// 执行节点接入令牌：<节点 ID>.<随机密钥>；库里只存密钥的 SHA-256（与 job 域同一做法）
// ---------------------------------------------------------------------------

// NewRunnerToken 为节点生成新的接入令牌，返回令牌明文与应落库的摘要。
func NewRunnerToken(runnerID string) (token string, hash []byte, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", nil, err
	}
	secret := base64.RawURLEncoding.EncodeToString(buf)
	return runnerID + "." + secret, secretbox.HashToken(secret), nil
}

// ParseRunnerToken 拆出令牌里的节点 ID 与密钥；格式不对返回 ok = false。
func ParseRunnerToken(token string) (runnerID, secret string, ok bool) {
	return secretbox.ParseToken(token, "")
}

// RunnerSecretMatches 常数时间比较密钥与落库摘要。
func RunnerSecretMatches(secret string, hash []byte) bool {
	return secretbox.TokenMatches(hash, secret)
}

// 流水线的开放触发令牌（API 触发）。
const (
	// APITokenPrefix 流水线调用令牌的前缀。
	APITokenPrefix = "cct_"
	// SignatureSkew 签名时间戳允许的偏差秒数。
	SignatureSkew = 300
)

// NewAPIToken 生成流水线的调用令牌，返回明文与应落库的摘要。
func NewAPIToken() (token string, hash []byte, err error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", nil, err
	}
	token = APITokenPrefix + base64.RawURLEncoding.EncodeToString(buf)
	return token, secretbox.HashToken(token), nil
}

// 事件与业务类型字面量（通知事件名、流程引擎业务类型、事件总线主题在 kit/eventbus/events）。
const (
	// ApprovalBusinessType 发布审批在流程引擎里的业务类型（workflow_instance.business_type）；business_id 为发布 ID。
	ApprovalBusinessType = "cicd_release"
)

// 通知事件名（notify_event.event_type）。
const (
	EventRunFailed              = "cicd.run.failed"
	EventRunRecovered           = "cicd.run.recovered"
	EventReleasePendingApproval = "cicd.release.pending_approval"
	EventReleaseFinished        = "cicd.release.finished"
)
