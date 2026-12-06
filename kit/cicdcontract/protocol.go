package cicdcontract

// ---------------------------------------------------------------------------
// 引擎 ↔ 执行节点协议（HTTP + JSON，全部 POST；Authorization: Bearer <接入令牌>）
//
// 状态码：200 成功；401 令牌无效；403 节点已停用（不再领取，在途作业的上报仍被接受）；
// 409 租约已失效（领取令牌不匹配或作业已结束）——节点须终止该作业并丢弃；其余按可重试处理。
// ---------------------------------------------------------------------------

// 协议路径。
const (
	RunnerPathHeartbeat = "/runner/v1/heartbeat"
	RunnerPathClaim     = "/runner/v1/claim"
	RunnerPathReport    = "/runner/v1/report"
	RunnerPathFinish    = "/runner/v1/finish"
	// RunnerPathCacheGet / RunnerPathCachePut 依赖缓存（builtin/cache）：按键取 / 存一个 tar.gz 归档。
	// 两者都以请求头携带作业与租约（见 CacheHeader*），引擎据此把键限定在作业所属项目内；
	//   get：POST、无请求体 → 200 + application/octet-stream（头 CacheHeaderSha256 / Content-Length，CacheHeaderKey = 实际命中的键）；
	//        204 = 未命中。可带 CacheHeaderRestoreKeys（逗号分隔、至多 MaxCacheRestoreKeys 个前缀）：精确键未命中时按顺序
	//        取每个前缀下最近使用的条目（GitHub Actions 的 restore-keys 语义）
	//   put：POST、请求体即归档（须带 Content-Length 与 CacheHeaderSha256）→ 200；413 = 超过单条上限或项目配额
	RunnerPathCacheGet = "/runner/v1/cache/get"
	RunnerPathCachePut = "/runner/v1/cache/put"
)

// 缓存接口的请求头。
const (
	CacheHeaderJobID  = "X-Reborn-Job-Id"
	CacheHeaderLease  = "X-Reborn-Lease-Token"
	CacheHeaderKey    = "X-Reborn-Cache-Key"
	CacheHeaderSha256 = "X-Reborn-Content-Sha256"
	// CacheHeaderRestoreKeys 备选前缀（逗号分隔）：精确键未命中时按前缀匹配最近使用的条目。
	CacheHeaderRestoreKeys = "X-Reborn-Cache-Restore-Keys"
)

// 依赖缓存的上限。
const (
	// MaxCacheKeyLen 缓存键（展开后）的长度上限。
	MaxCacheKeyLen = 255
	// MaxCacheRestoreKeys 一次取缓存最多携带的备选前缀数。
	MaxCacheRestoreKeys = 5
	// MaxCacheEntryBytes 单条缓存归档的字节数上限。
	MaxCacheEntryBytes = 2 << 30
	// DefaultCacheQuotaMiB 项目缓存配额缺省值（MiB）；超出按最近使用时间淘汰。
	DefaultCacheQuotaMiB = 10 * 1024
	// CacheRetention 多久未被使用的缓存条目被清理。
	CacheRetentionDays = 14
)

// 日志约定（节点写、界面解析）：
//   - 每行以 LogTimestampLayout 格式的 UTC 时间戳加一个空格开头（界面可切换显示 / 隐藏，下载保留）；
//   - 以 LogGroupStart 开头的行开启一个可折叠段（其后为标题），LogGroupEnd 结束（GitHub Actions 的 ::group:: 约定）。
const (
	LogTimestampLayout = "2006-01-02T15:04:05.000Z"
	LogGroupStart      = "::group::"
	LogGroupEnd        = "::endgroup::"
)

// MaxClaimWaitSeconds 领取的长轮询上限：没有任务时引擎至多挂起这么久再应答空。
const MaxClaimWaitSeconds = 30

// HeartbeatRequest 节点心跳（建议每 10 秒一次）。
type HeartbeatRequest struct {
	AgentVersion string `json:"agent_version"`
	Hostname     string `json:"hostname"`
	// Executor 执行器类型（Executor*）；Labels 节点具备的标签（配置给出）。
	Executor int32    `json:"executor"`
	Labels   []string `json:"labels,omitempty"`
	// Capacity 可同时执行的作业数；Running 正在执行的作业数。
	Capacity int32 `json:"capacity"`
	Running  int32 `json:"running"`
}

// HeartbeatResponse 心跳应答。
type HeartbeatResponse struct {
	// Enabled 节点是否启用；停用时不要再领取。
	Enabled bool `json:"enabled"`
	// Maintenance 维护中：跑完手上的，不再领取新的。
	Maintenance bool `json:"maintenance"`
	// DebugSessions 等本节点接入的调试会话（见 debug.go）；节点逐个经 RunnerPathDebugAttach 接入，已接过的忽略。
	DebugSessions []DebugSessionRef `json:"debug_sessions,omitempty"`
}

// ClaimRequest 领取请求。
type ClaimRequest struct {
	// WaitSeconds 没有任务时愿意等待的秒数（长轮询），0-MaxClaimWaitSeconds。
	WaitSeconds int32 `json:"wait_seconds,omitempty"`
}

// ClaimResponse 领取应答；没有可执行的任务时 Task 为 nil。
type ClaimResponse struct {
	Task *Task `json:"task,omitempty"`
}

// Task 派发给节点的一个作业。含凭据明文：只存在于内存与传输中，节点不得落盘、不得写入日志。
type Task struct {
	JobID string `json:"job_id"`
	RunID string `json:"run_id"`
	// LeaseToken 领取令牌：上报与结束时原样带回。
	LeaseToken string `json:"lease_token"`
	// LeaseSeconds 租约秒数：节点须在此间隔内至少上报一次（建议每 LeaseSeconds / 4 秒）。
	LeaseSeconds int32 `json:"lease_seconds"`

	// Job 作业规格（变量引用已展开）。
	Job JobSpec `json:"job"`
	// Env 注入全部步骤的环境变量（系统预置 CI_* + 各层变量；不含密文）。
	Env map[string]string `json:"env,omitempty"`
	// Secrets 密文变量：注入为环境变量，且其值在日志里按原样掩码。
	Secrets map[string]string `json:"secrets,omitempty"`
	// Checkout 代码检出；nil = 本作业不检出（工具流水线）。
	Checkout *Checkout `json:"checkout,omitempty"`
	// Registries 镜像仓库凭据：拉取步骤镜像与推送构建产物都用它。
	Registries []RegistryAuth `json:"registries,omitempty"`
	// Builtin 内置步骤名 → 镜像引用（按摘要锁定），引擎按配置下发。
	Builtin map[string]string `json:"builtin,omitempty"`
	// Attempt 第几次尝试（基础设施失败重试时 +1）。
	Attempt int32 `json:"attempt"`
}

// Checkout 代码检出参数。
type Checkout struct {
	URL string `json:"url"`
	// Ref 分支 / 标签；SHA 提交号（非空时检出它）。
	Ref string `json:"ref"`
	SHA string `json:"sha,omitempty"`
	// MergeTarget 合并请求：检出后把目标分支合并进来（取合并结果）；空 = 不合并。
	MergeTarget string `json:"merge_target,omitempty"`
	Depth       int32  `json:"depth,omitempty"`
	Submodules  bool   `json:"submodules,omitempty"`
	// Auth HTTP 认证（用户名 + 令牌）；空 = 匿名。
	Auth GitAuth `json:"auth"`
	// CACert 代码平台的自签 CA（PEM）；空 = 系统根证书。
	CACert string `json:"ca_cert,omitempty"`
	// Subdir 应用所在子目录（空 = 仓库根）；步骤的工作目录落在它下面。
	Subdir string `json:"subdir,omitempty"`
}

// GitAuth 拉取仓库的认证信息。
type GitAuth struct {
	Username string `json:"username,omitempty"`
	// Password 令牌 / 口令明文。
	Password string `json:"password,omitempty"`
}

// RegistryAuth 一个镜像仓库的凭据。
type RegistryAuth struct {
	Server   string `json:"server"`
	Username string `json:"username,omitempty"`
	Password string `json:"password,omitempty"`
	Insecure bool   `json:"insecure,omitempty"`
}

// LogChunk 一块日志。
type LogChunk struct {
	// Seq 块序号，从 1 开始连续递增。
	Seq int64 `json:"seq"`
	// Step 所属步骤序号（从 1 起；0 = 作业级：准备工作区、拉取镜像等）。
	Step    int32  `json:"step"`
	Content string `json:"content"`
}

// ReportRequest 执行中的周期上报：续租 + 日志 + 步骤状态。没有新日志也要按时上报以续租。
type ReportRequest struct {
	JobID      string `json:"job_id"`
	LeaseToken string `json:"lease_token"`
	// Steps 全部步骤的当前状态（整组覆盖）。
	Steps  []StepState `json:"steps,omitempty"`
	Chunks []LogChunk  `json:"chunks,omitempty"`
}

// ReportResponse 上报应答。
type ReportResponse struct {
	// Cancel 已请求取消：节点应终止作业并以 OutcomeCancelled 结束。
	Cancel bool `json:"cancel"`
	// AckSeq 引擎已收到的最大日志序号：节点可丢弃不大于它的块，其后的块须重传。
	AckSeq int64 `json:"ack_seq"`
	// Truncated 日志已达总量上限：引擎只确认、不再保存后续块，节点可以停止上报日志（步骤状态仍要报）。
	Truncated bool `json:"truncated,omitempty"`
}

// 执行节点上报的结束方式（FinishRequest.Outcome）。
const (
	OutcomeExited    = "exited"    // 步骤跑完（成功与否看 Steps）
	OutcomeCancelled = "cancelled" // 应取消请求而终止
	OutcomeTimeout   = "timeout"   // 作业超时被终止
	OutcomeError     = "error"     // 未能执行（拉不到镜像、检出失败、执行器故障），原因见 Error
)

// FinishRequest 作业结束。须在全部日志被确认之后发送；重复发送是空操作。
type FinishRequest struct {
	JobID      string `json:"job_id"`
	LeaseToken string `json:"lease_token"`
	// Outcome 结束方式（Outcome*）。
	Outcome string `json:"outcome"`
	// Error 失败原因（不含凭据），至多 MaxErrorLen 字符。
	Error string `json:"error,omitempty"`
	// FailureClass 节点判定的失败分类（Failure*）；空 = 由引擎按 Outcome 推断。
	FailureClass string `json:"failure_class,omitempty"`
	// Steps 全部步骤的终态。
	Steps []StepState `json:"steps,omitempty"`
	// Outputs 步骤写出的输出（key=value），供下游作业与版本登记。
	Outputs map[string]string `json:"outputs,omitempty"`
	// Reports 结构化报告摘要（内置步骤产出）。
	Reports *Reports `json:"reports,omitempty"`
	// Retained 节点已保留本作业的工作区供调试终端使用（保留 DebugRetention）；引擎据此写 cicd_run_job.debug_until。
	// 只有失败的 docker 执行器作业会为真。
	Retained bool `json:"retained,omitempty"`
}

// Reports 一个作业的结构化报告摘要。
type Reports struct {
	Tests    *TestReport     `json:"tests,omitempty"`
	Coverage *CoverageReport `json:"coverage,omitempty"`
	Vulns    *VulnReport     `json:"vulns,omitempty"`
}

// TestReport 测试结果摘要（JUnit）。
type TestReport struct {
	Total   int32 `json:"total"`
	Passed  int32 `json:"passed"`
	Failed  int32 `json:"failed"`
	Skipped int32 `json:"skipped"`
	// Failures 失败用例名（至多若干条）。
	Failures []string `json:"failures,omitempty"`
}

// CoverageReport 覆盖率。
type CoverageReport struct {
	Percent float64 `json:"percent"`
}

// VulnReport 漏洞计数（按级别）。
type VulnReport struct {
	Critical int32 `json:"critical"`
	High     int32 `json:"high"`
	Medium   int32 `json:"medium"`
	Low      int32 `json:"low"`
}

// 输出约定：步骤把 key=value 行写进 $REBORN_OUTPUT 指向的文件；镜像构建步骤写 IMAGE / IMAGE_DIGEST。
const (
	OutputImage       = "IMAGE"
	OutputImageDigest = "IMAGE_DIGEST"
	OutputVersion     = "VERSION"
)

// FinalJobStatus 由结束方式与步骤终态推出作业状态（引擎落库与界面展示同一口径）。
func FinalJobStatus(outcome string, steps []StepState) int32 {
	switch outcome {
	case OutcomeCancelled:
		return JobCancelled
	case OutcomeTimeout, OutcomeError:
		return JobFailed
	}
	for _, st := range steps {
		if st.Status == StepFailed {
			return JobFailed
		}
	}
	return JobSucceeded
}

// FailureClassOf 由结束方式推出失败分类（节点未给出时）。
func FailureClassOf(outcome string, given string) string {
	if given != "" {
		return given
	}
	switch outcome {
	case OutcomeError:
		return FailureInfra
	case OutcomeExited, OutcomeTimeout:
		return FailureUser
	}
	return ""
}
