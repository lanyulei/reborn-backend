package provisioncontract

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"

	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// ---------------------------------------------------------------------------
// 执行节点接入令牌：<节点 ID>.<随机密钥>；库里只存密钥的 SHA-256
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

// ---------------------------------------------------------------------------
// 引擎 ↔ 执行节点协议（HTTP + JSON；Authorization: Bearer <接入令牌>）
//
// 状态码：200 成功；401 令牌无效；403 节点已停用（不再领取，在途任务的上报仍被接受）；
// 409 租约已失效（领取令牌或围栏令牌不匹配、运行已结束）——节点须立即向执行器发中断并丢弃该任务；
// 其余按可重试处理。
//
// 与作业 / 持续交付的节点协议刻意分开（仓库 §4.5）：这里的任务持有云写凭据与状态，失联后绝不重派。
// ---------------------------------------------------------------------------

// 协议路径。状态后端的三个路径由节点本机的转发口代执行器访问：执行器的配置里只有回环地址，
// 不出现接入令牌、领取令牌与围栏令牌。
const (
	RunnerPathHeartbeat = "/runner/v1/heartbeat"
	RunnerPathClaim     = "/runner/v1/claim"
	RunnerPathReport    = "/runner/v1/report"
	RunnerPathFinish    = "/runner/v1/finish"
	// RunnerPathState 状态后端：GET 读当前状态，POST 写入新状态（请求体即状态文件原文）。
	RunnerPathState = "/runner/v1/state"
	// RunnerPathPendingState 上传未采纳状态：状态写入失败后节点从工作目录取回的最终状态。
	RunnerPathPendingState = "/runner/v1/pending-state"
)

// 状态后端与未采纳状态请求的头：运行、领取令牌、围栏令牌。
const (
	HeaderRunID      = "X-Provision-Run"
	HeaderLeaseToken = "X-Provision-Lease" //nolint:gosec // HTTP 头的名字，不是令牌取值
	HeaderFenceToken = "X-Provision-Fence" //nolint:gosec // HTTP 头的名字，不是令牌取值
)

// 状态后端的应答码（RunnerPathState）。
//
//	GET  200 状态原文；204 该栈从未写过状态（只有序号为零时才会返回）；其余一律是错误。
//	     读不到绝不当作空：对象缺失、摘要不符、解密失败都返回 500，由节点让运行失败。
//	POST 200 已写入（同内容重复写入同样返回 200）；409 租约或围栏令牌失效；
//	     422 内容不被接受（谱系不符、序号回退、资源集合的变化不能由计划解释、超过大小上限）；
//	     其余按可重试处理。422 之后节点不得重试，应改为上传未采纳状态。
const (
	StateStatusEmpty    = 204
	StateStatusConflict = 409
	StateStatusRejected = 422
)

// HeartbeatRequest 节点心跳（建议每 10 秒一次）。
type HeartbeatRequest struct {
	AgentVersion string `json:"agent_version"`
	Hostname     string `json:"hostname"`
	// Capacity 可同时执行的运行数；Running 正在执行的运行数。
	Capacity int32 `json:"capacity"`
	Running  int32 `json:"running"`
	// Draining 节点正在排空：不再领取，等手头的运行结束后退出。
	Draining bool `json:"draining,omitempty"`
	// ContractVersion 节点支持的契约版本；引擎只派发它做得了的任务。
	ContractVersion int32 `json:"contract_version"`
}

// ContractVersion 本包的契约版本。只增字段不算变更；改变既有字段语义或新增运行类型时加一。
// 2：任务可以带豁免（Waivers）与回滚标记（Revert）——不认识它们的旧节点会把带漂移的回滚计划当成普通计划、
// 也不会忽略已豁免的属性，所以引擎不向旧节点派发。
// 3：任务可以带导入 / 移出清单（Imports / Forgets），并有模板校验（validate）与迁出平台（detach）两种运行类型——
// 旧节点不认识这两种类型，也会把导入当成「不支持的导入」拒掉。
const ContractVersion int32 = 3

// 契约 2：不带状态操作的运行需要的最低节点契约版本（滚动升级期间旧节点照常执行它们）。
const ContractVersion2 int32 = 2

// RunContract 报告一次运行需要的最低节点契约版本：模板校验、迁出平台，以及带导入 / 移出清单的计划与执行要 3，
// 其余沿用 2。引擎只把运行派给契约版本不低于它的节点（provision_run.contract）。
func RunContract(kind string, stateOps bool) int32 {
	if kind == RunValidate || kind == RunDetach || (stateOps && (kind == RunPlan || kind == RunApply)) {
		return ContractVersion
	}
	return ContractVersion2
}

// HeartbeatResponse 心跳应答。
type HeartbeatResponse struct {
	// Enabled 节点是否启用；停用时不要再领取。
	Enabled bool `json:"enabled"`
}

// ClaimResponse 领取应答；没有可执行的任务时 Task 为 nil。
type ClaimResponse struct {
	Task *Task `json:"task,omitempty"`
}

// Task 派发给节点的一次运行。含凭据与敏感变量的明文：只存在于内存与传输中，节点不得落盘
// （沙箱内随任务销毁的工作目录除外）、不得写入日志。
type Task struct {
	RunID string `json:"run_id"`
	// LeaseToken 领取令牌：上报、结束、读写状态时原样带回。
	LeaseToken string `json:"lease_token"`
	// LeaseSeconds 租约秒数：节点须在此间隔内至少上报一次（建议每 LeaseSeconds / 4 秒）。
	// 续租失败后，节点须在距上次成功续租 LeaseSeconds 之前按本机单调时钟向执行器发中断。
	LeaseSeconds int32 `json:"lease_seconds"`
	// FenceToken 围栏令牌：每次拿到栈锁递增，状态写入必须带当前值。
	FenceToken int64 `json:"fence_token"`
	// DeadlineSeconds 运行的最长时限（秒）：到时先发中断、等收尾，不直接杀进程。
	DeadlineSeconds int32 `json:"deadline_seconds"`

	// Kind 运行类型（Run*）；Destroy 为整栈销毁（计划类生成销毁计划）。
	Kind    string `json:"kind"`
	Destroy bool   `json:"destroy,omitempty"`

	StackID string `json:"stack_id"`
	// Files 模板版本的全部文件（相对路径到内容）；FilesSHA256 是其摘要，节点落盘前核对。
	Files       map[string]string `json:"files"`
	FilesSHA256 string            `json:"files_sha256"`
	// Variables 变量名到 JSON 字面量，已含平台注入的标签与跨栈引用的输出值、解密后的敏感变量。
	Variables map[string]json.RawMessage `json:"variables"`
	// SensitiveVariables 敏感变量名：其取值须在变更集、日志、失败原因里打码。
	SensitiveVariables []string `json:"sensitive_variables,omitempty"`
	// Env 注入执行器进程的环境变量（云凭据）。计划、核对、状态同步是只读凭据，执行是写凭据。
	Env map[string]string `json:"env,omitempty"`
	// AllowedProviders 允许使用的 provider 来源地址；出现清单之外的即拒绝（OutcomeRejected）。
	AllowedProviders []string `json:"allowed_providers"`
	// Parallelism 单次运行内执行器对云接口的并发度（plan / apply 的 -parallelism）；0 = 沿用执行器缺省（DefaultParallelism）。
	// 同一云账号限流频繁时调低云账号的并发上限，不要调高它。
	Parallelism int32 `json:"parallelism,omitempty"`

	// Plan 执行类运行要执行的那份计划（RunApply 必有）。
	Plan *TaskPlan `json:"plan,omitempty"`
	// Revert 计划类：回滚带外变更。实际与状态有差异时不放弃，照常生成计划（让实际回到声明），并把读到的差异
	// 随结束请求一并上报（FinishRequest.Drift，Outcome 仍为 ok）。
	Revert bool `json:"revert,omitempty"`
	// Waivers 栈上登记的豁免（已规范化）：节点生成 ignore_changes 覆盖文件，并在只读核对的结果里忽略它们。
	Waivers []Waiver `json:"waivers,omitempty"`
	// Imports 要纳管的存量资源（计划类取栈上待处理的清单，执行类取计划生成时的那一份）：节点生成 import 块。
	// 资源必须在模板里已声明、且不在状态里；只写状态，不改云上资源。
	Imports []ImportSpec `json:"imports,omitempty"`
	// Forgets 要移出状态而不销毁的资源地址：节点生成 removed 块（destroy = false）。模板里必须已不再声明它们。
	Forgets []string `json:"forgets,omitempty"`
}

// DefaultParallelism 执行器对云接口并发的缺省值：任务带这个值或 0 都不下发 -parallelism。
const DefaultParallelism int32 = 10

// TaskPlan 已批准的计划。
type TaskPlan struct {
	PlanID string `json:"plan_id"`
	// File 执行器生成的计划文件原文（JSON 里为 base64）；FileSHA256 是其摘要，执行前核对。
	File       []byte `json:"file"`
	FileSHA256 string `json:"file_sha256"`
	// ChangeSetDigest 审批时的变更集摘要：节点从计划文件重新导出变更集后须与它一致，否则不执行。
	ChangeSetDigest string `json:"change_set_digest"`
	// DriftDigest 回滚计划生成时读到的差异的摘要；空 = 普通计划（执行前核对必须没有差异）。非空时执行前核对读到的
	// 差异须与它一致：审批人看到的「要被覆盖的带外改动」就是此刻实际存在的那些，多一条少一条都不执行。
	DriftDigest string `json:"drift_digest,omitempty"`
}

// FilesDigest 模板文件集合的 SHA-256（十六进制）：按路径升序，逐个写入「路径长度、路径、内容长度、内容」。
// 控制面登记模板版本时计算，节点落盘前核对。
func FilesDigest(files map[string]string) string {
	return filesDigest(files)
}

// LogChunk 一块日志。
type LogChunk struct {
	// Seq 块序号，从 1 开始连续递增。
	Seq     int64  `json:"seq"`
	Content string `json:"content"`
}

// 进度事件的阶段（ProgressEvent.Phase）。
const (
	PhaseStart    = "start"
	PhaseComplete = "complete"
	PhaseErrored  = "errored"
)

// ProgressEvent 资源级的进度事件。
type ProgressEvent struct {
	// Seq 事件序号，从 1 开始连续递增。
	Seq     int64  `json:"seq"`
	Address string `json:"address"`
	// Action 资源动作（Action*；替换拆成一次 delete 与一次 create）。
	Action string `json:"action"`
	Phase  string `json:"phase"`
	// Message 失败原因（已打码），至多 MaxErrorLen 字符。
	Message string `json:"message,omitempty"`
	// ElapsedMillis 自运行开始的毫秒数（节点单调时钟）。
	ElapsedMillis int64 `json:"elapsed_millis"`
}

// ReportRequest 执行中的周期上报：续租 + 日志 + 进度事件。没有新内容也要按时上报以续租。
type ReportRequest struct {
	RunID      string          `json:"run_id"`
	LeaseToken string          `json:"lease_token"`
	Chunks     []LogChunk      `json:"chunks,omitempty"`
	Events     []ProgressEvent `json:"events,omitempty"`
}

// ReportResponse 上报应答。
type ReportResponse struct {
	// Stop 已请求紧急停止：节点应向执行器发中断，以 OutcomeInterrupted 结束。
	Stop bool `json:"stop"`
	// AckSeq / AckEventSeq 引擎已收到的最大日志序号与事件序号：不大于它的可丢弃，其后的须重传。
	AckSeq      int64 `json:"ack_seq"`
	AckEventSeq int64 `json:"ack_event_seq"`
}

// FinishRequest 运行结束。须在全部日志与事件被确认之后发送；重复发送是空操作。
type FinishRequest struct {
	RunID      string `json:"run_id"`
	LeaseToken string `json:"lease_token"`
	// Outcome 结束方式（Outcome*）。
	Outcome string `json:"outcome"`
	// Applied 执行类：是否已经调用过执行器的执行命令（为真即云上资源可能已被改动）。
	Applied bool `json:"applied,omitempty"`
	// Error 失败原因（已打码），至多 MaxErrorLen 字符。
	Error string `json:"error,omitempty"`

	// ChangeSet 计划类：生成的变更集（已规范化、已打码）及其摘要；PlanFile 计划文件原文及其摘要。
	ChangeSet       *ChangeSet `json:"change_set,omitempty"`
	ChangeSetDigest string     `json:"change_set_digest,omitempty"`
	PlanFile        []byte     `json:"plan_file,omitempty"`
	PlanFileSHA256  string     `json:"plan_file_sha256,omitempty"`
	// Drift 实际与状态的差异（OutcomeDrifted 时必有；核对类无差异时为空）。回滚计划（Task.Revert）成功时也带着
	// 它：那是这份计划要覆盖掉的带外改动。
	Drift *ChangeSet `json:"drift,omitempty"`

	// ExecutorImage 执行这次运行用的执行镜像（节点配置里按摘要固定的那个；不用容器时为空）。
	// 记在运行上，事后能查出某次运行用的是哪一份 OpenTofu 与 provider。
	ExecutorImage string `json:"executor_image,omitempty"`

	Result RunResult `json:"result"`
}
