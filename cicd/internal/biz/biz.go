// Package biz 承载持续交付执行引擎的业务核心：执行节点鉴权与心跳、作业派发（领取 → 组装 → 下发）、
// 执行中的上报（续租、日志、步骤状态、取消）与结束落账（含 DAG 结算与基础设施失败重试）、租约清扫。
// 本包禁止 import 传输层与任何存储驱动。
//
// 与 core 的契约（表结构见 core/migrations/0115_cicd_init）：
//   - 引擎只读写 cicd_* 表，不 import core；运行与作业由 core 建单、请求取消，引擎推进 runner 作业的状态、写日志；
//   - 配置表（凭据、代码源、镜像仓库、应用、执行节点）由 core 写、引擎只读，执行节点的心跳列例外；
//   - 密文只有引擎解密（kit/secretbox.Open），明文只存在于下发给节点的任务里，不落库、不进日志；
//   - jsonb 结构、状态字面量、协议结构、DAG 结算 SQL 一律取自 kit/cicdcontract；
//   - 所有落库时间与到期判定使用数据库 now()。
//
// 多实例：领取靠 FOR UPDATE SKIP LOCKED 的单语句条件更新；上报 / 结束以行锁 + lease_token 围栏；清扫幂等。
package biz

import (
	"context"
	"errors"
	"time"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
	"github.com/lanyulei/reborn/backend/kit/storage"

	"github.com/google/wire"
)

// ProviderSet is biz providers.
var ProviderSet = wire.NewSet(NewRunnerUsecase, NewHousekeepUsecase, NewCacheUsecase, NewArtifactUsecase, NewDebugUsecase)

// Pinger 数据库连通性探测（健康检查）。
type Pinger interface {
	Ping() error
}

// 协议层错误（service 层据此映射状态码）。
var (
	// ErrUnauthorized 接入令牌无效：格式不对、节点不存在或已删除、密钥不匹配（三者对外不区分）。
	ErrUnauthorized = errors.New("invalid runner token")
	// ErrRunnerDisabled 节点已停用：不再派发新任务。
	ErrRunnerDisabled = errors.New("runner is disabled")
	// ErrLeaseLost 租约已失效：领取令牌不匹配、作业不属于该节点或作业已结束。
	ErrLeaseLost = errors.New("job lease lost")
	// ErrInvalidRequest 请求不合法；以 %w 包装具体原因。
	ErrInvalidRequest = errors.New("invalid request")
	// ErrNotFound 仓储未找到目标行。
	ErrNotFound = errors.New("not found")
	// ErrCacheQuota 缓存归档超过单条上限，或项目配额淘汰到空也放不下。
	ErrCacheQuota = errors.New("cache entry exceeds quota")
	// ErrCacheDisabled 缓存未启用：引擎未配置存储，或项目配额为 0。
	ErrCacheDisabled = errors.New("cache is disabled")
)

// Runner 执行节点（cicd_runner 的引擎可见部分）。
type Runner struct {
	ID        string
	Zone      string
	Labels    []string
	ProjectID string
	Enabled   bool
	// Maintenance 维护中：不再派发新作业。
	Maintenance bool
	// Executor 节点心跳上报的执行器类型（cc.Executor*）：作业 runs_on.executor 非空时只派给同类型节点。
	Executor  int32
	TokenHash []byte
}

// Heartbeat 节点心跳上报的内容（已按列宽裁剪）。
type Heartbeat struct {
	AgentVersion string
	Hostname     string
	Executor     int32
	Labels       []string
	Capacity     int32
	Running      int32
}

// Claimed 一条刚被领取的作业（状态已置为执行中）。
type Claimed struct {
	ID        string
	RunID     string
	ProjectID string
	AppID     string
	Attempt   int32
	// DispatchFailures 组装任务连续失败的次数（放回队列时 +1）。
	DispatchFailures int32
	// Spec cicd_run_job.spec 的原始 JSON（cicdcontract.JobSpec）。
	Spec []byte
	// RunSpec / Event cicd_run.spec / cicd_run.event 的原始 JSON。
	RunSpec []byte
	Event   []byte
	Trigger int32
	// Outputs 前置作业的输出：作业名 → 输出。
	Outputs map[string]map[string]string
}

// Application 应用的引擎可见部分。
type Application struct {
	ID            string
	ScmSourceID   string
	RepoURL       string
	DefaultBranch string
	Subdir        string
	RegistryID    string
	// ProtectedTags 受保护标签规则（cicd_application.protected_tags）：nil = 未配置，所有标签受保护。见 cc.TagProtected。
	ProtectedTags *[]string
}

// ScmSource 代码源（令牌为密文）。
type ScmSource struct {
	ID     string
	Kind   int32
	Token  []byte
	CACert string
}

// Registry 镜像仓库（口令为密文，nil = 匿名）。
type Registry struct {
	ID       string
	Server   string
	Username string
	Secret   []byte
	Insecure bool
}

// Credential 凭据（密文）。
type Credential struct {
	Name      string
	Kind      int32
	Username  string
	Secret    []byte
	Protected bool
}

// JobState 被行锁锁定的作业行里，上报 / 结束判定要用到的列。
type JobState struct {
	Status          int32
	RunnerID        string
	LeaseToken      string
	Attempt         int32
	LogSeq          int64
	LogBytes        int64
	LogTruncated    bool
	CancelRequested bool
}

// ReportMutation 一次上报要落库的变更。
type ReportMutation struct {
	// Chunks 要追加的日志块（序号连续，内容已清洗）。
	Chunks []cc.LogChunk
	// LogSeq / LogBytes / LogTruncated 写回作业行的日志进度。
	LogSeq       int64
	LogBytes     int64
	LogTruncated bool
	// Steps 非 nil 时整组覆盖步骤状态。
	Steps []cc.StepState
	// Lease 续租时长：lease_until = now() + Lease。
	Lease time.Duration
}

// FinishMutation 结束落账的变更。
type FinishMutation struct {
	// Requeue 为真：基础设施类失败且允许重试——作业回到排队并 attempt + 1，其余字段只有 Error 生效。
	Requeue      bool
	Status       int32
	FailureClass string
	Error        string
	Steps        []cc.StepState
	Outputs      map[string]string
	Reports      *cc.Reports
	// Retained 节点保留了工作区供调试终端使用：debug_until = now() + DebugRetention（只在终态为失败时为真）。
	Retained bool
}

// RunnerRepo 执行节点的读取与心跳回写。
type RunnerRepo interface {
	// Find 按 ID 读未删除的节点；不存在返回 ErrNotFound。
	Find(ctx context.Context, id string) (*Runner, error)
	// Heartbeat 回写心跳列（last_seen 取数据库 now()），返回启用与维护状态；节点不存在返回 ErrNotFound。
	Heartbeat(ctx context.Context, id string, hb Heartbeat) (enabled, maintenance bool, err error)
}

// QueueRepo 作业队列：领取与领取后的撤销。
type QueueRepo interface {
	// ClaimNext 原子领取该节点可执行的最早一条排队中的 runner 作业（运行未暂缓、未请求取消；区域为空或一致；
	// 作业标签都在节点标签内；作业要求的执行器为空或与节点一致；节点为项目专属时只领该项目的）：状态置为执行中，写入节点、领取令牌、租约与开始时间；
	// 运行也随之置为执行中。没有可领取的返回 (nil, nil)。
	ClaimNext(ctx context.Context, r *Runner, leaseToken string, lease time.Duration) (*Claimed, error)
	// Fail 把刚领取、尚未下发的作业置为失败（令牌围栏）并结算运行。
	Fail(ctx context.Context, jobID, leaseToken, failureClass, reason string) error
	// Release 把刚领取、尚未下发的作业放回队列（令牌围栏）。
	Release(ctx context.Context, jobID, leaseToken string) error
	// ReleaseAfter 组装任务失败时放回队列：失败计数 +1，并在 backoff 之后才可再被领取（令牌围栏）。
	ReleaseAfter(ctx context.Context, jobID, leaseToken string, backoff time.Duration) error
}

// MaterialRepo 组装任务所需的只读数据。
type MaterialRepo interface {
	// Application 应用；不存在返回 ErrNotFound。
	Application(ctx context.Context, id string) (*Application, error)
	// ScmSource 代码源；不存在返回 ErrNotFound。
	ScmSource(ctx context.Context, id string) (*ScmSource, error)
	// Registry 镜像仓库；不存在返回 ErrNotFound。
	Registry(ctx context.Context, id string) (*Registry, error)
	// Credentials 项目可用的全部凭据（全局 + 项目级，项目级覆盖同名全局）。
	Credentials(ctx context.Context, projectID string) ([]Credential, error)
}

// ProgressRepo 执行中的上报与结束落账。两个方法都在单事务内「锁定作业行 → 调 decide → 落库」；decide 必须是
// 纯计算，返回错误则整个事务回滚并原样透传。作业不存在返回 ErrNotFound。
type ProgressRepo interface {
	// Report 落库一次上报；返回运行是否已请求取消。
	Report(ctx context.Context, jobID string, decide func(cur JobState) (*ReportMutation, error)) (cancel bool, err error)
	// Finish 落库结束并结算 DAG；decide 返回 nil 变更表示空操作（重复的结束请求）。
	Finish(ctx context.Context, jobID string, decide func(cur JobState) (*FinishMutation, error)) error
}

// HousekeepRepo 后台清理（语句自身幂等，多实例并发安全）。
type HousekeepRepo interface {
	// ExpireLeases 把租约已到期的执行中作业置为结果未知（至多 limit 条）并结算其运行，返回条数。
	ExpireLeases(ctx context.Context, reason string, limit int) (int, error)
}

// CacheEntry 依赖缓存条目（cicd_cache_entry）。
type CacheEntry struct {
	ProjectID string
	// KeyHash 缓存键的 sha256（十六进制），也是对象键的一部分。
	KeyHash    string
	Key        string
	Bytes      int64
	Sha256     string
	CreateTime time.Time
	LastUsed   time.Time
}

// CacheAccess 一次缓存请求的上下文：作业所属项目、配额与运行的来源。
type CacheAccess struct {
	ProjectID string
	// QuotaMiB 项目缓存配额（MiB，0 = 禁用）。
	QuotaMiB int32
	// Trigger / Event 运行的触发方式与事件（cicd_run.trigger / event 原文）。
	Trigger int32
	Event   []byte
	// AppID 运行绑定的应用（cicd_run.app_id，工具流水线为空）：非受保护的缓存作用域按应用隔离。
	AppID string
	// HasApp 运行绑定了应用且应用仍在，DefaultBranch 为其缺省分支；AppMissing 绑定的应用已删除（按不受保护处理）。
	HasApp        bool
	AppMissing    bool
	DefaultBranch string
	// ProtectedTags 应用的受保护标签规则（nil = 未配置，所有标签受保护）。
	ProtectedTags *[]string
}

// CacheRepo 依赖缓存的元数据：条目表与项目配额。
type CacheRepo interface {
	// Project 令牌围栏（作业执行中、属于该节点、领取令牌一致）并返回作业所属项目、其缓存配额与运行的来源
	// （推缓存作用域用）；围栏不过返回 ErrLeaseLost。
	Project(ctx context.Context, jobID, runnerID, leaseToken string) (*CacheAccess, error)
	// Lookup 读条目；不存在返回 ErrNotFound。
	Lookup(ctx context.Context, projectID, keyHash string) (*CacheEntry, error)
	// LookupPrefix 项目内键以 prefix 开头、最近使用的条目；没有返回 ErrNotFound。
	LookupPrefix(ctx context.Context, projectID, prefix string) (*CacheEntry, error)
	// Touch 把 last_used 置为数据库 now()。
	Touch(ctx context.Context, projectID, keyHash string) error
	// Reserve 在项目配额内登记（或覆盖）一条条目：同一事务内取项目级咨询锁，按 last_used 从旧到新淘汰其它条目直到
	// 放得下，返回被淘汰条目的 KeyHash（对象由调用方删除）；淘汰到空也放不下返回 ErrCacheQuota，配额为 0 返回
	// ErrCacheDisabled。
	Reserve(ctx context.Context, projectID, keyHash, key string, bytes int64, sha256 string) (evicted []string, err error)
	// Stale 最久未用的条目：last_used 早于 now() - olderThan，至多 limit 条。
	Stale(ctx context.Context, olderThan time.Duration, limit int) ([]CacheEntry, error)
	// Delete 删除条目；不存在视为成功。
	Delete(ctx context.Context, projectID, keyHash string) error
}

// CacheBlobs 缓存归档的对象存储（data 层按配置构造；未配置时为 nil）。
type CacheBlobs interface {
	storage.BlobStore
}

// SecretOpener 解密（data.SecretBox 实现）。错误信息不含任何凭据。
type SecretOpener interface {
	Open(ciphertext []byte) (string, error)
}

// Observer 引擎指标钩子（server.Metrics 实现）。
type Observer interface {
	// ObserveCall 一次执行节点协议调用：op 取 Op* 常量，result 取 Result* 常量。
	ObserveCall(ctx context.Context, op, result string)
	// AddJobs 作业的状态事件计数：event 取 Event* 常量。
	AddJobs(ctx context.Context, event string, n int)
}

// 协议调用名（Observer.ObserveCall 的 op）。
const (
	OpHeartbeat = "heartbeat"
	OpClaim     = "claim"
	OpReport    = "report"
	OpFinish    = "finish"
	OpCacheGet  = "cache_get"
	OpCachePut  = "cache_put"
	// 制品（builtin/upload-artifact / download-artifact）。
	OpArtifactGet = "artifact_get"
	OpArtifactPut = "artifact_put"
)

// 协议调用结果（Observer.ObserveCall 的 result）。
const (
	ResultOK           = "ok"
	ResultEmpty        = "empty"
	ResultUnauthorized = "unauthorized"
	ResultDisabled     = "disabled"
	ResultLeaseLost    = "lease_lost"
	ResultInvalid      = "invalid"
	ResultError        = "error"
)

// 作业事件（Observer.AddJobs 的 event）。
const (
	EventClaimed        = "claimed"
	EventDispatchFailed = "dispatch_failed"
	EventRequeued       = "requeued"
	EventLeaseExpired   = "lease_expired"
	EventLogTruncated   = "log_truncated"
	EventFinished       = "finished"
	// 依赖缓存：命中 / 未命中 / 存入 / 配额淘汰（按条目计）。
	EventCacheHit   = "cache_hit"
	EventCacheMiss  = "cache_miss"
	EventCacheStore = "cache_store"
	EventCacheEvict = "cache_evict"
	// 制品：取 / 存 / 保留期清理（按条计）。
	EventArtifactFetch  = "artifact_fetch"
	EventArtifactStore  = "artifact_store"
	EventArtifactExpire = "artifact_expire"
)

// resultOf 把用例错误归类为指标标签。
func resultOf(err error) string {
	switch {
	case err == nil:
		return ResultOK
	case errors.Is(err, ErrUnauthorized):
		return ResultUnauthorized
	case errors.Is(err, ErrRunnerDisabled):
		return ResultDisabled
	case errors.Is(err, ErrLeaseLost):
		return ResultLeaseLost
	case errors.Is(err, ErrInvalidRequest), errors.Is(err, ErrCacheQuota), errors.Is(err, ErrCacheDisabled), errors.Is(err, ErrArtifactQuota), errors.Is(err, ErrArtifactUnavailable):
		return ResultInvalid
	}
	return ResultError
}
