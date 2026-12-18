// Package biz 承载资源编排执行引擎的业务核心：执行节点鉴权与心跳、运行的派发（领取 → 核对 → 组装 → 下发）、
// 执行中的上报（续租、日志、进度事件、紧急停止）与结束落账、状态后端（读、写、未采纳状态的入库与采纳）、
// 租约清扫与保留期清理，以及这些用例依赖的仓储接口。本包禁止 import 传输层与任何存储驱动（depguard 构建期强制）。
//
// 与 core 的契约（表结构与写入分工见 core/migrations/0184_provision_init）：
//   - 引擎只读写 provision_* 表，不 import core；配置表（云账号、模板版本、栈、修订、计划）由 core 写、引擎只读，
//     例外是栈的锁 / 围栏 / 状态序号这几列与执行节点的心跳列，由引擎写；
//   - 运行由 core 建单、撤销排队中的、请求紧急停止与落账，引擎推进状态（排队中 → 执行中 → 结束 / 结果未知）；
//     引擎不建单、不重派：节点失联的运行记为结果未知，绝不放回队列；
//   - 云凭据与敏感变量的密文只有引擎解密，明文只存在于下发给节点的任务里，不落库、不进日志；
//     状态文件与计划文件由引擎压缩加密后存库，core 读不到内容列；
//   - jsonb 结构、状态字面量、协议结构与限额一律取自 kit/provisioncontract；
//   - 所有落库时间与到期判定使用数据库 now()，不使用应用时钟。
//
// 结构：判定都是纯函数——派发的 Dispatcher.Admit / Build、上报与结束的 decide、状态写入的 checkStateWrite——
// data 层在事务里「锁行 → 调判定 → 落库」，判定逻辑因此可以脱离数据库测试。
//
// 多实例：领取靠 FOR UPDATE SKIP LOCKED + 按云账号的事务级 advisory lock + 栈锁的条件更新；上报 / 结束以运行行锁 +
// 领取令牌围栏；状态写入以栈行锁 + 围栏令牌 + 序号条件更新，唯一索引兜底；清扫、采纳、清理的语句自身幂等。
// 引擎进程内没有任何跨请求状态。
package biz

import (
	"context"
	"errors"
	"time"

	"github.com/lanyulei/reborn/backend/kit/provisioncontract"

	"github.com/google/wire"
)

// ProviderSet is biz providers.
var ProviderSet = wire.NewSet(wire.Struct(new(RunnerDeps), "*"), NewRunnerUsecase, NewStateUsecase, NewRestoreUsecase, NewHousekeepUsecase,
	NewAuditUsecase, NewOptionsUsecase, NewStateIOUsecase, NewVerifyUsecase)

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
	// ErrLeaseLost 租约已失效：领取令牌或围栏令牌不匹配、运行不属于该节点、运行已结束、栈锁已不在它手里。
	ErrLeaseLost = errors.New("run lease lost")
	// ErrInvalidRequest 请求不合法（超出协议限额或字段非法）；以 %w 包装具体原因。
	ErrInvalidRequest = errors.New("invalid request")
	// ErrStateRejected 状态内容不被接受（谱系不符、序号回退、资源集合的变化不能由计划解释、无法解析、超过大小上限）；
	// 以 %w 包装具体原因。节点不得重试，应改为上传未采纳状态。
	ErrStateRejected = errors.New("state rejected")
	// ErrStateConflict 状态写入与另一次写入撞上（序号已被占用）；可重试。
	ErrStateConflict = errors.New("state write conflict")
	// ErrNotFound 仓储未找到目标行。
	ErrNotFound = errors.New("not found")
)

// Runner 执行节点（provision_runner 的引擎可见部分）。
type Runner struct {
	ID string
	// Enabled 是否启用；停用后不再派发，在途运行照常上报。
	Enabled bool
	// Draining / Contract 节点最近一次心跳上报的排空标记与契约版本。
	Draining bool
	Contract int32
	// TokenHash 接入令牌密钥的 SHA-256。
	TokenHash []byte
}

// Heartbeat 节点心跳上报的内容（已按列宽裁剪）。
type Heartbeat struct {
	AgentVersion string
	Hostname     string
	Capacity     int32
	Running      int32
	Draining     bool
	Contract     int32
}

// RunnerRepo 执行节点的读取与心跳回写。
type RunnerRepo interface {
	// Find 按 ID 读未删除的节点；不存在返回 ErrNotFound。
	Find(ctx context.Context, id string) (*Runner, error)
	// Heartbeat 回写心跳列（last_seen 取数据库 now()），返回节点是否启用；节点不存在返回 ErrNotFound。
	Heartbeat(ctx context.Context, id string, hb Heartbeat) (enabled bool, err error)
}

// ---------------------------------------------------------------------------
// 派发
// ---------------------------------------------------------------------------

// QueuedRun 一条被行锁锁住的排队中的运行。
type QueuedRun struct {
	ID string
	// StackID / AccountID / RevisionID 所属的栈、云账号与修订；只有模板校验运行为空（它不属于任何栈）。
	StackID    string
	AccountID  string
	RevisionID string
	// TemplateVersionID 模板校验运行所校验的模板版本；其余运行为空。
	TemplateVersionID string
	// PlanID 执行类运行要执行的计划；其余类型为空。
	PlanID        string
	Kind          string
	Destroy       bool
	BaseSerial    int64
	RecoveryEpoch int32
	TimeoutS      int32
	// Revert 计划类：回滚带外变更（有差异也照常生成计划）。
	Revert bool
	// Contract 这条运行需要的最低节点契约版本（provision_run.contract）。
	Contract int32
}

// Control 全局控制（provision_control）。
type Control struct {
	Paused        bool
	RecoveryEpoch int32
}

// Account 云账号里派发要用的列；ReadEnv / WriteEnv 为密文。
type Account struct {
	Paused          bool
	MaxConcurrency  int32
	AllowProduction bool
	WriteFenceable  bool
	ReadEnv         []byte
	WriteEnv        []byte
	// WriteSTS 临时凭据签发的配置（provisioncontract.WriteSTS 的 JSON）；nil = 没有配置，执行类运行直接拿到写凭据。
	WriteSTS []byte
	// Running 该账号此刻执行中的运行数（在按账号互斥之后统计）。
	Running int32
}

// StackGate 栈上与派发有关的列（已被行锁锁住）。
type StackGate struct {
	Production bool
	// Region 栈的地域：随平台变量注入模板。
	Region  string
	Deleted bool
	// ActiveRunID 栈的在途运行；LockRunID 持锁的运行，空 = 未加锁。
	ActiveRunID string
	LockRunID   string
	StateSerial int64
	// Fenced 围栏期未过（fence_until > 数据库 now()）：不允许会写状态的运行。
	Fenced bool
}

// Candidate 一条候选运行与判定它能否派发所需的全部行。
type Candidate struct {
	Run     QueuedRun
	Control Control
	Account Account
	// Stack 为 nil = 栈行此刻被别的事务锁着或已不存在：本轮跳过。
	Stack *StackGate
}

// Revision 修订里组装任务要用的列。
type Revision struct {
	TemplateVersionID string
	// Variables 非敏感变量的 JSON 对象；SecretVariables 敏感变量的密文（nil = 没有）；Refs 跨栈引用快照的 JSON 数组。
	Variables       []byte
	SecretVariables []byte
	Refs            []byte
}

// TemplateVersion 模板版本里组装任务要用的列。
type TemplateVersion struct {
	// Files 相对路径到内容的 JSON 对象；Providers 允许的 provider 来源地址的 JSON 数组。
	Files       []byte
	FilesSHA256 string
	Providers   []byte
}

// Blob 一份压缩加密存放的内容及其明文摘要。
type Blob struct {
	SHA256  string
	Size    int64
	Content []byte
}

// PlanMaterial 执行类运行要执行的计划。
type PlanMaterial struct {
	ID              string
	Status          string
	ApplyRunID      string
	RecoveryEpoch   int32
	ChangeSetDigest string
	// DriftDigest 回滚计划生成时读到的差异的摘要；普通计划为空。
	DriftDigest string
	// StateOnly 这份计划只动状态（导入、移出、改地址），不改任何云上资源：执行时只读凭据就够。
	StateOnly bool
	// StateOps 计划涉及的状态操作（kit/provisioncontract.StateOp 的 JSON 数组）；没有为空。
	StateOps []byte
	// File 计划文件（挂在生成它的计划类运行上）；nil = 不存在。
	File *Blob
	// Corrupt 计划行里的变更集或状态操作清单解不开（数据层读到了行但解码失败）：这是确定性的数据错误，
	// Build 把运行判为无法派发，而不是让它每次领取都报错、占着队首。
	Corrupt bool
}

// SourceState 被引用的下层栈的当前状态，以及修订固化引用时那一版状态。
type SourceState struct {
	StateSerial int64
	// Outputs 当前状态版本的输出（输出名到 provisioncontract.StateOutput 的 JSON 对象）；nil = 当前版本读不到。
	Outputs []byte
	// FrozenSerial / FrozenOutputs 修订记下的状态序号与那一版状态版本的输出（按修订里第一条引用的序号取）；
	// 那一版读不到时 FrozenOutputs 为 nil。只读核对 / 状态同步在下层栈的输出已经变化时用它，见 frozenReferenceValue。
	FrozenSerial  int64
	FrozenOutputs []byte
}

// Materials 组装任务所需的只读数据；缺失的行为 nil，由 Dispatcher.Build 判为无法派发。
type Materials struct {
	Template *TemplateVersion
	// Revision 所属栈的修订；模板校验运行为 nil。
	Revision *Revision
	// Plan 仅执行类运行读取。
	Plan *PlanMaterial
	// Sources 修订引用的下层栈（按栈 ID）；不存在的栈没有键。
	Sources map[string]*SourceState
	// Waivers 栈上登记的豁免（按地址升序、属性升序）。
	Waivers []provisioncontract.Waiver
	// StateOps 计划类运行：栈上待处理的状态操作清单；执行类运行：计划生成时的那一份快照。其余为空。
	StateOps []provisioncontract.StateOp
}

// 领取一条候选运行的结论（ClaimResult.Verdict）。
const (
	// ClaimNone 没有可领取的运行。
	ClaimNone = iota
	// ClaimSkipped 候选此刻不能派发（暂停、账号名额已满、栈被锁……），不是失败，留在队列里。
	ClaimSkipped
	// ClaimFailed 候选永远无法派发，已置为失败。
	ClaimFailed
	// ClaimDispatched 已置为执行中，Task 即要下发的任务。
	ClaimDispatched
)

// ClaimInput 一次领取的入参。
type ClaimInput struct {
	RunnerID string
	// LeaseToken 新生成的领取令牌。
	LeaseToken string
	// Lease 运行租约与栈锁租约；StopGrace 节点收尾宽限（运行的最迟结束时间 = 开始 + 时限 + 它）。
	Lease     time.Duration
	StopGrace time.Duration
	// Skip 本次请求里已经看过、不再考虑的运行。
	Skip []string
	// Contract 节点心跳上报的契约版本：只领取它做得了的运行（provision_run.contract 不高于它）。
	Contract int32
}

// ClaimResult 领取一条候选运行的结果。
type ClaimResult struct {
	Verdict int
	// RunID 候选运行；ClaimNone 时为空。出错时若已选出候选也会带上，调用方据此在本次请求里绕过它。
	RunID string
	// Reason 跳过或失败的原因（不含凭据）。
	Reason string
	// Task 仅 ClaimDispatched：已填好围栏令牌的任务。
	Task *provisioncontract.Task
	// Credential 仅 ClaimDispatched 且云账号配置了临时凭据签发的执行类运行：任务里还没有云凭据，
	// 调用方须按它向云换取临时凭据并填进 Task.Env，换不到就把运行置为失败。
	Credential *CredentialRequest
}

// CredentialRequest 一次临时凭据签发的入参。含写凭据的长期密钥明文：只存在于内存里，不落库、不进日志、不出引擎。
type CredentialRequest struct {
	// Config 签发配置（已校验）。
	Config provisioncontract.WriteSTS
	// KeyID / Secret 写凭据里的长期密钥，引擎用它调云厂商的 STS。
	KeyID  string
	Secret string
	// DurationSeconds 申请的有效期：覆盖运行的最迟结束时间。
	DurationSeconds int32
	// SessionName 角色会话名（含运行 ID，云的操作审计里据此对到平台的运行）。
	SessionName string
}

// TempCredential 云厂商签发的临时凭据。
type TempCredential struct {
	KeyID  string
	Secret string
	Token  string
}

// ErrCredentialRejected 云厂商明确拒绝了签发请求（密钥无效、无权扮演角色、角色不存在、有效期超过角色的上限……）：
// 重试没有意义；以 %w 包装云返回的错误码与说明。其余错误（网络、超时、限流、服务端错误）视为暂时性的。
var ErrCredentialRejected = errors.New("temporary credential request rejected")

// CredentialIssuer 向云厂商换取临时凭据（data 层以各家的 STS 接口实现）。实现必须带超时，
// 且不得把请求里的长期密钥写进错误或日志。
type CredentialIssuer interface {
	Issue(ctx context.Context, req CredentialRequest) (TempCredential, error)
}

// Assignment Dispatcher.Build 的产物：要下发的任务，以及（云账号配置了临时凭据签发的执行类运行）签发入参。
type Assignment struct {
	Task *provisioncontract.Task
	// Credential 非 nil = Task.Env 里已经去掉长期密钥，等签发后填入临时凭据。
	Credential *CredentialRequest
}

// DispatchRepo 运行队列的领取。
type DispatchRepo interface {
	// ClaimNext 在一个事务里：以 FOR UPDATE SKIP LOCKED 选出最早一条可派发的排队中的运行（人发起的优先），
	// 读全局控制、按云账号互斥后统计其执行中的运行数、锁栈行 → d.Admit → 读组装材料 → d.Build →
	// 条件更新拿栈锁（围栏令牌加一）→ 把运行置为执行中。判定为失败的在同一事务里置为失败。
	ClaimNext(ctx context.Context, in ClaimInput, d *Dispatcher) (ClaimResult, error)
}

// ---------------------------------------------------------------------------
// 上报与结束
// ---------------------------------------------------------------------------

// RunState 被行锁锁定的运行行里，上报 / 结束判定要用到的列。
type RunState struct {
	Status        string
	Kind          string
	Outcome       string
	RunnerID      string
	LeaseToken    string
	LogSeq        int64
	LogBytes      int64
	LogTruncated  bool
	EventSeq      int64
	StopRequested bool
}

// ReportMutation 一次上报要落库的变更。
type ReportMutation struct {
	// Chunks 要追加的日志块（序号连续，内容已清洗）；Events 要追加的进度事件（序号连续，已按列宽裁剪）。
	Chunks []provisioncontract.LogChunk
	Events []provisioncontract.ProgressEvent
	// LogSeq / LogBytes / LogTruncated / EventSeq 写回运行行的进度。
	LogSeq       int64
	LogBytes     int64
	LogTruncated bool
	EventSeq     int64
	// Lease 续租时长：运行的 lease_until 与栈的 lock_until 都推到 now() + Lease。
	Lease time.Duration
}

// FinishMutation 结束落账的变更。
type FinishMutation struct {
	Status  string
	Outcome string
	Applied bool
	Error   string
	// Result / Drift / ChangeSet 落库的 JSON；nil = 写 NULL。
	Result          []byte
	Drift           []byte
	ChangeSet       []byte
	ChangeSetDigest string
	// PlanFile 计划类运行生成的计划文件（已压缩加密）；nil = 没有。
	PlanFile *Blob
	// ExecutorImage 节点执行这次运行用的执行镜像（已校验长度与字符；不用容器为空）。
	ExecutorImage string
}

// ProgressRepo 执行中的上报与结束落账。两个方法都在单事务内「锁定运行行 → 调 decide → 落库」；
// decide 不得做任何 I/O，返回错误则整个事务回滚并原样透传。运行不存在返回 ErrNotFound。
type ProgressRepo interface {
	// Report 落库一次上报：追加日志与事件、续运行租约与栈锁租约。
	Report(ctx context.Context, runID string, decide func(cur RunState) (*ReportMutation, error)) error
	// Finish 落库结束并释放栈锁；decide 返回 nil 变更表示空操作（重复的结束请求）。
	Finish(ctx context.Context, runID string, decide func(cur RunState) (*FinishMutation, error)) error
	// Peek 不加锁地读一次运行的现状（派发前复核租约用）。运行不存在返回 ErrNotFound。
	Peek(ctx context.Context, runID string) (RunState, error)
}

// ---------------------------------------------------------------------------
// 状态
// ---------------------------------------------------------------------------

// VersionMeta 一个状态版本的元数据。
type VersionMeta struct {
	ExecutorSerial int64
	SHA256         string
}

// StateContext 一次状态读写要核对的运行与栈的现状（未加锁的快照；写入时在事务里复核）。
type StateContext struct {
	// 运行。
	RunStatus  string
	Kind       string
	RunnerID   string
	LeaseToken string
	BaseSerial int64
	PlanID     string
	// 栈。
	StackID     string
	LockRunID   string
	LockToken   int64
	LockLive    bool // lock_until > 数据库 now()
	StateSerial int64
	Lineage     string
	// Current 栈当前状态版本（serial = StateSerial）的元数据；序号为零或该行读不到时为 nil。
	Current *VersionMeta
}

// StateResource 资源清单里的一行（provision_stack_resource）。
type StateResource struct {
	Address    string
	Type       string
	Provider   string
	ExternalID string
	// DependsOn 依赖的资源（不带下标的地址）；只供栈详情画依赖拓扑。
	DependsOn []string
}

// NewVersion 要写入的一个状态版本。
type NewVersion struct {
	ID string
	// Origin 来源（VersionOrigin*）；空 = 运行写入。
	Origin         string
	ExecutorSerial int64
	Lineage        string
	SHA256         string
	Size           int64
	// Outputs 输出名到 provisioncontract.StateOutput 的 JSON 对象（敏感输出不带值）。
	Outputs []byte
	// Content 压缩加密后的状态文件。
	Content   []byte
	Resources []StateResource
}

// StateCommit 一次状态写入的落库请求。
type StateCommit struct {
	StackID string
	RunID   string
	// Fence 请求带来的围栏令牌；ExpectSerial 核对时看到的栈状态序号（事务里不一致即冲突）。
	Fence        int64
	ExpectSerial int64
	Version      NewVersion
}

// StateRepo 状态后端的读写。
type StateRepo interface {
	// Snapshot 读运行与其栈的现状；运行不存在返回 ErrNotFound。
	Snapshot(ctx context.Context, runID string) (*StateContext, error)
	// Version 读栈的某个状态版本的内容；不存在返回 ErrNotFound。
	Version(ctx context.Context, stackID string, serial int64) (*Blob, error)
	// Commit 在一个事务里锁住栈行，复核栈锁 / 围栏令牌（不符返回 ErrLeaseLost）与状态序号（不符返回
	// ErrStateConflict），追加状态版本（序号加一）、更新栈的序号 / 谱系 / 资源数、整体重写资源清单。
	// 撞上序号唯一索引同样返回 ErrStateConflict。
	Commit(ctx context.Context, c StateCommit) error
}

// PlanRepo 计划的只读访问。
type PlanRepo interface {
	// ChangeSet 计划的变更集（provisioncontract.ChangeSet 的 JSON）；不存在返回 ErrNotFound。
	ChangeSet(ctx context.Context, planID string) ([]byte, error)
}

// PendingRun 上传未采纳状态时要核对的运行现状。
type PendingRun struct {
	StackID    string
	RunnerID   string
	LeaseToken string
	// Open 仍在接收期内（按数据库时钟：开始后 24 小时内，或运行的最迟结束时间后 1 小时内，取较晚者）。
	Open bool
}

// PendingState 一份要入库的未采纳状态。
type PendingState struct {
	ID             string
	StackID        string
	RunID          string
	Reason         string
	Lineage        string
	ExecutorSerial int64
	SHA256         string
	Size           int64
	ResourceCount  int32
	Content        []byte
}

// Adoption 一份已批准采纳的未采纳状态与其栈的现状（两行都已被行锁锁住，栈此刻没有锁也没有在途运行）。
type Adoption struct {
	ID      string
	StackID string
	SHA256  string
	Content []byte
	// StateSerial / Lineage 栈的当前状态序号与谱系；Current 当前状态版本的元数据（序号为零或读不到为 nil）。
	StateSerial int64
	Lineage     string
	Current     *VersionMeta
}

// AdoptDecision 采纳判定的结论：Version 非 nil = 写入为新的状态版本并标为已采纳；否则按 Fail 标为采纳失败，
// Fail 也为空 = 内容与当前版本相同，只标为已采纳。
type AdoptDecision struct {
	Version *NewVersion
	Fail    string
}

// PendingRepo 未采纳状态的入库与采纳。
type PendingRepo interface {
	// PendingRun 读运行的领取信息；不存在返回 ErrNotFound。
	PendingRun(ctx context.Context, runID string) (*PendingRun, error)
	// SavePending 入库一份未采纳状态；同一运行同一内容（run_id, sha256）重复入库是空操作。同一运行已有 limit 份
	// 不同内容时不再收，返回 ErrStateRejected（节点据此把文件留在本机隔离目录）。
	SavePending(ctx context.Context, p PendingState, limit int) error
	// 出错时仍返回已选中的那一份的 id（没选到为空），调用方据此在本轮跳过它，不让一份必然失败的堵住队列。
	// AdoptNext 在一个事务里取一份已批准采纳、且所属栈此刻没有锁也没有在途运行的未采纳状态（SKIP LOCKED），
	// 锁栈行复核后调 decide 并落库（复核发现栈又被占用时不调 decide，这一份留待下轮）。没有可处理的返回
	// found = false；decide 不得做 I/O，返回错误则事务回滚并原样透传。
	AdoptNext(ctx context.Context, skip []string, decide func(a Adoption) (AdoptDecision, error)) (id string, found bool, err error)
}

// ---------------------------------------------------------------------------
// 后台清理
// ---------------------------------------------------------------------------

// SweepRepo 租约清扫。
type SweepRepo interface {
	// ExpireLeases 把租约已到期的执行中的运行置为结果未知（至多 limit 条）并释放它们的栈锁；会写状态的运行
	// 同时把栈的围栏期推到 max(运行的最迟结束时间, now())。返回条数。绝不放回队列。
	ExpireLeases(ctx context.Context, reason string, limit int) (int, error)
}

// PurgeRepo 保留期清理（语句自身幂等，多实例并发安全）。
type PurgeRepo interface {
	// PurgeLogs 删除结束超过 retention 的运行的日志块（至多 limit 块），返回块数。
	PurgeLogs(ctx context.Context, retention time.Duration, limit int) (int, error)
	// PurgeEvents 删除结束超过 retention 的运行的进度事件（至多 limit 条），返回条数。
	PurgeEvents(ctx context.Context, retention time.Duration, limit int) (int, error)
	// PurgePlanFiles 删除计划已结束超过 age 的计划文件（至多 limit 份），返回份数。
	PurgePlanFiles(ctx context.Context, age time.Duration, limit int) (int, error)
}

// Cipher 凭据与状态的加解密（data.Cipher 实现，底层 kit/secretbox）。错误信息不含任何明文。
type Cipher interface {
	Seal(plaintext string) ([]byte, error)
	Open(ciphertext []byte) (string, error)
}

// Observer 引擎指标钩子（server.Metrics 实现）。
type Observer interface {
	// ObserveCall 一次执行节点协议调用：op 取 Op* 常量，result 取 Result* 常量。
	ObserveCall(ctx context.Context, op, result string)
	// AddRuns 运行的状态事件计数：event 取 Event* 常量。
	AddRuns(ctx context.Context, event string, n int)
}

// 协议调用名（Observer.ObserveCall 的 op）。
const (
	OpHeartbeat    = "heartbeat"
	OpClaim        = "claim"
	OpReport       = "report"
	OpFinish       = "finish"
	OpStateRead    = "state_read"
	OpStateWrite   = "state_write"
	OpPendingState = "pending_state"
)

// 协议调用结果（Observer.ObserveCall 的 result）。
const (
	ResultOK           = "ok"
	ResultEmpty        = "empty"        // 领取：没有可执行的任务；读状态：栈从未写过状态
	ResultUnauthorized = "unauthorized" // 令牌无效
	ResultDisabled     = "disabled"     // 节点已停用
	ResultLeaseLost    = "lease_lost"   // 租约已失效
	ResultInvalid      = "invalid"      // 请求不合法
	ResultRejected     = "rejected"     // 状态内容不被接受
	ResultConflict     = "conflict"     // 状态写入冲突（可重试）
	ResultError        = "error"        // 引擎自身故障（数据库、状态读不到等）
)

// 运行事件（Observer.AddRuns 的 event）。
const (
	EventDispatched     = "dispatched"      // 已派发给节点
	EventDispatchFailed = "dispatch_failed" // 无法派发（状态已变、引用已变、计划或材料缺失），置为失败
	EventSucceeded      = "finished_succeeded"
	EventFailed         = "finished_failed"
	EventLeaseExpired   = "lease_expired"  // 租约到期，置为结果未知
	EventLogTruncated   = "log_truncated"  // 日志超出上限，开始丢弃
	EventStateWritten   = "state_written"  // 采纳了一份状态
	EventStateRejected  = "state_rejected" // 拒绝了一份状态
	EventPendingSaved   = "pending_saved"  // 入库了一份未采纳状态
	EventPendingAdopted = "pending_adopted"
	EventPendingFailed  = "pending_failed"
	EventRestoreDone    = "restore_done"   // 一份状态版本恢复申请已恢复
	EventRestoreFailed  = "restore_failed" // 一份状态版本恢复申请恢复失败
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
	case errors.Is(err, ErrInvalidRequest):
		return ResultInvalid
	case errors.Is(err, ErrStateRejected):
		return ResultRejected
	case errors.Is(err, ErrStateConflict):
		return ResultConflict
	}
	return ResultError
}
