package biz

import (
	"context"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 仓储接口约定：
//   - 只读方法只收 ctx：ctx 里带着事务句柄（txrun.NewContext）时在该事务里读，否则走连接池；
//   - 写方法显式收 tx：事务边界归用例层（txrun.Manager.WithinTx）；
//   - 不存在返回 ErrNotFound；时间一律数据库 now()。
//
// 接口按聚合划分，方法数超过三个（AGENTS.md §4.3）：与 core 其它域的仓储同一口径，每个聚合一个实现。

// Sealer 加密（data 层以 kit/secretbox 实现）。只有 Seal：core 不解密云凭据与敏感变量。
type Sealer interface {
	// Seal 加密明文；主密钥未配置返回 ErrSecretUnavailable。
	Seal(plaintext string) ([]byte, error)
}

// AccountRepo 云账号仓储。
type AccountRepo interface {
	List(ctx context.Context, keyword string, page, pageSize int64) ([]*Account, int64, error)
	Get(ctx context.Context, id string) (*Account, error)
	// Create 名称重复返回 ErrNameExists。
	Create(ctx context.Context, tx txrun.Tx, a *Account, sec AccountSecrets, actor string) error
	// Update 行锁并校验版本（ErrVersionConflict）；sec 里为 nil 的密文保留原值。要关掉操作审计而仍有严格档的栈
	// 在用时返回 InUse。
	Update(ctx context.Context, tx txrun.Tx, a *Account, sec AccountSecrets, expectVersion int32, actor string) error
	// Delete 行锁后确认没有未删除的栈在用（否则 InUse），再软删。
	Delete(ctx context.Context, tx txrun.Tx, id, actor string) error
	// AuditEnabledShared 对云账号行加共享锁并读出它是否接入了操作审计日志：把栈设为严格档之前用，
	// 与「关掉审计」（Update 的排它锁）互斥。
	AuditEnabledShared(ctx context.Context, tx txrun.Tx, id string) (bool, error)
}

// TemplateFilter 模板列表的筛选。
type TemplateFilter struct {
	Keyword, Layer, Category string
	// BuiltinOnly 只列内置的；EnabledOnly 只列启用的（服务目录与申请表单只给人看能用的）。
	BuiltinOnly, EnabledOnly bool
	Page, PageSize           int64
}

// TemplateRepo 模板仓储。
type TemplateRepo interface {
	List(ctx context.Context, f TemplateFilter) ([]*Template, int64, error)
	Get(ctx context.Context, id string) (*Template, error)
	Create(ctx context.Context, tx txrun.Tx, t *Template, actor string) error
	Update(ctx context.Context, tx txrun.Tx, t *Template, expectVersion int32, actor string) error
	// Delete 行锁后确认没有未删除的栈在用（否则 InUse），再软删。
	Delete(ctx context.Context, tx txrun.Tx, id, actor string) error
}

// TemplateVersionRepo 模板版本仓储（文件与定义只增不改不删；校验结果与估价规则除外）。
type TemplateVersionRepo interface {
	// Create 对模板行加共享锁（与删除互斥）；标签重复返回 ErrNameExists，模板不存在返回 ErrNotFound。
	Create(ctx context.Context, tx txrun.Tx, v *TemplateVersion, actor string) error
	// List 不含文件内容，新的在前。
	List(ctx context.Context, templateID string, page, pageSize int64) ([]*TemplateVersion, int64, error)
	Get(ctx context.Context, id string) (*TemplateVersion, error)
	// StartValidation 把版本标为校验中并记下运行；已有校验在进行返回 false（不重复校验）。
	StartValidation(ctx context.Context, tx txrun.Tx, versionID, runID string) (bool, error)
	// FinishValidation 记下校验结果：仅当版本记的校验运行正是这一条（后发起的校验不被先结束的覆盖）。
	FinishValidation(ctx context.Context, tx txrun.Tx, versionID, runID, status string, report []pc.Diagnostic) error
	// SavePricing 覆盖估价规则（模板维护者随时可以改价，不必登记新版本）；调用方已持有模板行锁。
	SavePricing(ctx context.Context, tx txrun.Tx, versionID string, p *pc.Pricing) error
}

// StackRepo 栈仓储。
type StackRepo interface {
	List(ctx context.Context, f StackFilter) ([]*Stack, int64, error)
	Get(ctx context.Context, id string) (*Stack, error)
	// Lock 对未删除的栈行加排它锁并读出（FenceWait 按数据库时钟算出）。栈的全部状态机写入都先经它串行化。
	Lock(ctx context.Context, tx txrun.Tx, id string) (*Stack, error)
	// LockNoWait 同 Lock，但栈行此刻被别的事务锁着时不等待：返回 StackLocked 构造的错误（IsStackLocked 可辨认）。
	// 已持有一个栈行锁、还要锁第二个栈时用它（拆分 / 合并的推进）：不按标识顺序加锁也不会互相等待成环。
	// 拿不到锁时这个事务已不可用，调用方必须整体回滚、稍后重试。
	LockNoWait(ctx context.Context, tx txrun.Tx, id string) (*Stack, error)
	// Create 对模板行、云账号行加共享锁（与它们的删除互斥）后插入；名称重复返回 ErrNameExists。
	Create(ctx context.Context, tx txrun.Tx, s *Stack, actor string) error
	// UpdateMeta 写说明、负责人、环境、档位、禁止销毁开关与 protect_off_user；调用方已 Lock 并校验版本。
	// 归属项目（ProjectID）一并写入：空 = 没有归属项目。
	UpdateMeta(ctx context.Context, tx txrun.Tx, s *Stack, actor string) error
	// Delete 软删并删除它自己的跨栈引用；调用方已 Lock 并判定可删。
	Delete(ctx context.Context, tx txrun.Tx, id, actor string) error
	// Patch 状态机写入（version + 1）。
	Patch(ctx context.Context, tx txrun.Tx, id string, p StackPatch) error
	// ClaimRun 条件更新占用「在途运行」位：仅当栈未删除、未销毁且当前没有在途运行。返回是否占到。
	ClaimRun(ctx context.Context, tx txrun.Tx, id, runID string) (bool, error)
	// ForceNeedsCheck 声明恢复：全部未删除、有状态、未销毁的栈置为「需要核对」并让出「当前计划」位。
	// 返回状态因此发生变化的栈（用于逐个留痕）。
	ForceNeedsCheck(ctx context.Context, tx txrun.Tx) ([]StackChange, error)
	// Names 这些未删除的栈的名称；不存在或已删除的不在结果里。
	Names(ctx context.Context, ids []string) (map[string]string, error)
	// Layers 这些未删除的栈所用模板的分层（Layer*）：跨栈引用按分层限制方向时用。
	Layers(ctx context.Context, stackIDs []string) (map[string]string, error)
	// CountInProject 归属在某个交付项目下、未删除的栈的个数（删除交付项目前的占用检查）。
	CountInProject(ctx context.Context, projectID string) (int64, error)
	// NeedsCheck 恢复后要做只读核对的栈：未删除、未销毁，且「恢复后尚未核对」或状态为「需要核对」；
	// 只列 v 圈定的项目里（及没有归属项目）的、此刻没有在途运行的，至多 limit 个（按名称）。
	// 供恢复后的一致性检查逐个提交核对。
	NeedsCheck(ctx context.Context, v Visibility, limit int) ([]string, error)
	// ClaimCheckDue 领取一个该做只读核对的栈并对栈行加排它锁（跳过被锁的）：有事件请求了核对，或距上次核对 /
	// 上次尝试已超过 interval（interval ≤ 0 = 不做定时核对，只认事件请求）。只取已同步 / 部分完成 / 漂移待处理、
	// 此刻没有在途运行的栈；系统发起、仍在排队的运行达到 maxQueued 个时一个也不领（不把执行节点的队列灌满）。
	// 没有返回 nil。
	ClaimCheckDue(ctx context.Context, tx txrun.Tx, interval time.Duration, maxQueued int, exclude []string) (*Stack, error)
	// TouchCheck 记下一次核对尝试；submitted 为真（核对已提交）时清掉事件请求，否则请求留着稍后再试。
	// 不动 version：这是后台簿记，不该让正在编辑栈的人撞上版本冲突。
	TouchCheck(ctx context.Context, tx txrun.Tx, id string, submitted bool) error
	// OwnerOf 云上标识为 externalID 的资源在哪个未删除的栈的状态里、地址是什么；没有返回空串。sourceID 非空时，
	// 只认栈所用云账号当前登记资源的那个采集源（关联了云采集源就是它，否则是兜底采集源），别的采集源不算。
	OwnerOf(ctx context.Context, externalID, sourceID string) (stackID, address string, err error)
	// RequestCheck 请求对栈做一次只读核对（已有请求时保留较早的时间）。不动 version。
	RequestCheck(ctx context.Context, tx txrun.Tx, id, cause string) error
	// AddressInstances 栈状态里某个地址上的实例地址（升序）：给出实例地址时是它自己（在状态里才返回），
	// 给出配置地址时是它的全部实例。登记状态操作前核对「在不在状态里」用。
	AddressInstances(ctx context.Context, stackID, address string) ([]string, error)
	// AccountRegions 某个云账号下未删除的栈所在的不同地域（升序），至多 limit 个。实时候选项在没给地域时用它
	// 推断：恰好一个才用。
	AccountRegions(ctx context.Context, accountID string, limit int) ([]string, error)
}

// RevisionRepo 修订仓储（只增不改）。
type RevisionRepo interface {
	// Create 插入修订：seq 取栈内最大值加一（调用方已 Lock 栈）。sealed 为敏感变量的密文；carryFrom 非空时
	// 密文与名字原样取自那个修订（沿用），此时 sealed 须为 nil。回填 Seq。
	Create(ctx context.Context, tx txrun.Tx, r *Revision, sealed []byte, carryFrom, actor string) error
	Get(ctx context.Context, id string) (*Revision, error)
	// Latest 栈的最新修订。
	Latest(ctx context.Context, stackID string) (*Revision, error)
	List(ctx context.Context, stackID string, page, pageSize int64) ([]*Revision, int64, error)
}

// ReferenceRepo 跨栈引用仓储。
type ReferenceRepo interface {
	List(ctx context.Context, stackID string) ([]Reference, error)
	// LockGraph 事务级建议锁：改引用图之前先拿，成环检查与写入对其它实例互斥。
	LockGraph(ctx context.Context, tx txrun.Tx) error
	// Replace 整组替换栈的引用。
	Replace(ctx context.Context, tx txrun.Tx, stackID string, refs []Reference, actor string) error
	// Edges 这些栈各自引用的下层栈（未删除的栈之间）。
	Edges(ctx context.Context, stackIDs []string) (map[string][]string, error)
	// Dependents 引用了这个栈的未删除的栈的个数；includeDestroyed 为假时不算已销毁的栈。
	Dependents(ctx context.Context, stackID string, includeDestroyed bool) (int, error)
	// ReferencedBy 引用了 stackID 的输出、未删除且未销毁的上层栈（带栈名）；outputs 非空时只看这几个输出。
	ReferencedBy(ctx context.Context, stackID string, outputs []string) ([]ReferenceTo, error)
}

// StateRepo 状态版本、输出与资源清单（引擎写入；core 只读元数据，落账时清理中间快照）。
type StateRepo interface {
	// Outputs 栈当前状态（serial = 栈的 state_serial）的输出；栈没有状态时 serial 为 0。
	Outputs(ctx context.Context, stackID string) (serial int64, outputs map[string]pc.StateOutput, err error)
	ListVersions(ctx context.Context, stackID string, page, pageSize int64) ([]*StateVersion, int64, error)
	// Version 栈的某个状态版本的元数据；不存在返回 ErrNotFound。
	Version(ctx context.Context, stackID string, serial int64) (*StateVersion, error)
	ListResources(ctx context.Context, stackID, keyword string, page, pageSize int64) ([]*StackResource, int64, error)
	// ExternalIDs 这些地址在栈当前资源清单里的云上标识；不存在的地址不在结果中。
	ExternalIDs(ctx context.Context, stackID string, addresses []string) (map[string]string, error)
	// FinalizeRun 落账后整理一次运行写入的状态版本：序号最大的标为 final，其余删除；序号等于栈当前
	// state_serial 的那一行绝不删除。run_id 为 NULL 的行不动。
	FinalizeRun(ctx context.Context, tx txrun.Tx, stackID, runID string, stackSerial int64) error
}

// RunRepo 运行仓储。core 只建单、撤销排队中的、请求紧急停止、落账；其余状态由引擎推进。
type RunRepo interface {
	List(ctx context.Context, f RunFilter) ([]*Run, int64, error)
	// Get 含变更集与差异。
	Get(ctx context.Context, id string) (*Run, error)
	// Insert 以 queued 建单。
	Insert(ctx context.Context, tx txrun.Tx, r *Run) error
	// Cancel 条件更新：只有排队中的置为 canceled（同时写 finish_time）。返回是否生效。
	Cancel(ctx context.Context, tx txrun.Tx, id string) (bool, error)
	// CancelQueued 声明恢复：撤销全部排队中的运行。
	CancelQueued(ctx context.Context, tx txrun.Tx) (int64, error)
	// RequestStop 条件更新：只有执行中的写 stop_requested。返回是否生效。
	RequestStop(ctx context.Context, tx txrun.Tx, id, user string) (bool, error)
	// ClaimUnsettled 领取一个已结束、未落账的运行并对其栈行加排它锁（被别的事务锁着的栈跳过）；没有返回 nil。
	ClaimUnsettled(ctx context.Context, tx txrun.Tx, exclude []string) (*Run, error)
	// MarkSettled 条件更新 settle_time（仅当尚未落账）。
	MarkSettled(ctx context.Context, tx txrun.Tx, id string) (bool, error)
}

// RunLogRepo 运行日志与进度事件（引擎写入，只读）。
type RunLogRepo interface {
	Logs(ctx context.Context, runID string, afterSeq int64, limit int) ([]RunLog, error)
	Events(ctx context.Context, runID string, afterSeq int64, limit int) ([]RunEvent, error)
}

// PlanRepo 计划仓储。
type PlanRepo interface {
	List(ctx context.Context, f PlanFilter) ([]*Plan, int64, error)
	// Get 含变更集（不含审批意见）。
	Get(ctx context.Context, id string) (*Plan, error)
	// Insert expire_time = now() + p.TTL。同一个计划类运行只能有一个计划（唯一键冲突返回 ErrPlanState）。
	Insert(ctx context.Context, tx txrun.Tx, p *Plan) error
	// Transition 条件更新：仅当当前状态在 from 里才迁移（version + 1）。返回是否生效。
	Transition(ctx context.Context, tx txrun.Tx, id string, from []string, p PlanPatch) (bool, error)
	// ClaimReady 领取一个可派发的已批准计划并对其栈行加排它锁（跳过被锁的栈）：冷静期已过、未过期、栈没有在途
	// 运行且不在围栏等待期、全局与云账号都未暂停。没有返回 nil。
	ClaimReady(ctx context.Context, tx txrun.Tx, exclude []string) (*Plan, error)
	// ClaimExpired 领取一个已过有效期的待审批 / 已批准计划并对其栈行加排它锁；没有返回 nil。
	ClaimExpired(ctx context.Context, tx txrun.Tx, exclude []string) (*Plan, error)
	// VoidOpen 声明恢复：全部待审批 / 已批准的计划作废。
	VoidOpen(ctx context.Context, tx txrun.Tx, reason string) (int64, error)
}

// ApprovalRepo 审批意见仓储（只增）。
type ApprovalRepo interface {
	// Insert 一人对一个对象只能表态一次：重复返回 ErrAlreadyVoted。
	Insert(ctx context.Context, tx txrun.Tx, kind, targetID string, a Approval) error
	List(ctx context.Context, kind, targetID string) ([]Approval, error)
}

// PermitRepo 销毁许可仓储。
type PermitRepo interface {
	List(ctx context.Context, f PermitFilter) ([]*Permit, int64, error)
	Get(ctx context.Context, id string) (*Permit, error)
	// Insert expire_time = now() + p.TTL。
	Insert(ctx context.Context, tx txrun.Tx, p *Permit) error
	// Transition 条件更新：仅当当前状态在 from 里；usedPlanID 非空时一并写入。返回是否生效。
	Transition(ctx context.Context, tx txrun.Tx, id string, from []string, status, usedPlanID string) (bool, error)
	// Candidate 栈上最新的一张已批准、未过期、纪元一致的许可；没有返回 nil。
	Candidate(ctx context.Context, stackID string, epoch int32) (*Permit, error)
	// ClaimExpired 领取一张已过截止时间的待审批 / 已批准许可并对其栈行加排它锁；没有返回 nil。
	ClaimExpired(ctx context.Context, tx txrun.Tx, exclude []string) (*Permit, error)
	// RevokeOpen 声明恢复：全部待审批 / 已批准的许可撤销。
	RevokeOpen(ctx context.Context, tx txrun.Tx) (int64, error)
}

// ControlRepo 全局控制仓储。
type ControlRepo interface {
	Get(ctx context.Context) (*Control, error)
	// Share 对控制行加共享锁并读出：状态机事务的第一步，与声明恢复（排它锁）互斥，保证一个事务里看到的纪元不变。
	Share(ctx context.Context, tx txrun.Tx) (*Control, error)
	// Lock 对控制行加排它锁并读出。
	Lock(ctx context.Context, tx txrun.Tx) (*Control, error)
	SetPause(ctx context.Context, tx txrun.Tx, paused bool, reason, user string) error
	// BumpEpoch 恢复纪元加一并记下操作人。
	BumpEpoch(ctx context.Context, tx txrun.Tx, user string) error
}

// PendingStateRepo 未采纳状态仓储（引擎入库；core 只改审核列）。
type PendingStateRepo interface {
	List(ctx context.Context, f PendingStateFilter) ([]*PendingState, int64, error)
	Get(ctx context.Context, id string) (*PendingState, error)
	// Review 条件更新：仅当仍是待审核。返回是否生效。
	Review(ctx context.Context, tx txrun.Tx, id, status, user, note string) (bool, error)
	// HasOpen 栈上是否有待审核的未采纳状态（调用方已持有栈行锁）。
	HasOpen(ctx context.Context, tx txrun.Tx, stackID string) (bool, error)
}

// RunnerRepo 执行节点仓储（心跳列归引擎，不在此写）。
type RunnerRepo interface {
	List(ctx context.Context, keyword string, page, pageSize int64) ([]*Runner, int64, error)
	Get(ctx context.Context, id string) (*Runner, error)
	Create(ctx context.Context, tx txrun.Tx, r *Runner, tokenHash []byte, actor string) error
	Update(ctx context.Context, tx txrun.Tx, r *Runner, expectVersion int32, actor string) error
	// Delete 软删并以空字节覆盖令牌摘要。
	Delete(ctx context.Context, tx txrun.Tx, id, actor string) error
	SetToken(ctx context.Context, tx txrun.Tx, id string, tokenHash []byte, actor string) error
	// Summary 启用且未删除的节点数，其中在在线窗口内有心跳的个数。
	Summary(ctx context.Context) (RunnerSummary, error)
}
