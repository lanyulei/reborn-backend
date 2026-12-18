package biz

import (
	"encoding/json"
	"time"

	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
)

// Account 云账号（不含凭据：密文只写不读）。
type Account struct {
	ID, Name, Provider, Description string
	// WriteFenceable 写凭据可围栏 = 配置了临时凭据签发（WriteSTS 非 nil）；由配置推导，不单独填写。
	WriteFenceable, AllowProduction bool
	// WriteSTS 临时凭据签发配置；nil = 不签发（执行类运行直接拿到长期密钥）。
	WriteSTS               *pc.WriteSTS
	MaxConcurrency         int32
	Paused                 bool
	PauseReason            string
	Version                int32
	CreateTime, UpdateTime time.Time
	// AuditEnabled 是否拉取这个云账号的操作审计日志；AuditIdentities 登记的自动化身份（它们对受管资源的写操作
	// 只触发一次只读核对，不直接算带外变更）。
	AuditEnabled    bool
	AuditIdentities []pc.AuditIdentity
	// CmdbSourceID 对应的资源管理云采集源：执行完成后触发它同步一次。空 = 不触发。
	CmdbSourceID string
	// ManagedSourceID 没有关联云采集源时，资源编排为它建的推送型采集源（登记兜底）；还没建为空。
	ManagedSourceID string
}

// AccountInput 新建 / 编辑云账号的输入。ReadEnv / WriteEnv 为环境变量名到取值；空 = 编辑时保留原值。
type AccountInput struct {
	Name, Provider, Description string
	ReadEnv, WriteEnv           map[string]string
	AllowProduction             bool
	// WriteSTS 临时凭据签发配置；nil = 不签发。
	WriteSTS       *pc.WriteSTS
	MaxConcurrency int32
	Paused         bool
	PauseReason    string
	// 操作审计与资源管理的关联（见 Account）。
	AuditEnabled    bool
	AuditIdentities []pc.AuditIdentity
	CmdbSourceID    string
}

// AccountSecrets 两份凭据的密文；nil = 保留原值（仅编辑）。
type AccountSecrets struct {
	ReadEnv, WriteEnv []byte
}

// Template 资源模板。三期起同时是服务目录里的一项。
type Template struct {
	ID, Name, Layer, Description string
	// Category 服务目录里的分类（目录编码，空 = 未分类）；Builtin 平台内置（迁移预置：不能改名与删除，可以停用）；
	// ApplyRoles 可申请它的角色 ID（空 = 不限）。
	Category   string
	Builtin    bool
	ApplyRoles []string
	Enabled    bool
	Version    int32
	// LatestVersionID 最新的模板版本；LatestLabel 它的标签；VersionCount 版本数。仅列表与详情返回。
	LatestVersionID, LatestLabel string
	VersionCount                 int32
	CreateTime, UpdateTime       time.Time
}

// TemplateInput 新建 / 编辑模板的输入。
type TemplateInput struct {
	Name, Layer, Category, Description string
	ApplyRoles                         []string
	Enabled                            bool
}

// 模板校验的结果（TemplateVersion.ValidateStatus）。
const (
	ValidateNone    = "none"    // 未校验（升级前登记的版本，或还没轮到）
	ValidatePending = "pending" // 校验中
	ValidatePassed  = "passed"  // 通过（可能带警告）
	ValidateFailed  = "failed"  // 不通过
)

// TemplateVersion 模板版本（不可变）。列表里 Files 为 nil。
type TemplateVersion struct {
	ID, TemplateID, Label, Note string
	Files                       map[string]string
	FilesSHA256                 string
	Variables                   []pc.Variable
	Providers, ProtectedTypes   []string
	// RunTimeoutS 这一版模板的运行最长时限（秒）；0 = 沿用 Config.RunTimeout。
	RunTimeoutS int32
	// Pricing 估价规则；nil = 不估价。
	Pricing *pc.Pricing
	// 执行器校验的结果：状态、最近一次校验运行、读到的诊断（错误在前）、结束时间。
	ValidateStatus string
	ValidateRunID  string
	ValidateReport []pc.Diagnostic
	ValidateTime   *time.Time
	CreateTime     time.Time
	CreateUser     string
}

// TemplateVersionInput 登记模板版本的输入。
type TemplateVersionInput struct {
	Label, Note               string
	Files                     map[string]string
	Variables                 []pc.Variable
	Providers, ProtectedTypes []string
	// RunTimeoutS 运行最长时限（秒）；0 = 沿用平台配置，否则 60 到 86400。
	RunTimeoutS int32
	// Pricing 估价规则；nil = 不估价。
	Pricing *pc.Pricing
}

// Stack 资源栈。
type Stack struct {
	ID, Name, Description     string
	TemplateID, AccountID     string
	TemplateName, AccountName string
	Region, Env               string
	Production                bool
	Tier, OwnerUser           string
	DestroyProtect            bool
	ProtectOffUser            string
	Status                    string
	CurrentRevisionID         string
	ActiveRunID, ActivePlanID string
	StateSerial               int64
	ResourceCount             int32
	FenceUntil                *time.Time
	// FenceWait 距围栏等待期结束还有多久（数据库时钟算出；≤0 = 不在等待期）。
	FenceWait       time.Duration
	UnknownRunID    string
	LastCheckTime   *time.Time
	RecoveryEpoch   int32
	Version         int32
	CreateTime      time.Time
	UpdateTime      time.Time
	RecoveryPending bool
	// ProjectID 归属的交付项目；空 = 没有归属项目（有菜单权限即可见、可改）。ProjectName 是它的名称（回显用）。
	ProjectID, ProjectName string
	// CheckRequestTime 事件请求核对的时间（nil = 没有请求）；CheckRequestCause 起因（cmdb / audit / drift_closed）。
	CheckRequestTime  *time.Time
	CheckRequestCause string
	// DetachedTime 迁出平台的时间：非空 = 栈内资源已全部移出状态、仍留在云上由平台之外接管（状态为已销毁）。
	DetachedTime *time.Time
	// TransferID 正在进行的拆分 / 合并；非空期间不接受迁移之外的操作。TicketID 由工单创建的栈：工单 ID。
	TransferID, TicketID string
	// HasStateOps 栈上有未了结的状态操作（待处理 / 已进计划 / 失败）：页签上给出入口。
	HasStateOps bool
}

// StackChange 一次批量写入里状态发生变化的栈。
type StackChange struct {
	ID, Name, From string
}

// StackFilter 栈列表的筛选条件。
type StackFilter struct {
	Keyword, AccountID, TemplateID, Status string
	// ProjectID 只列归属在这个交付项目下的栈；NoProject 只列没有归属项目的栈（二者互斥）。
	ProjectID string
	NoProject bool
	// Visibility 数据范围（Scope.visibility；零值 = 不限）。
	Visibility
	Page, PageSize int64
}

// StackCreate 新建栈的输入。
type StackCreate struct {
	Name, Description                        string
	TemplateID, TemplateVersionID, AccountID string
	Region, Env                              string
	Production                               bool
	Tier, OwnerUser                          string
	DestroyProtect                           bool
	// ProjectID 归属的交付项目；空 = 没有归属项目。
	ProjectID          string
	Variables, Secrets map[string]json.RawMessage
	References         []Reference
	Note               string
}

// StackUpdate 编辑栈的输入（其余属性建栈后不可修改）。ProjectID 为 nil = 不改归属；指向空串 = 改为没有归属项目。
type StackUpdate struct {
	Description, OwnerUser, Env, Tier string
	DestroyProtect                    bool
	ProjectID                         *string
}

// StackPatch 状态机对栈的一次写入；nil / false 的项不动。
type StackPatch struct {
	Status *string
	// ActiveRun / ActivePlan / UnknownRun / CurrentRevision：指向空串 = 置 NULL。
	ActiveRun, ActivePlan, UnknownRun, CurrentRevision *string
	// CheckedNow 把 last_check_time 置为数据库当前时间。
	CheckedNow    bool
	RecoveryEpoch *int32
	// Tier 改档位（严格档的栈上出现人工写操作时自动降为标准档）。
	Tier *string
	// ClearCheckRequest 清掉「请求核对」的标记（核对已提交）。
	ClearCheckRequest bool
	// DetachedNow 记下迁出平台的时间（栈内资源已全部移出状态）。
	DetachedNow bool
	// TransferID 指向空串 = 清掉；非空 = 标记它正在参与这个迁移。
	TransferID *string
}

// applyTo 把补丁同步到内存里的栈（与 data 层 Patch 写的列逐项对应）。按数据库时钟写的两项（last_check_time、
// detached_time）这里拿不到取值，不同步：同一事务里没有判定依赖它们。
func (p StackPatch) applyTo(s *Stack) {
	if p.Status != nil {
		s.Status = *p.Status
	}
	for _, f := range []struct {
		dst *string
		v   *string
	}{
		{&s.ActiveRunID, p.ActiveRun},
		{&s.ActivePlanID, p.ActivePlan},
		{&s.UnknownRunID, p.UnknownRun},
		{&s.CurrentRevisionID, p.CurrentRevision},
		{&s.TransferID, p.TransferID},
	} {
		if f.v != nil {
			*f.dst = *f.v
		}
	}
	if p.RecoveryEpoch != nil {
		// 唯一的写入方是落账里「核对通过后对齐到当前纪元」：对齐之后不再是「恢复后尚未核对」。
		s.RecoveryEpoch, s.RecoveryPending = *p.RecoveryEpoch, false
	}
	if p.Tier != nil {
		s.Tier = *p.Tier
	}
	if p.ClearCheckRequest {
		s.CheckRequestTime, s.CheckRequestCause = nil, ""
	}
}

func (p StackPatch) empty() bool {
	return p.Status == nil && p.ActiveRun == nil && p.ActivePlan == nil && p.UnknownRun == nil && p.CurrentRevision == nil &&
		!p.CheckedNow && p.RecoveryEpoch == nil && p.Tier == nil && !p.ClearCheckRequest && !p.DetachedNow && p.TransferID == nil
}

// Revision 修订：一次输入的不可变快照。敏感变量只有名字。
type Revision struct {
	ID, StackID       string
	Seq               int32
	TemplateVersionID string
	Variables         map[string]json.RawMessage
	SecretNames       []string
	Refs              []pc.ReferenceSnapshot
	Upgrade           bool
	Note              string
	CreateTime        time.Time
	CreateUser        string
}

// RevisionInput 保存修订的输入。TemplateVersionID 为空 = 沿用上一个修订的版本；Secrets 为空 = 全部沿用。
type RevisionInput struct {
	TemplateVersionID  string
	Variables, Secrets map[string]json.RawMessage
	Note               string
}

// Reference 一条跨栈引用。
type Reference struct {
	Variable, SourceStackID, Output string
}

// ReferenceTo 引用了某个栈输出的上层栈：栈详情的引用关系（谁用了我）与计划页的「受影响的上层栈」共用。
type ReferenceTo struct {
	StackID, StackName, Variable, Output string
	// ProjectID 上层栈归属的交付项目（空 = 没有归属项目）：数据范围判定用，不出接口。
	ProjectID string
}

// StackResource 栈当前状态里的一个资源。
type StackResource struct {
	Address, Type, Provider, ExternalID string
	UpdateTime                          time.Time
	// DependsOn 状态里记下的依赖（不带下标的资源地址）；只供画依赖拓扑。
	DependsOn []string
	// CIID 资源管理里对应的登记（按云上标识对上的）；没有登记或没接资源管理为空。
	CIID string
}

// StateVersion 状态版本的元数据（内容列 core 无权读取）。
type StateVersion struct {
	ID                     string
	Serial, ExecutorSerial int64
	Lineage, SHA256        string
	Size, ResourceCount    int32
	RunID                  string
	Final                  bool
	CreateTime             time.Time
}

// Run 一次运行。列表里 ChangeSet / Drift 为 nil。
type Run struct {
	ID, StackID, StackName, AccountID, RevisionID, PlanID string
	Kind                                                  string
	Destroy                                               bool
	Status, Outcome                                       string
	Applied                                               bool
	Error                                                 string
	Result                                                *pc.RunResult
	ChangeSet, Drift                                      *pc.ChangeSet
	ChangeSetDigest                                       string
	BaseSerial                                            int64
	RecoveryEpoch                                         int32
	TimeoutS                                              int32
	Creator                                               string
	StopRequested                                         bool
	StopUser, RunnerID                                    string
	// ExecutorImage 执行这次运行用的执行镜像（按摘要固定；不用容器为空）。
	ExecutorImage string
	// ErrorCategory 整体失败原因的归类（pc.ErrCat*）；归不进去为空。
	ErrorCategory                     string
	LogSeq, EventSeq                  int64
	LogTruncated                      bool
	CreateTime                        time.Time
	StartTime, FinishTime, SettleTime *time.Time
	// ProjectID 所属栈归属的交付项目（空 = 没有归属项目）：数据范围判定用。
	ProjectID string
	// Revert 计划类：回滚带外变更。Trigger 触发来源（pc.Trigger*）；建单时为空 = 人提交。
	Revert  bool
	Trigger string
	// TemplateVersionID 模板校验运行所校验的模板版本（此时 StackID 为空）；TicketID 由工单引出的运行；
	// Contract 这条运行需要的最低节点契约版本（建单时按类型与是否带状态操作写入）。
	TemplateVersionID, TicketID string
	Contract                    int32
}

// Diagnostics 模板校验运行读到的诊断（没有结果摘要时为空）。
func (r *Run) Diagnostics() []pc.Diagnostic {
	if r.Result == nil {
		return nil
	}
	return r.Result.Diagnostics
}

// ResourceCount 这次运行涉及的资源数（变更集里的条数；没有变更集为 0）。
func (r *Run) ResourceCount() int {
	if r.ChangeSet == nil {
		return 0
	}
	return len(r.ChangeSet.Resources)
}

// RunFilter 运行列表的筛选条件。
type RunFilter struct {
	StackID, Kind, Status string
	// Visibility 数据范围（Scope.visibility；零值 = 不限）。
	Visibility
	Page, PageSize int64
}

// RunLog 一块运行日志；RunEvent 一条资源级进度事件。
type RunLog struct {
	Seq     int64
	Content string
}

// RunEvent 资源级的进度事件。
type RunEvent struct {
	Seq                             int64
	Address, Action, Phase, Message string
	ElapsedMillis                   int64
	CreateTime                      time.Time
}

// Plan 计划。列表里 ChangeSet 为 nil。
type Plan struct {
	ID, StackID, StackName, RevisionID, RunID string
	Status                                    string
	Destroy                                   bool
	BaseSerial                                int64
	ChangeSet                                 *pc.ChangeSet
	ChangeSetDigest                           string
	Counts                                    pc.Counts
	Guard                                     []pc.GuardFinding
	Elevated                                  bool
	PermitID                                  string
	ExpireTime                                time.Time
	// Expired 是否已过有效期（数据库时钟判定）。
	Expired       bool
	ExecuteAfter  *time.Time
	ApplyRunID    string
	VoidReason    string
	RecoveryEpoch int32
	Creator       string
	Version       int32
	CreateTime    time.Time
	UpdateTime    time.Time
	Approvals     []Approval
	TTL           time.Duration // 仅建单时用：expire_time = now() + TTL
	// ProjectID 所属栈归属的交付项目（空 = 没有归属项目）：数据范围判定用。
	ProjectID string
	// Dependents 计划的输出变更影响到的上层栈（只列用户可见的）；仅 Get 填。
	Dependents []ReferenceTo
	// Revert 回滚计划：栈处于漂移待处理时也可以执行。Drift 是它要覆盖的带外改动（列表里为 nil），DriftDigest 是其摘要。
	Revert      bool
	Drift       *pc.ChangeSet
	DriftDigest string
	// StateOps 这份计划涉及的状态操作（导入 / 移出清单在计划生成时的快照）。
	StateOps []pc.StateOp
}

// PlanFilter 计划列表的筛选条件。
type PlanFilter struct {
	StackID, Status string
	// Visibility 数据范围（Scope.visibility；零值 = 不限）。
	Visibility
	Page, PageSize int64
}

// PlanPatch 计划的一次状态迁移。
type PlanPatch struct {
	Status     string
	VoidReason string
	// Cooling 非 nil：execute_after = now() + *Cooling（0 = 置 NULL）。
	Cooling    *time.Duration
	ApplyRunID string
	// Guard 非 nil：覆盖守卫发现（执行前复核追加的发现）。
	Guard []pc.GuardFinding
}

// 审批对象类型（provision_approval.target_kind）。
const (
	TargetPlan   = "plan"
	TargetPermit = "permit"
)

// Approval 一条审批意见。
type Approval struct {
	UserID             string
	Elevated, Approved bool
	Comment            string
	CreateTime         time.Time
}

// Permit 销毁许可。
type Permit struct {
	ID, StackID, StackName string
	Status                 string
	WholeStack             bool
	Targets                []pc.PermitTarget
	Reason, BackupNote     string
	ExpireTime             time.Time
	// Expired 是否已过截止时间（数据库时钟判定）。
	Expired       bool
	UsedPlanID    string
	RecoveryEpoch int32
	Creator       string
	Version       int32
	CreateTime    time.Time
	UpdateTime    time.Time
	Approvals     []Approval
	TTL           time.Duration // 仅建单时用
	// ProjectID 所属栈归属的交付项目（空 = 没有归属项目）：数据范围判定用。
	ProjectID string
}

// PermitFilter 销毁许可列表的筛选条件。
type PermitFilter struct {
	StackID, Status string
	// Visibility 数据范围（Scope.visibility；零值 = 不限）。
	Visibility
	Page, PageSize int64
}

// PermitInput 申请销毁许可的输入。
type PermitInput struct {
	StackID            string
	WholeStack         bool
	Addresses          []string
	Reason, BackupNote string
	TTL                time.Duration
}

// Control 全局控制（单行）。
type Control struct {
	Paused        bool
	PauseReason   string
	PauseUser     string
	PauseTime     *time.Time
	RecoveryEpoch int32
	RecoveryUser  string
	RecoveryTime  *time.Time
}

// PendingState 未采纳状态的元数据。
type PendingState struct {
	ID, StackID, RunID, Status, Reason string
	Lineage                            string
	ExecutorSerial                     int64
	SHA256                             string
	Size, ResourceCount                int32
	ReviewUser, ReviewNote             string
	ReviewTime                         *time.Time
	CreateTime                         time.Time
	// ProjectID 所属栈归属的交付项目（空 = 没有归属项目）：数据范围判定用。
	ProjectID string
}

// PendingStateFilter 未采纳状态列表的筛选条件。
type PendingStateFilter struct {
	StackID, Status string
	// Visibility 数据范围（Scope.visibility；零值 = 不限）。
	Visibility
	Page, PageSize int64
}

// Runner 执行节点。
type Runner struct {
	ID, Name, Description  string
	Enabled, Online        bool
	LastSeen               *time.Time
	AgentVersion, Hostname string
	Capacity, Running      int32
	Draining               bool
	Contract               int32
	Version                int32
	CreateTime, UpdateTime time.Time
}

// RunnerSummary 执行节点概况：registered 是启用且未删除的节点数，online 是其中在在线窗口内有心跳的。
// 一个启用的节点都没有，说明还没部署执行引擎与节点（或都被停用），运行会一直排队。
type RunnerSummary struct {
	Registered, Online int32
}

// TemplateWarning 模板版本的提醒（不阻断登记）。Code 是提醒种类码，Address 是资源地址，File 是资源所在的
// 模板文件（根目录的为空），Detail 是删除保护的提醒写的属性名。
type TemplateWarning struct {
	Code, Address, Detail, File string
}

// 提醒的种类码（TemplateWarning.Code）。
const (
	// WarnCountIndexedStateful 有状态资源用了按序号展开（count）的写法：删掉中间一项，后面的全部错位重建。
	WarnCountIndexedStateful = "count_indexed_stateful"
	// WarnDeletionGuardOff 有状态资源的删除保护属性写成了关闭。
	WarnDeletionGuardOff = "deletion_guard_off"
)

// RunnerInput 新建 / 编辑执行节点的输入。
type RunnerInput struct {
	Name, Description string
	Enabled           bool
}

// RunnerOnlineWindow 判定执行节点在线的心跳窗口。
const RunnerOnlineWindow = 45 * time.Second
