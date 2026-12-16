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
	CreateTime, UpdateTime          time.Time
}

// AccountInput 新建 / 编辑云账号的输入。ReadEnv / WriteEnv 为环境变量名到取值；空 = 编辑时保留原值。
type AccountInput struct {
	Name, Provider, Description     string
	ReadEnv, WriteEnv               map[string]string
	AllowProduction                 bool
	// WriteSTS 临时凭据签发配置；nil = 不签发。
	WriteSTS       *pc.WriteSTS
	MaxConcurrency int32
	Paused         bool
	PauseReason    string
}

// AccountSecrets 两份凭据的密文；nil = 保留原值（仅编辑）。
type AccountSecrets struct {
	ReadEnv, WriteEnv []byte
}

// Template 资源模板。
type Template struct {
	ID, Name, Layer, Description string
	Enabled                      bool
	Version                      int32
	CreateTime, UpdateTime       time.Time
}

// TemplateInput 新建 / 编辑模板的输入。
type TemplateInput struct {
	Name, Layer, Description string
	Enabled                  bool
}

// TemplateVersion 模板版本（不可变）。列表里 Files 为 nil。
type TemplateVersion struct {
	ID, TemplateID, Label, Note string
	Files                       map[string]string
	FilesSHA256                 string
	Variables                   []pc.Variable
	Providers, ProtectedTypes   []string
	CreateTime                  time.Time
	CreateUser                  string
}

// TemplateVersionInput 登记模板版本的输入。
type TemplateVersionInput struct {
	Label, Note               string
	Files                     map[string]string
	Variables                 []pc.Variable
	Providers, ProtectedTypes []string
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
}

// StackChange 一次批量写入里状态发生变化的栈。
type StackChange struct {
	ID, Name, From string
}

// StackFilter 栈列表的筛选条件。
type StackFilter struct {
	Keyword, AccountID, TemplateID, Status string
	Page, PageSize                         int64
}

// StackCreate 新建栈的输入。
type StackCreate struct {
	Name, Description                        string
	TemplateID, TemplateVersionID, AccountID string
	Region, Env                              string
	Production                               bool
	Tier, OwnerUser                          string
	DestroyProtect                           bool
	Variables, Secrets                       map[string]json.RawMessage
	References                               []Reference
	Note                                     string
}

// StackUpdate 编辑栈的输入（其余属性建栈后不可修改）。
type StackUpdate struct {
	Description, OwnerUser, Env, Tier string
	DestroyProtect                    bool
}

// StackPatch 状态机对栈的一次写入；nil / false 的项不动。
type StackPatch struct {
	Status *string
	// ActiveRun / ActivePlan / UnknownRun / CurrentRevision：指向空串 = 置 NULL。
	ActiveRun, ActivePlan, UnknownRun, CurrentRevision *string
	// CheckedNow 把 last_check_time 置为数据库当前时间。
	CheckedNow    bool
	RecoveryEpoch *int32
}

func (p StackPatch) empty() bool {
	return p.Status == nil && p.ActiveRun == nil && p.ActivePlan == nil && p.UnknownRun == nil && p.CurrentRevision == nil &&
		!p.CheckedNow && p.RecoveryEpoch == nil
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

// StackResource 栈当前状态里的一个资源。
type StackResource struct {
	Address, Type, Provider, ExternalID string
	UpdateTime                          time.Time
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
	LogSeq, EventSeq                                      int64
	LogTruncated                                          bool
	CreateTime                                            time.Time
	StartTime, FinishTime, SettleTime                     *time.Time
}

// RunFilter 运行列表的筛选条件。
type RunFilter struct {
	StackID, Kind, Status string
	Page, PageSize        int64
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
}

// PlanFilter 计划列表的筛选条件。
type PlanFilter struct {
	StackID, Status string
	Page, PageSize  int64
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
}

// PermitFilter 销毁许可列表的筛选条件。
type PermitFilter struct {
	StackID, Status string
	Page, PageSize  int64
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
}

// PendingStateFilter 未采纳状态列表的筛选条件。
type PendingStateFilter struct {
	StackID, Status string
	Page, PageSize  int64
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

// RunnerInput 新建 / 编辑执行节点的输入。
type RunnerInput struct {
	Name, Description string
	Enabled           bool
}

// RunnerOnlineWindow 判定执行节点在线的心跳窗口。
const RunnerOnlineWindow = 45 * time.Second
