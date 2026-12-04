package biz

import (
	"context"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/workflow/v1"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/go-kratos/kratos/v3/errors"
)

const (
	// maxVariablesBytes 流程变量 JSON 的大小上限。
	maxVariablesBytes = 64 << 10
	// candidateLimit 可选用户单次返回上限。
	candidateLimit = 50
	// notifyChunk 单个通知事件的显式收件上限（与 notify 入参约束一致），超出则拆分。
	notifyChunk = 20
	// severityInfo 流程通知的事件级别。
	severityInfo int32 = 1
)

// 流程通知事件类型（通知域按它匹配路由与模板；载荷 struct 见 biz/notify/events）。
const (
	EventTaskAssigned     = events.WorkflowTaskAssignedEvent
	EventTaskCC           = events.WorkflowTaskCCEvent
	EventInstanceFinished = events.WorkflowInstanceFinishedEvent
	EventTaskRemind       = events.WorkflowTaskRemindEvent
	EventServiceFailed    = events.WorkflowServiceFailedEvent
)

// handoverBatch 一次交接请求最多处理的实例数（其余由调用方再次请求）。
const handoverBatch = 100

// handoverReserve 交接请求在 HTTP 超时前留出的余量：剩余时间不足时不再开始处理新的实例
// （一个实例一个事务，开了就要么做完要么回滚），把应答的时间留出来。
const handoverReserve = 500 * time.Millisecond

// maxNoticeTitle 通知标题的字节上限（通知域限 255 字节，留出余量）。
const maxNoticeTitle = 240

// ActionAmend 处理人修改了流程变量（表单字段），detail.fields 为改动的键。
const ActionAmend = "amend"

// 哨兵错误。
var (
	ErrBusinessDuplicate = errors.Conflict(v1.ErrorReason_WORKFLOW_BUSINESS_DUPLICATE.String(), "a workflow has already been started for this business object")
	ErrVariablesInvalid  = errors.BadRequest(v1.ErrorReason_WORKFLOW_VARIABLES_INVALID.String(), "workflow variables must be a JSON object of at most 64KB")
	// ErrSubProcessUnavailable 子流程发起不了：命令整体回滚，流程停在子流程节点之前。
	ErrSubProcessUnavailable = errors.Conflict(v1.ErrorReason_WORKFLOW_SUBPROCESS_UNAVAILABLE.String(), "the sub-process cannot be started: it is unpublished, disabled or nested too deeply")
)

// StartParams 发起流程的入参。
type StartParams struct {
	// DefinitionKey 流程标识。
	DefinitionKey string
	// BusinessType / BusinessID 所挂的业务对象；均为空 = 独立发起。同一业务对象只能发起一次。
	BusinessType string
	BusinessID   string
	// FormKey 所用表单的标识（如工单的模板 ID）：节点上按表单区分的字段权限据此取用；可空。
	FormKey   string
	Title     string
	Initiator string
	// InitiatorDept 发起部门；空 = 取发起人的主部门。非空时须为发起人所属部门。
	InitiatorDept string
	Variables     map[string]any
	// RequestID 幂等键（可空）：同一发起人以相同的键重复发起时返回首次发起的实例。
	RequestID string

	// 子流程发起时由引擎填写：父流程里等它的节点与执行位置。
	parentNodeID  string
	parentTokenID string
	// clientID 经开放接口发起时的接入凭据 ID。
	clientID string
}

// InstanceFilter 实例列表过滤条件；空值不过滤。
type InstanceFilter struct {
	Keyword      string
	Status       *int32
	DefinitionID string
	Initiator    string
	// BusinessType 业务类型；InstanceFilterNoBusiness = 只看不挂业务对象的。
	BusinessType string
	// BusinessIDs 限定业务对象；StartAfter / StartBefore 发起时间窗（故障管理的变更关联用）。
	BusinessIDs []string
	StartAfter  *time.Time
	StartBefore *time.Time
}

// InstanceFilterNoBusiness 实例列表按业务类型过滤时，表示「不挂业务对象的独立流程」的取值。
const InstanceFilterNoBusiness = "-"

// InstanceItem 实例列表项。
type InstanceItem struct {
	Instance
	// CurrentNodes 当前待处理的节点名称。
	CurrentNodes []string
}

// TaskItem 待办 / 已办 / 抄送列表项。
type TaskItem struct {
	TaskID         string
	InstanceID     string
	Title          string
	DefinitionName string
	NodeName       string
	Initiator      string
	InstanceStatus int32
	Status         int32
	CreateTime     time.Time
	ActionTime     time.Time
	// BusinessType / BusinessID 任务最终所属的业务对象：子流程里的任务给出根流程所挂的那个。
	BusinessType string
	BusinessID   string
}

// 任务列表视图。
const (
	TaskViewTodo = "todo"
	TaskViewDone = "done"
	TaskViewCC   = "cc"
)

// InstanceStore 实例执行状态的存取（均经调用方事务句柄）。
type InstanceStore interface {
	// CreateTx 落库一个新实例及其初始执行状态；同一业务对象已有进行中的流程、或幂等键
	// 被并发抢先占用，返回 ErrBusinessDuplicate。requestID 可空。
	CreateTx(ctx context.Context, tx txrun.Tx, s *State, requestID string) error
	// FindByRequestTx 按发起人 + 幂等键查找已发起的实例；没有返回 (nil, nil)。
	FindByRequestTx(ctx context.Context, tx txrun.Tx, initiator, requestID string) (*Instance, error)
	// LoadForUpdateTx 锁住实例行（FOR UPDATE）并读出完整执行状态；不存在返回
	// ErrInstanceNotFound。同一实例的写命令因此串行。
	LoadForUpdateTx(ctx context.Context, tx txrun.Tx, instanceID string) (*State, error)
	// SaveTx 回写执行状态：实例状态、执行位置、任务、处理人（新增的插入、已有的更新），
	// 追加本次产生的历史与作业；VarsChanged 时回写流程变量。实例已结束时，把它名下仍待
	// 执行的作业作废，并为仍在进行的子流程各排一条终止作业。
	SaveTx(ctx context.Context, tx txrun.Tx, s *State) error
}

// ChildRef 一个子流程实例的概要。
type ChildRef struct {
	ID             string
	NodeID         string
	DefinitionName string
	Status         int32
}

// InstanceLookup 实例的轻量查询（不读整份执行状态）。
type InstanceLookup interface {
	// GetInstance 读出实例行（含流程变量）；不存在返回 ErrInstanceNotFound。
	GetInstance(ctx context.Context, instanceID string) (*Instance, error)
	// Children 由该实例的子流程节点发起的子流程，发起时间升序。
	Children(ctx context.Context, instanceID string) ([]*ChildRef, error)
	// InstancesWithSeats 某用户仍有未了结席位的进行中实例 ID（升序），只取 after 之后的（空 =
	// 从头），至多 limit 个。
	InstancesWithSeats(ctx context.Context, userID, after string, limit int) ([]string, error)
	// Snapshot 读出实例当前的执行状态（不含历史与作业）；不存在返回 ErrInstanceNotFound。
	Snapshot(ctx context.Context, instanceID string) (*State, error)
	// PendingUsers 实例及其名下各级子流程里，进行中的实例上当前待处理的用户（去重）。
	PendingUsers(ctx context.Context, instanceID string) ([]string, error)
	// SeatsInTree 用户在 instanceID 所在的整棵流程树（根流程及其各级子流程）里持有席位（处理 /
	// 抄送，未被取消；被代理人也算）的实例。instanceID 自身排在最前。
	SeatsInTree(ctx context.Context, instanceID, userID string) ([]SeatRef, error)
}

// SeatRef 用户在流程树里某个实例上的席位概况。
type SeatRef struct {
	InstanceID string
	// Pending 他在该实例上当前有待处理的任务。
	Pending bool
}

// InstanceReader 实例只读查询。
type InstanceReader interface {
	// Load 读出实例的完整状态（含全部历史，以及尚未了结的定时 / 自动任务作业）；不存在返回
	// ErrInstanceNotFound。
	Load(ctx context.Context, instanceID string) (*State, error)
	// InstanceIDOfTask 任务所属的实例 ID；任务不存在返回 ErrTaskNotFound。
	InstanceIDOfTask(ctx context.Context, taskID string) (string, error)
	// ListInstances 分页查询实例，发起时间倒序。
	ListInstances(ctx context.Context, filter InstanceFilter, page, pageSize int64) ([]*InstanceItem, int64, error)
	// ListTasks 分页查询某用户的任务视图（todo / done / cc），时间倒序；businessType 非空时
	// 只返回挂在该类业务对象上的流程任务。
	ListTasks(ctx context.Context, userID, view, keyword, businessType string, page, pageSize int64) ([]*TaskItem, int64, error)
}

// ParticipantChecker 判定用户是否参与了某个实例（发起人 / 处理人 / 抄送人）：单条存在性查询，
// 供上层业务域做访问控制（不必读出整个实例）。instanceID 为顶层流程时，它名下各级子流程
// 里的处理人 / 抄送人同样算参与者——他们处理的是同一个业务对象。
type ParticipantChecker interface {
	IsParticipant(ctx context.Context, instanceID, userID string) (bool, error)
}

// UserInfo 用户展示信息的只读视图。
type UserInfo struct {
	ID       string
	Username string
	Nickname string
}

// Users 用户目录：由 system 域实现（依赖倒置）。
type Users interface {
	// UserNames 批量取用户显示名（昵称优先）；不存在的用户不在结果中。
	UserNames(ctx context.Context, ids []string) (map[string]string, error)
	// Candidates 可用用户按关键字匹配，至多 limit 个。
	Candidates(ctx context.Context, keyword string, limit int64) ([]UserInfo, error)
	// PrimaryDept 用户的主部门 ID 与其全部所属部门 ID；无部门返回空。
	PrimaryDept(ctx context.Context, userID string) (primary string, all []string, err error)
}

// Listener 流程事件监听器：上层业务域实现，在引擎的同一事务内被调用（业务状态与
// 流程状态原子一致）。返回错误则整个命令回滚。
type Listener interface {
	// OnInstanceFinished 实例结束（status 为终态）。
	OnInstanceFinished(ctx context.Context, tx txrun.Tx, in *Instance) error
}

// Listeners 业务类型 → 监听器（装配期构造，只读）。登记的监听器还可以选择实现 Guard /
// ProgressListener，引擎在对应时机回调（同一事务）。
//
// OnInstanceFinished 只对挂着业务对象的顶层流程触发。Guard / ProgressListener 对子流程里的
// 任务同样触发（子流程的处理人面对的是同一个业务对象）：此时传入的是子流程实例，业务对象
// 一律取 Instance.RootBusinessID（顶层流程上它与 BusinessID 相同）。
type Listeners map[string]Listener

// Guard 可选能力：人工任务被「同意」之前询问业务域是否放行（如工单要求本环节必填的字段已填）。
// 返回错误则同意动作不生效。任务超时由系统自动同意之前也会询问（此时 userID 为空）：
// 不放行则不自动同意，改为提醒处理人。
type Guard interface {
	BeforeApprove(ctx context.Context, tx txrun.Tx, in *Instance, n *Node, userID string) error
}

// ProgressListener 可选能力：流程上有了处理人的实质动作（同意 / 拒绝 / 退回 / 转办 / 加签 /
// 委派 / 回复；发起人自己的动作不算）时通知业务域，at 为动作时间。
type ProgressListener interface {
	OnInstanceProgress(ctx context.Context, tx txrun.Tx, in *Instance, at time.Time) error
}

// VariableOwner 可选能力：业务域声明哪些流程变量归业务对象所有（如工单的表单字段与优先级）。
// 这些变量只能经业务域自己的入口修改（Amend：业务数据与流程变量同事务更新）；外部写入——
// 管理员投递信号时带的变量、自动任务（Webhook）返回的变量——不得改写它们，否则流程按新值
// 走分支、解析处理人，业务对象上显示的却还是旧值。
type VariableOwner interface {
	// OwnedVariables 返回 in 所属业务对象名下的变量名（in 可能是子流程，业务对象取 RootBusinessID）。
	OwnedVariables(ctx context.Context, tx txrun.Tx, in *Instance) ([]string, error)
	// CurrentVariables 返回这些变量此刻在业务对象上的取值（已清空的给 nil；不随业务对象变化的
	// 变量可以不给）。一棵流程树上的父子实例各有一份变量，业务数据却只有一份：引擎在每条
	// 命令执行前按它校准本实例的变量，于是在任何一个实例上做的修改，树上其它实例在自己的
	// 下一条命令里都会看到——不需要跨实例加锁，也不存在「传播延迟」。
	CurrentVariables(ctx context.Context, tx txrun.Tx, in *Instance) (map[string]any, error)
}

// Viewer 业务侧的实例查看权限：实例详情默认只对参与者开放，业务域可以按自己的规则
// 再放行一部分人（如工单的管理视图）。只在用户不是参与者时才会被询问。子流程实例按
// 根流程所挂的业务对象询问。
type Viewer interface {
	// CanViewInstance 报告用户能否查看业务对象 businessID 对应的流程实例。
	CanViewInstance(ctx context.Context, userID, businessID string) (bool, error)
}

// Viewers 业务类型 → 查看权限判定（装配期构造，只读）；未登记的业务类型只有参与者可看。
type Viewers map[string]Viewer

// RuntimeUsecase 流程运行时用例：每条写命令 = 一个事务（锁实例行 → 执行 → 回写 →
// 通知事件同事务直插 → 监听器），失败整体回滚。
