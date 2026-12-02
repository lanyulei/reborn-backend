package biz

import (
	"strconv"
	"strings"
	"time"

	v1 "github.com/lanyulei/reborn/backend/core/api/workflow/v1"

	"github.com/go-kratos/kratos/v3/errors"
)

const (
	InstanceRunning    int32 = 1
	InstanceCompleted  int32 = 2
	InstanceRejected   int32 = 3
	InstanceCancelled  int32 = 4
	InstanceTerminated int32 = 5
)

// 执行位置状态（workflow_token.status）。
const (
	// TokenActive 位于某节点上（人工任务等待处理）。
	TokenActive int32 = 1
	// TokenWaiting 已到达并行汇聚，等待其余分支。
	TokenWaiting int32 = 2
	// TokenDone 已消耗。
	TokenDone int32 = 3
)

// 任务类型（workflow_task.kind）。
const (
	TaskKindApprove = "approve"
	TaskKindCC      = "cc"
)

// 任务状态（workflow_task.status）。
const (
	TaskPending   int32 = 1
	TaskApproved  int32 = 2
	TaskRejected  int32 = 3
	TaskCancelled int32 = 4
	TaskReturned  int32 = 5
	// TaskNotified 抄送任务（创建即终态，不阻塞流程）。
	TaskNotified int32 = 6
)

// 处理人状态（workflow_task_assignee.status）。
const (
	// AssigneePending 待处理（出现在待办里）。
	AssigneePending int32 = 1
	// AssigneeQueued 依次审批中尚未轮到。
	AssigneeQueued      int32 = 2
	AssigneeApproved    int32 = 3
	AssigneeRejected    int32 = 4
	AssigneeCancelled   int32 = 5
	AssigneeTransferred int32 = 6
	AssigneeReturned    int32 = 7
	// AssigneeNotified 抄送接收人。
	AssigneeNotified int32 = 8
	// AssigneeSuspended 已前加签 / 委派给别人，等对方处理完再回到自己手上。
	AssigneeSuspended int32 = 9
)

// 席位来源（workflow_task_assignee.origin）：决定该席位处理完之后如何接续。
const (
	// OriginBefore 前加签：处理完后，加签人（owner）的席位恢复待处理。
	OriginBefore = "before"
	// OriginAfter 后加签：加签人已同意，本席位处理完后加签人的同意才生效。
	OriginAfter = "after"
	// OriginDelegate 委派：处理完（同意 / 拒绝都只是给出意见）后回到委派人手上。
	OriginDelegate = "delegate"
)

// 作业类型（workflow_job.kind）。
const (
	JobTimer   = "timer"
	JobTimeout = "timeout"
	JobRemind  = "remind"
	JobService = "service"
	// JobResume 子流程结束，唤醒父流程（挂在父实例上）。
	JobResume = "resume"
	// JobStop 父流程已结束，终止仍在进行的子流程（挂在子实例上）。
	JobStop = "stop"
)

// 作业状态（workflow_job.status）。
const (
	JobPending   int32 = 1
	JobDone      int32 = 2
	JobCancelled int32 = 3
	JobDead      int32 = 4
)

// 历史动作（workflow_history.action）。
const (
	ActionStart     = "start"
	ActionApprove   = "approve"
	ActionReject    = "reject"
	ActionReturn    = "return"
	ActionTransfer  = "transfer"
	ActionReassign  = "reassign"
	ActionSkip      = "skip"
	ActionCC        = "cc"
	ActionCancel    = "cancel"
	ActionTerminate = "terminate"
	ActionComplete  = "complete"
	// ActionAddSign 加签（detail.position = before / after）。
	ActionAddSign = "addSign"
	// ActionDelegate 委派；ActionReply 被委派人给出意见（detail.agree）。
	ActionDelegate = "delegate"
	ActionReply    = "reply"
	// ActionHandover 管理员把某人的待办交接给另一人。
	ActionHandover = "handover"
	// ActionTimeout 任务超时后系统执行的动作（detail.action）。
	ActionTimeout = "timeout"
	// ActionTimer 定时节点到期 / 收到信号后继续。
	ActionTimer = "timer"
	// ActionService 自动任务执行成功；ActionServiceFailed 重试耗尽进入死信。
	ActionService       = "service"
	ActionServiceFailed = "serviceFailed"
	// ActionSubProcess 发起子流程 / 子流程结束（detail.child、detail.status）。
	ActionSubProcess = "subProcess"
	// ActionConditionError 网关选路时有分支条件求值出错（detail.edges：[{edge, error}]）；
	// 出错的条件按不命中处理，流程照常继续。
	ActionConditionError = "conditionError"
)

// 通知种类（引擎只产出语义，投递由用例层经通知域完成）。
const (
	NoticeTaskAssigned     = "task.assigned"
	NoticeTaskCC           = "task.cc"
	NoticeInstanceFinished = "instance.finished"
	// NoticeTaskRemind 任务即将超时 / 已超时的提醒。
	NoticeTaskRemind = "task.remind"
	// NoticeServiceFailed 自动任务进入死信，通知流程管理员处理。
	NoticeServiceFailed = "service.failed"
)

// 执行上限：单次命令的推进步数、单实例的任务总数（防回路失控）。
const (
	maxAdvanceSteps     = 200
	maxTasksPerInstance = 500
	maxAssigneesPerTask = 100
	// maxAutoSkips 单实例自动跳过节点（明确选了跳过的人工任务处理人为空、定时已过）的累计上限。
	// 回路里这样的任务一旦解析不出处理人就不再阻塞：回路经定时节点每个周期空转一圈，历史与作业
	// 无限增长。到上限即拒绝继续推进（作业转死信并通知流程管理员），由人工处理。
	maxAutoSkips = 500
)

// 哨兵错误：reason 来自 api/workflow/v1 错误码枚举。
var (
	ErrInstanceNotFound   = errors.NotFound(v1.ErrorReason_WORKFLOW_INSTANCE_NOT_FOUND.String(), "workflow instance not found")
	ErrInstanceNotRunning = errors.Conflict(v1.ErrorReason_WORKFLOW_INSTANCE_NOT_RUNNING.String(), "workflow instance is not running")
	ErrInstanceForbidden  = errors.Forbidden(v1.ErrorReason_WORKFLOW_INSTANCE_FORBIDDEN.String(), "no permission on this workflow instance")
	ErrInstanceLimit      = errors.Conflict(v1.ErrorReason_WORKFLOW_INSTANCE_LIMIT.String(), "workflow instance exceeded its step or task limit")
	ErrTaskNotFound       = errors.NotFound(v1.ErrorReason_WORKFLOW_TASK_NOT_FOUND.String(), "workflow task not found")
	ErrTaskNotPending     = errors.Conflict(v1.ErrorReason_WORKFLOW_TASK_NOT_PENDING.String(), "workflow task is not pending for you")
	ErrTaskNotAssignee    = errors.Forbidden(v1.ErrorReason_WORKFLOW_TASK_NOT_ASSIGNEE.String(), "you are not an assignee of this task")
	ErrTaskTargetInvalid  = errors.BadRequest(v1.ErrorReason_WORKFLOW_TASK_TARGET_INVALID.String(), "invalid transfer user or return node")
	ErrSignalNotAwaited   = errors.Conflict(v1.ErrorReason_WORKFLOW_SIGNAL_NOT_AWAITED.String(), "no node of this instance is waiting for the signal")
	// ErrNoAssignee 人工任务解析不出处理人，且该节点没有明确选择跳过（缺省与 onEmpty = block，或转交流程
	// 管理员而没有可用的管理员，见 blockIfEmpty）。确定性的配置 / 组织数据问题：发起则发起失败，推进则
	// 那一次动作失败；由作业驱动的推进按 4xx 直接转死信，流程停在原处等人工处理。
	ErrNoAssignee = errors.Conflict(v1.ErrorReason_WORKFLOW_NO_ASSIGNEE.String(), "a human task has no available assignee and must not be skipped")
)

// Instance 流程实例。
type Instance struct {
	ID             string
	DefinitionID   string
	DefinitionKey  string
	DefinitionName string
	VersionID      string
	Version        int32
	BusinessType   string
	BusinessID     string
	Title          string
	Initiator      string
	InitiatorDept  string
	Status         int32
	// Approval 以「已完成」结束时的审批证据（except = 发起人）：引擎在结束的那个事务里统计后交给监听器，
	// 监听器据此判定这次「通过」算不算数（ApprovalEvidence.Reviewed）。其它时候、以及仓储不具备统计能力
	// （单元测试的内存桩）时为 nil——监听器按「无法证明有人审批过」处理。不落库。
	Approval *ApprovalEvidence
	// Variables 流程变量（表单数据）；条件表达式里以 form 引用。
	Variables map[string]any
	StartTime time.Time
	EndTime   time.Time
	// ParentInstanceID / ParentNodeID / ParentTokenID 由子流程节点发起时指向父流程里等它的位置。
	ParentInstanceID string
	ParentNodeID     string
	ParentTokenID    string
	// Depth 子流程嵌套深度，0 = 顶层。
	Depth int32
	// ClientID 经开放接口发起时的接入凭据 ID（子流程继承父流程的）。
	ClientID string
	// RootID 根流程实例 ID：顶层流程为自身，子流程为调用链最顶层的那个实例。
	RootID string
	// RootBusinessType / RootBusinessID 根流程所挂的业务对象（子流程继承，只读）：子流程自己
	// 不挂业务对象（BusinessType / BusinessID 为空），但它的处理人面对的仍是根流程的那个
	// 业务对象。顶层流程上与 BusinessType / BusinessID 相同。
	RootBusinessType string
	RootBusinessID   string
	// FormKey 实例所用表单的标识（发起时由业务域给出，如工单的模板 ID；子流程继承根流程的）。
	// 节点上按表单区分的字段权限据此取用；空 = 只用通用的字段权限。
	FormKey string
	// AutoSkips 因处理人为空 / 定时已过而自动跳过节点的累计次数（见 maxAutoSkips）。
	AutoSkips int32
}

// Token 执行位置：并行分支各持一个。
type Token struct {
	ID     string
	NodeID string
	Status int32
	// Scope 包容网关的激活栈（见 pushScope）：汇聚据栈顶知道这一次要等几条分支。
	Scope string
}

// TaskAssignee 任务的一个处理人（或抄送接收人）。
type TaskAssignee struct {
	ID         string
	UserID     string
	Seq        int32
	Status     int32
	Comment    string
	CreateTime time.Time
	ActionTime time.Time
	// Origin / OwnerID 加签 / 委派关系：本席位由 OwnerID 那个席位加签 / 委派而来。
	Origin  string
	OwnerID string
	// OnBehalf 被代理人：本席位是代理人替他处理。
	OnBehalf string
}

// Task 人工任务或抄送任务。
type Task struct {
	ID         string
	TokenID    string
	NodeID     string
	NodeName   string
	Kind       string
	Mode       string
	Status     int32
	CreateTime time.Time
	EndTime    time.Time
	// DueTime 处理时限；零值 = 未配置超时。
	DueTime   time.Time
	Assignees []*TaskAssignee
}

// Job 一条异步作业。引擎只产出「要排什么作业」，领取与执行由用例层的执行器完成。
type Job struct {
	ID string
	// InstanceID 作业所属的实例；空 = 当前实例（唤醒父流程的作业挂在父实例上）。
	InstanceID string
	Kind       string
	NodeID     string
	TokenID    string
	TaskID     string
	Payload    map[string]any
	Status     int32
	// DueTime 到期时间；零值 = 立即执行（落库时取数据库的当前时间——到期判定用的是数据库
	// 时钟，应用与数据库的时钟有偏差时「立即」的作业不应被推迟）。
	DueTime   time.Time
	Attempts  int32
	LastError string
	// LockUntil 领取时拿到的租约到期时间（续租时据此确认租约仍是自己的）。
	LockUntil time.Time
}

// Spawn 引擎要求发起的一个子流程（由用例层在同一事务内发起）。
type Spawn struct {
	NodeID        string
	TokenID       string
	DefinitionKey string
}

// History 一条流转历史（只追加）。
type History struct {
	ID         string
	NodeID     string
	NodeName   string
	TaskID     string
	Action     string
	Operator   string
	Comment    string
	Detail     map[string]any
	CreateTime time.Time
}

// Notice 引擎产出的一条待发通知。
type Notice struct {
	Kind       string
	TaskID     string
	NodeName   string
	Recipients []string
}

// State 一个实例的完整执行状态：在实例行锁内整体读出、由引擎修改、再回写变化的部分。
// Histories / Notices 只含本次命令新产生的条目。
type State struct {
	Instance  Instance
	Tokens    []*Token
	Tasks     []*Task
	Histories []*History
	Notices   []*Notice
	// Jobs 写路径上是本次命令新排的作业；读路径（详情）上是实例尚未了结的作业（待执行 / 死信）。
	Jobs []*Job
	// Spawns 本次命令要发起的子流程。
	Spawns []*Spawn
	// VarsChanged 本次命令改写了流程变量（自动任务的返回值、信号携带的数据），须回写。
	VarsChanged bool

	// 命令开始时的基线（NewExecution 记录）：回写时据此只写发生变化的执行位置与任务，
	// 而不是每条命令都把整个实例重写一遍。新建的实例没有基线，全部视为变化。
	baseTokens map[string]Token
	baseTasks  map[string]string
	// baseSeats 处理人席位的基线（席位 ID → 会被引擎改写的字段）：任务有变化时只回写变化的席位。
	baseSeats map[string]seatBase
}

// seatBase 席位中「会被引擎改写、回写时会更新」的字段——与数据层 upsert 的 DO UPDATE 列一一对应
// （status / comment / action_time / owner_id）；其余列只在插入时写入，席位建立后不变。
type seatBase struct {
	Status     int32
	Comment    string
	ActionTime time.Time
	OwnerID    string
}

func seatBaseOf(a *TaskAssignee) seatBase {
	return seatBase{Status: a.Status, Comment: a.Comment, ActionTime: a.ActionTime, OwnerID: a.OwnerID}
}

// taskDigest 任务及其处理人中「会被引擎改写」的字段的摘要。
func taskDigest(t *Task) string {
	var b strings.Builder
	b.WriteString(strconv.Itoa(int(t.Status)))
	b.WriteString(t.EndTime.String())
	b.WriteString(t.DueTime.String())
	for _, a := range t.Assignees {
		b.WriteByte('|')
		b.WriteString(a.ID)
		b.WriteString(a.OwnerID)
		b.WriteString(strconv.Itoa(int(a.Status)))
		b.WriteString(a.Comment)
		b.WriteString(a.ActionTime.String())
	}
	return b.String()
}

// snapshot 记录基线。
func (s *State) snapshot() {
	s.baseTokens = make(map[string]Token, len(s.Tokens))
	for _, t := range s.Tokens {
		s.baseTokens[t.ID] = *t
	}
	s.baseTasks = make(map[string]string, len(s.Tasks))
	s.baseSeats = make(map[string]seatBase, len(s.Tasks))
	for _, t := range s.Tasks {
		s.baseTasks[t.ID] = taskDigest(t)
		for _, a := range t.Assignees {
			s.baseSeats[a.ID] = seatBaseOf(a)
		}
	}
}

// ChangedTokens 相对基线新增或变化的执行位置。
func (s *State) ChangedTokens() []*Token {
	out := make([]*Token, 0, len(s.Tokens))
	for _, t := range s.Tokens {
		if base, ok := s.baseTokens[t.ID]; !ok || base != *t {
			out = append(out, t)
		}
	}
	return out
}

// ChangedTasks 相对基线新增或变化的任务（处理人只回写变化的席位，见 ChangedAssignees）。
func (s *State) ChangedTasks() []*Task {
	out := make([]*Task, 0, len(s.Tasks))
	for _, t := range s.Tasks {
		if base, ok := s.baseTasks[t.ID]; !ok || base != taskDigest(t) {
			out = append(out, t)
		}
	}
	return out
}

// ChangedAssignees 任务 t 名下相对基线新增或变化的席位，保持原有顺序。会签任务可有上百个席位，
// 每同意 / 改派一次只动其中一两个：未变化的席位库里已是同样的值，不必逐个再 upsert 一遍。
// 比较用结构体判等（时间连同时区一起比）：宁可多写一条，不漏写任何一处变化。
func (s *State) ChangedAssignees(t *Task) []*TaskAssignee {
	out := make([]*TaskAssignee, 0, len(t.Assignees))
	for _, a := range t.Assignees {
		if base, ok := s.baseSeats[a.ID]; !ok || base != seatBaseOf(a) {
			out = append(out, a)
		}
	}
	return out
}

// Directory 组织目录：由 system 域实现（依赖倒置），供解析处理人。
