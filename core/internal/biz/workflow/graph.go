// Package biz 流程引擎业务核心：流程定义（有向图 DSL）与校验、条件表达式、执行状态机。
// 引擎与业务无关：只认 business_type + business_id + 变量，不认识工单等上层域。
package biz

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
)

// 节点类型。
const (
	NodeStart     = "start"
	NodeEnd       = "end"
	NodeUserTask  = "userTask"
	NodeCC        = "cc"
	NodeExclusive = "exclusiveGateway"
	NodeParallel  = "parallelGateway"
	// NodeInclusive 包容网关：分叉时走全部条件成立的分支（都不成立走默认分支），汇聚时等齐
	// 这一次被激活的那些分支。与并行网关一样须成对出现（join）。
	NodeInclusive = "inclusiveGateway"
	// NodeTimer 定时 / 等待：延时一段时间、等到表单里的某个时刻，或等待外部信号。
	NodeTimer = "timer"
	// NodeService 自动任务：异步调用一个已登记的 Webhook 端点，成功后继续（失败重试，耗尽进死信）。
	NodeService = "serviceTask"
	// NodeSubProcess 子流程：发起另一个流程并等它结束。
	NodeSubProcess = "subProcess"
)

// 定时节点的等待方式（timer.mode）。
const (
	// TimerDelay 延时 duration。
	TimerDelay = "delay"
	// TimerUntil 等到表单字段 field 所示的时刻（RFC3339）；已过或取不到则立即继续。
	TimerUntil = "until"
	// TimerSignal 等待名为 signal 的外部信号。
	TimerSignal = "signal"
)

// 时长单位。
const (
	UnitMinute = "minute"
	UnitHour   = "hour"
	UnitDay    = "day"
)

// 任务超时后的动作（userTask.timeout.action）。
const (
	// TimeoutRemind 只提醒当前处理人。
	TimeoutRemind = "remind"
	// TimeoutApprove 自动同意。
	TimeoutApprove = "approve"
	// TimeoutReject 自动拒绝（按节点的拒绝去向处理）。
	TimeoutReject = "reject"
	// TimeoutAdmin 转交流程管理员（没有可用的管理员时退化为提醒）。
	TimeoutAdmin = "admin"
)

// 子流程未正常通过时父流程的处理（由子流程的结束状态决定，不可配置）：
// 子流程被拒绝 → 父流程以「已拒绝」结束；被撤回 / 终止 → 父流程以「已终止」结束。

// 多人处理模式（userTask.assignee.mode）。
const (
	// ModeAny 或签：任一人同意即通过。
	ModeAny = "any"
	// ModeAll 会签：全部同意才通过，任一人拒绝即拒绝。
	ModeAll = "all"
	// ModeSequential 依次审批：按顺序逐个处理。
	ModeSequential = "sequential"
)

// 处理人为空时的策略（userTask.assignee.onEmpty）：人工任务的规则解析不出任何可用用户时怎么办。
// 人工任务缺省拦住——只有明确选了 skip 才跳过，审批不会因为配置或组织数据的疏漏而「自动通过」。
const (
	// OnEmptySkip 跳过该节点，流程继续。人工任务必须明确选择它才跳过；抄送节点缺省就是跳过
	//（没有收件人时无事可做）。
	OnEmptySkip = "skip"
	// OnEmptyAdmin 转交流程管理员（settings.admins）；没有可用的管理员时拦住流程。
	OnEmptyAdmin = "admin"
	// OnEmptyBlock 拦住流程（人工任务的缺省值：不写 onEmpty 与写 block 等价）：走到该节点的那一次推进以
	// ErrNoAssignee 失败——发起则发起失败，同意则同意不生效，由作业驱动的推进（定时到期、超时自动同意、
	// 子流程结束）则作业转死信、通知流程管理员后停在原处。只适用于人工任务节点。
	OnEmptyBlock = "block"
)

// 处理人规则类型（assignee.rules[].kind）。
const (
	// RuleUser 指定用户（userIds）。
	RuleUser = "user"
	// RuleRole 指定角色（roleCodes）的全部可用用户。
	RuleRole = "role"
	// RuleInitiator 发起人本人。
	RuleInitiator = "initiator"
	// RuleDeptLeader 发起部门向上第 level 级部门的负责人（1 = 发起部门自身）。
	RuleDeptLeader = "deptLeader"
	// RuleDeptLeaderOf 指定部门（deptId）的负责人。
	RuleDeptLeaderOf = "deptLeaderOf"
	// RuleFormUser 表单中人员字段（field）的值；其中的发起人本人会被排除（不能自己审批自己）。
	RuleFormUser = "formUser"
	// RuleFormDeptLeader 表单中部门字段（field）所指部门的负责人。
	RuleFormDeptLeader = "formDeptLeader"
	// RuleOncall 值班表（scheduleId）在流程到达该节点那一刻的主、备值班人；其中的发起人本人
	// 会被排除（不能自己审批自己）。groupId 是值班表所属的值班组，仅供设计器回显。
	RuleOncall = "oncall"
	// RuleFormOncall 表单中值班表字段（field）所选的值班表在流程到达该节点那一刻的主、备值班人；
	// 与 RuleOncall 一样排除发起人本人。字段没填、值班表已停用或那一刻没有排班时解析为空。
	RuleFormOncall = "formOncall"
	// RuleHandlerDeptLeader 处理部门的负责人：处理部门由业务域在发起流程时给出（流程变量 VarHandlerDept；
	// 工单 = 模板上配置的处理部门），发起人改不了。该部门没有负责人时向上找；业务域没有给出处理部门时解析为空。
	RuleHandlerDeptLeader = "handlerDeptLeader"
	// RuleDeptMember 指定部门（deptId）的全部可用成员。
	RuleDeptMember = "deptMember"
	// RuleFormDeptMember 表单中部门字段（field）所指部门的全部可用成员。
	RuleFormDeptMember = "formDeptMember"
	// RuleHandlerDeptMember 处理部门（见 RuleHandlerDeptLeader）的全部可用成员。
	//
	// 三条「部门成员」规则的共同口径：只取该部门自己的成员，includeSub 时连同全部下级部门的成员；
	// excludeInitiator 时去掉发起人本人（用在审批环节，不让同部门的人自己批自己）。成员名单在流程到达
	// 节点的那一刻确定；一个任务至多 maxAssigneesPerTask 个处理人，超出的被截掉。
	RuleHandlerDeptMember = "handlerDeptMember"
	// RuleSuperAdmin 系统管理员：当前全部可用的超级管理员。不依赖任何账号、角色或部门，新装机
	// 也只有它一定找得到人——内置审批流程的审批人用它。不排除发起人：只有一名管理员的环境里，
	// 他要能自己走通流程。
	RuleSuperAdmin = "superAdmin"
)

// VarHandlerDept 流程变量里「处理部门」的键（部门 ID）。以下划线开头：表单字段码必须以字母开头，
// 所以它不会与任何表单字段重名；业务域负责不让它被表单数据、信号或自动任务的返回改写。
const VarHandlerDept = "_handler_dept"

// reservedVarPrefix 保留变量的前缀：这类变量只能由业务域在进程内发起流程时给出。
const reservedVarPrefix = "_"

// PublicVariables 去掉来自外部请求的变量里的保留变量（以下划线开头的键），不改入参。
//
// 流程接口（发起、发信号）收到的变量来自调用者：保留变量要是能从这里带进来，直接经流程接口发起流程的人
// 就能自己指定「处理部门」，让审批落到他选的部门头上。
func PublicVariables(vars map[string]any) map[string]any {
	reserved := false
	for k := range vars {
		if strings.HasPrefix(k, reservedVarPrefix) {
			reserved = true
			break
		}
	}
	if !reserved {
		return vars
	}
	out := make(map[string]any, len(vars))
	for k, v := range vars {
		if !strings.HasPrefix(k, reservedVarPrefix) {
			out[k] = v
		}
	}
	return out
}

// 定义规模上限：发布校验与执行成本都必须有界。
const (
	maxNodes         = 200
	maxEdges         = 400
	maxRulesPerNode  = 10
	maxRuleTargets   = 50
	maxDeptLevel     = 10
	maxConditionSize = 1024
	maxNodeName      = 128
	maxAdmins        = 20
	// maxFormTargets 表单字段型规则（formUser / formDeptLeader）单次解析采纳的取值上限。
	maxFormTargets = 20
	// maxDurationMinutes 时长配置的上限（折合分钟，一年）。
	maxDurationMinutes = 366 * 24 * 60
	// maxFormPermissions 单个节点的字段权限条数上限（通用的与各表单专属的合计）。
	maxFormPermissions = 300
	// maxSubProcessDepth 子流程嵌套深度上限（防止流程互相调用无限递归）。
	maxSubProcessDepth = 5
)

// definitionKeyPattern 流程标识格式（与 proto 校验一致）。
var definitionKeyPattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{1,63}$`)

// signalPattern 信号名格式。
var signalPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_.-]{0,63}$`)

// idPattern 节点 / 连线 ID 的格式：落库列为 varchar(64)，且并行区域签名以 ',' '#' 分隔，
// ID 不得含这些字符。
var idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// AssigneeRule 一条处理人规则；按 Kind 取用对应字段。
type AssigneeRule struct {
	Kind      string   `json:"kind"`
	UserIDs   []string `json:"userIds,omitempty"`
	RoleCodes []string `json:"roleCodes,omitempty"`
	DeptID    string   `json:"deptId,omitempty"`
	Level     int      `json:"level,omitempty"`
	Field     string   `json:"field,omitempty"`
	// GroupID / ScheduleID 值班人规则：值班组与其下的值班表。
	GroupID    string `json:"groupId,omitempty"`
	ScheduleID string `json:"scheduleId,omitempty"`
	// IncludeSub / ExcludeInitiator 部门成员规则：连同下级部门的成员；去掉发起人本人。
	IncludeSub       bool `json:"includeSub,omitempty"`
	ExcludeInitiator bool `json:"excludeInitiator,omitempty"`
}

// Assignee 节点的处理人配置：多条规则的结果取并集（去重）。
type Assignee struct {
	Rules   []AssigneeRule `json:"rules"`
	Mode    string         `json:"mode,omitempty"`
	OnEmpty string         `json:"onEmpty,omitempty"`
}

// OnReject 人工任务被拒绝后的去向：To 为空 = 流程以「已拒绝」结束；否则退回到 To 节点。
type OnReject struct {
	To string `json:"to,omitempty"`
}

// Duration 一段时长。WorkTime 为 true 时按工作日历计：分钟 / 小时只消耗工作时段，
// 天 = 工作日。
type Duration struct {
	Value    int    `json:"value"`
	Unit     string `json:"unit"`
	WorkTime bool   `json:"workTime,omitempty"`
}

// minutes 折合成分钟（天按 24 小时，仅用于上限校验）。
func (d Duration) minutes() int {
	switch d.Unit {
	case UnitHour:
		return d.Value * 60
	case UnitDay:
		return d.Value * 24 * 60
	}
	return d.Value
}

func (d Duration) valid() bool {
	switch d.Unit {
	case UnitMinute, UnitHour, UnitDay:
	default:
		return false
	}
	// 先限数值再折算：避免极大的数值在折算时溢出后反而通过校验。
	return d.Value >= 1 && d.Value <= maxDurationMinutes && d.minutes() <= maxDurationMinutes
}

// Timeout 人工任务的处理时限：到期执行 Action；Remind 非空时在到期前这么久先提醒一次。
type Timeout struct {
	Duration
	Action string    `json:"action"`
	Remind *Duration `json:"remind,omitempty"`
}

// Timer 定时节点配置；按 Mode 取用对应字段。
type Timer struct {
	Mode     string    `json:"mode"`
	Duration *Duration `json:"duration,omitempty"`
	Field    string    `json:"field,omitempty"`
	Signal   string    `json:"signal,omitempty"`
}

// Service 自动任务配置：调用哪个 Webhook 端点（workflow_webhook.id）。地址与密钥不进流程图。
type Service struct {
	WebhookID string `json:"webhookId"`
}

// SubProcess 子流程配置：发起哪个流程（按标识取其当前发布版本）。子流程继承父流程的
// 发起人、发起部门与流程变量。
type SubProcess struct {
	DefinitionKey string `json:"definitionKey"`
}

// Node 流程节点。
type Node struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Name string `json:"name,omitempty"`
	// Assignee 处理人（userTask）或抄送人（cc）。
	Assignee *Assignee `json:"assignee,omitempty"`
	// OnReject 拒绝后的去向（userTask）。
	OnReject *OnReject `json:"onReject,omitempty"`
	// Join 并行 / 包容分叉网关配对的汇聚网关 ID（出边 > 1 时必填）。
	Join string `json:"join,omitempty"`
	// Timeout 处理时限（userTask，可选）。
	Timeout *Timeout `json:"timeout,omitempty"`
	// Timer 定时配置（timer）。
	Timer *Timer `json:"timer,omitempty"`
	// Service 自动任务配置（serviceTask）。
	Service *Service `json:"service,omitempty"`
	// SubProcess 子流程配置（subProcess）。
	SubProcess *SubProcess `json:"subProcess,omitempty"`
	// FormPermissions 节点级字段权限（字段码 → hidden / readonly / editable / required），
	// 对所有使用该流程的表单生效。
	FormPermissions map[string]string `json:"formPermissions,omitempty"`
	// FormPermissionsByForm 某张表单专属的字段权限：表单标识（发起流程时由业务域给出，见
	// Instance.FormKey；工单为模板 ID）→ 字段码 → 权限。同一字段在专属里配置了就以专属为准，
	// 否则回落到 FormPermissions。
	FormPermissionsByForm map[string]map[string]string `json:"formPermissionsByForm,omitempty"`
}

// PermissionsFor 节点对表单 form 生效的字段权限：通用配置叠加该表单的专属配置（专属优先）。
// form 为空或没有专属配置时就是通用配置本身；返回值只读。
func (n *Node) PermissionsFor(form string) map[string]string {
	own := n.FormPermissionsByForm[form]
	if form == "" || len(own) == 0 {
		return n.FormPermissions
	}
	out := make(map[string]string, len(n.FormPermissions)+len(own))
	maps.Copy(out, n.FormPermissions)
	maps.Copy(out, own)
	return out
}

// Edge 连线。Condition 为 CEL 表达式（仅排他 / 包容网关的出边可带）；Priority 小者先判定；
// IsDefault 为排他网关的默认分支；Jump 只供设计器还原结构，引擎不读。
type Edge struct {
	ID        string `json:"id"`
	Source    string `json:"source"`
	Target    string `json:"target"`
	Condition string `json:"condition,omitempty"`
	Priority  int    `json:"priority,omitempty"`
	IsDefault bool   `json:"isDefault,omitempty"`
	Jump      bool   `json:"jump,omitempty"`
}

// Settings 流程级设置。
type Settings struct {
	// Admins 流程管理员用户 ID：处理人为空时的兜底处理人（onEmpty = admin；没有可用的管理员时流程
	// 拦住），也是任务超时转交、自动任务进死信时的通知对象。
	Admins []string `json:"admins,omitempty"`
}

// Graph 流程定义（有向图）。零值不可用，经 ParseGraph 构造。
type Graph struct {
	Nodes    []Node   `json:"nodes"`
	Edges    []Edge   `json:"edges"`
	Settings Settings `json:"settings"`

	nodes    map[string]*Node
	out      map[string][]*Edge // 出边，按 (priority, id) 排序
	in       map[string]int     // 入度
	regions  map[string]string  // 节点 → 所在并行区域签名（包围它的「分叉网关#分支序号」集合）
	programs map[string]*condition
}

// Issue 一条校验问题：NodeID / EdgeID 指向出问题的元素（可为空），Code 为稳定的
// 机器可读码（前端据此本地化），Message 为英文说明。
type Issue struct {
	NodeID  string
	EdgeID  string
	Code    string
	Message string
}

// ParseGraph 解析流程定义 JSON 并建立索引（不做语义校验，见 Validate）。
func ParseGraph(raw []byte) (*Graph, error) {
	var g Graph
	if err := json.Unmarshal(raw, &g); err != nil {
		return nil, fmt.Errorf("parse workflow graph: %w", err)
	}
	g.index()
	return &g, nil
}

// index 建立节点 / 出边 / 入度索引。重复 ID 时后者不覆盖前者（由 Validate 报告）。
func (g *Graph) index() {
	g.nodes = make(map[string]*Node, len(g.Nodes))
	for i := range g.Nodes {
		n := &g.Nodes[i]
		if _, dup := g.nodes[n.ID]; !dup {
			g.nodes[n.ID] = n
		}
	}
	g.out = make(map[string][]*Edge, len(g.Nodes))
	g.in = make(map[string]int, len(g.Nodes))
	for i := range g.Edges {
		e := &g.Edges[i]
		g.out[e.Source] = append(g.out[e.Source], e)
		g.in[e.Target]++
	}
	for _, edges := range g.out {
		slices.SortStableFunc(edges, func(a, b *Edge) int {
			return cmp.Or(cmp.Compare(a.Priority, b.Priority), strings.Compare(a.ID, b.ID))
		})
	}
}

// UsesRule 报告流程图里是否有节点（人工任务或抄送）用到了给定类型的处理人规则。
func (g *Graph) UsesRule(kind string) bool {
	return g.anyRule(func(r AssigneeRule) bool { return r.Kind == kind })
}

func (g *Graph) anyRule(match func(AssigneeRule) bool) bool {
	for i := range g.Nodes {
		if a := g.Nodes[i].Assignee; a != nil && slices.ContainsFunc(a.Rules, match) {
			return true
		}
	}
	return false
}

// HandlerDeptUse 一份流程图对「处理部门」的用法：用到了哪些规则。业务域据此在允许发起之前确认处理部门
// 配置了、并且找得到人。
type HandlerDeptUse struct {
	// Leader 用到了「处理部门的负责人」。
	Leader bool
	// Members 用到了「处理部门的成员」且不含下级部门；MembersWithSub 用到了且含下级部门。
	Members        bool
	MembersWithSub bool
}

// Any 报告流程是否用到了处理部门。
func (u HandlerDeptUse) Any() bool { return u.Leader || u.Members || u.MembersWithSub }

// HandlerDeptUse 流程图对处理部门的用法。
func (g *Graph) HandlerDeptUse() HandlerDeptUse {
	return HandlerDeptUse{
		Leader:         g.UsesRule(RuleHandlerDeptLeader),
		Members:        g.anyRule(func(r AssigneeRule) bool { return r.Kind == RuleHandlerDeptMember && !r.IncludeSub }),
		MembersWithSub: g.anyRule(func(r AssigneeRule) bool { return r.Kind == RuleHandlerDeptMember && r.IncludeSub }),
	}
}

// Node 按 ID 取节点；不存在返回 nil。返回值只读。
func (g *Graph) Node(id string) *Node { return g.nodes[id] }

// paired 报告节点类型是否为须成对出现的网关（并行 / 包容）。
func paired(nodeType string) bool {
	return nodeType == NodeParallel || nodeType == NodeInclusive
}

// isFork 报告节点是否为分叉（并行 / 包容网关且出边 > 1）。
func (g *Graph) isFork(n *Node) bool {
	return paired(n.Type) && len(g.out[n.ID]) > 1
}

// isWait 报告节点是否为「到达后停下、由作业或信号唤醒」的等待点。
func isWait(nodeType string) bool {
	return nodeType == NodeTimer || nodeType == NodeService || nodeType == NodeSubProcess
}

// SameRegion 报告两个节点是否处于同一并行区域（位于完全相同的一组并行分支之内；
// 同一分叉下的不同分支属于不同区域）。
// 只有同一区域内的节点之间才允许跳转 / 退回：跨区域移动执行位置会破坏并行配对。
func (g *Graph) SameRegion(a, b string) bool {
	return g.regions[a] == g.regions[b]
}

// Validate 校验流程定义；返回全部问题（空 = 合法）。校验通过后图可安全执行：
// 表达式已编译、并行区域已计算。
