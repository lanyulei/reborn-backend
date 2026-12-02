package biz

import (
	"context"
	"slices"
	"time"

	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/go-kratos/kratos/v3/errors"
)

// 实例状态（workflow_instance.status）。
type Directory interface {
	// ActiveUserIDs 过滤出存在且为可用状态的用户，保持入参顺序并去重。
	ActiveUserIDs(ctx context.Context, ids []string) ([]string, error)
	// UserIDsByRoles 持有任一给定角色（启用）的全部可用用户。
	UserIDsByRoles(ctx context.Context, roleCodes []string) ([]string, error)
	// DeptLeaderIDs 部门负责人：从 deptID 向上第 level 级部门（1 = 自身）取可用的负责人
	// （排除 exclude）；该级为空则继续向上，直到根部门。部门不存在返回空。
	DeptLeaderIDs(ctx context.Context, deptID string, level int, exclude string) ([]string, error)
}

// MemberDirectory Directory 的可选能力：部门的可用成员（includeSub 时连同全部下级部门的成员）。部门成员
// 规则靠它；组织目录没有提供时这些规则解析为空（人工任务缺省拦住）。
type MemberDirectory interface {
	DeptMemberIDs(ctx context.Context, deptID string, includeSub bool) ([]string, error)
}

// Execution 对一个实例执行一条命令的上下文。非并发安全：调用方须持有实例行锁。
type Execution struct {
	g       *Graph
	s       *State
	dir     Directory
	proxies Proxies
	duty    Duty
	admins  Admins
	cal     *Calendar
	now     time.Time
	steps   int
	// trace 非空时在每到达一个节点时回调（模拟运行据此记录路径）。
	trace func(n *Node)
	// approveGuard 非空时，系统在任务超时要「自动同意」之前先问一遍业务域（与人工同意同一道
	// 校验）；返回业务错误即不自动同意，改为提醒处理人。
	approveGuard func(ctx context.Context, n *Node) error
	// memo 非空时按节点记住解析出的处理人（模拟运行用：变量与组织在一次模拟里不变，回路
	// 反复经过同一节点不必重复查目录）。
	memo map[string][]string
}

// WithApproveGuard 设置超时自动同意之前的业务校验。
func (x *Execution) WithApproveGuard(guard func(ctx context.Context, n *Node) error) *Execution {
	x.approveGuard = guard
	return x
}

// Proxies 代理设置：给定用户在 at 时刻生效的代理人（用户 → 代理人）；没有设置的不在结果中。
type Proxies interface {
	ActiveProxies(ctx context.Context, userIDs []string, at time.Time) (map[string]string, error)
}

// Duty 值班查询端口（由值班域实现）：值班人规则据此取人。
type Duty interface {
	// OnDuty 值班表 scheduleID 在 at 时刻的主、备值班人（用户 ID；替班的取替班人）。值班表
	// 不存在、已停用或那一刻没有排班返回空，不报错。
	OnDuty(ctx context.Context, scheduleID string, at time.Time) ([]string, error)
}

// WithDuty 启用值班人规则；不启用时该规则解析为空。
func (x *Execution) WithDuty(d Duty) *Execution {
	x.duty = d
	return x
}

// Admins 系统管理员查询端口（由 system 域实现）：「系统管理员」审批人规则据此取人。
type Admins interface {
	// AdminUserIDs 当前全部可用的超级管理员 ID（存在、启用、未删除），按 ID 排序。
	AdminUserIDs(ctx context.Context) ([]string, error)
}

// WithAdmins 启用「系统管理员」审批人规则；不启用时该规则解析为空。
func (x *Execution) WithAdmins(a Admins) *Execution {
	x.admins = a
	return x
}

// WithProxies 启用代理设置：新产生的待办席位落到代理人头上。
func (x *Execution) WithProxies(p Proxies) *Execution {
	x.proxies = p
	return x
}

// WithCalendar 设置工作日历：按工作时间计的时限据此推算（未设置时按自然时间）。
func (x *Execution) WithCalendar(c *Calendar) *Execution {
	x.cal = c
	return x
}

// NewExecution 构造执行上下文并记录状态基线；g 须已通过 Validate（只做撤回 / 终止时
// 可为 nil），s 须在实例行锁内读出。
func NewExecution(g *Graph, s *State, dir Directory, now time.Time) *Execution {
	s.snapshot()
	return &Execution{g: g, s: s, dir: dir, now: now.UTC()}
}

func (x *Execution) history(n *Node, taskID, action, operator, comment string, detail map[string]any) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	h := &History{ID: id, TaskID: taskID, Action: action, Operator: operator, Comment: comment, Detail: detail, CreateTime: x.now}
	if n != nil {
		h.NodeID, h.NodeName = n.ID, n.Name
	}
	x.s.Histories = append(x.s.Histories, h)
	return nil
}

func (x *Execution) notify(kind string, t *Task, recipients []string) {
	if len(recipients) == 0 {
		return
	}
	n := &Notice{Kind: kind, Recipients: recipients}
	if t != nil {
		n.TaskID, n.NodeName = t.ID, t.NodeName
	}
	x.s.Notices = append(x.s.Notices, n)
}

func (x *Execution) newToken(nodeID, scope string) (*Token, error) {
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	t := &Token{ID: id, NodeID: nodeID, Status: TokenActive, Scope: scope}
	x.s.Tokens = append(x.s.Tokens, t)
	return t, nil
}

// Start 发起流程：在开始节点放置执行位置并推进到第一个等待点。
func (x *Execution) Start(ctx context.Context) error {
	var start *Node
	for i := range x.g.Nodes {
		if x.g.Nodes[i].Type == NodeStart {
			start = &x.g.Nodes[i]
			break
		}
	}
	if err := x.history(start, "", ActionStart, x.s.Instance.Initiator, "", nil); err != nil {
		return err
	}
	token, err := x.newToken(start.ID, "")
	if err != nil {
		return err
	}
	return x.advance(ctx, token)
}

// advance 从 token 当前节点起推进，直到到达等待点（人工任务 / 汇聚未齐 / 定时、自动任务、
// 子流程节点）或流程结束。
func (x *Execution) advance(ctx context.Context, token *Token) error {
	for {
		if x.steps++; x.steps > maxAdvanceSteps {
			return ErrInstanceLimit
		}
		n := x.g.Node(token.NodeID)
		out := x.g.out[n.ID]
		if x.trace != nil {
			x.trace(n)
		}
		switch n.Type {
		case NodeStart:
			token.NodeID = out[0].Target
		case NodeUserTask:
			created, err := x.openTask(ctx, token, n)
			if err != nil {
				return err
			}
			if created {
				return nil
			}
			token.NodeID = out[0].Target // 处理人为空：跳过
		case NodeCC:
			if err := x.sendCC(ctx, token, n); err != nil {
				return err
			}
			token.NodeID = out[0].Target
		case NodeExclusive:
			e, err := x.choose(n, out)
			if err != nil {
				return err
			}
			token.NodeID = e.Target
		case NodeParallel:
			if x.g.in[n.ID] > 1 { // 汇聚：等齐全部分支
				token.Status = TokenWaiting
				var waiting []*Token
				for _, t := range x.s.Tokens {
					if t.NodeID == n.ID && t.Status == TokenWaiting {
						waiting = append(waiting, t)
					}
				}
				if len(waiting) < x.g.in[n.ID] {
					return nil
				}
				for _, t := range waiting {
					t.Status = TokenDone
				}
				merged, err := x.newToken(n.ID, token.Scope)
				if err != nil {
					return err
				}
				token = merged
			}
			if len(out) == 1 {
				token.NodeID = out[0].Target
				continue
			}
			return x.fork(ctx, token, out, token.Scope) // 分叉：每条出边一个新的执行位置
		case NodeInclusive:
			if x.g.in[n.ID] > 1 { // 汇聚：等齐这一次被激活的分支
				merged, err := x.joinInclusive(token, n)
				if err != nil || merged == nil {
					return err
				}
				token = merged
			}
			if len(out) == 1 {
				token.NodeID = out[0].Target
				continue
			}
			chosen, err := x.chooseAll(n, out)
			if err != nil {
				return err
			}
			return x.fork(ctx, token, chosen, pushScope(token.Scope, token.ID, len(chosen)))
		case NodeTimer:
			wait, err := x.openTimer(token, n)
			if err != nil {
				return err
			}
			if wait {
				return nil
			}
			token.NodeID = out[0].Target
		case NodeService:
			return x.addJob(&Job{Kind: JobService, NodeID: n.ID, TokenID: token.ID, Payload: map[string]any{"webhookId": n.Service.WebhookID}})
		case NodeSubProcess:
			x.s.Spawns = append(x.s.Spawns, &Spawn{NodeID: n.ID, TokenID: token.ID, DefinitionKey: n.SubProcess.DefinitionKey})
			return x.history(n, "", ActionSubProcess, "", "", map[string]any{"definitionKey": n.SubProcess.DefinitionKey})
		case NodeEnd:
			token.Status = TokenDone
			if x.hasLiveToken() {
				// 发布校验保证结束节点不在并行分支内，到达结束时不应还有别的执行位置；
				// 出现即说明流程图不成块结构，拒绝继续而不是留下一个半结束的实例。
				// 确定性的定义问题（重试也不会成功）：按冲突类错误返回，作业执行器据此直接转死信。
				return errors.Conflict(ErrInstanceLimit.Reason, "workflow reached its end with live branches; the definition is not block-structured")
			}
			return x.finish(InstanceCompleted, n, ActionComplete, "", "")
		}
	}
}

// autoSkip 记一次自动跳过；累计超过上限返回 ErrInstanceLimit。
func (x *Execution) autoSkip() error {
	if x.s.Instance.AutoSkips++; x.s.Instance.AutoSkips > maxAutoSkips {
		return ErrInstanceLimit
	}
	return nil
}

func (x *Execution) hasLiveToken() bool {
	return slices.ContainsFunc(x.s.Tokens, func(t *Token) bool { return t.Status != TokenDone })
}

// choose 排他网关选路：按优先级取第一条条件为真的出边，否则走默认分支。条件求值
// 出错（变量缺失、类型不符、成本超限）视为不命中——流程不会因表单数据异常而卡死，
// 发布校验保证多分支网关恒有默认分支。出错的条件记入历史（ActionConditionError），
// 让「为什么走了默认分支」有迹可查。
func (x *Execution) choose(n *Node, out []*Edge) (*Edge, error) {
	if len(out) == 1 {
		return out[0], nil
	}
	vars := x.vars()
	var (
		def    *Edge
		failed []any
	)
	for _, e := range out {
		if e.IsDefault {
			def = e
			continue
		}
		if prog := x.g.programs[e.ID]; prog != nil {
			ok, err := prog.eval(vars)
			if err == nil && ok {
				return e, x.conditionErrors(n, failed)
			}
			if err != nil {
				failed = append(failed, map[string]any{"edge": e.ID, "error": truncate(err.Error(), maxConditionError)})
			}
		}
	}
	return def, x.conditionErrors(n, failed)
}

// maxConditionError 记入历史的单条条件求值错误的字节上限。
const maxConditionError = 200

// conditionErrors 把一次网关选路里求值出错的条件记入历史；没有出错的不记。
func (x *Execution) conditionErrors(n *Node, failed []any) error {
	if len(failed) == 0 {
		return nil
	}
	return x.history(n, "", ActionConditionError, "", "", map[string]any{"edges": failed})
}

// resolve 解析节点的处理人：各规则结果取并集、过滤为可用用户；为空时按 onEmpty 处置（见 blockIfEmpty）：
// 人工任务只有明确选了 skip 才以空结果交给调用方跳过，其余情况返回 ErrNoAssignee；抄送节点没有收件人时
// 照旧返回空。
