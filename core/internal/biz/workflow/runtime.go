package biz

import (
	"bytes"
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"time"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"

	"github.com/go-kratos/kratos/v3/errors"
)

type RuntimeUsecase struct {
	defs      *DefinitionUsecase
	store     InstanceStore
	reader    InstanceReader
	dir       Directory
	users     Users
	txs       txrun.Manager
	notify    biznotify.NotificationWriter
	listeners Listeners
	viewers   Viewers
	lookup    InstanceLookup
	proxies   Proxies
	calendar  *CalendarUsecase
	// duty 值班查询（值班人规则）；nil = 该规则解析为空。
	duty Duty
	// admins 系统管理员查询（「系统管理员」审批人规则）；nil = 该规则解析为空。
	admins Admins
}

// RuntimeDeps 流程运行时用例的依赖。
type RuntimeDeps struct {
	Defs      *DefinitionUsecase
	Store     InstanceStore
	Reader    InstanceReader
	Lookup    InstanceLookup
	Dir       Directory
	Users     Users
	Proxies   Proxies
	Calendar  *CalendarUsecase
	Txs       txrun.Manager
	Notify    biznotify.NotificationWriter
	Listeners Listeners
	Viewers   Viewers
	Duty      Duty
	Admins    Admins
}

// NewRuntimeUsecase new a RuntimeUsecase.
func NewRuntimeUsecase(d RuntimeDeps) *RuntimeUsecase {
	return &RuntimeUsecase{
		defs: d.Defs, store: d.Store, reader: d.Reader, lookup: d.Lookup, dir: d.Dir, users: d.Users, proxies: d.Proxies,
		calendar: d.Calendar, txs: d.Txs, notify: d.Notify, listeners: d.Listeners, viewers: d.Viewers, duty: d.Duty, admins: d.Admins,
	}
}

// exec 构造一条命令的执行上下文：带上代理设置与当前的工作日历。
func (uc *RuntimeUsecase) exec(ctx context.Context, g *Graph, s *State) (*Execution, error) {
	cal, err := uc.calendar.Current(ctx)
	if err != nil {
		return nil, err
	}
	x := NewExecution(g, s, uc.dir, time.Now()).WithProxies(uc.proxies).WithCalendar(cal).WithDuty(uc.duty).WithAdmins(uc.admins)
	// 超时自动同意与人工同意走同一道业务校验（登记的监听器实现了 Guard 时）。
	if guard, ok := uc.business(&s.Instance).(Guard); ok {
		x.WithApproveGuard(func(ctx context.Context, n *Node) error {
			return guard.BeforeApprove(ctx, txrun.FromContext(ctx), &s.Instance, n, "")
		})
	}
	return x, nil
}

// syncOwned 命令执行前，把业务对象名下的变量校准为业务对象上的当前值（见 VariableOwner）。
// 只对进行中的实例做：已结束的实例不再流转，变量保持结束时的样子。
func (uc *RuntimeUsecase) syncOwned(ctx context.Context, x *Execution, s *State) error {
	in := &s.Instance
	owner, ok := uc.business(in).(VariableOwner)
	if !ok || in.Status != InstanceRunning {
		return nil
	}
	current, err := owner.CurrentVariables(ctx, txrun.FromContext(ctx), in)
	if err != nil {
		return err
	}
	if current, err = normalizeVariables(current); err != nil {
		return err
	}
	diff := map[string]any{}
	for name, v := range current {
		old, has := in.Variables[name]
		if (v == nil && old == nil) || (has && reflect.DeepEqual(old, v)) {
			continue
		}
		diff[name] = v
	}
	return x.mergeVars(diff)
}

// business 实例所属业务域登记的监听器：按根流程所挂的业务对象找（子流程自己不挂业务对象）；
// 没有业务对象或未登记返回 nil。
func (uc *RuntimeUsecase) business(in *Instance) Listener {
	if in.RootBusinessType == "" {
		return nil
	}
	return uc.listeners[in.RootBusinessType]
}

// checkVariables 校验流程变量可序列化、不超过大小上限，且不含 NUL 字符（PostgreSQL 的
// jsonb / text 不接受 \u0000，放进去会在落库时报错）。
func checkVariables(vars map[string]any) error {
	_, err := normalizeVariables(vars)
	return err
}

// normalizeVariables 校验流程变量（同 checkVariables）并规整为 JSON 取值：数字一律是
// float64、数组是 []any——与之后每条命令从库里读回的类型完全一致。不规整的话，发起那一条
// 命令里变量还带着 Go 的整数类型，条件表达式（CEL 不做隐式数值转换）在发起时与之后会得出
// 不同的结果。nil 原样返回。
func normalizeVariables(vars map[string]any) (map[string]any, error) {
	if vars == nil {
		return nil, nil
	}
	raw, err := json.Marshal(vars)
	if err != nil || len(raw) > maxVariablesBytes || bytes.Contains(raw, []byte(`\u0000`)) {
		return nil, ErrVariablesInvalid
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, ErrVariablesInvalid
	}
	return out, nil
}

// clean 去掉文本里的 NUL 字符（同上，text 列不接受）。
func clean(s string) string {
	return strings.ReplaceAll(s, "\x00", "")
}

// Start 发起一个独立流程（自开事务）。
func (uc *RuntimeUsecase) Start(ctx context.Context, p StartParams) (*Instance, error) {
	var in *Instance
	run := func() error {
		return uc.txs.WithinTx(ctx, func(tx txrun.Tx) error {
			var err error
			in, err = uc.StartTx(ctx, tx, p)
			return err
		})
	}
	err := run()
	if errors.Is(err, ErrBusinessDuplicate) && p.RequestID != "" {
		// 同一幂等键的并发请求抢先落库：对方已提交，再来一次即可按幂等键读到首次发起的实例
		// （若撞的是业务对象的唯一约束，重试仍会得到同一个错误）。
		err = run()
	}
	return in, err
}

// StartTx 在调用方事务内发起流程（跨域窄接口：业务域在自己的写事务里发起，业务
// 提交 = 流程已发起）。流程可能在发起时即走到结束（全部节点被跳过），监听器照常触发。
func (uc *RuntimeUsecase) StartTx(ctx context.Context, tx txrun.Tx, p StartParams) (*Instance, error) {
	return uc.start(ctx, tx, p, nil)
}

// start 发起流程；parent 非空时发起的是子流程（继承父流程的发起部门，不再校验归属）。
func (uc *RuntimeUsecase) start(ctx context.Context, tx txrun.Tx, p StartParams, parent *Instance) (*Instance, error) {
	// 事务内的只读查询（定义、组织目录）复用事务连接，不额外占用连接池。
	ctx = txrun.NewContext(ctx, tx)
	vars, err := normalizeVariables(p.Variables)
	if err != nil {
		return nil, err
	}
	if p.RequestID != "" {
		existing, err := uc.store.FindByRequestTx(ctx, tx, p.Initiator, p.RequestID)
		if err != nil || existing != nil {
			return existing, err
		}
	}
	if (p.BusinessType == "") != (p.BusinessID == "") {
		return nil, ErrVariablesInvalid
	}
	def, err := uc.defs.published(ctx, p.DefinitionKey)
	if err != nil {
		return nil, err
	}
	g, err := uc.defs.graph(ctx, def.PublishedVersionID)
	if err != nil {
		return nil, err
	}
	dept := strings.ToLower(p.InitiatorDept)
	if parent == nil {
		primary, all, err := uc.users.PrimaryDept(ctx, p.Initiator)
		if err != nil {
			return nil, err
		}
		switch {
		case dept == "":
			dept = primary
		case !slices.Contains(all, dept):
			return nil, errors.BadRequest(ErrVariablesInvalid.Reason, "initiator department must be one of the initiator's departments")
		}
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	// 标题去掉 NUL 后可能为空（通知域不接受空标题，之后每条通知都会失败）：退回流程名称。
	title := strings.TrimSpace(clean(p.Title))
	if title == "" {
		title = def.Name
	}
	s := &State{Instance: Instance{
		ID: id, DefinitionID: def.ID, DefinitionKey: def.Key, DefinitionName: def.Name,
		VersionID: def.PublishedVersionID, Version: def.PublishedVersion,
		BusinessType: p.BusinessType, BusinessID: p.BusinessID, Title: title,
		Initiator: p.Initiator, InitiatorDept: dept, Status: InstanceRunning,
		Variables: vars, StartTime: now, ClientID: p.clientID,
		RootID: id, RootBusinessType: p.BusinessType, RootBusinessID: p.BusinessID,
		FormKey: p.FormKey,
	}}
	if parent != nil {
		in := &s.Instance
		in.ParentInstanceID, in.Depth = parent.ID, parent.Depth+1
		in.ParentNodeID, in.ParentTokenID = p.parentNodeID, p.parentTokenID
		// 子流程继承根流程的业务对象引用与接入凭据（自己不挂业务对象）。
		in.RootID, in.RootBusinessType, in.RootBusinessID = parent.RootID, parent.RootBusinessType, parent.RootBusinessID
		in.ClientID = parent.ClientID
		// 子流程的处理人面对的是根流程的那张表单。
		in.FormKey = parent.FormKey
	}
	x, err := uc.exec(ctx, g, s)
	if err != nil {
		return nil, err
	}
	if err := x.Start(ctx); err != nil {
		return nil, err
	}
	if err := uc.store.CreateTx(ctx, tx, s, p.RequestID); err != nil {
		return nil, err
	}
	if err := uc.after(ctx, tx, s); err != nil {
		return nil, err
	}
	return &s.Instance, nil
}

// spawn 发起本次命令到达的子流程节点各自的子流程（同一事务）。子流程继承父流程的标题、
// 发起人、发起部门与流程变量；自己不挂业务对象（实例结束的监听只对顶层流程触发），
// 但带着根流程的业务对象引用。
func (uc *RuntimeUsecase) spawn(ctx context.Context, tx txrun.Tx, s *State) error {
	spawns := s.Spawns
	s.Spawns = nil
	in := &s.Instance
	for _, sp := range spawns {
		if in.Depth+1 > maxSubProcessDepth {
			return ErrSubProcessUnavailable
		}
		_, err := uc.start(ctx, tx, StartParams{
			DefinitionKey: sp.DefinitionKey, Title: in.Title, Initiator: in.Initiator, InitiatorDept: in.InitiatorDept,
			Variables: nonNilVars(in.Variables), parentNodeID: sp.NodeID, parentTokenID: sp.TokenID,
		}, in)
		if errors.Is(err, ErrDefinitionNotFound) || errors.Is(err, ErrDefinitionUnavailable) || errors.Is(err, ErrVersionInvalid) {
			return ErrSubProcessUnavailable
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// command 对一个实例执行一条写命令的公共骨架。needGraph=false 用于撤回 / 终止：它们
// 不推进流程，不依赖流程图——即便某个历史版本的流程图已无法通过当前的校验规则，
// 实例仍然可以被结束。
func (uc *RuntimeUsecase) command(ctx context.Context, instanceID string, needGraph bool, fn func(ctx context.Context, x *Execution) error) (int32, error) {
	var status int32
	err := uc.txs.WithinTx(ctx, func(tx txrun.Tx) error {
		ctx := txrun.NewContext(ctx, tx)
		s, err := uc.store.LoadForUpdateTx(ctx, tx, instanceID)
		if err != nil {
			return err
		}
		var g *Graph
		if needGraph {
			if g, err = uc.defs.graph(ctx, s.Instance.VersionID); err != nil {
				return err
			}
		}
		x, err := uc.exec(ctx, g, s)
		if err != nil {
			return err
		}
		if err := uc.syncOwned(ctx, x, s); err != nil {
			return err
		}
		if err := fn(ctx, x); err != nil {
			return err
		}
		if err := uc.store.SaveTx(ctx, tx, s); err != nil {
			return err
		}
		status = s.Instance.Status
		return uc.after(ctx, tx, s)
	})
	return status, err
}

// taskCommand 按任务 ID 定位实例后执行命令。
func (uc *RuntimeUsecase) taskCommand(ctx context.Context, taskID string, fn func(ctx context.Context, x *Execution) error) (int32, error) {
	instanceID, err := uc.reader.InstanceIDOfTask(ctx, taskID)
	if err != nil {
		return 0, err
	}
	return uc.command(ctx, instanceID, true, fn)
}

// after 命令成功后的同事务收尾：发起子流程、直插通知事件、触发业务监听器。
func (uc *RuntimeUsecase) after(ctx context.Context, tx txrun.Tx, s *State) error {
	if err := uc.spawn(ctx, tx, s); err != nil {
		return err
	}
	in := &s.Instance
	for _, n := range s.Notices {
		body := events.WorkflowInstance{
			InstanceID: in.ID, Title: in.Title, DefinitionName: in.DefinitionName,
			NodeName: n.NodeName, TaskID: n.TaskID, Status: in.Status,
			Initiator: in.Initiator, BusinessType: in.RootBusinessType, BusinessID: in.RootBusinessID,
		}
		var payload events.Payload = events.WorkflowTaskAssigned{WorkflowInstance: body}
		switch n.Kind {
		case NoticeTaskCC:
			payload = events.WorkflowTaskCC{WorkflowInstance: body}
		case NoticeInstanceFinished:
			payload = events.WorkflowInstanceFinished{WorkflowInstance: body}
		case NoticeTaskRemind:
			payload = events.WorkflowTaskRemind{WorkflowInstance: body}
		case NoticeServiceFailed:
			payload = events.WorkflowServiceFailed{WorkflowInstance: body}
		}
		// 不带 GroupKey：通知域对带分组键的事件可以按路由配置做聚合，聚合后的摘要只发给路由
		// 自己的收件人——事件显式指定的处理人会被丢掉。这些通知都是发给特定的人的。
		for chunk := range slices.Chunk(n.Recipients, notifyChunk) {
			if _, err := uc.notify.NotifyEvent(ctx, tx, biznotify.Notice{
				BizID: biznotify.DefaultBizID, Severity: severityInfo,
				Title: truncate(in.Title, maxNoticeTitle), Payload: payload, Recipients: chunk,
			}); err != nil {
				return err
			}
		}
	}
	// 以「已完成」结束的业务流程：在这里（同一事务）统计审批证据挂到实例上，监听器与发起方（StartTx 的
	// 调用者，流程可能发起即结束）据此判定这次「通过」算不算数。不依赖有没有登记监听器。
	if in.Status == InstanceCompleted && in.BusinessType != "" {
		ev, err := uc.approvalOf(ctx, tx, in)
		if err != nil {
			return err
		}
		in.Approval = ev
	}
	l := uc.business(in)
	if l == nil {
		return nil
	}
	if p, ok := l.(ProgressListener); ok {
		for _, h := range s.Histories {
			if h.Operator != "" && h.Operator != in.Initiator && progressActions[h.Action] {
				if err := p.OnInstanceProgress(ctx, tx, in, h.CreateTime); err != nil {
					return err
				}
				break
			}
		}
	}
	// 实例结束的监听只对挂着业务对象的顶层流程触发（子流程结束不等于业务对象结束）。
	if in.Status != InstanceRunning && in.BusinessType != "" {
		return l.OnInstanceFinished(ctx, tx, in)
	}
	return nil
}

// approvalOf 统计实例所挂业务对象的审批证据（同一事务：刚被跳过的环节此时尚未提交，另开连接读不到）。
// 仓储不具备该能力时返回 nil（单元测试里的内存桩）；读取失败返回错误——整条命令回滚，无法证明有人审批过
// 就不能让业务对象落成「已批准」。
func (uc *RuntimeUsecase) approvalOf(ctx context.Context, tx txrun.Tx, in *Instance) (*ApprovalEvidence, error) {
	r, ok := uc.lookup.(ApprovalEvidenceReader)
	if !ok {
		return nil, nil
	}
	ev, err := r.ApprovalEvidenceTx(ctx, tx, in.BusinessType, in.BusinessID, in.Initiator)
	if err != nil {
		return nil, err
	}
	return &ev, nil
}

// progressActions 算作「处理人已响应」的动作。
var progressActions = map[string]bool{
	ActionApprove: true, ActionReject: true, ActionReturn: true, ActionTransfer: true,
	ActionAddSign: true, ActionDelegate: true, ActionReply: true,
}

// guard 同意之前询问业务域（登记的监听器实现了 Guard 时）。只对确有待处理席位的人询问：
// 不是处理人的请求由引擎自己拒绝，不该先拿到业务侧的提示。
func (uc *RuntimeUsecase) guard(ctx context.Context, x *Execution, taskID, userID string) error {
	in := x.Instance()
	g, ok := uc.business(in).(Guard)
	if !ok {
		return nil
	}
	n := x.TaskNode(taskID)
	if _, seated := x.SeatPermissions(userID); n == nil || !seated {
		return nil // 任务不存在、不是处理人等情况交给引擎自己报错
	}
	return g.BeforeApprove(ctx, txrun.FromContext(ctx), in, n, userID)
}

// ownedIn 报告外部写入的变量 vars 里，哪些归实例所属的业务对象所有（见 VariableOwner）；
// 业务域未声明时为空。结果按变量名升序。
func (uc *RuntimeUsecase) ownedIn(ctx context.Context, in *Instance, vars map[string]any) ([]string, error) {
	owner, ok := uc.business(in).(VariableOwner)
	if !ok || len(vars) == 0 {
		return nil, nil
	}
	owned, err := owner.OwnedVariables(ctx, txrun.FromContext(ctx), in)
	if err != nil {
		return nil, err
	}
	var hit []string
	for _, name := range owned {
		if _, sent := vars[name]; sent {
			hit = append(hit, name)
		}
	}
	slices.Sort(hit)
	return slices.Compact(hit), nil
}

// Amend 由当前处理人修改流程变量：userID 须有待处理的任务——在 instanceID 这个实例上，或在
// 它所在流程树的某个子流程上（此时锁的是他任务所在的那个实例）。fn 在锁住该实例行的事务内
// 被调用，拿到他在整棵流程树上待处理任务所在节点的字段权限并集（字段码 → hidden /
// readonly / editable / required），返回要并入流程变量的键值（业务域在 fn 里同事务更新
// 自己的数据）。父子实例各有一份变量：这里只写被锁的那个实例，树上其它实例在各自的下一条
// 命令执行前按业务对象校准（见 VariableOwner.CurrentVariables）。
