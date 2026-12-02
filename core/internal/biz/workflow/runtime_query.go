package biz

import (
	"context"
	"encoding/json"
	"maps"
	"slices"

	"github.com/lanyulei/reborn/backend/kit/paging"

	"github.com/go-kratos/kratos/v3/errors"
)

type InstanceDetail struct {
	State *State
	Graph json.RawMessage
	// MyTaskID 查看者当前可处理的任务；没有为空。
	MyTaskID string
	// Names 涉及用户的显示名。
	Names map[string]string
	// Children 由子流程节点发起的子流程。
	Children []*ChildRef
	// Signals 实例正停在其上、等待外部信号的定时节点。
	Signals []SignalWait
}

// SignalWait 一个正在等待外部信号的定时节点。
type SignalWait struct {
	NodeID string
	Signal string
}

// involved 报告用户是否参与了实例：发起人、当前或曾经处理过的处理人、抄送人。被取消
// 席位的人（改派走、任务被他人处理而未轮到）没有参与，不因此获得查看权。
func involved(s *State, userID string) bool {
	if s.Instance.Initiator == userID {
		return true
	}
	for _, t := range s.Tasks {
		if slices.ContainsFunc(t.Assignees, func(a *TaskAssignee) bool {
			// 被代理人也算参与者：代理人替他处理的待办，他本人可以查看。
			return (a.UserID == userID || a.OnBehalf == userID) && a.Status != AssigneeCancelled
		}) {
			return true
		}
	}
	return false
}

// seatedOnAncestors 报告查看者是否在子流程的某个祖先实例（父实例及其上级，直到根流程）上
// 处理过或抄送过任务（席位未被取消，被代理人也算）。发起人不必另查：子流程的发起人继承自
// 父流程，involved 已判过。只对子流程实例成立；祖先链按 parent_instance_id 逐级上溯，步数
// 以嵌套深度为界。
func (uc *RuntimeUsecase) seatedOnAncestors(ctx context.Context, in *Instance, userID string) (bool, error) {
	if in.ParentInstanceID == "" {
		return false, nil
	}
	refs, err := uc.lookup.SeatsInTree(ctx, in.ID, userID)
	if err != nil || len(refs) == 0 {
		return false, err
	}
	seated := make(map[string]struct{}, len(refs))
	for _, ref := range refs {
		seated[ref.InstanceID] = struct{}{}
	}
	for id, left := in.ParentInstanceID, in.Depth; id != "" && left > 0; left-- {
		if _, ok := seated[id]; ok {
			return true, nil
		}
		if id == in.RootID {
			return false, nil
		}
		parent, err := uc.lookup.GetInstance(ctx, id)
		if errors.Is(err, ErrInstanceNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		id = parent.ParentInstanceID
	}
	return false, nil
}

// Get 查询实例详情。viewAll=false 时只有参与者（发起人 / 处理人 / 抄送人）以及业务域
// 放行的人可看；不挂业务对象时，在祖先实例上有席位的查看者可以打开子流程的详情（只读）。
func (uc *RuntimeUsecase) Get(ctx context.Context, instanceID, userID string, viewAll bool) (*InstanceDetail, error) {
	s, err := uc.reader.Load(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	if !viewAll && !involved(s, userID) {
		// 子流程按根流程所挂的业务对象询问业务域（工单的管理视图、同一张工单上的其他参与者）。
		viewer := uc.viewers[s.Instance.RootBusinessType]
		if viewer == nil || s.Instance.RootBusinessType == "" {
			// 没有业务域的查看规则可问（不挂业务对象的独立流程）：只按本实例的参与关系判，父流程里
			// 处理过任务的人在子流程上没有席位，会被拒在子流程详情之外。子流程是父流程的一部分，
			// 他在祖先实例上的席位同样放行；只放行查看，写操作仍只认本实例上的待处理席位。
			ok, err := uc.seatedOnAncestors(ctx, &s.Instance, userID)
			if err != nil {
				return nil, err
			}
			if !ok {
				return nil, ErrInstanceForbidden
			}
		} else if ok, err := viewer.CanViewInstance(ctx, userID, s.Instance.RootBusinessID); err != nil {
			return nil, err
		} else if !ok {
			return nil, ErrInstanceForbidden
		}
	}
	graph, err := uc.defs.GraphJSON(ctx, s.Instance.VersionID)
	if err != nil {
		return nil, err
	}
	// 查看者不是发起人、也没有管理视图：他若在流程树上有席位（处理人 / 抄送人），节点上对他
	// 隐藏的表单字段在流程变量里同样不给看。流程图已无法解析时判断不了，整份变量都不给。
	if !viewAll && s.Instance.Initiator != userID && len(s.Instance.Variables) > 0 {
		fa, err := uc.formAccess(ctx, instanceID, userID, s)
		if err != nil {
			return nil, err
		}
		switch {
		case fa.HideAll:
			s.Instance.Variables = map[string]any{}
		case len(fa.Hidden) > 0:
			vars := maps.Clone(s.Instance.Variables)
			for _, field := range fa.Hidden {
				delete(vars, field)
			}
			s.Instance.Variables = vars
		}
	}
	d := &InstanceDetail{State: s, Graph: graph}
	if d.Children, err = uc.lookup.Children(ctx, instanceID); err != nil {
		return nil, err
	}
	// 等信号的定时节点没有作业，从执行位置推出来；存量版本的流程图解析不了时略过（只影响展示）。
	if g, gerr := uc.defs.graph(ctx, s.Instance.VersionID); gerr == nil && s.Instance.Status == InstanceRunning {
		for _, t := range s.Tokens {
			if n := g.Node(t.NodeID); t.Status == TokenActive && n != nil && n.Type == NodeTimer && n.Timer.Mode == TimerSignal {
				d.Signals = append(d.Signals, SignalWait{NodeID: n.ID, Signal: n.Timer.Signal})
			}
		}
	}
	ids := []string{s.Instance.Initiator}
	for _, t := range s.Tasks {
		for _, a := range t.Assignees {
			ids = append(ids, a.UserID, a.OnBehalf)
			if t.Status == TaskPending && a.UserID == userID && a.Status == AssigneePending {
				d.MyTaskID = t.ID
			}
		}
	}
	for _, h := range s.Histories {
		if h.Operator != "" {
			ids = append(ids, h.Operator)
		}
	}
	if d.Names, err = uc.users.UserNames(ctx, uniqueStrings(ids)); err != nil {
		return nil, err
	}
	return d, nil
}

// ReturnTargets 当前任务可退回到的节点（此前走过、同一并行区域内的人工任务），最近到达的在前。
func (uc *RuntimeUsecase) ReturnTargets(ctx context.Context, taskID, userID string) ([]*Node, error) {
	instanceID, err := uc.reader.InstanceIDOfTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	s, err := uc.reader.Load(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(s.Tasks, func(t *Task) bool { return t.ID == taskID })
	if i < 0 {
		return nil, ErrTaskNotFound
	}
	cur := s.Tasks[i]
	if !slices.ContainsFunc(cur.Assignees, func(a *TaskAssignee) bool {
		return a.UserID == userID && a.Status == AssigneePending
	}) {
		return nil, ErrTaskNotAssignee
	}
	g, err := uc.defs.graph(ctx, s.Instance.VersionID)
	if err != nil {
		return nil, err
	}
	return ReturnTargets(g, s, cur), nil
}

// ListInstances 分页查询实例。
func (uc *RuntimeUsecase) ListInstances(ctx context.Context, filter InstanceFilter, page, pageSize int64) ([]*InstanceItem, map[string]string, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	filter.Keyword = clean(filter.Keyword)
	items, total, err := uc.reader.ListInstances(ctx, filter, page, pageSize)
	if err != nil {
		return nil, nil, 0, err
	}
	ids := make([]string, 0, len(items))
	for _, it := range items {
		ids = append(ids, it.Initiator)
	}
	names, err := uc.users.UserNames(ctx, uniqueStrings(ids))
	return items, names, total, err
}

// ListTasks 分页查询某用户的待办 / 已办 / 抄送。
func (uc *RuntimeUsecase) ListTasks(ctx context.Context, userID, view, keyword, businessType string, page, pageSize int64) ([]*TaskItem, map[string]string, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	items, total, err := uc.reader.ListTasks(ctx, userID, view, clean(keyword), businessType, page, pageSize)
	if err != nil {
		return nil, nil, 0, err
	}
	ids := make([]string, 0, len(items))
	for _, it := range items {
		ids = append(ids, it.Initiator)
	}
	names, err := uc.users.UserNames(ctx, uniqueStrings(ids))
	return items, names, total, err
}

// Candidates 可选用户（转办 / 改派 / 设计器选人）。
func (uc *RuntimeUsecase) Candidates(ctx context.Context, keyword string) ([]UserInfo, error) {
	return uc.users.Candidates(ctx, keyword, candidateLimit)
}

// uniqueStrings 去重并保持首次出现顺序。
func uniqueStrings(items []string) []string {
	out := make([]string, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, s := range items {
		if _, ok := seen[s]; ok || s == "" {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
