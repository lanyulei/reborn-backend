package biz

import (
	"context"
	"slices"
)

func (x *Execution) finish(status int32, n *Node, action, operator, comment string) error {
	for _, t := range x.s.Tokens {
		t.Status = TokenDone
	}
	for _, t := range x.s.Tasks {
		if t.Status == TaskPending {
			x.closeTask(t, TaskCancelled)
		}
	}
	in := &x.s.Instance
	in.Status, in.EndTime = status, x.now
	x.s.Spawns = nil // 同一条命令里先到达子流程节点、随后流程即结束：不再发起
	if in.ParentInstanceID != "" {
		// 子流程结束：排一条唤醒父流程的作业（挂在父实例上，由执行器只锁父实例去处理，
		// 父子两个实例从不在同一事务里同时加锁）。
		if err := x.addJob(&Job{
			InstanceID: in.ParentInstanceID, Kind: JobResume, NodeID: in.ParentNodeID, TokenID: in.ParentTokenID,
			Payload: map[string]any{"child": in.ID, "status": status},
		}); err != nil {
			return err
		}
	} else {
		x.notify(NoticeInstanceFinished, nil, []string{in.Initiator})
	}
	return x.history(n, "", action, operator, comment, nil)
}

// live 报告席位是否仍未了结（待处理 / 排队 / 等待加签或委派的人）。
func live(a *TaskAssignee) bool {
	return a.Status == AssigneePending || a.Status == AssigneeQueued || a.Status == AssigneeSuspended
}

// closeTask 把任务置为终态，并取消仍未了结的处理人。
func (x *Execution) closeTask(t *Task, status int32) {
	t.Status, t.EndTime = status, x.now
	x.cancelSeats(t)
}

// cancelSeats 取消任务上全部未了结的席位。
func (x *Execution) cancelSeats(t *Task) {
	for _, a := range t.Assignees {
		if live(a) {
			a.Status, a.ActionTime = AssigneeCancelled, x.now
		}
	}
}

// pendingTask 定位待处理任务及 userID 在其上的待处理席位，并做全部前置校验。
func (x *Execution) pendingTask(taskID, userID string) (*Task, *TaskAssignee, *Token, error) {
	if x.s.Instance.Status != InstanceRunning {
		return nil, nil, nil, ErrInstanceNotRunning
	}
	i := slices.IndexFunc(x.s.Tasks, func(t *Task) bool { return t.ID == taskID })
	if i < 0 {
		return nil, nil, nil, ErrTaskNotFound
	}
	t := x.s.Tasks[i]
	if t.Kind != TaskKindApprove || t.Status != TaskPending {
		return nil, nil, nil, ErrTaskNotPending
	}
	var seat *TaskAssignee
	involved := false
	for _, a := range t.Assignees {
		if a.UserID != userID {
			continue
		}
		involved = true
		if a.Status == AssigneePending {
			seat = a
		}
	}
	if !involved {
		return nil, nil, nil, ErrTaskNotAssignee
	}
	if seat == nil {
		return nil, nil, nil, ErrTaskNotPending
	}
	j := slices.IndexFunc(x.s.Tokens, func(tk *Token) bool { return tk.ID == t.TokenID })
	if j < 0 || x.s.Tokens[j].Status != TokenActive {
		return nil, nil, nil, ErrTaskNotPending
	}
	return t, seat, x.s.Tokens[j], nil
}

// Approve 同意：按多人模式判定任务是否通过，通过后继续推进。
func (x *Execution) Approve(ctx context.Context, taskID, userID, comment string) error {
	t, seat, token, err := x.pendingTask(taskID, userID)
	if err != nil {
		return err
	}
	n := x.g.Node(t.NodeID)
	seat.Status, seat.Comment, seat.ActionTime = AssigneeApproved, comment, x.now
	action, detail := ActionApprove, map[string]any(nil)
	if seat.Origin == OriginDelegate {
		action, detail = ActionReply, map[string]any{"agree": true}
	}
	if err := x.history(n, t.ID, action, userID, comment, detail); err != nil {
		return err
	}
	return x.seatDone(ctx, t, seat, token)
}

// unresolved 报告席位是否尚未了结：自身未了结，或由它加签 / 委派出去的席位（递归）里还有
// 未了结的。后加签的人还没处理完时，加签人虽已「同意」，这份同意尚未生效——仍算未了结。
func unresolved(t *Task, seat *TaskAssignee) bool {
	if live(seat) {
		return true
	}
	return slices.ContainsFunc(t.Assignees, func(a *TaskAssignee) bool { return a.OwnerID == seat.ID && unresolved(t, a) })
}

// seatDone 一个席位了结（同意）之后的接续，沿加签 / 委派关系自下而上：
//  1. 它自己加签出去的人还没处理完 → 等；
//  2. 它是加签 / 委派出来的席位 → 同一批（同一个加签人名下的全部席位，含各自的下级）都
//     了结后交还给加签人：加签人在等（前加签 / 委派）则恢复待处理；加签人已同意
//     （后加签）则这份同意此刻生效，继续向上接续；
//  3. 普通席位 → 按任务的多人模式判定任务是否通过。
func (x *Execution) seatDone(ctx context.Context, t *Task, seat *TaskAssignee, token *Token) error {
	if unresolved(t, seat) {
		return nil
	}
	if seat.OwnerID != "" {
		if i := slices.IndexFunc(t.Assignees, func(a *TaskAssignee) bool { return a.ID == seat.OwnerID }); i >= 0 {
			owner := t.Assignees[i]
			if slices.ContainsFunc(t.Assignees, func(a *TaskAssignee) bool { return a.OwnerID == owner.ID && unresolved(t, a) }) {
				return nil // 同一批加签的人还没处理完
			}
			if owner.Status == AssigneeSuspended {
				owner.Status = AssigneePending
				x.notify(NoticeTaskAssigned, t, []string{owner.UserID})
				return nil
			}
			return x.seatDone(ctx, t, owner, token)
		}
	}
	if seat.Status != AssigneeApproved {
		return nil // 只有「同意」才推动任务通过；被取消等其它了结方式不算
	}
	n := x.g.Node(t.NodeID)
	switch t.Mode {
	case ModeAll:
		if slices.ContainsFunc(t.Assignees, func(a *TaskAssignee) bool { return unresolved(t, a) }) {
			return nil
		}
	case ModeSequential:
		if next := nextQueued(t); next != nil {
			next.Status = AssigneePending
			x.notify(NoticeTaskAssigned, t, []string{next.UserID})
			return nil
		}
	}
	x.closeTask(t, TaskApproved)
	token.NodeID = x.g.out[n.ID][0].Target
	return x.advance(ctx, token)
}

// nextQueued 依次审批中下一个排队的处理人（按 seq）。
func nextQueued(t *Task) *TaskAssignee {
	var next *TaskAssignee
	for _, a := range t.Assignees {
		if a.Status == AssigneeQueued && (next == nil || a.Seq < next.Seq) {
			next = a
		}
	}
	return next
}

// Reject 拒绝：任务即刻以拒绝结束；节点配置了拒绝去向则退回该节点，否则流程以「已拒绝」结束。
func (x *Execution) Reject(ctx context.Context, taskID, userID, comment string) error {
	t, seat, token, err := x.pendingTask(taskID, userID)
	if err != nil {
		return err
	}
	n := x.g.Node(t.NodeID)
	seat.Status, seat.Comment, seat.ActionTime = AssigneeRejected, comment, x.now
	if seat.Origin == OriginDelegate {
		// 被委派人的「拒绝」只是给委派人的意见，不直接决定任务。
		if err := x.history(n, t.ID, ActionReply, userID, comment, map[string]any{"agree": false}); err != nil {
			return err
		}
		return x.seatDone(ctx, t, seat, token)
	}
	return x.rejectTask(ctx, t, token, ActionReject, userID, comment, nil)
}

// rejectTask 任务以拒绝结束：节点配置了拒绝去向则退回该节点，否则流程以「已拒绝」结束。
func (x *Execution) rejectTask(ctx context.Context, t *Task, token *Token, action, operator, comment string, detail map[string]any) error {
	n := x.g.Node(t.NodeID)
	x.closeTask(t, TaskRejected)
	if n.OnReject == nil || n.OnReject.To == "" {
		if err := x.history(n, t.ID, action, operator, comment, detail); err != nil {
			return err
		}
		return x.finish(InstanceRejected, n, ActionComplete, "", "")
	}
	if detail == nil {
		detail = map[string]any{}
	}
	detail["to"] = n.OnReject.To
	if err := x.history(n, t.ID, action, operator, comment, detail); err != nil {
		return err
	}
	token.NodeID = n.OnReject.To
	return x.advance(ctx, token)
}

// Return 退回到此前走过的某个人工任务节点（须在同一并行区域内）。
func (x *Execution) Return(ctx context.Context, taskID, userID, toNodeID, comment string) error {
	t, seat, token, err := x.pendingTask(taskID, userID)
	if err != nil {
		return err
	}
	// 加签 / 委派来的人只对自己那一份意见负责，不能把整个任务退回。
	if seat.OwnerID != "" || !slices.ContainsFunc(ReturnTargets(x.g, x.s, t), func(n *Node) bool { return n.ID == toNodeID }) {
		return ErrTaskTargetInvalid
	}
	seat.Status, seat.Comment, seat.ActionTime = AssigneeReturned, comment, x.now
	x.closeTask(t, TaskReturned)
	if err := x.history(x.g.Node(t.NodeID), t.ID, ActionReturn, userID, comment, map[string]any{"to": toNodeID}); err != nil {
		return err
	}
	token.NodeID = toNodeID
	return x.advance(ctx, token)
}

// Transfer 转办：把自己的处理席位交给另一名可用用户（对方接替原顺序）。
func (x *Execution) Transfer(ctx context.Context, taskID, userID, toUserID, comment string) error {
	t, seat, _, err := x.pendingTask(taskID, userID)
	if err != nil {
		return err
	}
	targets, err := x.targets(ctx, t, userID, []string{toUserID})
	if err != nil {
		return err
	}
	seat.Comment = comment
	if err := x.replaceSeat(t, seat, targets[0]); err != nil {
		return err
	}
	x.notify(NoticeTaskAssigned, t, []string{targets[0].user})
	return x.history(x.g.Node(t.NodeID), t.ID, ActionTransfer, userID, comment, map[string]any{"to": targets[0].user})
}

// Reassign 管理员改派：取消任务当前全部待处理 / 排队的处理人，换成给定的可用用户。
func (x *Execution) Reassign(ctx context.Context, taskID, operator string, userIDs []string, reason string) error {
	if x.s.Instance.Status != InstanceRunning {
		return ErrInstanceNotRunning
	}
	i := slices.IndexFunc(x.s.Tasks, func(t *Task) bool { return t.ID == taskID })
	if i < 0 {
		return ErrTaskNotFound
	}
	t := x.s.Tasks[i]
	if t.Kind != TaskKindApprove || t.Status != TaskPending {
		return ErrTaskNotPending
	}
	users, err := x.dir.ActiveUserIDs(ctx, userIDs)
	if err != nil {
		return err
	}
	if len(users) == 0 || len(users) > maxAssigneesPerTask {
		return ErrTaskTargetInvalid
	}
	x.cancelSeats(t)
	if err := x.assign(ctx, t, users); err != nil {
		return err
	}
	// 改派后时限重新起算：否则临近超时才改派，新的处理人还没来得及看就被自动处理了。
	n := x.g.Node(t.NodeID)
	if j := slices.IndexFunc(x.s.Tokens, func(tk *Token) bool { return tk.ID == t.TokenID }); j >= 0 {
		if err := x.scheduleTimeout(x.s.Tokens[j], n, t); err != nil {
			return err
		}
	}
	return x.history(n, t.ID, ActionReassign, operator, reason, map[string]any{"users": users})
}

// Cancel 发起人撤回：流程以「已取消」结束。
func (x *Execution) Cancel(userID, comment string) error {
	if x.s.Instance.Status != InstanceRunning {
		return ErrInstanceNotRunning
	}
	// 子流程不能单独撤回：它是父流程的一个环节，要撤回就撤回父流程。
	if x.s.Instance.Initiator != userID || x.s.Instance.ParentInstanceID != "" {
		return ErrInstanceForbidden
	}
	return x.finish(InstanceCancelled, nil, ActionCancel, userID, comment)
}

// Terminate 管理员终止：流程以「已终止」结束（原因必填，由用例层校验）。
func (x *Execution) Terminate(operator, reason string) error {
	if x.s.Instance.Status != InstanceRunning {
		return ErrInstanceNotRunning
	}
	return x.finish(InstanceTerminated, nil, ActionTerminate, operator, reason)
}

// ReturnTargets 任务 cur 可退回到的节点：实例「当前路径」上位于它之前、且与它处于同一
// 并行区域的人工任务，最近到达的在前。
//
// 当前路径按任务到达顺序推演：再次到达某节点（退回 / 拒绝去向造成）时，路径截断回该
// 节点——之后走过的节点不再算作「之前」。因此退回只能往回走，不能借「曾经到过」
// 跳到后面的节点而绕过中间环节。
func ReturnTargets(g *Graph, s *State, cur *Task) []*Node {
	var path []string
	for _, t := range s.Tasks {
		if t.Kind != TaskKindApprove || !g.SameRegion(cur.NodeID, t.NodeID) {
			continue
		}
		if i := slices.Index(path, t.NodeID); i >= 0 {
			path = path[:i]
		}
		path = append(path, t.NodeID)
		if t.ID == cur.ID {
			break
		}
	}
	out := make([]*Node, 0, len(path))
	for i := len(path) - 2; i >= 0; i-- { // 末项是 cur 自身
		if n := g.Node(path[i]); n != nil && n.Type == NodeUserTask {
			out = append(out, n)
		}
	}
	return out
}
