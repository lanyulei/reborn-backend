package biz

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/lanyulei/reborn/backend/kit/idgen"

	"github.com/go-kratos/kratos/v3/errors"
)

func (x *Execution) resolve(ctx context.Context, n *Node) ([]string, error) {
	if x.memo == nil {
		return x.lookup(ctx, n)
	}
	if users, ok := x.memo[n.ID]; ok {
		return slices.Clone(users), nil
	}
	users, err := x.lookup(ctx, n)
	if err == nil {
		x.memo[n.ID] = slices.Clone(users)
	}
	return users, err
}

// lookup 见 resolve（不经 memo）。
func (x *Execution) lookup(ctx context.Context, n *Node) ([]string, error) {
	in := &x.s.Instance
	var ids []string
	for _, r := range n.Assignee.Rules {
		var (
			got []string
			err error
		)
		switch r.Kind {
		case RuleUser:
			got = r.UserIDs
		case RuleRole:
			got, err = x.dir.UserIDsByRoles(ctx, r.RoleCodes)
		case RuleInitiator:
			got = []string{in.Initiator}
		case RuleSuperAdmin:
			if x.admins != nil {
				got, err = x.admins.AdminUserIDs(ctx)
			}
			// 不排除发起人：只有一名管理员的环境里，他要能审批自己提交的申请。
		case RuleDeptLeader:
			if in.InitiatorDept != "" {
				got, err = x.dir.DeptLeaderIDs(ctx, in.InitiatorDept, r.Level, in.Initiator)
			}
		case RuleDeptLeaderOf:
			got, err = x.dir.DeptLeaderIDs(ctx, r.DeptID, 1, "")
		case RuleFormUser:
			// 表单里选的人不含发起人自己：否则发起人把自己填进去就能自己审批自己。先规整为
			// 小写 UUID 再比较——目录按不区分大小写匹配用户，大写的 ID 不应绕过这道排除。
			got = slices.DeleteFunc(formIDs(in.Variables[r.Field]), func(id string) bool { return id == strings.ToLower(in.Initiator) })
		case RuleFormDeptLeader:
			for _, deptID := range formIDs(in.Variables[r.Field]) {
				leaders, lerr := x.dir.DeptLeaderIDs(ctx, deptID, 1, "")
				if lerr != nil {
					return nil, lerr
				}
				got = append(got, leaders...)
			}
		case RuleHandlerDeptLeader:
			for _, deptID := range formIDs(in.Variables[VarHandlerDept]) {
				leaders, lerr := x.dir.DeptLeaderIDs(ctx, deptID, 1, "")
				if lerr != nil {
					return nil, lerr
				}
				got = append(got, leaders...)
			}
		case RuleDeptMember:
			got, err = x.deptMembers(ctx, []string{r.DeptID}, r)
		case RuleFormDeptMember:
			got, err = x.deptMembers(ctx, formIDs(in.Variables[r.Field]), r)
		case RuleHandlerDeptMember:
			got, err = x.deptMembers(ctx, formIDs(in.Variables[VarHandlerDept]), r)
		case RuleFormOncall:
			if x.duty != nil {
				for _, scheduleID := range formIDs(in.Variables[r.Field]) {
					onDuty, derr := x.duty.OnDuty(ctx, scheduleID, x.now)
					if derr != nil {
						return nil, derr
					}
					got = append(got, onDuty...)
				}
			}
			got = slices.DeleteFunc(got, func(id string) bool { return strings.EqualFold(id, in.Initiator) })
		case RuleOncall:
			if x.duty != nil {
				got, err = x.duty.OnDuty(ctx, r.ScheduleID, x.now)
			}
			// 与表单人员同理：值班人里的发起人本人不参与审批，由另一位值班人处理。
			got = slices.DeleteFunc(got, func(id string) bool { return strings.EqualFold(id, in.Initiator) })
		}
		if err != nil {
			return nil, err
		}
		ids = append(ids, got...)
	}
	users, err := x.dir.ActiveUserIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	if len(users) == 0 && n.Assignee.OnEmpty == OnEmptyAdmin {
		if users, err = x.dir.ActiveUserIDs(ctx, x.g.Settings.Admins); err != nil {
			return nil, err
		}
	}
	if len(users) == 0 {
		return nil, blockIfEmpty(n)
	}
	if len(users) > maxAssigneesPerTask {
		users = users[:maxAssigneesPerTask]
	}
	return users, nil
}

// deptMembers 这些部门的可用成员（见 RuleHandlerDeptMember 的口径）。组织目录不提供成员查询时为空。
func (x *Execution) deptMembers(ctx context.Context, deptIDs []string, r AssigneeRule) ([]string, error) {
	members, ok := x.dir.(MemberDirectory)
	if !ok {
		return nil, nil
	}
	var out []string
	for _, deptID := range deptIDs {
		ids, err := members.DeptMemberIDs(ctx, deptID, r.IncludeSub)
		if err != nil {
			return nil, err
		}
		out = append(out, ids...)
	}
	if r.ExcludeInitiator {
		out = slices.DeleteFunc(out, func(id string) bool { return strings.EqualFold(id, x.s.Instance.Initiator) })
	}
	return out, nil
}

// blockIfEmpty 人工任务解析不出处理人（onEmpty = admin 时已经过了流程管理员兜底）时的处置：只有明确
// 选了 skip 才跳过；缺省、block、转交流程管理员却没有可用管理员的都拦住，返回 ErrNoAssignee（说明里带
// 节点名，没有名称的用节点 ID）。抄送节点没有收件人时无事可做，返回 nil，由调用方跳过该节点。
func blockIfEmpty(n *Node) error {
	if n.Type != NodeUserTask || n.Assignee.OnEmpty == OnEmptySkip {
		return nil
	}
	why := " and must not be skipped"
	if n.Assignee.OnEmpty == OnEmptyAdmin {
		why = " and the workflow has no available admin to hand it to"
	}
	return errors.Conflict(ErrNoAssignee.Reason, fmt.Sprintf("node %q has no available assignee%s", cmp.Or(n.Name, n.ID), why))
}

// formStrings 把表单值规整为字符串列表：单个字符串或字符串数组；其余类型忽略。
func formStrings(v any) []string {
	switch val := v.(type) {
	case string:
		if val != "" {
			return []string{val}
		}
	case []any:
		out := make([]string, 0, min(len(val), maxFormTargets))
		for _, item := range val {
			if s, ok := item.(string); ok && s != "" && len(out) < maxFormTargets {
				out = append(out, s)
			}
		}
		return out
	case []string:
		return val[:min(len(val), maxFormTargets)]
	}
	return nil
}

// formIDs 把表单值规整为 ID 列表：去掉首尾空白、统一小写并去重。ID 是否真是一个存在的
// 用户 / 部门由组织目录判定（目录对不是 UUID 的值一律当作不存在）；这里统一大小写，是为了
// 让引擎自己的比较（如「排除发起人」）与目录不区分大小写的匹配口径一致。
func formIDs(v any) []string {
	raw := formStrings(v)
	out := make([]string, 0, len(raw))
	for _, s := range raw {
		if id := strings.ToLower(strings.TrimSpace(s)); id != "" && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// isUUID 报告 s 是否为带连字符的小写 UUID 文本（8-4-4-4-12）。
func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
				return false
			}
		}
	}
	return true
}

func (x *Execution) newTask(token *Token, n *Node, kind string, status int32) (*Task, error) {
	if len(x.s.Tasks) >= maxTasksPerInstance {
		return nil, ErrInstanceLimit
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	t := &Task{ID: id, TokenID: token.ID, NodeID: n.ID, NodeName: n.Name, Kind: kind, Status: status, CreateTime: x.now}
	x.s.Tasks = append(x.s.Tasks, t)
	return t, nil
}

func (x *Execution) addAssignee(t *Task, userID string, seq, status int32) error {
	id, err := idgen.NewID()
	if err != nil {
		return err
	}
	t.Assignees = append(t.Assignees, &TaskAssignee{ID: id, UserID: userID, Seq: seq, Status: status, CreateTime: x.now})
	return nil
}

// openTask 在人工任务节点创建任务；处理人为空返回 created=false（调用方跳过该节点）。
func (x *Execution) openTask(ctx context.Context, token *Token, n *Node) (bool, error) {
	users, err := x.resolve(ctx, n)
	if err != nil {
		return false, err
	}
	if len(users) == 0 {
		if err := x.autoSkip(); err != nil {
			return false, err
		}
		return false, x.history(n, "", ActionSkip, "", "", map[string]any{"reason": "no assignee"})
	}
	t, err := x.newTask(token, n, TaskKindApprove, TaskPending)
	if err != nil {
		return false, err
	}
	t.Mode = cmpOr(n.Assignee.Mode, ModeAny)
	if err := x.assign(ctx, t, users); err != nil {
		return false, err
	}
	return true, x.scheduleTimeout(token, n, t)
}

// assign 按任务的多人模式写入处理人（设了代理的换成代理人）并通知当前可处理的人。
func (x *Execution) assign(ctx context.Context, t *Task, users []string) error {
	seats, err := x.proxied(ctx, t, users)
	if err != nil {
		return err
	}
	var seq int32
	for _, a := range t.Assignees {
		seq = max(seq, a.Seq)
	}
	notify := make([]string, 0, len(seats))
	for i, st := range seats {
		status := AssigneePending
		if t.Mode == ModeSequential && i > 0 {
			status = AssigneeQueued
		}
		seq++
		if err := x.addAssignee(t, st.user, seq, status); err != nil {
			return err
		}
		t.Assignees[len(t.Assignees)-1].OnBehalf = st.onBehalf
		if status == AssigneePending {
			notify = append(notify, st.user)
		}
	}
	x.notify(NoticeTaskAssigned, t, notify)
	return nil
}

func cmpOr(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}

// sendCC 抄送节点：创建终态的抄送任务并通知，不阻塞流程。
func (x *Execution) sendCC(ctx context.Context, token *Token, n *Node) error {
	users, err := x.resolve(ctx, n)
	if err != nil || len(users) == 0 {
		return err
	}
	t, err := x.newTask(token, n, TaskKindCC, TaskNotified)
	if err != nil {
		return err
	}
	t.EndTime = x.now
	for i, userID := range users {
		if err := x.addAssignee(t, userID, int32(i+1), AssigneeNotified); err != nil {
			return err
		}
	}
	x.notify(NoticeTaskCC, t, users)
	return x.history(n, t.ID, ActionCC, "", "", map[string]any{"users": users})
}

// finish 结束实例：消耗全部执行位置、取消未完成的任务、记历史并通知发起人。
