package biz

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"

	"github.com/go-kratos/kratos/v3/errors"
)

func (uc *RuntimeUsecase) Amend(ctx context.Context, instanceID, userID string,
	fn func(ctx context.Context, tx txrun.Tx, perms map[string]string) (map[string]any, error),
) error {
	refs, err := uc.lookup.SeatsInTree(ctx, instanceID, userID)
	if err != nil {
		return err
	}
	if i := slices.IndexFunc(refs, func(r SeatRef) bool { return r.Pending }); i >= 0 {
		instanceID = refs[i].InstanceID
	}
	// 他在树上其它实例的待处理任务所在节点：事务外读（不同时锁父子实例），与被锁实例上的
	// 节点合并出权限——与 FormAccess 给前端的口径一致。
	var elsewhere []*Node
	for _, ref := range refs {
		if !ref.Pending || ref.InstanceID == instanceID {
			continue
		}
		nodes, _, _, err := uc.seatNodesOf(ctx, ref.InstanceID, userID, nil)
		if err != nil {
			return err
		}
		elsewhere = append(elsewhere, nodes...)
	}
	_, err = uc.command(ctx, instanceID, true, func(ctx context.Context, x *Execution) error {
		own := x.PendingNodes(userID)
		if len(own) == 0 {
			return ErrTaskNotAssignee
		}
		// 一棵流程树上的实例用的是同一张表单。
		perms := PermissionsOf(append(own, elsewhere...), x.Instance().FormKey)
		vars, err := fn(ctx, txrun.FromContext(ctx), perms)
		if err != nil {
			return err
		}
		if err := x.mergeVars(vars); err != nil {
			return err
		}
		// 留痕：谁改了哪些字段（这些值会影响后续的分支与处理人）。
		fields := slices.Sorted(maps.Keys(vars))
		return x.history(nil, "", ActionAmend, userID, "", map[string]any{"fields": fields})
	})
	return err
}

// FormAccess 某用户对实例表单字段的权限视图。
type FormAccess struct {
	// Pending 他当前有待处理的任务；Permissions 为这些任务所在节点的字段权限
	//（字段码 → hidden / readonly / editable / required）。
	Pending     bool
	Permissions map[string]string
	// Seated 他在流程上有过席位（处理 / 抄送）；Hidden 为应当对他隐藏的字段。
	Seated bool
	Hidden []string
	// HideAll 他有席位，但所在流程版本的流程图已无法解析（校验规则收紧后的存量版本）：
	// 判断不了哪些字段该对他隐藏，调用方应当按「全部隐藏」处理。
	HideAll bool
}

// FormAccess 用户对该实例表单字段的权限视图（业务域据此决定哪些字段可改、哪些不给看）。
// 席位按整棵流程树看：他的任务在子流程里时，权限取自子流程的节点。
func (uc *RuntimeUsecase) FormAccess(ctx context.Context, instanceID, userID string) (*FormAccess, error) {
	return uc.formAccess(ctx, instanceID, userID, nil)
}

// formAccess 见 FormAccess；loaded 非空时是调用方已经读出的 instanceID 的执行状态（免再读一遍）。
// Permissions 与 Amend 同口径：他在整棵树上待处理任务所在节点的权限并集。
func (uc *RuntimeUsecase) formAccess(ctx context.Context, instanceID, userID string, loaded *State) (*FormAccess, error) {
	refs, err := uc.lookup.SeatsInTree(ctx, instanceID, userID)
	if err != nil {
		return nil, err
	}
	fa := &FormAccess{Seated: len(refs) > 0}
	var (
		nodes, pending []*Node
		// 一棵流程树上的实例用的是同一张表单：取任意一个读到的即可。
		form string
	)
	for _, ref := range refs {
		p, seated, key, err := uc.seatNodesOf(ctx, ref.InstanceID, userID, loaded)
		if errors.Is(err, ErrVersionInvalid) {
			fa.HideAll = true
			continue
		}
		if err != nil {
			return nil, err
		}
		form = key
		pending = append(pending, p...)
		nodes = append(nodes, seated...)
	}
	if len(pending) > 0 {
		fa.Pending, fa.Permissions = true, PermissionsOf(pending, form)
	}
	fa.Hidden = HiddenOf(nodes, form)
	return fa, nil
}

// seatNodesOf 用户在某个实例上待处理任务所在的节点、有过席位的节点，以及该实例所用表单的
// 标识（只读快照）。loaded 非空且正是该实例时免再读一遍。流程图已无法解析时返回 ErrVersionInvalid。
func (uc *RuntimeUsecase) seatNodesOf(ctx context.Context, instanceID, userID string, loaded *State) (pending, seated []*Node, form string, err error) {
	s := loaded
	if s == nil || s.Instance.ID != instanceID {
		if s, err = uc.lookup.Snapshot(ctx, instanceID); err != nil {
			return nil, nil, "", err
		}
	}
	g, err := uc.defs.graph(ctx, s.Instance.VersionID)
	if err != nil {
		return nil, nil, "", err
	}
	x := NewExecution(g, s, uc.dir, time.Now())
	return x.PendingNodes(userID), x.SeatedNodes(userID), s.Instance.FormKey, nil
}

// PendingUsers 实例上当前待处理的用户（业务域发催办 / 超时通知用）。
func (uc *RuntimeUsecase) PendingUsers(ctx context.Context, instanceID string) ([]string, error) {
	return uc.lookup.PendingUsers(ctx, instanceID)
}

// Admins 实例所用流程版本配置的流程管理员（只含可用的用户）。业务域在流程上无人待处理时
// 以他们为兜底通知对象。流程图已无法解析时返回空。
func (uc *RuntimeUsecase) Admins(ctx context.Context, instanceID string) ([]string, error) {
	s, err := uc.lookup.Snapshot(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	g, err := uc.defs.graph(ctx, s.Instance.VersionID)
	if errors.Is(err, ErrVersionInvalid) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return uc.dir.ActiveUserIDs(ctx, g.Settings.Admins)
}

// truncate 截到至多 n 字节且不切断字符（通知标题按字节限长：按字符数截会让多字节文字超限）。
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// Approve 同意任务；返回动作后的实例状态。
func (uc *RuntimeUsecase) Approve(ctx context.Context, taskID, userID, comment string) (int32, error) {
	return uc.taskCommand(ctx, taskID, func(ctx context.Context, x *Execution) error {
		if err := uc.guard(ctx, x, taskID, userID); err != nil {
			return err
		}
		return x.Approve(ctx, taskID, userID, clean(comment))
	})
}

// Reject 拒绝任务。
func (uc *RuntimeUsecase) Reject(ctx context.Context, taskID, userID, comment string) (int32, error) {
	return uc.taskCommand(ctx, taskID, func(ctx context.Context, x *Execution) error {
		return x.Reject(ctx, taskID, userID, clean(comment))
	})
}

// Return 退回到此前走过的节点。
func (uc *RuntimeUsecase) Return(ctx context.Context, taskID, userID, toNodeID, comment string) (int32, error) {
	return uc.taskCommand(ctx, taskID, func(ctx context.Context, x *Execution) error {
		return x.Return(ctx, taskID, userID, toNodeID, clean(comment))
	})
}

// Transfer 转办。
func (uc *RuntimeUsecase) Transfer(ctx context.Context, taskID, userID, toUserID, comment string) (int32, error) {
	return uc.taskCommand(ctx, taskID, func(ctx context.Context, x *Execution) error {
		return x.Transfer(ctx, taskID, userID, strings.ToLower(toUserID), clean(comment))
	})
}

// Reassign 管理员改派（接口权限由授权中间件判定）。
func (uc *RuntimeUsecase) Reassign(ctx context.Context, taskID, operator string, userIDs []string, reason string) (int32, error) {
	ids := make([]string, len(userIDs))
	for i, id := range userIDs {
		ids[i] = strings.ToLower(id)
	}
	return uc.taskCommand(ctx, taskID, func(ctx context.Context, x *Execution) error {
		return x.Reassign(ctx, taskID, operator, ids, clean(reason))
	})
}

// AddSign 加签（position = before / after）。
func (uc *RuntimeUsecase) AddSign(ctx context.Context, taskID, userID string, userIDs []string, position, comment string) (int32, error) {
	ids := lowerAll(userIDs)
	return uc.taskCommand(ctx, taskID, func(ctx context.Context, x *Execution) error {
		if position == OriginAfter { // 后加签即自己现在同意
			if err := uc.guard(ctx, x, taskID, userID); err != nil {
				return err
			}
		}
		return x.AddSign(ctx, taskID, userID, ids, position, clean(comment))
	})
}

// Delegate 委派。
func (uc *RuntimeUsecase) Delegate(ctx context.Context, taskID, userID, toUserID, comment string) (int32, error) {
	return uc.taskCommand(ctx, taskID, func(ctx context.Context, x *Execution) error {
		return x.Delegate(ctx, taskID, userID, strings.ToLower(toUserID), clean(comment))
	})
}

// Signal 向实例投递一个外部信号，vars 并入流程变量。
func (uc *RuntimeUsecase) Signal(ctx context.Context, instanceID, name string, vars map[string]any) (int32, error) {
	if err := checkVariables(vars); err != nil {
		return 0, err
	}
	return uc.command(ctx, instanceID, true, func(ctx context.Context, x *Execution) error {
		// 业务对象名下的变量（如工单的表单字段）不能经信号改写：明确拒绝，而不是悄悄丢弃。
		owned, err := uc.ownedIn(ctx, x.Instance(), vars)
		if err != nil {
			return err
		}
		if len(owned) > 0 {
			return errors.BadRequest(ErrVariablesInvalid.Reason,
				fmt.Sprintf("variable %q belongs to the business form and cannot be set by a signal", owned[0]))
		}
		return x.Signal(ctx, name, vars)
	})
}

// Handover 管理员交接：把 from 名下全部未了结的待办席位换给 to（离职 / 调岗）。一次请求
// 至多处理 handoverBatch 个实例（按实例 ID 升序，从 cursor 之后开始；空 = 从头）；next 非空
// 表示还有剩余，调用方应带着它再次请求。各实例各自一个事务：某个实例失败不影响其余实例。
// 返回已交接的席位数与失败的实例数——失败的实例留在原处理人名下，游标照常越过它们
// （否则调用方会对着同一批失败的实例空转）；err 只表示请求本身不成立。
//
// 请求有时间上限（HTTP 超时），而每个实例各是一个事务：时间用尽后没轮到的实例不算失败，
// 也不被游标越过——next 停在最后一个处理过的实例上（一个都没处理则沿用入参游标），调用方
// 带着它再次请求时从断点继续。
func (uc *RuntimeUsecase) Handover(ctx context.Context, from, to, operator, reason, cursor string) (moved, failed int, next string, err error) {
	from, to, reason, cursor = strings.ToLower(from), strings.ToLower(to), clean(reason), strings.ToLower(cursor)
	if from == to || (cursor != "" && !isUUID(cursor)) {
		return 0, 0, "", ErrTaskTargetInvalid
	}
	active, err := uc.dir.ActiveUserIDs(ctx, []string{to})
	if err != nil {
		return 0, 0, "", err
	}
	if len(active) != 1 {
		return 0, 0, "", ErrTaskTargetInvalid
	}
	ids, err := uc.lookup.InstancesWithSeats(ctx, from, cursor, handoverBatch+1)
	if err != nil {
		return 0, 0, "", err
	}
	more := len(ids) > handoverBatch
	if more {
		ids = ids[:handoverBatch]
	}
	processed := 0
	for i, id := range ids {
		if !handoverTimeLeft(ctx) {
			break
		}
		n := 0
		if _, cerr := uc.command(ctx, id, true, func(ctx context.Context, x *Execution) (herr error) {
			n, herr = x.Handover(ctx, from, to, operator, reason)
			return herr
		}); cerr != nil {
			if ctx.Err() != nil {
				// 被超时 / 取消打断的事务已回滚：这个实例没有处理结果，不算失败。
				break
			}
			failed++
		} else {
			moved += n
		}
		processed = i + 1
	}
	switch {
	case processed == len(ids) && !more:
		// 全部处理完，没有更多。
	case processed > 0:
		next = ids[processed-1]
	case cursor != "":
		next = cursor
	default:
		// 一个实例都没来得及处理，又没有游标可返回：如实报告本次请求没有完成。调用方从头再试
		// 即可——交接过的实例不再有 from 的席位，不会被重复交接。
		cause := ctx.Err()
		if cause == nil {
			cause = context.DeadlineExceeded
		}
		return 0, 0, "", fmt.Errorf("workflow handover made no progress before the request deadline: %w", cause)
	}
	return moved, failed, next, nil
}

// handoverTimeLeft 报告是否还来得及开始处理下一个实例：请求已取消 / 超时，或已知截止时间
// 且剩余不足 handoverReserve 时为假。
func handoverTimeLeft(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	deadline, ok := ctx.Deadline()
	return !ok || time.Until(deadline) > handoverReserve
}

func lowerAll(ids []string) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = strings.ToLower(id)
	}
	return out
}

// Cancel 发起人撤回。
func (uc *RuntimeUsecase) Cancel(ctx context.Context, instanceID, userID, comment string) error {
	_, err := uc.command(ctx, instanceID, false, func(_ context.Context, x *Execution) error {
		return x.Cancel(userID, clean(comment))
	})
	return err
}

// Terminate 管理员终止（接口权限由授权中间件判定）。
func (uc *RuntimeUsecase) Terminate(ctx context.Context, instanceID, operator, reason string) error {
	_, err := uc.command(ctx, instanceID, false, func(_ context.Context, x *Execution) error {
		return x.Terminate(operator, clean(reason))
	})
	return err
}

// InstanceDetail 实例详情。
