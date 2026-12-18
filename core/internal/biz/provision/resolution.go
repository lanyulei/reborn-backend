package biz

import (
	"context"
	"maps"
	"slices"
	"strings"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/auditevent"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 带外变更的三种处理（设计 7.5），外加对「外部写操作 / 孤儿资源」的关闭：
//
//   - 采纳（adopt）：申请 → 另一人批准 → 系统提交一次「状态跟随实际」。状态改成云上的样子，声明不动，
//     之后要保存一份跟上实际的修订并重新计划。
//   - 回滚（revert）：申请即提交一次带回滚标记的计划类运行（实际与状态有差异也照常生成计划）。生成的计划走已有的
//     计划守卫与计划审批——那里已经是「另一人批准」，所以申请本身不再单独审批。
//   - 豁免（waive）：申请（逐条指定属性被改的漂移项）→ 另一人批准 → 登记豁免并提交一次核对。豁免让配置加载不了
//     时整份撤回。
//   - 关闭（close）：外部写操作、孤儿资源由人在平台之外处理后确认。确认项要另一人批准；疑似项可以直接关闭。
//
// 一个栈同一时刻至多一份未了结的申请（部分唯一索引）。申请、审批都在栈行锁内：两个实例同时批准同一份恰有一个成功。
//
// 这里没有任何不经人的路径能改云上的资源：采纳只写状态，回滚只生成计划（执行仍要人批准），豁免与关闭只改平台记录。

const (
	// maxResolveItems 一份处理申请至多指定的漂移项数。
	maxResolveItems = 100
	// maxNoteBytes 理由 / 说明 / 失败原因的字节上限（与列宽一致）。
	maxNoteBytes = 512
	// adoptSnapshot 采纳 / 回滚的申请上至多记下多少条当时的属性差异项（只作留痕；处理针对栈当时全部的差异）。
	adoptSnapshot = 200
)

// 请求核对的起因（provision_stack.check_request_cause）。
const (
	checkCauseDrift  = "drift_closed"
	checkCauseAudit  = "audit"
	checkCauseCMDB   = "cmdb"
	checkCauseWaiver = "waiver_removed"
)

// ResolveInput 一份处理申请的输入。
type ResolveInput struct {
	StackID, Kind, Reason string
	// DriftIDs 豁免、关闭逐条指定；采纳、回滚针对栈当前全部的属性差异，不需要指定。
	DriftIDs []string
}

// Request 申请处理栈上的带外变更。回滚直接提交计划类运行；疑似项的关闭直接生效；其余进入待审批。
func (uc *DriftUsecase) Request(ctx context.Context, userID string, in ResolveInput) (*Resolution, error) {
	in.Reason = strings.TrimSpace(in.Reason)
	switch {
	case !pc.ValidResolveKind(in.Kind):
		return nil, detail(ErrInvalid, "invalid resolution kind %q", in.Kind)
	case in.Reason == "":
		return nil, detail(ErrInvalid, "reason is required")
	case len(in.Reason) > maxNoteBytes:
		return nil, detail(ErrInvalid, "reason is too long")
	case len(in.DriftIDs) > maxResolveItems:
		return nil, detail(ErrInvalid, "at most %d drift items per request", maxResolveItems)
	}
	in.DriftIDs = uniqueIDs(in.DriftIDs)
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	runID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	var conflicts []string
	err = uc.k.inStackTxAs(ctx, userID, in.StackID, true, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		if err := notTransferring(s); err != nil {
			return err
		}
		if err := notTransferring(s); err != nil {
			return err
		}
		if s.Status == pc.StackDestroyed {
			return detail(ErrStackState, "the stack has been destroyed")
		}
		r := &Resolution{
			ID: id, StackID: s.ID, Kind: in.Kind, Status: pc.ResolutionPending, DriftIDs: in.DriftIDs,
			Reason: in.Reason, RequestUser: userID,
		}
		switch in.Kind {
		case pc.ResolveAdopt, pc.ResolveRevert:
			if s.Status != pc.StackDrifted {
				return detail(ErrStackState, "the stack is %s; this is only available while it is drifted", s.Status)
			}
			if r.DriftIDs, err = uc.k.Drifts.OpenIDs(ctx, s.ID, pc.DriftAttribute, adoptSnapshot); err != nil {
				return err
			}
			if in.Kind == pc.ResolveAdopt {
				// 采纳：记下批准后要写回的变量取值（批准时再按那时的漂移项重算）。
				if r.Variables, conflicts, err = uc.k.adoptVariables(ctx, s); err != nil {
					return err
				}
			}
			if in.Kind == pc.ResolveRevert {
				// 回滚：现在就提交计划类运行；提交不了（有在途运行、有未结束的计划等）申请也不建。
				run, err := uc.k.submitRun(ctx, tx, ctl, s, runSpec{
					ID: runID, Kind: pc.RunPlan, Revert: true, Creator: userID, Trigger: pc.TriggerResolution,
				})
				if err != nil {
					return err
				}
				r.Status, r.RunID = pc.ResolutionRunning, run.ID
			}
		case pc.ResolveWaive:
			if r.Waivers, err = uc.waiversFor(ctx, s, in.DriftIDs); err != nil {
				return err
			}
		case pc.ResolveClose:
			confirmed, err := uc.closable(ctx, s, in.DriftIDs)
			if err != nil {
				return err
			}
			if !confirmed {
				// 全是疑似项：不需要审批，直接关闭。
				r.Status, r.ReviewUser, r.ReviewNote = pc.ResolutionDone, userID, in.Reason
				// 刚在同一把栈行锁里确认过它们都待处理：这里少关一条就是并发出了问题，不放过。
				n, err := uc.closeItems(ctx, tx, s, r)
				if err != nil {
					return err
				}
				if n != len(r.DriftIDs) {
					return detail(ErrDriftState, "some drift items were handled by someone else; refresh and retry")
				}
			}
		}
		if err := uc.k.Resolutions.Insert(ctx, tx, r); err != nil {
			return err
		}
		if r.Status == pc.ResolutionPending {
			to, err := uc.k.reviewers(ctx, s, driftApprovePerms, userID)
			if err != nil {
				return err
			}
			if err := uc.k.notify(ctx, tx, driftPendingNotice(uc.k.Site, s, r, to)); err != nil {
				return err
			}
		}
		return uc.k.record(ctx, tx, resolutionEntry(s, r, actCreate, map[string]any{
			"kind": r.Kind, "status": r.Status, "drift_ids": len(r.DriftIDs), "waivers": r.Waivers, "reason": r.Reason, "run_id": r.RunID,
			"variables": slices.Sorted(maps.Keys(r.Variables)), "variable_conflicts": conflicts,
		}))
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Resolutions.Get(ctx, id)
}

// uniqueIDs 去掉空的与重复的，保持顺序。
func uniqueIDs(ids []string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id != "" && !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

// pick 读出申请指定的漂移项并确认都还待处理。
func (uc *DriftUsecase) pick(ctx context.Context, s *Stack, ids []string) ([]*Drift, error) {
	if len(ids) == 0 {
		return nil, detail(ErrInvalid, "select at least one drift item")
	}
	items, err := uc.k.Drifts.ByIDs(ctx, s.ID, ids)
	if err != nil {
		return nil, err
	}
	if len(items) != len(ids) {
		return nil, detail(ErrInvalid, "some drift items do not belong to this stack")
	}
	for _, d := range items {
		if d.Status != pc.DriftOpen {
			return nil, detail(ErrDriftState, "drift item on %s is already %s", driftLabel(d), d.Status)
		}
	}
	return items, nil
}

// driftLabel 报错里指代一条漂移项的文字。
func driftLabel(d *Drift) string {
	if d.Address != "" {
		return d.Address
	}
	return d.ExternalID
}

// waiversFor 由申请指定的漂移项得出要登记的豁免：只有「根模块资源的顶层属性被改」这一种差异可以豁免——
// 被带外删除、子模块里的资源、读不出具体属性的差异都不行。合并栈上已有的豁免后不得超过上限。
func (uc *DriftUsecase) waiversFor(ctx context.Context, s *Stack, ids []string) ([]pc.Waiver, error) {
	items, err := uc.pick(ctx, s, ids)
	if err != nil {
		return nil, err
	}
	byAddr := map[string][]string{}
	for _, d := range items {
		addr, ok := pc.WaiverAddress(d.Address)
		switch {
		case d.Kind != pc.DriftAttribute || d.Action != pc.ActionUpdate || len(d.Attributes) == 0:
			return nil, detail(ErrDriftState, "%s: only an attribute change read by a check can be waived", driftLabel(d))
		case !ok:
			return nil, detail(ErrDriftState, "%s: only resources in the root module can be waived", d.Address)
		}
		byAddr[addr] = append(byAddr[addr], d.Attributes...)
	}
	ws := make([]pc.Waiver, 0, len(byAddr))
	for addr, attrs := range byAddr {
		ws = append(ws, pc.Waiver{Address: addr, Attributes: attrs})
	}
	if ws, err = pc.NormalizeWaivers(ws); err != nil {
		return nil, detail(ErrInvalid, "%s", err.Error())
	}
	if _, err := uc.mergedWaivers(ctx, s.ID, ws); err != nil {
		return nil, err
	}
	return ws, nil
}

// mergedWaivers 栈上已有的豁免并上 add 之后的整组（即执行节点将拿到的那组）；超过契约上限返回错误——
// 超限的整组会被执行引擎丢弃，等于全部豁免失效，所以在登记之前就拦下。
func (uc *DriftUsecase) mergedWaivers(ctx context.Context, stackID string, add []pc.Waiver) ([]pc.Waiver, error) {
	have, err := uc.k.Waivers.List(ctx, stackID)
	if err != nil {
		return nil, err
	}
	all := make([]pc.Waiver, 0, len(have)+len(add))
	for _, w := range have {
		all = append(all, pc.Waiver{Address: w.Address, Attributes: []string{w.Attribute}})
	}
	all = append(all, add...)
	out, err := pc.NormalizeWaivers(all)
	if err != nil {
		return nil, detail(ErrInvalid, "too many waivers on this stack: %s", err.Error())
	}
	return out, nil
}

// closable 申请关闭的漂移项是否都可以关闭（外部写操作、孤儿资源）；返回其中有没有确认项（有则须审批）。
func (uc *DriftUsecase) closable(ctx context.Context, s *Stack, ids []string) (confirmed bool, err error) {
	items, err := uc.pick(ctx, s, ids)
	if err != nil {
		return false, err
	}
	for _, d := range items {
		if d.Kind == pc.DriftAttribute {
			return false, detail(ErrDriftState, "%s: a difference read by a check cannot be closed; adopt, revert or waive it", driftLabel(d))
		}
		confirmed = confirmed || d.Certainty == pc.CertaintyConfirmed
	}
	return confirmed, nil
}

// closeItems 把申请指定的漂移项里仍待处理的置为已关闭，返回关掉的条数；关掉了至少一条就请求一次核对：栈能不能
// 回到「已同步」由核对结果与剩下的确认项决定。已经不在待处理的（申请之后自行消失、或被别的处理关掉）不动——
// 少关了算不算问题由调用方判断。
func (uc *DriftUsecase) closeItems(ctx context.Context, tx txrun.Tx, s *Stack, r *Resolution) (int, error) {
	n, err := uc.k.Drifts.Close(ctx, tx, s.ID, DriftSelect{IDs: r.DriftIDs}, DriftClose{
		Status: pc.DriftClosed, Resolution: pc.ResolveClose, ResolutionID: r.ID, User: r.ReviewUser, Note: r.Reason,
	})
	if err != nil || n == 0 {
		return 0, err
	}
	return int(n), uc.k.Stacks.RequestCheck(ctx, tx, s.ID, checkCauseDrift)
}

// inResolutionTx 带身份的处理申请事务：以申请所属的栈开事务（档位够改），并在栈行锁内重新读出申请。
func (uc *DriftUsecase) inResolutionTx(ctx context.Context, userID, id string,
	fn func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, r *Resolution) error,
) error {
	head, err := uc.k.Resolutions.Get(ctx, id)
	if err != nil {
		return err
	}
	return uc.k.inStackTxAs(ctx, userID, head.StackID, true, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack) error {
		r, err := uc.k.Resolutions.Get(ctx, id)
		if err != nil {
			return err
		}
		return fn(ctx, tx, ctl, s, r)
	})
}

// Approve 批准处理申请（申请人不能批准自己的）。采纳：提交「状态跟随实际」；豁免：登记豁免并提交核对；
// 关闭：漂移项置为已关闭并请求核对。栈此刻提交不了运行（有在途运行、围栏等待期）时返回相应错误，稍后再批。
func (uc *DriftUsecase) Approve(ctx context.Context, userID, id, note string) (*Resolution, error) {
	note = strings.TrimSpace(note)
	if len(note) > maxNoteBytes {
		return nil, detail(ErrInvalid, "note is too long")
	}
	runID, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	err = uc.inResolutionTx(ctx, userID, id, func(ctx context.Context, tx txrun.Tx, ctl *Control, s *Stack, r *Resolution) error {
		switch {
		case r.Status != pc.ResolutionPending:
			return detail(ErrDriftState, "the resolution is %s, not pending", r.Status)
		case r.RequestUser == userID:
			return detail(ErrApprovalForbidden, "you cannot approve your own request")
		}
		r.ReviewUser, r.ReviewNote = userID, note
		patch := ResolutionPatch{Status: pc.ResolutionRunning, Review: true, ReviewUser: userID, ReviewNote: note}
		spec := runSpec{ID: runID, Creator: r.RequestUser, Trigger: pc.TriggerResolution}
		entry := map[string]any{"kind": r.Kind, "note": note}
		switch r.Kind {
		case pc.ResolveAdopt:
			spec.Kind = pc.RunSync
			// 要写回的变量取值来自最近一次核对读到的实际值，状态同步读的却是同步那一刻的云上：核对得太久之前，
			// 两者可能已经对不上。先重新核对再批准。
			if err := uc.k.adoptFresh(s); err != nil {
				return err
			}
			// 申请之后可能又核对过、漂移项有变：按此刻的漂移项重算要写回的变量。
			values, _, err := uc.k.adoptVariables(ctx, s)
			if err != nil {
				return err
			}
			patch.Variables, r.Variables = values, values
		case pc.ResolveWaive:
			// 申请之后别人可能又登记了豁免：批准时再核一次上限。
			if _, err := uc.mergedWaivers(ctx, s.ID, r.Waivers); err != nil {
				return err
			}
			if err := uc.k.Waivers.Add(ctx, tx, s.ID, r.Waivers, r.ID, userID); err != nil {
				return err
			}
			spec.Kind = pc.RunCheck
		case pc.ResolveClose:
			// 申请之后有的漂移项可能已经自行消失或被别的处理关掉：只关仍待处理的，其余跳过并记进变更记录；
			// 一条都不剩时申请同样了结——否则它永远批不了，还占着栈上唯一的申请名额。
			patch.Status = pc.ResolutionDone
			n, err := uc.closeItems(ctx, tx, s, r)
			if err != nil {
				return err
			}
			entry["closed"], entry["already_handled"] = n, len(r.DriftIDs)-n
		default:
			return detail(ErrDriftState, "a %s resolution is not reviewed here", r.Kind)
		}
		if spec.Kind != "" {
			run, err := uc.k.submitRun(ctx, tx, ctl, s, spec)
			if err != nil {
				return err
			}
			patch.RunID = run.ID
		}
		ok, err := uc.k.Resolutions.Transition(ctx, tx, id, []string{pc.ResolutionPending}, patch)
		if err != nil {
			return err
		}
		if !ok {
			return ErrDriftState
		}
		entry["run_id"], entry["status"], entry["variables"] = patch.RunID, patch.Status, slices.Sorted(maps.Keys(r.Variables))
		return uc.k.record(ctx, tx, resolutionEntry(s, r, actApprove, entry))
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Resolutions.Get(ctx, id)
}

// Reject 驳回待审批的处理申请。own 为真（经「取消自己的申请」接口进入）时只能取消自己的。
// 已在执行中的申请不在这里结束：等它的运行结束；回滚的申请撤回它引出的计划即可。
func (uc *DriftUsecase) Reject(ctx context.Context, userID, id, note string, own bool) (*Resolution, error) {
	note = strings.TrimSpace(note)
	if len(note) > maxNoteBytes {
		return nil, detail(ErrInvalid, "note is too long")
	}
	err := uc.inResolutionTx(ctx, userID, id, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack, r *Resolution) error {
		if own && r.RequestUser != userID {
			return detail(ErrApprovalForbidden, "you can only cancel your own request")
		}
		ok, err := uc.k.Resolutions.Transition(ctx, tx, id, []string{pc.ResolutionPending},
			ResolutionPatch{Status: pc.ResolutionRejected, Review: true, ReviewUser: userID, ReviewNote: note})
		if err != nil {
			return err
		}
		if !ok {
			return detail(ErrDriftState, "the resolution is %s, not pending", r.Status)
		}
		return uc.k.record(ctx, tx, resolutionEntry(s, r, actReject, map[string]any{"kind": r.Kind, "note": note, "own": own}))
	})
	if err != nil {
		return nil, err
	}
	return uc.k.Resolutions.Get(ctx, id)
}

// RemoveWaiver 删除栈上的一条豁免（收紧，不需要审批），并请求一次核对：之后这个属性的带外修改又会被发现。
func (uc *DriftUsecase) RemoveWaiver(ctx context.Context, userID, stackID, address, attribute string) error {
	return uc.k.inStackTxAs(ctx, userID, stackID, true, func(ctx context.Context, tx txrun.Tx, _ *Control, s *Stack) error {
		ok, err := uc.k.Waivers.Delete(ctx, tx, s.ID, address, attribute)
		if err != nil {
			return err
		}
		if !ok {
			return ErrNotFound
		}
		if err := uc.k.Stacks.RequestCheck(ctx, tx, s.ID, checkCauseWaiver); err != nil {
			return err
		}
		return uc.k.record(ctx, tx, auditevent.Entry{
			ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actRemoveWaiver,
			Summary: "删除豁免 " + address + "." + attribute, Detail: map[string]any{"address": address, "attribute": attribute},
		})
	})
}

// resolutionEntry 处理申请的一条变更记录。
func resolutionEntry(s *Stack, r *Resolution, action string, d map[string]any) auditevent.Entry {
	return auditevent.Entry{
		ObjectType: objDriftResolution, ObjectID: r.ID, ObjectName: s.Name, Scope: s.ID, Action: action,
		Summary: resolveKindText[r.Kind], Detail: d,
	}
}

// waiversDroppedEntry 一次运行里豁免没有生效（加入后配置无法加载，执行节点整组丢弃后继续）的变更记录。
func waiversDroppedEntry(s *Stack, run *Run, why string) auditevent.Entry {
	return auditevent.Entry{
		ObjectType: objStack, ObjectID: s.ID, ObjectName: s.Name, Action: actWaiversDropped,
		Summary: "豁免未生效", Detail: map[string]any{"run_id": run.ID, "reason": why, "source": "system"},
	}
}

// resolveKindText 处理方式的中文名（通知与变更记录用）。
var resolveKindText = map[string]string{
	pc.ResolveAdopt: "采纳带外变更", pc.ResolveRevert: "回滚带外变更", pc.ResolveWaive: "豁免属性", pc.ResolveClose: "关闭漂移项",
}

// driftApprovePerms 审批漂移处理申请的权限码（给待审批通知找收件人）。
var driftApprovePerms = []string{"provision.drift.approve"}

// driftPendingNotice 漂移处理申请等待审批的通知。
func driftPendingNotice(site SiteURL, s *Stack, r *Resolution, to []string) Notice {
	return Notice{
		Severity: 3,
		Title:    resolveKindText[r.Kind] + "待审批：" + s.Name,
		Payload: notifyevents.ProvisionDriftPendingApproval{
			ProvisionStack: stackPayload(site, s), ResolutionID: r.ID, Kind: r.Kind, KindText: resolveKindText[r.Kind],
			Items: int32(min(len(r.DriftIDs), 1<<30)), Reason: r.Reason, URL: site.link("/provision/stack/" + s.ID + "?tab=drift"),
		},
		DedupKey:   "provision:drift_resolution:" + r.ID + ":pending",
		Recipients: to,
	}
}
