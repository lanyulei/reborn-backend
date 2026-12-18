package biz

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	pc "github.com/lanyulei/reborn/backend/kit/provisioncontract"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// ---------------------------------------------------------------------------
// 通知：计划作废 / 过期、运行失败、栈需要核对或出现漂移（设计 7.3 第 4 步、7.4、7.5）。
// 只在后台循环的落账 / 派发 / 过期事务里发出，与状态机写入同一事务；人自己做的撤回、拒绝、撤销不通知。
// ---------------------------------------------------------------------------

// noticeTitleMaxBytes 通知标题的字节上限（通知域的校验口径）。
const noticeTitleMaxBytes = 255

// Notice 一条通知。
type Notice struct {
	Severity   int32
	Title      string
	Payload    notifyevents.Payload
	DedupKey   string
	Recipients []string
}

// Notifier 写通知事件（组合根适配 notify 域的 NotificationWriter）。nil = 不发通知。
type Notifier interface {
	NotifyTx(ctx context.Context, tx txrun.Tx, n Notice) error
}

// Approvers 找有某项审批权的人（组合根以 system 域适配）。nil = 待审批不通知。
type Approvers interface {
	// Holders 被授予了任一给定权限码的可用用户，至多 limit 个。
	Holders(ctx context.Context, perms []string, limit int) ([]string, error)
}

// 审批权限码（与 api/provision/v1 里 rpc 的 perm 选项一致；只用来给待审批通知找收件人，授权判定不走这里）。
var (
	planApprovePerms   = []string{"provision.plan.approve", "provision.plan.approve_elevated"}
	permitApprovePerms = []string{"provision.permit.approve", "provision.permit.approve_elevated"}
	restoreReviewPerms = []string{"provision.stack.approve_state_restore"}
)

const (
	// maxReviewers 一条待审批通知至多点名的人数（通知域的显式收件人上限）。
	maxReviewers = 20
	// reviewerCandidates 过数据范围之前至多取多少个有审批权的人。
	reviewerCandidates = 60
)

// reviewers 该收到「待审批」通知的人：有审批权、够档位改这个栈、不在 exclude 里（申请人不能审批自己的）。
// 至多 maxReviewers 个。没有装配 Approvers 时为空（不通知）。
func (k *Kernel) reviewers(ctx context.Context, s *Stack, perms []string, exclude ...string) ([]string, error) {
	if k.Approvers == nil || k.Notifier == nil {
		return nil, nil
	}
	candidates, err := k.Approvers.Holders(ctx, perms, reviewerCandidates)
	if err != nil {
		return nil, fmt.Errorf("list approvers: %w", err)
	}
	out := make([]string, 0, min(len(candidates), maxReviewers))
	for _, id := range candidates {
		if len(out) == maxReviewers {
			break
		}
		if id == "" || slices.Contains(exclude, id) {
			continue
		}
		if s.ProjectID != "" {
			// 归属了项目的栈：审批（改这个栈）要够档位，不够的人收到了也批不了。
			sc, err := k.scopeOf(ctx, id)
			if err != nil {
				return nil, err
			}
			if !sc.reads(s.ProjectID) || !sc.canWrite(s) {
				continue
			}
		}
		out = append(out, id)
	}
	return out, nil
}

// planPendingNotice 计划等待审批的通知。
func planPendingNotice(site SiteURL, s *Stack, p *Plan, to []string) Notice {
	title := "变更计划待审批：" + s.Name
	if p.Destroy {
		title = "整栈销毁计划待审批：" + s.Name
	}
	severity := int32(2)
	if p.Elevated || p.Destroy {
		severity = 3
	}
	return Notice{
		Severity: severity,
		Title:    title,
		Payload: notifyevents.ProvisionPlanPendingApproval{
			ProvisionStack: stackPayload(site, s), PlanID: p.ID, Destroy: p.Destroy, Elevated: p.Elevated,
			Creates: p.Counts.Create, Updates: p.Counts.Update, Replaces: p.Counts.Replace, Deletes: p.Counts.Delete,
			ExpireText: humanDuration(p.TTL), URL: site.link("/provision/plan/" + p.ID),
		},
		DedupKey:   "provision:plan:" + p.ID + ":pending",
		Recipients: to,
	}
}

// permitPendingNotice 销毁许可等待审批的通知。
func permitPendingNotice(site SiteURL, s *Stack, p *Permit, to []string) Notice {
	return Notice{
		Severity: 3,
		Title:    "销毁许可待审批：" + s.Name,
		Payload: notifyevents.ProvisionPermitPendingApproval{
			ProvisionStack: stackPayload(site, s), PermitID: p.ID, WholeStack: p.WholeStack,
			Targets: int32(min(len(p.Targets), 1<<30)), Reason: p.Reason, BackupNote: p.BackupNote, Elevated: s.Production,
			URL: site.link("/provision/permit?id=" + p.ID),
		},
		DedupKey:   "provision:permit:" + p.ID + ":pending",
		Recipients: to,
	}
}

// restorePendingNotice 状态版本恢复申请等待审批的通知。
func restorePendingNotice(site SiteURL, s *Stack, r *StateRestore, to []string) Notice {
	return Notice{
		Severity: 3,
		Title:    "状态版本恢复待审批：" + s.Name,
		Payload: notifyevents.ProvisionStateRestorePendingApproval{
			ProvisionStack: stackPayload(site, s), RestoreID: r.ID, Serial: r.Serial, CurrentSerial: s.StateSerial,
			Reason: r.Reason, URL: site.link("/provision/stack/" + s.ID),
		},
		DedupKey:   "provision:state_restore:" + r.ID + ":pending",
		Recipients: to,
	}
}

// SiteURL 前端站点地址（无结尾斜杠；空 = 通知里的链接用相对路径）。
type SiteURL string

// 运行类型与计划状态的中文名（通知文案用）。
var (
	runKindText = map[string]string{
		pc.RunPlan: "生成变更计划", pc.RunApply: "执行变更", pc.RunCheck: "只读核对", pc.RunSync: "状态跟随实际",
	}
	planClosedText = map[string]string{pc.PlanVoid: "已作废", pc.PlanExpired: "已过期"}
)

// notify 发一条通知；没有装配 Notifier 时什么都不做。通知内容被通知域拒绝的情况由适配器吞掉（只丢这一条）。
func (k *Kernel) notify(ctx context.Context, tx txrun.Tx, n Notice) error {
	if k.Notifier == nil || len(n.Recipients) == 0 {
		return nil
	}
	n.Title = workq.Truncate(n.Title, noticeTitleMaxBytes)
	if err := k.Notifier.NotifyTx(ctx, tx, n); err != nil {
		return fmt.Errorf("notify %s: %w", n.Payload.EventName(), err)
	}
	return nil
}

// notifyAll 依次发出多条通知。
func (k *Kernel) notifyAll(ctx context.Context, tx txrun.Tx, notices []Notice) error {
	for _, n := range notices {
		if err := k.notify(ctx, tx, n); err != nil {
			return err
		}
	}
	return nil
}

// recipients 去重后的收件人：申请人 / 发起人与栈负责人，空的去掉。
func recipients(users ...string) []string {
	out := make([]string, 0, len(users))
	for _, u := range users {
		if u == "" {
			continue
		}
		seen := false
		for _, o := range out {
			if o == u {
				seen = true
				break
			}
		}
		if !seen {
			out = append(out, u)
		}
	}
	return out
}

func (site SiteURL) link(path string) string {
	return strings.TrimRight(string(site), "/") + path
}

func stackPayload(site SiteURL, s *Stack) notifyevents.ProvisionStack {
	return notifyevents.ProvisionStack{
		StackID: s.ID, StackName: s.Name, Env: s.Env, Production: s.Production, StackURL: site.link("/provision/stack/" + s.ID),
	}
}

// planVoidedNotice 计划被系统作废或过期的通知：发给申请人与栈负责人。status 是计划的新状态（void / expired）。
func planVoidedNotice(site SiteURL, s *Stack, p *Plan, status, reason string) Notice {
	return Notice{
		Severity: 2,
		Title:    "变更计划" + planClosedText[status] + "：" + s.Name,
		Payload: notifyevents.ProvisionPlanVoided{
			ProvisionStack: stackPayload(site, s), PlanID: p.ID, Status: status, StatusText: planClosedText[status],
			Reason: reason, Destroy: p.Destroy, URL: site.link("/provision/plan/" + p.ID),
		},
		DedupKey:   "provision:plan:" + p.ID + ":" + status,
		Recipients: recipients(p.Creator, s.OwnerUser),
	}
}

// runFailedNotice 运行失败的通知：发给发起人与栈负责人。
func runFailedNotice(site SiteURL, s *Stack, run *Run) Notice {
	severity := int32(2)
	if run.Applied {
		severity = 3
	}
	return Notice{
		Severity: severity,
		Title:    runKindText[run.Kind] + "失败：" + s.Name,
		Payload: notifyevents.ProvisionRunFailed{
			ProvisionStack: stackPayload(site, s), RunID: run.ID, Kind: run.Kind, KindText: runKindText[run.Kind],
			Outcome: run.Outcome, Error: run.Error, ErrorCategory: run.ErrorCategory, Applied: run.Applied,
			URL: site.link("/provision/run/" + run.ID),
		},
		DedupKey:   "provision:run:" + run.ID + ":" + run.Status,
		Recipients: recipients(run.Creator, s.OwnerUser),
	}
}

// stackStatusNotice 栈进入「需要核对」/「漂移待处理」的通知：发给引起它的运行的发起人与栈负责人。
func stackStatusNotice(site SiteURL, s *Stack, status string, run *Run, reason string, fenceWait time.Duration) Notice {
	p := notifyevents.ProvisionStackStatus{
		ProvisionStack: stackPayload(site, s), Status: status, Reason: reason, URL: site.link("/provision/stack/" + s.ID),
	}
	title := "资源栈需要核对：" + s.Name
	p.StatusText = "需要核对"
	if status == pc.StackDrifted {
		title, p.StatusText = "资源栈出现漂移："+s.Name, "漂移待处理"
	}
	creator := ""
	if run != nil {
		p.RunID, p.RunKind, creator = run.ID, run.Kind, run.Creator
	}
	if status == pc.StackNeedsCheck && fenceWait > 0 {
		p.FenceWait = "约 " + humanDuration(fenceWait)
	}
	return Notice{
		Severity: 3, Title: title, Payload: p,
		DedupKey:   "provision:stack:" + s.ID + ":" + status + ":" + p.RunID,
		Recipients: recipients(creator, s.OwnerUser),
	}
}

// settleNotices 一次运行落账时要发的通知（纯函数）：
//   - 执行类在动手之前失败（计划作废）只发计划作废，不再重复发运行失败；动手之后失败发运行失败；
//   - 计划 / 核对 / 状态同步失败发运行失败；
//   - 栈变为需要核对 / 漂移待处理各发一条（含恢复纪元变化造成的需要核对）。
func settleNotices(site SiteURL, s *Stack, run *Run, res settleResult, applied *Plan) []Notice {
	var out []Notice
	if applied != nil && res.ApplyPlanStatus == pc.PlanVoid {
		out = append(out, planVoidedNotice(site, s, applied, pc.PlanVoid, res.VoidReason))
	} else if run.Status == pc.RunFailed {
		out = append(out, runFailedNotice(site, s, run))
	}
	switch res.StackStatus {
	case pc.StackNeedsCheck:
		// 落账表在三种情况下把栈置为需要核对：运行结果未知；会改状态的运行失败且节点不能确认状态完整写入
		// （StateAtRisk）；运行建单之后声明过数据恢复。
		reason := "运行建单之后平台声明过数据恢复，记录的状态可能比云上旧"
		switch {
		case run.Status == pc.RunUnknown:
			reason = "执行结果未知：执行节点失联，平台不会重新派发这次运行"
		case run.Status == pc.RunFailed && pc.RunWritesState(run.Kind) && run.Result != nil && run.Result.StateAtRisk:
			reason = "执行器最后的状态可能没有完整写入平台，云上可能有不在状态里的资源；请先处理未采纳状态（如有）并核对"
		}
		out = append(out, stackStatusNotice(site, s, pc.StackNeedsCheck, run, reason, s.FenceWait))
	case pc.StackDrifted:
		out = append(out, stackStatusNotice(site, s, pc.StackDrifted, run, runKindText[run.Kind]+"时发现云上实际与记录的状态不一致", 0))
	}
	return out
}

// humanDuration 粗粒度的中文时长（通知文案用）：不到一分钟按一分钟算。
func humanDuration(d time.Duration) string {
	minutes := int((d + time.Minute - 1) / time.Minute)
	if minutes < 1 {
		minutes = 1
	}
	if minutes < 60 {
		return fmt.Sprintf("%d 分钟", minutes)
	}
	if minutes%60 == 0 {
		return fmt.Sprintf("%d 小时", minutes/60)
	}
	return fmt.Sprintf("%d 小时 %d 分钟", minutes/60, minutes%60)
}
