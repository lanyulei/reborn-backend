package biz

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/workq"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	kc "github.com/lanyulei/reborn/backend/kit/k8scontract"

	"github.com/go-kratos/kratos/v3/errors"
)

// ---------------------------------------------------------------------------
// 后台：执行权限申请、过期、把结果写回工单并通知发起人
// ---------------------------------------------------------------------------

// ChangeWorker core 的 k8s-change 循环。多实例并发安全：领取都是行锁 SKIP LOCKED 或条件更新。
type ChangeWorker struct {
	queue  ChangeQueue
	flow   ChangeFlow
	scopes ScopeRepo
	roles  SelfRoles
	notes  TicketNotes
	events biznotify.NotificationWriter
	// refresh / identities / accounts 已批准变更单的发起人身份刷新（nil = 不刷新，仅单元测试）。
	refresh    ChangeRefresher
	identities RoleSource
	accounts   Accounts
	txm        txrun.Manager
	site       string
	log        *slog.Logger
	now        func() time.Time
	// refreshRotation 身份刷新的轮转游标（见 refreshRequesters）。
	refreshRotation *workq.Rotation[ApprovedChange]
}

// ChangeWorkerDeps 变更执行循环的依赖。
type ChangeWorkerDeps struct {
	Queue      ChangeQueue
	Flow       ChangeFlow
	Scopes     ScopeRepo
	Roles      SelfRoles
	Notes      TicketNotes
	Events     biznotify.NotificationWriter
	Refresh    ChangeRefresher
	Identities RoleSource
	Accounts   Accounts
	Txm        txrun.Manager
	Site       ChangeSiteURL
	Logger     *slog.Logger
}

// NewChangeWorker new a ChangeWorker.
func NewChangeWorker(d ChangeWorkerDeps) *ChangeWorker {
	return &ChangeWorker{
		refreshRotation: workq.NewRotation(func(c ApprovedChange) string { return c.ID }),
		queue:           d.Queue, flow: d.Flow, scopes: d.Scopes, roles: d.Roles, notes: d.Notes, events: d.Events, txm: d.Txm,
		refresh: d.Refresh, identities: d.Identities, accounts: d.Accounts,
		site: strings.TrimRight(string(d.Site), "/"), log: d.Logger, now: time.Now,
	}
}

const changeWorkerBatch = 20

// Run 处理一轮，返回处理的行数（有积压时立即再跑一轮）。
func (w *ChangeWorker) Run(ctx context.Context) (int, error) {
	done := 0
	if sweeper, ok := w.queue.(OrphanSweeper); ok {
		n, err := sweeper.SweepOrphans(ctx, orphanChangeAge)
		if err != nil {
			return done, err
		}
		if n > 0 {
			w.log.WarnContext(ctx, "removed k8s changes left pending without a ticket", "count", n)
		}
	}
	if err := w.refreshRequesters(ctx); err != nil {
		return done, err
	}
	for range changeWorkerBatch {
		c, err := w.queue.ClaimPermission(ctx)
		if err != nil {
			return done, err
		}
		if c == nil {
			break
		}
		status, msg := kc.ChangeSucceeded, ""
		if err := w.grant(ctx, c); err != nil {
			status, msg = kc.ChangeFailed, truncateRunes(errors.FromError(err).Message, kc.MaxChangeMessage)
			w.log.WarnContext(ctx, "grant requested k8s permission failed", "change_id", c.ID, "error", err)
		}
		if err := w.flow.Finish(ctx, c.ID, status, msg); err != nil {
			return done, err
		}
		done++
	}
	if _, err := w.queue.Expire(ctx); err != nil {
		return done, err
	}
	for range changeWorkerBatch {
		var c *Change
		err := w.txm.WithinTx(ctx, func(tx txrun.Tx) error {
			var err error
			if c, err = w.queue.NoteTx(ctx, tx); err != nil || c == nil {
				return err
			}
			return w.notify(ctx, tx, c)
		})
		if err != nil {
			return done, err
		}
		if c == nil {
			break
		}
		w.comment(ctx, c)
		done++
	}
	if done < changeWorkerBatch {
		return 0, nil
	}
	return done, nil
}

// MergeScope 把一条授权并入角色已有的数据范围：同一集群同一命名空间取较高档位。
func MergeScope(cur []*RoleScope, clusterID, namespace string, level int32) []*RoleScope {
	out := make([]*RoleScope, 0, len(cur)+1)
	found := false
	for _, s := range cur {
		n := *s
		if n.ClusterID == clusterID && n.Namespace == namespace {
			found = true
			n.Level = max(n.Level, level)
		}
		out = append(out, &n)
	}
	if !found {
		out = append(out, &RoleScope{ClusterID: clusterID, Namespace: namespace, Level: level})
	}
	return out
}

// grant 执行一张「申请权限」变更单：把授权记到申请人的专属角色上（没有则创建并绑定给他）。
// 审批即授权：这里以系统身份写入，审计记申请人与变更单。
func (w *ChangeWorker) grant(ctx context.Context, c *Change) error {
	var req kc.PermissionRequest
	if err := json.Unmarshal(c.Params, &req); err != nil {
		return detail(ErrChangeInvalid, "malformed permission request")
	}
	if req.Level < kc.LevelView || req.Level > kc.LevelAdmin {
		return detail(ErrChangeInvalid, "level %d cannot be granted by a request", req.Level)
	}
	if err := checkSelfServiceScope(req); err != nil { // 执行前再校验一次：规则收紧前提交的申请同样受限
		return err
	}
	roleID, err := w.roles.Ensure(ctx, c.RequesterID, c.RequesterName)
	if err != nil {
		return err
	}
	det, _ := json.Marshal(map[string]any{"changeId": c.ID, "clusterId": c.ClusterID, "namespace": req.Namespace, "level": req.Level})
	// 并入必须是一个原子动作（同一事务 + 角色级锁）：多实例下同一用户的两张申请被两个实例同时领取时，
	// 各自「读出 → 合并 → 整组替换」会互相覆盖，其中一张已标执行成功、授权却不在。
	return w.scopes.Grant(ctx, roleID, &RoleScope{ClusterID: c.ClusterID, Namespace: req.Namespace, Level: req.Level}, &AuditEntry{
		UserID: c.RequesterID, Username: c.RequesterName, ClientIP: c.ClientIP, RequestID: c.ID,
		Resource: kc.AuditResourceRoleScope, Action: kc.ActionScopeReplace, Detail: det,
	})
}

func changeStatusText(status int32) string {
	switch status {
	case kc.ChangeSucceeded:
		return "已执行成功"
	case kc.ChangeFailed:
		return "执行失败"
	case kc.ChangeExpired:
		return "已批准但超过有效期未能执行，已作废"
	case kc.ChangeRejected:
		return "审批未通过"
	case kc.ChangeCancelled:
		return "已撤回"
	}
	return ""
}

// notify 事务内给发起人写一条结果通知。审批未通过 / 已撤回不另发（工单流程自己会通知）。
func (w *ChangeWorker) notify(ctx context.Context, tx txrun.Tx, c *Change) error {
	if c.Status != kc.ChangeSucceeded && c.Status != kc.ChangeFailed && c.Status != kc.ChangeExpired {
		return nil
	}
	eventType, severity, title := kc.NotifyChangeFailed, int32(3), "变更未执行："+c.Summary
	if c.Status == kc.ChangeSucceeded {
		eventType, severity, title = kc.NotifyChangeSucceeded, 1, "变更已执行："+c.Summary
	}
	msg := c.Message
	if c.Status == kc.ChangeExpired && msg == "" {
		msg = "批准后超过有效期，未执行"
	}
	payload, err := json.Marshal(map[string]any{
		"title": truncateRunes(title, 200), "change_id": c.ID, "cluster_id": c.ClusterID, "cluster_name": c.ClusterName,
		"namespace": c.Namespace, "target": strings.TrimSpace(c.ResKind + " " + c.Name), "summary": c.Summary,
		"status_text": changeStatusText(c.Status), "message": msg, "ticket_id": c.TicketID, "ticket_number": c.TicketNumber,
		"change_url": w.site + "/k8s/change?id=" + c.ID, "time": w.now().Format("2006-01-02 15:04:05"),
	})
	if err != nil {
		return err
	}
	_, err = w.events.NotifyEvent(ctx, tx, biznotify.Event{
		EventType: eventType, Severity: severity, Title: truncateRunes(title, 200), Payload: payload,
		DedupKey: "k8s:change:" + c.ID, GroupKey: "k8s:change:" + c.ClusterID, Recipients: []string{c.RequesterID},
	})
	if e := errors.FromError(err); err != nil && e != nil && e.Code >= 400 && e.Code < 500 {
		// 通知内容被通知域拒绝只影响这一条通知，不让它卡住结果回写。
		w.log.WarnContext(ctx, "k8s change notification rejected", "change_id", c.ID, "error", err)
		return nil
	}
	return err
}

// comment 把执行结果以评论写回工单（尽力而为：失败只记日志，结果仍可在变更单页面看到）。
func (w *ChangeWorker) comment(ctx context.Context, c *Change) {
	if c.TicketID == "" || (c.Status != kc.ChangeSucceeded && c.Status != kc.ChangeFailed && c.Status != kc.ChangeExpired) {
		return
	}
	text := "【系统】变更" + changeStatusText(c.Status)
	if c.Message != "" {
		text += "：" + truncateRunes(c.Message, 1500)
	}
	if err := w.notes.Comment(ctx, c.TicketID, c.RequesterID, text); err != nil {
		w.log.WarnContext(ctx, "write k8s change result to ticket failed", "change_id", c.ID, "ticket_id", c.TicketID, "error", err)
	}
}

// maxRefreshChanges 每轮刷新的已批准变更单上限。
const maxRefreshChanges = 500

// refreshRequesters 已批准、尚未执行的变更单按发起人此刻的状态刷新身份快照：批准时记下的启用角色与
// 是否超管最长可以存活到失效时间（集群离线时变更单一直停在已批准），其间发起人可能被停用、删除或
// 解绑角色。账号已不可用 → 变更单直接置为失败；否则把快照换成当前的角色（数据面据此以发起人身份执行，
// 权限仍由集群判定）。每轮循环执行一次，生效延迟为一个循环周期。
//
// 每轮看一批、下一轮接着往后看、看到头再从头来：此前每轮都只取最早的 500 张，集群离线时这 500 张一直
// 停在已批准，排在后面的永远轮不到刷新，可能按旧角色执行。
func (w *ChangeWorker) refreshRequesters(ctx context.Context) error {
	if w.refresh == nil {
		return nil
	}
	// 每轮看一批、下一轮接着往后看、看到头再从头来：已批准的变更单多于一批时，排在后面的也轮得到。
	items, err := w.refreshRotation.Read(ctx, maxRefreshChanges, w.refresh.Approved)
	if err != nil {
		return err
	}
	type state struct {
		active bool
		req    *kc.ChangeRequester
	}
	users := map[string]*state{}
	for _, it := range items {
		st := users[it.RequesterID]
		if st == nil {
			st = &state{}
			users[it.RequesterID] = st
			active, err := w.accounts.Active(ctx, it.RequesterID)
			if err != nil && errors.FromError(err).Code == http.StatusInternalServerError {
				return err
			}
			if err == nil && active {
				isAdmin, roleIDs, err := w.identities.EnabledRoleIDs(ctx, it.RequesterID)
				if err != nil {
					return err
				}
				if roleIDs == nil {
					roleIDs = []string{}
				}
				st.active, st.req = true, &kc.ChangeRequester{UserID: it.RequesterID, RoleIDs: roleIDs, IsAdmin: isAdmin}
			}
		}
		if !st.active {
			// 只对仍处于已批准状态的变更单生效：列出之后可能已被领取执行，不能把执行中的改成失败。
			if err := w.refresh.FailApproved(ctx, it.ID, "发起人的账号已停用或已删除，变更未执行"); err != nil {
				return err
			}
			continue
		}
		if err := w.refresh.RefreshRequester(ctx, it.ID, st.req); err != nil {
			return err
		}
	}
	return nil
}

// selfServiceSystemNamespaces 不接受自助申请的系统命名空间。
var selfServiceSystemNamespaces = map[string]struct{}{
	"kube-system": {}, "kube-public": {}, "kube-node-lease": {}, "reborn-system": {},
}

// checkSelfServiceScope 自助申请权限的范围限制：「全部命名空间」只能申请只读——开发 / 命名空间管理员档位
// 绑到全部命名空间等于能读写 kube-system 里的 Secret 与工作负载，实际上就是集群管理员，而集群管理员
// 不允许自助申请；系统命名空间一律不接受申请。
func checkSelfServiceScope(req kc.PermissionRequest) error {
	if req.Namespace == kc.AllNamespaces {
		if req.Level > kc.LevelView {
			return detail(ErrChangeInvalid, "only the view level can be requested for all namespaces; request a specific namespace instead")
		}
		return nil
	}
	if !nsNamePattern.MatchString(req.Namespace) {
		return detail(ErrChangeInvalid, "invalid namespace")
	}
	if _, system := selfServiceSystemNamespaces[req.Namespace]; system {
		return detail(ErrChangeInvalid, "permissions on system namespaces cannot be requested")
	}
	return nil
}
