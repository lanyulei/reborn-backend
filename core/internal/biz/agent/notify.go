package biz

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	biznotify "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	notifyevents "github.com/lanyulei/reborn/backend/core/internal/biz/notify/events"
	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 运行通知：运行到了需要人知道的状态（有写操作待裁决、失败、成功）时发一条通知事件。运行的状态由数据面直接写库，
// core 不在那条路径上，所以用一条后台循环按「状态变了且还没通知过」领取（agent_run.notified_status）：领取与写通知事件
// 同一事务，多实例安全；每个状态只通知一次，裁决后再次挂起会重新通知（裁决时清掉了标记）。
const (
	// runNotifyBatch 一轮至多处理的运行数；runNotifyMaxAttempts 一个状态的通知最多尝试次数（之后放弃，不堵后面的运行）。
	runNotifyBatch       = 50
	runNotifyMaxAttempts = 6
	// runNotifyWindow 只通知这段时间内变更的运行：循环停了很久之后恢复，不为陈旧的运行补发。
	runNotifyWindow = 24 * time.Hour
	// 通知内容的截断上限（字符）与标题的字节上限（通知域按字节限长）。
	runNotifyResultRunes = 1500
	runNotifyErrorRunes  = 500
	runNotifyTitleBytes  = 255
	// 通知级别（通知域 1-4：1 提示、2 警告）。
	runNotifySeverityInfo    int32 = 1
	runNotifySeverityWarning int32 = 2
)

// SiteURL 前端站点地址（无结尾斜杠；空 = 通知里的链接用相对路径）。
type SiteURL string

// RunURL 运行详情页地址。
func (s SiteURL) RunURL(runID string) string { return string(s) + "/agent/run?id=" + runID }

// RunNotifyQueue 待通知运行的领取与失败记账（data 层实现）。
type RunNotifyQueue interface {
	// ClaimNotifyTx 事务内领取一条「状态属于 waiting / succeeded / failed、且与已通知状态不同」的运行（行锁，SKIP LOCKED），
	// 并把已通知状态置为当前状态；exclude 为本轮已失败的运行；没有返回 nil。
	ClaimNotifyTx(ctx context.Context, tx txrun.Tx, window time.Duration, exclude []string) (*Run, error)
	// RecordNotifyFailure 通知失败记一次并退避；达到上限即放弃（标记为已通知）。返回是否放弃。
	RecordNotifyFailure(ctx context.Context, runID, status string, maxAttempts int, backoff time.Duration) (dropped bool, err error)
}

// RunNotifyDeps RunNotifier 的依赖。
type RunNotifyDeps struct {
	Txs    txrun.Manager
	Queue  RunNotifyQueue
	Defs   DefinitionReader
	Events biznotify.NotificationWriter
	Site   SiteURL
	Log    *slog.Logger
}

// RunNotifier 运行通知用例。
type RunNotifier struct {
	d *RunNotifyDeps
}

// NewRunNotifier new a RunNotifier.
func NewRunNotifier(d *RunNotifyDeps) (*RunNotifier, error) {
	if err := deps.Require("agent run notifier", map[string]any{"Txs": d.Txs, "Queue": d.Queue, "Defs": d.Defs, "Events": d.Events}); err != nil {
		return nil, err
	}
	if d.Log == nil {
		d.Log = slog.Default()
	}
	return &RunNotifier{d: d}, nil
}

// Run 后台循环：处理待通知的运行，每条一个事务。返回处理数（领满时循环立刻再跑一轮）。
func (uc *RunNotifier) Run(ctx context.Context) (int, error) {
	return workq.Drain(ctx, uc.d.Txs.WithinTx, workq.DrainOptions{Name: "agent run notify", Batch: runNotifyBatch, MaxConsecutiveFailures: 5},
		workq.RowHandler[Run, txrun.Tx]{
			Claim: func(ctx context.Context, tx txrun.Tx, exclude []string) (*Run, error) {
				return uc.d.Queue.ClaimNotifyTx(ctx, tx, runNotifyWindow, exclude)
			},
			ID:      func(r *Run) string { return r.ID },
			Process: uc.process,
			Fail: func(ctx context.Context, r *Run, cause error) error {
				return workq.RecordFailure(ctx, uc.d.Log, "agent run notification", []any{"run_id", r.ID, "status", r.Status}, cause,
					func(ctx context.Context, _ string) (bool, error) {
						return uc.d.Queue.RecordNotifyFailure(ctx, r.ID, r.Status, runNotifyMaxAttempts, workq.Backoff(r.NotifyAttempts+1, 30*time.Second, 10*time.Minute))
					})
			},
		})
}

// process 给一条运行发通知（领取已在同一事务里把它标记为已通知）。Agent 已删除、该状态不在通知范围、没有收件人也没有
// 订阅路由可走时，什么都不发——标记照常提交。
func (uc *RunNotifier) process(ctx context.Context, tx txrun.Tx, run *Run) error {
	def, err := uc.d.Defs.Get(ctx, run.AgentID)
	if err != nil {
		if errors.Is(err, ErrAgentNotFound) {
			return nil
		}
		return err
	}
	if !containsString(def.NotifyEvents, run.Status) {
		return nil
	}
	base := notifyevents.AgentRun{
		RunID: run.ID, AgentName: def.Name, AgentTitle: def.Title, TriggerText: triggerText(run.Kind), URL: uc.d.Site.RunURL(run.ID),
	}
	notice := biznotify.Notice{
		Recipients: runRecipients(def, run),
		DedupKey:   "agent-run:" + run.ID + ":" + run.Status + ":" + run.UpdateTime.UTC().Format(time.RFC3339Nano),
		GroupKey:   "agent:" + def.ID,
	}
	switch run.Status {
	case RunWaiting:
		var pending PendingTool
		if len(run.PendingTool) > 0 {
			// 数据面写入的结构；解不开只是少了操作名，不该让通知失败。
			_ = json.Unmarshal(run.PendingTool, &pending)
		}
		title := pending.Title
		if title == "" {
			title = pending.Tool
		}
		notice.Severity = runNotifySeverityWarning
		notice.Title = clipBytes("智能体待裁决："+def.Title+" · "+title, runNotifyTitleBytes)
		notice.Payload = notifyevents.AgentRunWaiting{AgentRun: base, PendingTitle: title, PendingIntent: pending.Intent}
	case RunFailed:
		notice.Severity = runNotifySeverityWarning
		notice.Title = clipBytes("智能体运行失败："+def.Title, runNotifyTitleBytes)
		notice.Payload = notifyevents.AgentRunFailed{AgentRun: base, Error: clipRunes(run.LastError, runNotifyErrorRunes)}
	case RunSucceeded:
		notice.Severity = runNotifySeverityInfo
		notice.Title = clipBytes("智能体运行完成："+def.Title, runNotifyTitleBytes)
		notice.Payload = notifyevents.AgentRunSucceeded{AgentRun: base, Result: clipRunes(run.Result, runNotifyResultRunes), VerifyText: verifyText(run)}
	default:
		return nil
	}
	_, err = uc.d.Events.NotifyEvent(ctx, tx, notice)
	return err
}

// runRecipients 收件人：Agent 定义的通知对象 + 手动发起人（去重，保持顺序）。空 = 交给通知路由解析。
func runRecipients(def *Definition, run *Run) []string {
	out := make([]string, 0, len(def.NotifyUserIDs)+1)
	out = append(out, def.NotifyUserIDs...)
	if run.RequestedBy != "" && !containsString(out, strings.ToLower(run.RequestedBy)) {
		out = append(out, strings.ToLower(run.RequestedBy))
	}
	return out
}

// triggerText 触发方式的中文名。
func triggerText(kind string) string {
	switch kind {
	case TriggerManual:
		return "手动发起"
	case TriggerSchedule:
		return "定时"
	case TriggerIncident:
		return "故障开启"
	case TriggerAlert:
		return "告警触发"
	case TriggerTicket:
		return "工单创建"
	}
	return kind
}

// verifyText 结论核验的中文说明。
func verifyText(run *Run) string {
	switch run.VerifyStatus {
	case "verified":
		return "结论里的事实性陈述均能在工具数据里找到出处"
	case "unverified":
		return "有 " + strconv.Itoa(len(run.VerifyIssues)) + " 条陈述在工具数据里找不到出处，请到运行详情核对"
	case "skipped":
		return "未能完成核验"
	}
	return ""
}

func containsString(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// clipRunes 按字符截断。
func clipRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "…"
}

// clipBytes 按字节截断（不切断多字节字符）。
func clipBytes(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
