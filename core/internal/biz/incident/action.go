package biz

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/deps"
	"github.com/lanyulei/reborn/backend/kit/workq"
)

// 动作发件箱 worker（功能设计 §11.3）：AI 摘要、执行已批准的建议、验证窗口检查、恢复时回写工单、规则自动处置。
// SKIP LOCKED 领取、租约、退避；落账独立超时。

const (
	actionBatch       = 10
	actionLease       = 5 * time.Minute
	actionBackoffBase = 30 * time.Second
	actionBackoffMax  = 30 * time.Minute
	actionMaxAttempts = 5
	actionAIAttempts  = 2
	actionFinishWait  = 10 * time.Second
	actionRetention   = 30 * 24 * time.Hour
	proposalPollBatch = 50
	proposalVerifyMax = 50
)

// ActionUsecase 动作 worker。
type ActionUsecase struct {
	d         *CoreDeps
	x         *IntegrationDeps
	inc       *IncidentUsecase
	proposals *ProposalUsecase
	now       func() time.Time
}

// NewActionUsecase new an ActionUsecase；必填依赖缺失时返回错误。
func NewActionUsecase(d *CoreDeps, x *IntegrationDeps, inc *IncidentUsecase, proposals *ProposalUsecase) (*ActionUsecase, error) {
	const what = "incident action usecase"
	if err := d.require(what); err != nil {
		return nil, err
	}
	if err := x.require(what); err != nil {
		return nil, err
	}
	if err := deps.Require(what, map[string]any{"IncidentUsecase": inc, "ProposalUsecase": proposals}); err != nil {
		return nil, err
	}
	return newActionUsecase(d, x, inc, proposals), nil
}

// newActionUsecase 不做必填校验的装配（单元测试用）。
func newActionUsecase(d *CoreDeps, x *IntegrationDeps, inc *IncidentUsecase, proposals *ProposalUsecase) *ActionUsecase {
	return &ActionUsecase{d: d, x: x, inc: inc, proposals: proposals, now: time.Now}
}

// actionPermanent 不可重试的失败。
type actionPermanent struct{ msg string }

func (e *actionPermanent) Error() string { return e.msg }

func permanent(format string, args ...any) error {
	return &actionPermanent{msg: fmt.Sprintf(format, args...)}
}

// errRescheduled 动作已自行重排（Retry 已写回下次执行时间），本轮不落账。
var errRescheduled = errors.New("incident action: rescheduled")

// Run 处理一批动作（后台循环 incident-action）：领取、续租围栏、失败分类、退避重试、放弃、停机放回由
// kit/workq.Runner 统一处理；这里只给出落账方式（actionQueue）与「执行一条」（handle）。
// 永久失败（actionPermanent）直接放弃；其余按 30s×2^n 退避重试到该类动作的次数上限；
// 已自行重排的（errRescheduled）本轮不落账。
func (uc *ActionUsecase) Run(ctx context.Context) (int, error) {
	runner, err := workq.New[*Action](actionQueue{uc: uc}, uc.handle, workq.Policy[*Action]{
		Name: "incident-action", Batch: actionBatch, Lease: actionLease,
		// 同批靠后的动作开始前先续租：一批最多 10 条、AI 摘要一条最长 60 秒，排在后面的可能已过了租约，
		// 不续租的话别的实例会重新领走，同一条动作执行两遍（重复的工单评论、摘要）。
		Renew:         true,
		Attempts:      func(a *Action) int32 { return a.Attempts },
		MaxAttempts:   func(a *Action) int32 { return maxAttempts(a.Kind) },
		Permanent:     func(err error) bool { var p *actionPermanent; return errors.As(err, &p) },
		Backoff:       func(attempts int32) time.Duration { return backoff(attempts, actionBackoffBase, actionBackoffMax) },
		FinishTimeout: actionFinishWait,
		Logger:        uc.d.Logger,
		Attrs:         func(a *Action) []any { return []any{"action", a.ID, "kind", a.Kind, "incident", a.IncidentID} },
	})
	if err != nil {
		return 0, err
	}
	return runner.Run(ctx)
}

func maxAttempts(kind int32) int32 {
	if kind == ActionAISummary {
		return actionAIAttempts
	}
	return actionMaxAttempts
}

// handle 执行一条动作；落账交给 Runner。
func (uc *ActionUsecase) handle(ctx context.Context, a *Action) (workq.Finisher, error) {
	err := uc.execute(ctx, a)
	if errors.Is(err, errRescheduled) {
		return nil, workq.ErrSettled
	}
	return nil, err
}

// actionQueue 把动作仓储接成 workq.Store。
type actionQueue struct{ uc *ActionUsecase }

func (q actionQueue) Claim(ctx context.Context, limit int, lease time.Duration) ([]*Action, error) {
	return q.uc.d.Actions.Claim(ctx, limit, lease)
}

func (q actionQueue) Renew(ctx context.Context, a *Action, lease time.Duration) (bool, error) {
	return q.uc.d.Actions.Renew(ctx, a, lease)
}

func (q actionQueue) Done(ctx context.Context, a *Action) error {
	return q.uc.finish(ctx, a, OutboxDone, "")
}

func (q actionQueue) Drop(ctx context.Context, a *Action, reason string) error {
	return q.uc.finish(ctx, a, OutboxDropped, reason)
}

func (q actionQueue) Retry(ctx context.Context, a *Action, backoff time.Duration, reason string) error {
	return q.uc.d.Actions.Retry(ctx, a, backoff, reason)
}

// finish 以围栏落账；围栏未命中（已被别的实例重新领取或已终结）报告 workq.ErrFenceLost。
func (uc *ActionUsecase) finish(ctx context.Context, a *Action, status int32, note string) error {
	return uc.d.Txm.WithinTx(ctx, func(tx Tx) error {
		ok, err := uc.d.Actions.FinishTx(ctx, tx, a, status, note)
		if err != nil {
			return err
		}
		if !ok {
			return workq.ErrFenceLost
		}
		return nil
	})
}

func (uc *ActionUsecase) execute(ctx context.Context, a *Action) error {
	switch a.Kind {
	case ActionAISummary:
		if uc.x.AI == nil || !uc.x.AI.Available() {
			return permanent("智能助手未配置模型密钥")
		}
		_, err := uc.inc.summarize(ctx, a.IncidentID)
		if isNotFound(err) {
			return permanent("故障不存在")
		}
		return err
	case ActionProposalExec:
		err := uc.proposals.execute(ctx, a.RefID)
		if isNotFound(err) {
			return permanent("建议不存在")
		}
		return err
	case ActionVerify:
		return uc.verify(ctx, a)
	case ActionTicketNote:
		return uc.ticketNote(ctx, a)
	case ActionAutoPropose:
		var payload struct {
			Mode int32 `json:"mode"`
		}
		_ = json.Unmarshal(a.Payload, &payload)
		err := uc.proposals.autoPropose(ctx, a.IncidentID, &playbookTrigger{PlaybookID: a.RefID, Mode: payload.Mode})
		if isNotFound(err) {
			return permanent("故障不存在")
		}
		return err
	}
	return permanent("unknown action kind %d", a.Kind)
}

// verify 验证窗口：窗口未到则重排到窗口结束。
func (uc *ActionUsecase) verify(ctx context.Context, a *Action) error {
	p, err := uc.d.Proposals.Get(ctx, a.RefID)
	if err != nil {
		if isNotFound(err) {
			return permanent("建议不存在")
		}
		return err
	}
	if p.Status != ProposalSucceeded || p.VerifyResult != nil {
		return nil
	}
	if p.VerifyUntil != nil && p.VerifyUntil.After(uc.now()) {
		// 还没到：按剩余时间重排（Retry 的退避改成精确等待），并告知 handle 不要把它落账为已完成。
		if err := uc.d.Actions.Retry(ctx, a, p.VerifyUntil.Sub(uc.now())+time.Second, "等待验证窗口结束"); err != nil {
			return err
		}
		return errRescheduled
	}
	var payload struct {
		AlertsBefore int32 `json:"alerts_before"`
	}
	_ = json.Unmarshal(a.Payload, &payload)
	return uc.proposals.verify(ctx, p, payload.AlertsBefore)
}

// ticketNote 故障恢复时在关联工单（转工单 / 改进项建单）上追加记录。
func (uc *ActionUsecase) ticketNote(ctx context.Context, a *Action) error {
	inc, err := uc.d.Incidents.Get(ctx, a.IncidentID)
	if err != nil {
		if isNotFound(err) {
			return permanent("故障不存在")
		}
		return err
	}
	events, err := uc.d.Events.Recent(ctx, inc.ID, nil, 500)
	if err != nil {
		return err
	}
	noted := map[string]struct{}{}
	for _, ev := range events {
		if ev.Type != EventTicket || ev.Detail.TicketID == "" {
			continue
		}
		if _, ok := noted[ev.Detail.TicketID]; ok {
			continue
		}
		noted[ev.Detail.TicketID] = struct{}{}
		creator := ev.ActorID
		if creator == "" {
			continue
		}
		text := fmt.Sprintf("故障 %s 已于 %s 恢复（持续 %s）。%s", inc.Number, formatOptTime(inc.ResolveTime), humanDuration(timeOf(inc.ResolveTime).Sub(inc.OccurTime)), inc.ResolveNote)
		if err := uc.x.Tickets.Comment(ctx, ev.Detail.TicketID, creator, truncate(text, 2000)); err != nil {
			if kratosCodeIs(err, 400) || kratosCodeIs(err, 403) || isNotFound(err) {
				uc.d.Logger.WarnContext(ctx, "incident: ticket note skipped", "ticket", ev.Detail.TicketID, "error", err)
				continue
			}
			return err
		}
	}
	return nil
}

// Purge 清理已终结的动作行。
func (uc *ActionUsecase) Purge(ctx context.Context) (int, error) {
	return uc.d.Actions.Purge(ctx, uc.now().Add(-actionRetention), 1000)
}

// PollProposals 轮询执行中的建议（作业 / 流程结束即回写）。
func (uc *ActionUsecase) PollProposals(ctx context.Context) (int, error) {
	items, err := uc.d.Proposals.ListRunning(ctx, proposalPollBatch)
	if err != nil {
		return 0, err
	}
	done := 0
	for _, p := range items {
		if err := uc.proposals.poll(ctx, p); err != nil {
			uc.d.Logger.WarnContext(ctx, "incident: poll proposal", "proposal", p.ID, "error", err)
			continue
		}
		done++
	}
	return done, nil
}
