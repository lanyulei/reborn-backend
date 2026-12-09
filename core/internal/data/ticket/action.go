package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
	"github.com/lanyulei/reborn/backend/kit/workq"

	"github.com/jackc/pgx/v5"
)

var _ biz.ActionStore = (*ticketRepo)(nil)

// EnqueueActionTx implements biz.TicketOps：工单的动作快照里有动作才登记；每张工单至多一条
// （唯一约束兜底，重复登记什么都不做）。
func (r *ticketRepo) EnqueueActionTx(ctx context.Context, tx txrun.Tx, id, actionID string) error {
	if _, err := tx.Exec(ctx,
		`INSERT INTO ticket_action (id, ticket_id, kind)
		 SELECT $2, o.id, o.complete_action ->> 'kind' FROM ticket_order o
		 WHERE o.id = $1 AND COALESCE(o.complete_action ->> 'kind', '') <> ''
		 ON CONFLICT (ticket_id) DO NOTHING`, id, actionID); err != nil {
		return fmt.Errorf("enqueue ticket action: %w", err)
	}
	return nil
}

// actionQueue 动作表的租约队列 SQL（kit/dbx.LeaseQueue）：失败原因列叫 message，没有完成时间列，每次写入顺带
// 刷新 update_time。
var actionQueue = dbx.NewLeaseQueue(dbx.LeaseQueue{Table: "ticket_action", Pending: biz.ActionPending, ErrorCol: "message", DoneCol: "-", TouchCol: "update_time"})

// Claim implements biz.ActionStore：一条语句领取并把下一次可领取的时刻推后一个租约（SKIP LOCKED，
// 各实例领到不同的行）。时间一律取数据库时钟。
func (r *ticketRepo) Claim(ctx context.Context, limit int, lease time.Duration) ([]*biz.Action, error) {
	rows, err := actionQueue.Claim(ctx, r.data.Pool, limit, lease, "t.id, t.ticket_id, t.kind, t.status, t.attempts, t.message", "")
	if err != nil {
		return nil, fmt.Errorf("claim ticket actions: %w", err)
	}
	out, err := pgx.CollectRows(rows, scanAction)
	if err != nil {
		return nil, fmt.Errorf("scan ticket action: %w", err)
	}
	return out, nil
}

func scanAction(row pgx.CollectableRow) (*biz.Action, error) {
	var (
		a      biz.Action
		status int16
	)
	err := row.Scan(&a.ID, &a.TicketID, &a.Kind, &status, &a.Attempts, &a.Message)
	a.Status = int32(status)
	return &a, err
}

// Retry implements biz.ActionStore：记下原因并把下次可领取时间推到退避之后；围栏：仍是待执行且尝试次数等于
// 领取时的值（租约到期被别的实例重新领取后，晚到的结果不落）。
func (r *ticketRepo) Retry(ctx context.Context, a *biz.Action, backoff time.Duration, message string) error {
	return actionQueue.Retry(ctx, r.data.Pool, a.ID, a.Attempts, backoff, message)
}

// Finish implements biz.ActionStore：只改仍由本次领取持有的动作（围栏同 Retry）；动作结束时同事务写一条
// 系统评论（不计入评论的条数与频率上限：它不是用户发的）。
func (r *ticketRepo) Finish(ctx context.Context, a *biz.Action, status int32, message, userID, comment string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		ok, err := actionQueue.Finish(ctx, tx, a.ID, a.Attempts, status, message)
		if err != nil {
			return fmt.Errorf("finish ticket action: %w", err)
		}
		if !ok {
			// 已不归本次领取所有（租约过期被别的实例重新领走，或已终结）：告诉调用方，免得它再发一次失败通知。
			return workq.ErrFenceLost
		}
		if comment == "" || userID == "" {
			return nil
		}
		id, err := idgen.NewID()
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO ticket_comment (id, ticket_id, user_id, content, create_time) VALUES ($1, $2, $3, $4, clock_timestamp())`,
			id, a.TicketID, userID, comment); err != nil {
			return fmt.Errorf("insert ticket action comment: %w", err)
		}
		return nil
	})
}

// Of implements biz.ActionStore.
func (r *ticketRepo) Of(ctx context.Context, ticketID string) (*biz.Action, error) {
	rows, err := r.data.Pool.Query(ctx,
		`SELECT id, ticket_id, kind, status, attempts, message FROM ticket_action WHERE ticket_id = $1`, ticketID)
	if err != nil {
		return nil, fmt.Errorf("get ticket action: %w", err)
	}
	a, err := pgx.CollectExactlyOneRow(rows, scanAction)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("scan ticket action: %w", err)
	}
	return a, nil
}
