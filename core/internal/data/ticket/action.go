package data

import (
	"context"
	"errors"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"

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

// Claim implements biz.ActionStore：一条语句领取并把下一次可领取的时刻推后一个租约（SKIP LOCKED，
// 各实例领到不同的行）。时间一律取数据库时钟。
func (r *ticketRepo) Claim(ctx context.Context, limit int, lease time.Duration) ([]*biz.Action, error) {
	rows, err := r.data.Pool.Query(ctx,
		`UPDATE ticket_action a SET attempts = a.attempts + 1, next_time = now() + make_interval(secs => $2), update_time = now()
		 WHERE a.id IN (SELECT id FROM ticket_action WHERE status = 1 AND next_time <= now() ORDER BY next_time LIMIT $1 FOR UPDATE SKIP LOCKED)
		 RETURNING a.id, a.ticket_id, a.kind, a.status, a.attempts, a.message`, limit, lease.Seconds())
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

// Finish implements biz.ActionStore：只改仍是待执行的动作；动作结束时同事务写一条系统评论（不计入
// 评论的条数与频率上限：它不是用户发的）。
func (r *ticketRepo) Finish(ctx context.Context, a *biz.Action, status int32, message, userID, comment string) error {
	return dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx,
			`UPDATE ticket_action SET status = $2, message = $3, update_time = now() WHERE id = $1 AND status = 1`, a.ID, status, message)
		if err != nil {
			return fmt.Errorf("finish ticket action: %w", err)
		}
		if tag.RowsAffected() == 0 || status == biz.ActionPending || comment == "" || userID == "" {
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
