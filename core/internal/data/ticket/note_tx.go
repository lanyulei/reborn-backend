package data

import (
	"context"
	"fmt"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// NoteTx implements biz.TicketOps：在调用方事务内写一条系统评论（与 Finish 里的评论同一写法：不计入评论的
// 条数与频率上限，它不是用户发的）。
func (r *ticketRepo) NoteTx(ctx context.Context, tx txrun.Tx, id, userID, content string) error {
	cid, err := idgen.NewID()
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO ticket_comment (id, ticket_id, user_id, content, create_time) VALUES ($1, $2, $3, $4, clock_timestamp())`,
		cid, id, userID, content); err != nil {
		return fmt.Errorf("insert ticket note: %w", err)
	}
	return nil
}
