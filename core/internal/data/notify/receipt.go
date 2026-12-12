package data

import (
	"context"
	"fmt"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

var _ biz.ReceiptRepo = (*receiptRepo)(nil)

// receiptRepo 回执的动作消费与事件撤回（notify_receipt 只读 + 回写处理结果两列；notify_recall 只插入）。
type receiptRepo struct {
	data *basedata.Data
}

// NewReceiptRepo new a receiptRepo.
func NewReceiptRepo(data *basedata.Data) *receiptRepo { return &receiptRepo{data: data} }

const receiptSelectColumns = "id, dispatch_id, event_id, channel_id, biz_id, COALESCE(user_id::text, ''), recipient, kind, result, " +
	"code, detail, duration_s, digit, action, handled_time, handle_note, create_time"

func scanReceipt(scan func(dest ...any) error) (*biz.Receipt, error) {
	var (
		r            biz.Receipt
		kind, result int16
		handled      *time.Time
	)
	if err := scan(&r.ID, &r.DispatchID, &r.EventID, &r.ChannelID, &r.BizID, &r.UserID, &r.Recipient, &kind, &result,
		&r.Code, &r.Detail, &r.DurationS, &r.Digit, &r.Action, &handled, &r.HandleNote, &r.CreateTime); err != nil {
		return nil, err
	}
	r.Kind, r.Result, r.HandledTime = int32(kind), int32(result), handled
	return &r, nil
}

// ListPendingActions implements biz.ReceiptRepo（部分索引 idx_notify_receipt_pending）。
func (r *receiptRepo) ListPendingActions(ctx context.Context, bizID, action string, limit int) ([]*biz.Receipt, error) {
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+receiptSelectColumns+" FROM notify_receipt WHERE biz_id = $1 AND action = $2 AND action <> '' AND handled_time IS NULL"+
			" ORDER BY create_time LIMIT $3", bizID, action, limit)
	if err != nil {
		return nil, fmt.Errorf("list pending receipts: %w", err)
	}
	defer rows.Close()
	var out []*biz.Receipt
	for rows.Next() {
		item, err := scanReceipt(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan receipt: %w", err)
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

// MarkHandled implements biz.ReceiptRepo：条件更新，多实例同时处理同一条时只有一个写入。
func (r *receiptRepo) MarkHandled(ctx context.Context, id, note string) (bool, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"UPDATE notify_receipt SET handled_time = now(), handle_note = $2 WHERE id = $1 AND handled_time IS NULL", id, note)
	if err != nil {
		return false, fmt.Errorf("mark receipt handled: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// RecallEvents implements biz.ReceiptRepo：一条 unnest 语句，已登记的跳过。
func (r *receiptRepo) RecallEvents(ctx context.Context, eventIDs []string, reason string) error {
	if len(eventIDs) == 0 {
		return nil
	}
	if _, err := r.data.Pool.Exec(ctx,
		`INSERT INTO notify_recall (event_id, reason, create_time)
		 SELECT id, $2, now() FROM unnest($1::uuid[]) AS t(id) ON CONFLICT (event_id) DO NOTHING`, eventIDs, reason); err != nil {
		return fmt.Errorf("recall notify events: %w", err)
	}
	return nil
}

// ReceiptsOf implements biz.DispatchRepo：一批任务的回执一次取回。
func (r *dispatchRepo) ReceiptsOf(ctx context.Context, dispatchIDs []string) (map[string][]*biz.Receipt, error) {
	out := map[string][]*biz.Receipt{}
	if len(dispatchIDs) == 0 {
		return out, nil
	}
	rows, err := r.data.Pool.Query(ctx,
		"SELECT "+receiptSelectColumns+" FROM notify_receipt WHERE dispatch_id = ANY($1::uuid[]) ORDER BY create_time, kind", dispatchIDs)
	if err != nil {
		return nil, fmt.Errorf("list receipts of dispatches: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		item, err := scanReceipt(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("scan receipt: %w", err)
		}
		out[item.DispatchID] = append(out[item.DispatchID], item)
	}
	return out, rows.Err()
}
