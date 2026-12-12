package data

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"

	"github.com/jackc/pgx/v5"
)

var (
	_ biz.TelecomGuard = (*telecomRepo)(nil)
	_ biz.ReceiptRepo  = (*telecomRepo)(nil)
)

// telecomRepo 短信 / 语音渠道的发送守卫与回执仓储。每个判定都是一条语句（多实例并发下由数据库裁决），
// 时间一律取数据库 now()。
type telecomRepo struct {
	data *Data
}

// NewTelecomRepo new a telecomRepo.
func NewTelecomRepo(data *Data) *telecomRepo { return &telecomRepo{data: data} }

// usageDay 用量按 UTC 日计（与数据库 / 应用的时区设置无关）。
const usageDay = "(now() AT TIME ZONE 'UTC')::date"

// ReserveQuota implements biz.TelecomGuard：条件 upsert——当天还没到上限才 +1；到了上限 ON CONFLICT 的 WHERE 不成立，
// 语句不返回行。并发的预占由行锁串行化，不会超卖。
func (r *telecomRepo) ReserveQuota(ctx context.Context, channelID string, limit int32) (bool, error) {
	var one int
	err := r.data.Pool.QueryRow(ctx,
		`INSERT INTO notify_channel_usage AS u (channel_id, day, sent) VALUES ($1, `+usageDay+`, 1)
		 ON CONFLICT (channel_id, day) DO UPDATE SET sent = u.sent + 1
		 WHERE $2::int <= 0 OR u.sent < $2::int
		 RETURNING 1`, channelID, limit).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reserve channel usage: %w", err)
	}
	return true, nil
}

// RefundQuota implements biz.TelecomGuard。跨 UTC 零点的退回落在新的一天、找不到行：不退（当天多算一次，偏保守）。
func (r *telecomRepo) RefundQuota(ctx context.Context, channelID string) error {
	if _, err := r.data.Pool.Exec(ctx,
		`UPDATE notify_channel_usage SET sent = sent - 1 WHERE channel_id = $1 AND day = `+usageDay+` AND sent > 0`, channelID); err != nil {
		return fmt.Errorf("refund channel usage: %w", err)
	}
	return nil
}

// Admit implements biz.TelecomGuard：一条语句完成「事件是否撤回 → 间隔 / 每小时上限 → 占用」。
//
//	recalled CTE 命中：不占用，返回 recalled；
//	否则对（渠道类型, 号码）这一行做条件 upsert：同一事件的再次外呼不看间隔；窗口满一小时重新计数。
//	upsert 没写入（WHERE 不成立）即被限。
//
// 并发：同一号码的并发判定由行锁串行化，后到的看到先到者写入的 last_time——两条不同事件的通知不会同时放行。
func (r *telecomRepo) Admit(ctx context.Context, channelType, recipient, eventID string, intervalS, hourlyLimit int32) (biz.TelecomVerdict, error) {
	var recalled, admitted bool
	err := r.data.Pool.QueryRow(ctx,
		`WITH recalled AS (
		   SELECT 1 FROM notify_recall WHERE event_id = $3::uuid
		 ), gate AS (
		   INSERT INTO notify_recipient_gate AS g (channel_type, recipient, last_time, last_event_id, hour_start, hour_count)
		   SELECT $1, $2, now(), $3::uuid, now(), 1 WHERE NOT EXISTS (SELECT 1 FROM recalled)
		   ON CONFLICT (channel_type, recipient) DO UPDATE SET
		     last_time = now(), last_event_id = EXCLUDED.last_event_id,
		     hour_start = CASE WHEN g.hour_start <= now() - interval '1 hour' THEN now() ELSE g.hour_start END,
		     hour_count = CASE WHEN g.hour_start <= now() - interval '1 hour' THEN 1 ELSE g.hour_count + 1 END
		   WHERE (g.last_event_id = EXCLUDED.last_event_id OR $4::int <= 0 OR g.last_time <= now() - make_interval(secs => $4::int))
		     AND ($5::int <= 0 OR g.hour_start <= now() - interval '1 hour' OR g.hour_count < $5::int)
		   RETURNING 1
		 )
		 SELECT EXISTS (SELECT 1 FROM recalled), EXISTS (SELECT 1 FROM gate)`,
		channelType, recipient, eventID, intervalS, hourlyLimit).Scan(&recalled, &admitted)
	if err != nil {
		return 0, fmt.Errorf("admit recipient: %w", err)
	}
	switch {
	case recalled:
		return biz.TelecomRecalled, nil
	case admitted:
		return biz.TelecomAdmitted, nil
	}
	return biz.TelecomThrottled, nil
}

// Revert implements biz.TelecomGuard：这次占用没有换来一次外呼——把 last_time 拨到很久以前（间隔不从这一次算起）、
// 本小时计数减一。只在这一行仍记着本事件时才动：期间别的事件已经放行并外呼的，不能被这次退回抹掉。
func (r *telecomRepo) Revert(ctx context.Context, channelType, recipient, eventID string) error {
	if _, err := r.data.Pool.Exec(ctx,
		`UPDATE notify_recipient_gate SET last_time = now() - interval '1 day', hour_count = GREATEST(hour_count - 1, 0)
		 WHERE channel_type = $1 AND recipient = $2 AND last_event_id = $3::uuid`, channelType, recipient, eventID); err != nil {
		return fmt.Errorf("revert recipient gate: %w", err)
	}
	return nil
}

// receiptLookback 回执能对回的任务的最长年龄（分区剪枝下界）：回调是外呼之后几分钟内到的，供应商重推也在一天之内。
const receiptLookback = 3 * 24 * time.Hour

// Record implements biz.ReceiptRepo。
func (r *telecomRepo) Record(ctx context.Context, channelID string, rc biz.Receipt, plan biz.ReceiptPlan) (biz.ReceiptOutcome, error) {
	var out biz.ReceiptOutcome
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		out = biz.ReceiptOutcome{}
		var (
			eventID, recipient, bizID string
			userID                    *string
			content                   []byte
			status                    int16
		)
		// 回调没带回任务标识（供应商没有原样回传）：凭外呼成功时记下的通话标识对回。
		if rc.DispatchID == "" {
			if rc.ProviderMsgID == "" {
				return nil
			}
			err := tx.QueryRow(ctx,
				"SELECT dispatch_id::text FROM notify_call_ref WHERE channel_id = $1::uuid AND provider_msg_id = $2",
				channelID, rc.ProviderMsgID).Scan(&rc.DispatchID)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("look up call ref: %w", err)
			}
		}
		// FOR UPDATE 锁住任务行：同一任务的两条回执（通话结果、按键）并发到达时串行处理。
		err := tx.QueryRow(ctx,
			`SELECT d.event_id::text, d.recipient, d.user_id::text, d.content, d.status, e.biz_id
			 FROM notify_dispatch d JOIN notify_event e ON e.id = d.event_id AND e.create_time >= now() - $3::interval
			 WHERE d.id = $1::uuid AND d.channel_id = $2::uuid AND d.create_time >= now() - $3::interval
			 FOR UPDATE OF d`, rc.DispatchID, channelID, receiptLookback).Scan(&eventID, &recipient, &userID, &content, &status, &bizID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // 不是这个渠道的任务（或太久以前）：忽略
		}
		if err != nil {
			return fmt.Errorf("load dispatch of receipt: %w", err)
		}
		// 被叫号码核对：回调带了号码而与任务的收件号码对不上，说明这条回执不是这通电话的（或是伪造的），忽略。
		if rc.Callee != "" {
			if callee, ok := notifycontract.NormalizePhone(rc.Callee, plan.CountryCode); !ok || callee != recipient {
				return nil
			}
		}
		action := ""
		if rc.Kind == notifycontract.ReceiptKindKeypress && plan.AckKey != "" && rc.Digit == plan.AckKey {
			action = notifycontract.ReceiptActionAck
		}
		id, err := idgen.NewID()
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx,
			`INSERT INTO notify_receipt (id, dispatch_id, event_id, channel_id, biz_id, user_id, recipient, kind, result, code, detail,
			                             duration_s, digit, provider_msg_id, action, create_time)
			 VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,now())
			 ON CONFLICT (dispatch_id, kind) DO NOTHING`,
			id, rc.DispatchID, eventID, channelID, bizID, userID, recipient, rc.Kind, rc.Result, rc.Code, rc.Detail,
			rc.DurationS, rc.Digit, rc.ProviderMsgID, action)
		if err != nil {
			return fmt.Errorf("insert receipt: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return nil // 重复回调：第一次已经处理过
		}
		out.Recorded = true
		out.Ack = action != ""
		if rc.Kind != notifycontract.ReceiptKindStatus || !notifycontract.ReceiptRedialable(rc.Result) || plan.RedialMax <= 0 {
			return nil
		}
		redialed, err := insertRedial(ctx, tx, rc.DispatchID, eventID, channelID, recipient, userID, content, plan)
		if err != nil {
			return err
		}
		out.Redialed = redialed
		return nil
	})
	if err != nil {
		return biz.ReceiptOutcome{}, err
	}
	return out, nil
}

// insertRedial 生成一条重拨任务（同事件 / 渠道 / 号码，延后 RedialInterval）。不生成的情形：已到重拨上限；事件已被
// 撤回；这个号码在该事件上已有人按过认领键。每条通话结果回执只进来一次（唯一键），所以每个任务至多派生一次重拨。
func insertRedial(ctx context.Context, tx pgx.Tx, dispatchID, eventID, channelID, recipient string, userID *string, raw []byte, plan biz.ReceiptPlan) (bool, error) {
	content, err := biz.DecodeContent(raw)
	if err != nil {
		return false, nil //nolint:nilerr // 快照坏了就不重拨，回执照记
	}
	if content.Redial >= plan.RedialMax {
		return false, nil
	}
	content.Redial++
	next, err := json.Marshal(content)
	if err != nil {
		return false, fmt.Errorf("encode redial content: %w", err)
	}
	id, err := idgen.NewID()
	if err != nil {
		return false, err
	}
	tag, err := tx.Exec(ctx,
		`INSERT INTO notify_dispatch (id, event_id, channel_id, recipient, template_id, content, status, attempts,
		                              next_retry_time, last_error, send_key, create_time, user_id)
		 SELECT $1, $2::uuid, $3::uuid, $4, d.template_id, $5, `+sqlDispatchPending+`, 0, now() + $6::interval, NULL, $7, now(), $8::uuid
		 FROM notify_dispatch d
		 WHERE d.id = $9::uuid AND d.create_time >= now() - $10::interval
		   AND NOT EXISTS (SELECT 1 FROM notify_recall WHERE event_id = $2::uuid)
		   AND NOT EXISTS (SELECT 1 FROM notify_receipt WHERE event_id = $2::uuid AND action = '`+notifycontract.ReceiptActionAck+`')`,
		id, eventID, channelID, recipient, next, plan.RedialInterval, biz.SendKey(eventID, channelID, recipient, id), userID, dispatchID, receiptLookback)
	if err != nil {
		return false, fmt.Errorf("insert redial dispatch: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

// DeleteStaleRecipientGates 清理久未使用的号码门闩行（间隔上限 1 小时、计数窗口 1 小时，早于 before 的行不再影响判定）。
func (r *maintenanceRepo) DeleteStaleRecipientGates(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM notify_recipient_gate WHERE (channel_type, recipient) IN (
		   SELECT channel_type, recipient FROM notify_recipient_gate WHERE last_time < $1 AND hour_start < $1 LIMIT $2)`, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete stale recipient gates: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// DeleteOldChannelUsage 清理早于 before 的渠道日用量。
func (r *maintenanceRepo) DeleteOldChannelUsage(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM notify_channel_usage WHERE (channel_id, day) IN (
		   SELECT channel_id, day FROM notify_channel_usage WHERE day < ($1::timestamptz AT TIME ZONE 'UTC')::date LIMIT $2)`, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old channel usage: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// DeleteOldReceipts 清理早于 before 的回执。
func (r *maintenanceRepo) DeleteOldReceipts(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"DELETE FROM notify_receipt WHERE id IN (SELECT id FROM notify_receipt WHERE create_time < $1 LIMIT $2)", before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old receipts: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// DeleteOldCallRefs 清理早于 before 的通话标识对照。
func (r *maintenanceRepo) DeleteOldCallRefs(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		`DELETE FROM notify_call_ref WHERE (channel_id, provider_msg_id) IN (
		   SELECT channel_id, provider_msg_id FROM notify_call_ref WHERE create_time < $1 LIMIT $2)`, before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old call refs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// DeleteOldRecalls 清理早于 before 的事件撤回记录。
func (r *maintenanceRepo) DeleteOldRecalls(ctx context.Context, before time.Time, limit int) (int, error) {
	tag, err := r.data.Pool.Exec(ctx,
		"DELETE FROM notify_recall WHERE event_id IN (SELECT event_id FROM notify_recall WHERE create_time < $1 LIMIT $2)", before, limit)
	if err != nil {
		return 0, fmt.Errorf("delete old recalls: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
