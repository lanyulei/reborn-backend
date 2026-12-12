package data

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/dbx"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"

	"github.com/jackc/pgx/v5"
)

var _ biz.EventSource = (*eventRepo)(nil)

// eventRepo PG 骨干事件源：单事务内 FOR UPDATE SKIP LOCKED 声明一批 pending 事件
// 并回调处理，提交即交付（崩溃回滚零丢失）。
type eventRepo struct {
	data *Data
}

// NewEventRepo new an eventRepo.
func NewEventRepo(data *Data) *eventRepo { return &eventRepo{data: data} }

const eventColumns = "id, biz_id, event_type, severity, title, payload, dedup_key, group_key, recipients, " +
	"source, status, publish_state, publish_attempts, next_publish_time, create_time"

func scanEvent(scan func(dest ...any) error) (*biz.Event, error) {
	var (
		ev                 biz.Event
		severity           int16
		status, pubState   int16
		dedupKey, groupKey *string
		recipientsRaw      []byte
	)
	if err := scan(&ev.ID, &ev.BizID, &ev.EventType, &severity, &ev.Title, &ev.Payload, &dedupKey, &groupKey,
		&recipientsRaw, &ev.Source, &status, &pubState, &ev.PublishAttempts, &ev.NextPublishTime, &ev.CreateTime); err != nil {
		return nil, err
	}
	ev.Severity, ev.Status, ev.PublishState = int32(severity), int32(status), int32(pubState)
	if dedupKey != nil {
		ev.DedupKey = *dedupKey
	}
	if groupKey != nil {
		ev.GroupKey = *groupKey
	}
	if len(recipientsRaw) > 0 {
		// 非数组形态（契约外）不让整批失败：按无显式收件处理。
		_ = json.Unmarshal(recipientsRaw, &ev.Recipients)
	}
	return &ev, nil
}

// ProcessPending implements biz.EventSource.
func (r *eventRepo) ProcessPending(ctx context.Context, limit int, fn func(ctx context.Context, tx biz.RouterTx, events []*biz.Event) error) (int, error) {
	n := 0
	err := dbx.WithTx(ctx, r.data.Pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			"SELECT "+eventColumns+" FROM notify_event WHERE publish_state = 0 AND next_publish_time <= now()"+
				" ORDER BY next_publish_time LIMIT $1 FOR UPDATE SKIP LOCKED", limit)
		if err != nil {
			return fmt.Errorf("claim events: %w", err)
		}
		events := make([]*biz.Event, 0, limit)
		for rows.Next() {
			ev, err := scanEvent(rows.Scan)
			if err != nil {
				rows.Close()
				return fmt.Errorf("scan event: %w", err)
			}
			events = append(events, ev)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		n = len(events)
		return fn(ctx, &routerTx{tx: tx}, events)
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}

// routerTx implements biz.RouterTx over pgx.Tx.
type routerTx struct{ tx pgx.Tx }

// MarkEvents implements biz.RouterTx：一批终态单语句（unnest 联接），此前逐事件
// UPDATE：500 条批 = 500 条语句。
func (t *routerTx) MarkEvents(ctx context.Context, marks []biz.EventMark) error {
	if len(marks) == 0 {
		return nil
	}
	ids := make([]string, len(marks))
	times := make([]time.Time, len(marks))
	statuses := make([]int16, len(marks))
	for i, m := range marks {
		ids[i], times[i], statuses[i] = m.ID, m.CreateTime, int16(m.Status) //nolint:gosec // 状态取值 1-4
	}
	if _, err := t.tx.Exec(ctx,
		`UPDATE notify_event e SET publish_state = 1, status = m.status
		 FROM unnest($1::uuid[], $2::timestamptz[], $3::smallint[]) AS m(id, create_time, status)
		 WHERE e.id = m.id AND e.create_time = m.create_time`, ids, times, statuses); err != nil {
		return fmt.Errorf("mark events: %w", err)
	}
	return nil
}

// FailAggregatedEvents implements biz.RouterTx：单条有界 UPDATE。范围由 biz_id +
// create_time 下界收敛（idx_notify_event_query，分区按 create_time 裁剪；上界即当前
// 时刻——窗口最长 max_agg_window）；NOT EXISTS 走 idx_notify_dispatch_query(event_id)，
// dispatch 的 create_time 不早于其事件，同一下界用于分区裁剪。调用方（CloseGroup）
// 已在本事务锁住组行：归入本窗口的 router 事务均已提交，之后的事件属于下一窗口。
// 局限：create_time 早于窗口首事件、却晚到归入本窗口的事件（延后重试的乱序）不在
// 范围内，保持 routed。
func (t *routerTx) FailAggregatedEvents(ctx context.Context, bizID, groupKey string, since time.Time) (int64, error) {
	tag, err := t.tx.Exec(ctx,
		`UPDATE notify_event e SET status = $4
		 WHERE e.biz_id = $1 AND e.group_key = $2 AND e.create_time >= $3 AND e.status = $5
		   AND NOT EXISTS (SELECT 1 FROM notify_dispatch d WHERE d.event_id = e.id AND d.create_time >= $3)`,
		bizID, groupKey, since, biz.EventStatusFailed, biz.EventStatusRouted)
	if err != nil {
		return 0, fmt.Errorf("fail aggregated events: %w", err)
	}
	return tag.RowsAffected(), nil
}

func (t *routerTx) DeferEvent(ctx context.Context, id string, createTime time.Time, next time.Time) error {
	if _, err := t.tx.Exec(ctx,
		"UPDATE notify_event SET publish_attempts = publish_attempts + 1, next_publish_time = $3 WHERE id = $1 AND create_time = $2",
		id, createTime, next); err != nil {
		return fmt.Errorf("defer event: %w", err)
	}
	return nil
}

func (t *routerTx) InsertDispatches(ctx context.Context, dispatches []*biz.Dispatch) error {
	return insertDispatches(ctx, t.tx, dispatches)
}

func (t *routerTx) UpsertAggGroups(ctx context.Context, incs []biz.AggIncrement) (map[string]biz.AggVerdict, error) {
	return upsertAggGroups(ctx, t.tx, incs)
}

func (t *routerTx) ListSubscribers(ctx context.Context, bizID, eventType string) ([]biz.Subscriber, error) {
	return listSubscribers(ctx, t.tx, bizID, eventType)
}

// LookupUserContacts implements biz.RouterTx：显式收件里的平台用户 ID → 邮箱与手机号
// （仅启用、未删、且两者至少有一个的用户）。
func (t *routerTx) LookupUserContacts(ctx context.Context, userIDs []string) (map[string]biz.UserContact, error) {
	rows, err := t.tx.Query(ctx,
		`SELECT u.id::text, COALESCE(u.email, ''), COALESCE(u.phone, '') FROM "system_user" u
		 WHERE u.id = ANY($1::uuid[]) AND u.delete_time IS NULL AND u.status = 1
		   AND (COALESCE(u.email, '') <> '' OR COALESCE(u.phone, '') <> '')`, userIDs)
	if err != nil {
		return nil, fmt.Errorf("lookup user contacts: %w", err)
	}
	defer rows.Close()
	out := make(map[string]biz.UserContact, len(userIDs))
	for rows.Next() {
		var (
			id string
			c  biz.UserContact
		)
		if err := rows.Scan(&id, &c.Email, &c.Phone); err != nil {
			return nil, fmt.Errorf("scan user contact: %w", err)
		}
		out[id] = c
	}
	return out, rows.Err()
}

// insertDispatches 批量插入（pgx.Batch 单往返）。时间列取数据库 now()：到期判定
// （Claim 的 next_retry_time <= now()）与写入同一时钟源，应用与 DB 时钟偏差
// 不会让刚生成的任务"在未来"而被跳过一轮。
func insertDispatches(ctx context.Context, tx pgx.Tx, dispatches []*biz.Dispatch) error {
	if len(dispatches) == 0 {
		return nil
	}
	const q = `INSERT INTO notify_dispatch (id, event_id, channel_id, recipient, template_id, content, status, attempts,
		next_retry_time, last_error, send_key, create_time, user_id) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,now(),$9,$10,now(),$11)`
	batch := &pgx.Batch{}
	for _, d := range dispatches {
		batch.Queue(q, d.ID, d.EventID, d.ChannelID, d.Recipient, dbx.NilIfEmpty(d.TemplateID), dbx.NilIfEmptyBytes(d.Content),
			d.Status, d.Attempts, dbx.NilIfEmpty(d.LastError), d.SendKey, dbx.NilIfEmpty(d.UserID))
	}
	res := tx.SendBatch(ctx, batch)
	for range dispatches {
		if _, err := res.Exec(); err != nil {
			_ = res.Close()
			return fmt.Errorf("insert dispatch: %w", err)
		}
	}
	return res.Close()
}

// listSubscribers 订阅者实时解析：notify_subscription ⋈ "system_user"（启用、未删），
// 事件模式匹配在 SQL 内完成（'*' / 精确 / 前缀通配）。
func listSubscribers(ctx context.Context, tx pgx.Tx, bizID, eventType string) ([]biz.Subscriber, error) {
	rows, err := tx.Query(ctx,
		`SELECT s.user_id, COALESCE(u.email, ''), COALESCE(u.phone, ''), s.channel_prefs
		 FROM notify_subscription s
		 JOIN "system_user" u ON u.id = s.user_id AND u.delete_time IS NULL AND u.status = 1
		 WHERE s.biz_id = $1 AND s.enabled AND s.delete_time IS NULL
		   AND (s.event_pattern = '*' OR s.event_pattern = $2
		        OR (right(s.event_pattern, 2) = '.*' AND left($2, length(s.event_pattern) - 1) = left(s.event_pattern, length(s.event_pattern) - 1)))`,
		bizID, eventType)
	if err != nil {
		return nil, fmt.Errorf("list subscribers: %w", err)
	}
	defer rows.Close()
	var out []biz.Subscriber
	for rows.Next() {
		var (
			s   biz.Subscriber
			raw []byte
		)
		if err := rows.Scan(&s.UserID, &s.Email, &s.Phone, &raw); err != nil {
			return nil, fmt.Errorf("scan subscriber: %w", err)
		}
		if err := json.Unmarshal(raw, &s.Prefs); err != nil {
			return nil, fmt.Errorf("decode channel_prefs of %s: %w", s.UserID, err)
		}
		out = append(out, s)
	}
	return out, rows.Err()
}
