package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/monitor"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"

	"github.com/jackc/pgx/v5"
)

var _ biz.EngineEventRepo = (*engineEventRepo)(nil)

// 自监控事件发件箱（monitor_engine_event）：core 只写 status / attempts / last_error / done_time。
// 状态字面量与通知发件箱相同（1 待派发 / 2 已派发 / 3 已丢弃），失败退避的做法也相同——待派发行的
// done_time 记最近一次失败的时间（见 outbox.go 顶部的说明）。
type engineEventRepo struct {
	data *basedata.Data
	// relayedToo 本进程未接入事件总线：轮询循环连监控引擎已发布到总线（状态 4）的行一起领取，否则那些行没人处理。
	relayedToo bool
}

// NewEngineEventRepo new an engineEventRepo。core 接入了总线时只轮询状态 1（未经 relay 的行，来自没有接入总线的
// 引擎实例）；状态 4 的行由总线消费者处理。
func NewEngineEventRepo(data *basedata.Data, bus basedata.BusEnabled) *engineEventRepo {
	return &engineEventRepo{data: data, relayedToo: !bool(bus)}
}

// statuses 轮询循环领取与落账的状态集合。
func (r *engineEventRepo) statuses() []int32 {
	if r.relayedToo {
		return []int32{mc.OutboxPending, mc.OutboxRelayed}
	}
	return []int32{mc.OutboxPending}
}

// ClaimTx implements biz.EngineEventRepo。同一对象更早入箱且未终结的行存在时，后入箱的不领取：
// 「已恢复」不会抢在「持续不可用」之前发出。
func (r *engineEventRepo) ClaimTx(ctx context.Context, tx txrun.Tx, exclude []string) (*biz.EngineEvent, error) {
	var ev biz.EngineEvent
	err := tx.QueryRow(ctx,
		`SELECT e.id::text, e.type, e.object_id::text, e.dedup_key, e.detail, e.attempts
		 FROM monitor_engine_event e
		 WHERE e.status = ANY($1::int[]) AND e.id <> ALL($2::uuid[]) AND `+backoffDue("e")+`
		   AND NOT EXISTS (
		     SELECT 1 FROM monitor_engine_event p
		     WHERE p.object_id = e.object_id AND p.status = ANY($1::int[]) AND (p.create_time, p.id) < (e.create_time, e.id))
		 ORDER BY e.create_time, e.id LIMIT 1 FOR UPDATE OF e SKIP LOCKED`,
		r.statuses(), dbx.TextArray(exclude), outboxBackoffBaseSeconds, outboxBackoffMaxSeconds).
		Scan(&ev.ID, &ev.Type, &ev.ObjectID, &ev.DedupKey, &ev.Detail, &ev.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim monitor engine event: %w", err)
	}
	return &ev, nil
}

// FinishTx implements biz.EngineEventRepo。围栏：仍是轮询循环可处理的状态。
func (r *engineEventRepo) FinishTx(ctx context.Context, tx txrun.Tx, id string, status int32, reason string) error {
	n, err := tx.Exec(ctx,
		"UPDATE monitor_engine_event SET status = $2, last_error = $3, done_time = now() WHERE id = $1 AND status = ANY($4::int[])",
		id, status, reason, r.statuses())
	if err != nil {
		return fmt.Errorf("finish monitor_engine_event: %w", err)
	}
	if n != 1 {
		return fmt.Errorf("finish monitor_engine_event %s: row is no longer pending", id)
	}
	return nil
}

// SettleRelayedTx implements biz.EngineEventRepo：总线消费者处理完一条已发布（状态 4）的行后置终态；行已不在
// （引擎按保留期清理）或已被别处处理是空操作。
func (r *engineEventRepo) SettleRelayedTx(ctx context.Context, tx txrun.Tx, id string, status int32, reason string) error {
	if _, err := tx.Exec(ctx,
		"UPDATE monitor_engine_event SET status = $2, last_error = $3, done_time = now() WHERE id = $1 AND status = $4",
		id, status, reason, mc.OutboxRelayed); err != nil {
		return fmt.Errorf("settle relayed monitor_engine_event: %w", err)
	}
	return nil
}

// Fail implements biz.EngineEventRepo（单语句记一次失败，达到上限即丢弃；围栏同 FinishTx）。
func (r *engineEventRepo) Fail(ctx context.Context, id, reason string) (bool, error) {
	var status int32
	err := r.data.Pool.QueryRow(ctx,
		`UPDATE monitor_engine_event SET attempts = attempts + 1, last_error = $2,
		   status = CASE WHEN attempts + 1 >= $3 THEN $4 ELSE status END, done_time = now()
		 WHERE id = $1 AND status = ANY($5::int[]) RETURNING status`,
		id, reason, mc.OutboxMaxAttempts, mc.OutboxDropped, r.statuses()).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("record monitor_engine_event failure: %w", err)
	}
	return status == mc.OutboxDropped, nil
}
