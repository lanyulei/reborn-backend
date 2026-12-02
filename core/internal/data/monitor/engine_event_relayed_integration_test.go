//go:build integration

package data

import (
	"context"
	"testing"

	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/txrun"
	mc "github.com/lanyulei/reborn/backend/kit/monitorcontract"
)

// 已发布到总线（状态 4）的自监控事件行：core 接入总线时轮询循环不领（由消费者处理），未接入时连带领取；
// 消费者的落账只改状态 4 的行。
func TestIntegration_EngineEventRelayedRows(t *testing.T) {
	e := newEscEnv(t)
	ctx := context.Background()
	txm := basedata.NewTxManager(e.d)
	const pending, relayed = "018f3e1a-0000-7000-8000-00000000ee11", "018f3e1a-0000-7000-8000-00000000ee12"
	for _, row := range []struct {
		id, key string
		status  int32
	}{{pending, "k-pending", mc.OutboxPending}, {relayed, "k-relayed", mc.OutboxRelayed}} {
		if _, err := e.pool.Exec(ctx,
			"INSERT INTO monitor_engine_event (id, type, object_id, dedup_key, detail, status) VALUES ($1, $2, $3, $4, '{}', $5)",
			row.id, mc.EventEngineDatasourceDown, newUUID(), row.key, row.status); err != nil {
			t.Fatal(err)
		}
	}
	claimAll := func(repo *engineEventRepo) []string {
		var ids []string
		var exclude []string
		for {
			var got string
			err := txm.WithinTx(ctx, func(tx txrun.Tx) error {
				ev, err := repo.ClaimTx(ctx, tx, exclude)
				if err != nil || ev == nil {
					return err
				}
				got = ev.ID
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if got == "" {
				return ids
			}
			ids, exclude = append(ids, got), append(exclude, got)
		}
	}
	if ids := claimAll(NewEngineEventRepo(e.d, true)); len(ids) != 1 || ids[0] != pending {
		t.Fatalf("with the bus the poller claimed %v, want only the pending row", ids)
	}
	if ids := claimAll(NewEngineEventRepo(e.d, false)); len(ids) != 2 {
		t.Fatalf("without the bus the poller claimed %v, want pending and relayed", ids)
	}
	// 消费者落账：只对状态 4 生效。
	settle := func(id string) {
		if err := txm.WithinTx(ctx, func(tx txrun.Tx) error {
			return NewEngineEventRepo(e.d, true).SettleRelayedTx(ctx, tx, id, mc.OutboxDone, "")
		}); err != nil {
			t.Fatal(err)
		}
	}
	settle(pending)
	settle(relayed)
	var st1, st2 int32
	if err := e.pool.QueryRow(ctx, "SELECT status FROM monitor_engine_event WHERE id = $1", pending).Scan(&st1); err != nil {
		t.Fatal(err)
	}
	if err := e.pool.QueryRow(ctx, "SELECT status FROM monitor_engine_event WHERE id = $1", relayed).Scan(&st2); err != nil {
		t.Fatal(err)
	}
	if st1 != mc.OutboxPending || st2 != mc.OutboxDone {
		t.Fatalf("after settle: pending row = %d (want untouched), relayed row = %d (want done)", st1, st2)
	}
}
