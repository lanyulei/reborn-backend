//go:build integration

package data

import (
	"context"
	"errors"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 别的域（容器平台变更单）挂上工单之后补查流程结论的竞态：流程监听器的事务已经改了工单状态但还没提交（它按
// 工单没找到变更单——那时还没挂上），补查若用普通读就会读到旧状态「处理中」，两头落空、变更单永远待审批。
// LockTx（FOR SHARE）必须等监听器的事务提交后再读到终态；普通 Get 作为对照读到的仍是旧状态。
func TestIntegration_TicketLockTxWaitsForStatusWriter(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	tpl := e.template("加锁补查", flowKey)
	tk, err := e.uc.Create(ctx, biz.CreateParams{TemplateID: tpl.ID, Title: "补查", Priority: 2, Creator: uInit, Data: map[string]any{"reason": "r"}})
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	repo, txs := NewTicketRepo(e.d), basedata.NewTxManager(e.d)

	// 「监听器」事务：同步工单状态为终态（与 SyncTx 同一条 UPDATE，持有该行的更新锁），先不提交。
	writer, err := e.d.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if _, err := writer.Exec(ctx, `UPDATE ticket_order SET status = $2, end_time = now(), update_time = now() WHERE id = $1`, tk.ID, biz.StatusCompleted); err != nil {
		t.Fatalf("UPDATE ticket_order error = %v", err)
	}

	// 对照：普通读在对方提交前读到的是旧状态。
	if plain, err := repo.Get(ctx, tk.ID); err != nil || plain.Status != biz.StatusProcessing {
		t.Fatalf("Get() before commit = status %d, err %v; want still processing", plain.Status, err)
	}

	// 补查事务并发加锁读：在对方提交前拿不到结果。
	got := make(chan int32, 1)
	errs := make(chan error, 1)
	go func() {
		errs <- txs.WithinTx(ctx, func(tx txrun.Tx) error {
			locked, err := repo.LockTx(ctx, tx, tk.ID)
			if err != nil {
				return err
			}
			got <- locked.Status
			return nil
		})
	}()
	select {
	case st := <-got:
		t.Fatalf("LockTx() returned status %d before the writer committed; want it to wait", st)
	case err := <-errs:
		t.Fatalf("LockTx() error = %v before the writer committed", err)
	case <-time.After(500 * time.Millisecond):
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	select {
	case st := <-got:
		if st != biz.StatusCompleted {
			t.Fatalf("LockTx() after commit = status %d, want completed (%d)", st, biz.StatusCompleted)
		}
	case err := <-errs:
		t.Fatalf("LockTx() error = %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("LockTx() did not return after the writer committed")
	}
	if err := <-errs; err != nil {
		t.Fatalf("recheck transaction error = %v", err)
	}

	// 不存在的工单：与 Get 同一错误。
	err = txs.WithinTx(ctx, func(tx txrun.Tx) error {
		_, err := repo.LockTx(ctx, tx, "018f3e1a-0a10-7000-8000-0000000000ff")
		return err
	})
	if !errors.Is(err, biz.ErrTicketNotFound) {
		t.Fatalf("LockTx(missing) error = %v, want ErrTicketNotFound", err)
	}
}
