package testfake

import (
	"context"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// 内存事务桩的受影响行数可配置：缺省每条 1 行（旧语义不变）；按 SQL 前缀或调用序给出 0 行，
// 让「条件 UPDATE 命中 0 行」（围栏丢失 / 乐观锁失败）的分支在单测里走得到。
func TestTxExecPlan(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	if n, err := (Tx{}).Exec(ctx, "UPDATE x SET a = 1"); err != nil || n != 1 {
		t.Fatalf("zero Tx Exec = %d, %v; want 1 row", n, err)
	}

	m := NewTxManager()
	m.Exec.OnPrefix("update ticket_action", 0).OnCall(3, 7)
	var got []int64
	err := m.WithinTx(ctx, func(tx txrun.Tx) error {
		for _, sql := range []string{
			"INSERT INTO ticket_action (id) VALUES ($1)",
			"  UPDATE ticket_action SET status = 2 WHERE id = $1 AND attempts = $2",
			"UPDATE ticket_action SET status = 3 WHERE id = $1", // 第 3 次：调用序优先于前缀
			"DELETE FROM x",
		} {
			n, err := tx.Exec(ctx, sql)
			if err != nil {
				return err
			}
			got = append(got, n)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WithinTx() error = %v", err)
	}
	if want := []int64{1, 0, 7, 1}; len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] || got[3] != want[3] {
		t.Fatalf("rows = %v, want %v", got, want)
	}
	if calls := m.Exec.Calls(); len(calls) != 4 || calls[3] != "DELETE FROM x" {
		t.Fatalf("Calls() = %v", calls)
	}
	m.Exec.Default(0)
	if n, _ := (Tx{Plan: m.Exec}).Exec(ctx, "UPDATE y SET a = 1"); n != 0 {
		t.Fatalf("Default(0) not applied: %d", n)
	}
}
