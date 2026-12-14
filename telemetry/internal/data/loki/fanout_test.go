package loki

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// fanOut：一个失败就取消其余的并返回第一个错误；轮到自己时 ctx 已到点也算失败（不能悄悄给空结果）。
func TestFanOut(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	var started, canceled atomic.Int32
	_, err := fanOut(context.Background(), []int{0, 1, 2, 3}, func(ctx context.Context, i int) (int, error) {
		if i == 1 {
			return 0, boom
		}
		started.Add(1)
		select {
		case <-ctx.Done():
			canceled.Add(1)
			return 0, ctx.Err()
		case <-time.After(2 * time.Second):
			return i, nil
		}
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the first failure", err)
	}
	// 失败之后才轮到的 item 在入口处就按 ctx 已取消退出（fn 不执行）；已经在跑的都看到取消。
	if canceled.Load() != started.Load() {
		t.Fatalf("%d of %d running siblings saw the cancellation", canceled.Load(), started.Load())
	}

	// 全部成功：结果按输入顺序。
	got, err := fanOut(context.Background(), []int{3, 1, 2}, func(_ context.Context, i int) (int, error) { return i * 10, nil })
	if err != nil || len(got) != 3 || got[0] != 30 || got[1] != 10 || got[2] != 20 {
		t.Fatalf("results = %v, %v", got, err)
	}

	// 父 ctx 已取消：按错误返回，不执行。
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var ran atomic.Int32
	if _, err := fanOut(ctx, []int{0, 1}, func(context.Context, int) (int, error) { ran.Add(1); return 0, nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled parent = %v", err)
	}
	if ran.Load() != 0 {
		t.Fatalf("%d items ran under a canceled ctx", ran.Load())
	}
	// 单个 item 直接跑，错误原样返回。
	if _, err := fanOut(context.Background(), []int{0}, func(context.Context, int) (int, error) { return 0, boom }); !errors.Is(err, boom) {
		t.Fatalf("single item = %v", err)
	}
}
