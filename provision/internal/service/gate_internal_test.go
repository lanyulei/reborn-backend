package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/throttle"
)

// 进程级并发闸：很多节点同时送大请求体时，全进程在途 + 排队的总数有上限，超出的拒绝（429，节点重试）；
// 不带请求体的大请求（读状态）不占这一道；离开后位置都归还。
func TestProcessGateBoundsUploadsAcrossRunners(t *testing.T) {
	s := &RunnerService{
		heavy: throttle.NewGate(throttle.GateOptions{MaxInflight: heavyInflight, MaxQueued: heavyQueued}),
		large: throttle.NewGate(throttle.GateOptions{MaxInflight: heavyProcessInflight, MaxQueued: heavyProcessQueued}),
	}
	ctx := context.Background()
	var leaves []func()
	// 每个节点一个请求：按节点的闸都不满，只有进程级的闸在起作用。
	for i := range heavyProcessInflight {
		leave, err := s.enterHeavy(ctx, fmt.Sprintf("runner-%d", i), true)
		if err != nil {
			t.Fatalf("upload %d: %v", i, err)
		}
		leaves = append(leaves, leave)
	}
	// 在途已满：再来的排队；排队的位置也占满之后直接拒绝。
	waitCtx, cancel := context.WithCancel(ctx)
	results := make(chan error, heavyProcessQueued)
	for i := range heavyProcessQueued {
		go func() {
			leave, err := s.enterHeavy(waitCtx, fmt.Sprintf("queued-%d", i), true)
			if err == nil {
				leave()
			}
			results <- err
		}()
	}
	// 等排队的都到了闸前（Refs 在进入等待之前就已计数）。
	deadline := time.Now().Add(10 * time.Second)
	for s.large.Refs(heavyProcessKey) < heavyProcessInflight+heavyProcessQueued {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("queued uploads never reached the gate")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := s.enterHeavy(ctx, "one-more", true); !errors.Is(err, throttle.ErrGateFull) {
		t.Fatalf("upload beyond the process limit: %v, want ErrGateFull", err)
	}
	// 被拒的请求不留下按节点的占位。
	if got := s.heavy.Refs("one-more"); got != 0 {
		t.Fatalf("rejected upload still holds its runner slot: %d", got)
	}
	// 读状态（没有请求体）不过进程级的闸。
	leaveRead, err := s.enterHeavy(ctx, "reader", false)
	if err != nil {
		t.Fatalf("state read while the process gate is full: %v", err)
	}
	leaveRead()
	cancel()
	for range heavyProcessQueued {
		if err := <-results; !errors.Is(err, context.Canceled) {
			t.Fatalf("queued upload: %v, want the context error", err)
		}
	}
	for _, leave := range leaves {
		leave()
	}
	if s.large.Keys() != 0 || s.heavy.Keys() != 0 {
		t.Fatalf("gates not drained: process %d runner %d", s.large.Keys(), s.heavy.Keys())
	}
}
