package throttle

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestWindow_RequestsAndFailuresPerKey(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := NewWindow(WindowOptions{MaxRequests: 3, MaxFailures: 2, Now: func() time.Time { return now }})
	for i := range 3 {
		if !w.Allow("a") {
			t.Fatalf("request %d of a must pass", i+1)
		}
	}
	if w.Allow("a") {
		t.Fatal("4th request of a must be rejected")
	}
	if !w.Allow("b") {
		t.Fatal("another key is not affected")
	}
	// 失败数达到上限：窗口内一律拒绝，哪怕请求数还没满。
	w.Fail("b")
	w.Fail("b")
	if w.Allow("b") {
		t.Fatal("b must be rejected after too many failures")
	}
	// 窗口过去：重新计数。
	now = now.Add(time.Minute)
	if !w.Allow("a") || !w.Allow("b") {
		t.Fatal("a new window must start clean")
	}
	if !w.Allow("") {
		t.Fatal("an empty key (unknown source) is never limited")
	}
}

func TestWindow_BoundedKeys(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	w := NewWindow(WindowOptions{MaxRequests: 1, MaxKeys: 2, Now: func() time.Time { return now }})
	w.Allow("a")
	w.Allow("b")
	// 表满且没有过期的：整表清空重来（宁可多放几次，不无限占内存）。
	w.Allow("c")
	if len(w.entries) != 1 {
		t.Fatalf("entries = %d, want the table cleared before inserting c", len(w.entries))
	}
	w.Allow("d")
	// 表满但有过期的：只清过期的。
	now = now.Add(2 * time.Minute)
	w.Allow("e")
	if _, ok := w.entries["c"]; ok || len(w.entries) != 1 {
		t.Fatalf("entries = %v, want only the fresh key e", len(w.entries))
	}
}

func TestGate_InflightQueueAndReject(t *testing.T) {
	t.Parallel()
	g := NewGate(GateOptions{MaxInflight: 1, MaxQueued: 1})
	leave1, err := g.Enter(context.Background(), "ip")
	if err != nil {
		t.Fatal(err)
	}
	// 第二个排队等待。
	var wg sync.WaitGroup
	entered := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		leave2, err := g.Enter(context.Background(), "ip")
		if err != nil {
			t.Error(err)
			return
		}
		close(entered)
		leave2()
	}()
	// 让排队的那个真的在等。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		g.mu.Lock()
		refs := g.gates["ip"].refs
		g.mu.Unlock()
		if refs == 2 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	// 第三个：在途 + 等待已满，直接拒绝；别的来源不受影响。
	if _, err := g.Enter(context.Background(), "ip"); !errors.Is(err, ErrGateFull) {
		t.Fatalf("third entry error = %v, want ErrGateFull", err)
	}
	leaveOther, err := g.Enter(context.Background(), "other")
	if err != nil {
		t.Fatal(err)
	}
	leaveOther()
	leave1()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("the queued entry must proceed once the first leaves")
	}
	wg.Wait()
	if g.Keys() != 0 {
		t.Fatalf("keys = %d, want the table emptied when nobody is inside", g.Keys())
	}
}

func TestGate_WaitAbortsWithContext(t *testing.T) {
	t.Parallel()
	g := NewGate(GateOptions{MaxInflight: 1, MaxQueued: 4})
	leave, _ := g.Enter(context.Background(), "ip")
	defer leave()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := g.Enter(ctx, "ip"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want the context deadline", err)
	}
	if leaveEmpty, err := g.Enter(ctx, ""); err != nil {
		t.Fatal("an empty key is never limited")
	} else {
		leaveEmpty()
	}
}
