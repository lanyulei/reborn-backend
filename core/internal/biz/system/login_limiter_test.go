package biz

import (
	"context"
	"errors"
	"testing"
	"time"
)

// 同一来源的并发闸：在途的满了就等、离开一个进一个；等的也满了才拒绝；等待中被放弃的立即返回；
// 别的来源、取不到来源的不受影响；全部离开后不留表项。
func TestLoginLimiter_Gate(t *testing.T) {
	l := newLoginLimiter()
	ctx := context.Background()
	const ip = "203.0.113.9"
	leaves := make(chan func(), loginMaxInflightPerIP+loginMaxQueuedPerIP)
	for range loginMaxInflightPerIP {
		leave, err := l.enter(ctx, ip)
		if err != nil {
			t.Fatalf("an attempt within the limit was refused: %v", err)
		}
		leaves <- leave
	}
	// 再来的在闸前等：放弃的立即返回取消错误。
	short, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if _, err := l.enter(short, ip); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a queued attempt that is given up: error = %v, want the context error", err)
	}
	if leave, err := l.enter(ctx, "198.51.100.7"); err != nil {
		t.Fatalf("another source must not be affected: %v", err)
	} else {
		leave()
	}
	for range 100 {
		if _, err := l.enter(ctx, ""); err != nil {
			t.Fatal("attempts without a source address are not limited")
		}
	}
	// 把等待位占满：之后的直接被拒。
	entered := make(chan struct{}, loginMaxQueuedPerIP)
	for range loginMaxQueuedPerIP {
		go func() {
			leave, err := l.enter(ctx, ip)
			if err == nil {
				leaves <- leave
			}
			entered <- struct{}{}
		}()
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		refs := l.gate.Refs(ip)
		if refs == loginMaxInflightPerIP+loginMaxQueuedPerIP {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queued attempts = %d, want %d", refs-loginMaxInflightPerIP, loginMaxQueuedPerIP)
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := l.enter(ctx, ip); !errors.Is(err, ErrLoginThrottled) {
		t.Fatalf("an attempt beyond the queue limit: error = %v, want ErrLoginThrottled", err)
	}
	// 逐个离开：等待的依次进入，全部走完后表里不留这个来源。
	for range loginMaxInflightPerIP + loginMaxQueuedPerIP {
		select {
		case leave := <-leaves:
			leave()
		case <-time.After(5 * time.Second):
			t.Fatal("a queued attempt never got through the gate")
		}
	}
	for range loginMaxQueuedPerIP {
		<-entered
	}
	if n := l.gate.Keys(); n != 0 {
		t.Fatalf("%d gates left after every attempt finished", n)
	}
}

// 排队等口令派生槽位时请求被放弃：立即返回取消错误，不做派生。
func TestVerifyContext_Cancelled(t *testing.T) {
	h := &PasswordHasher{time: 2, memoryKB: minArgon2MemoryKB, parallelism: 1}
	phc, err := h.Hash("correct horse")
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := h.VerifyContext(context.Background(), "correct horse", phc); err != nil || !ok {
		t.Fatalf("VerifyContext() = %v, %v", ok, err)
	}
	if ok, err := h.VerifyContext(context.Background(), "wrong", phc); err != nil || ok {
		t.Fatalf("VerifyContext(wrong) = %v, %v", ok, err)
	}
	// 占满全部槽位后，取消的请求不应该卡住。
	for range cap(argon2Slots) {
		argon2Slots <- struct{}{}
	}
	defer func() {
		for range cap(argon2Slots) {
			<-argon2Slots
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if ok, err := h.VerifyContext(ctx, "correct horse", phc); ok || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("VerifyContext(cancelled while queued) = %v, %v", ok, err)
	}
}
