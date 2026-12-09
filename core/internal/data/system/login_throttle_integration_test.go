//go:build integration

package data

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestIntegration_LoginThrottle 登录失败计数的契约：达到阈值才锁定、锁定只报告一次要落审计、窗口外的失败重新累计、
// 成功后清零、并发失败不丢计数（多实例共用一份计数靠的就是这条 upsert）。
func TestIntegration_LoginThrottle(t *testing.T) {
	d := newIntegrationData(t)
	ctx := context.Background()
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE system_login_throttle"); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	repo := NewLoginThrottleRepo(d)
	keys, limits := []string{"p:alice|10.0.0.1", "u:alice", "i:10.0.0.1"}, []int{3, 50, 20}
	fail := func() {
		t.Helper()
		if err := repo.Fail(ctx, keys, limits, 10*time.Minute, time.Minute); err != nil {
			t.Fatalf("Fail() error = %v", err)
		}
	}
	locked := func() (bool, bool) {
		t.Helper()
		blocked, record, err := repo.Locked(ctx, keys)
		if err != nil {
			t.Fatalf("Locked() error = %v", err)
		}
		return blocked, record
	}
	fail()
	fail()
	if blocked, _ := locked(); blocked {
		t.Fatal("locked below the threshold")
	}
	fail()
	if blocked, record := locked(); !blocked || !record {
		t.Fatalf("Locked() after 3 failures = %v, %v; want locked and the first report to be recorded", blocked, record)
	}
	if blocked, record := locked(); !blocked || record {
		t.Fatalf("Locked() again = %v, %v; want locked without a second record", blocked, record)
	}
	// 另一个来源的同名登录不受这一对的锁定影响（用户名全局阈值远未到）。
	if blocked, _, err := repo.Locked(ctx, []string{"p:alice|10.0.0.2", "u:alice", "i:10.0.0.2"}); err != nil || blocked {
		t.Fatalf("Locked(other source) = %v, %v; want not locked", blocked, err)
	}
	// 锁定过去之后重新累计；窗口之外的失败不算连续。
	if _, err := d.Pool.Exec(ctx, "UPDATE system_login_throttle SET locked_until = now() - interval '1 second'"); err != nil {
		t.Fatal(err)
	}
	fail()
	fail()
	if _, err := d.Pool.Exec(ctx, "UPDATE system_login_throttle SET last_failure_time = now() - interval '11 minutes'"); err != nil {
		t.Fatal(err)
	}
	fail()
	if blocked, _ := locked(); blocked {
		t.Fatal("failures outside the window must not add up to a lock")
	}
	if err := repo.Clear(ctx, keys[0]); err != nil {
		t.Fatalf("Clear() error = %v", err)
	}
	fail()
	fail()
	if blocked, _ := locked(); blocked {
		t.Fatal("the pair counter must restart after a successful login")
	}
	// 并发：20 次失败同时落在同一个键上，一次都不能丢（阈值 20 → 恰好锁定）。
	if _, err := d.Pool.Exec(ctx, "TRUNCATE TABLE system_login_throttle"); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := repo.Fail(ctx, []string{"i:10.0.0.9"}, []int{20}, 10*time.Minute, time.Minute); err != nil {
				t.Errorf("concurrent Fail() error = %v", err)
			}
		}()
	}
	wg.Wait()
	if blocked, _, err := repo.Locked(ctx, []string{"i:10.0.0.9"}); err != nil || !blocked {
		t.Fatalf("Locked() after 20 concurrent failures = %v, %v; want locked", blocked, err)
	}
}
