package biz

import (
	"testing"
	"time"
)

// 连续的慢失败才熔断；熔断期间不发查询；到点只放一轮试探；试探成功即恢复。快速失败与成功都不计。
func TestDSBreaker(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	b := newDSBreaker(func() time.Time { return now })
	slow, fast := dsSlowFailure, 50*time.Millisecond

	if _, paused := b.paused("ds"); paused {
		t.Fatal("a datasource without failures must not be paused")
	}
	// 快速失败不计；夹在慢失败中间的成功清零。
	for range 10 {
		if b.observe("ds", true, fast) {
			t.Fatal("fast failures must not open the breaker")
		}
	}
	b.observe("ds", true, slow)
	b.observe("ds", true, slow)
	b.observe("ds", false, fast)
	for i := range 2 {
		if b.observe("ds", true, slow) {
			t.Fatalf("a success in between must reset the count (slow failure %d after it opened the breaker)", i+1)
		}
	}
	if !b.observe("ds", true, slow) {
		t.Fatalf("the breaker must open on the %dth consecutive slow failure", dsBreakerThreshold)
	}
	if b.observe("ds", true, slow) {
		t.Fatal("an already open breaker must not report opening again")
	}
	opened := now
	now = now.Add(time.Second)
	until, paused := b.paused("ds")
	if !paused || !until.Equal(opened.Add(dsBreakerCooldown)) {
		t.Fatalf("paused = %v until %v", paused, until)
	}
	if _, paused := b.paused("other"); paused {
		t.Fatal("another datasource must not be affected")
	}
	// 到点：只放一轮试探，其余的继续暂停（直到试探有结果或满一个周期）。
	now = opened.Add(dsBreakerCooldown + time.Second)
	if _, paused := b.paused("ds"); paused {
		t.Fatal("one probe must be let through after the cooldown")
	}
	if until, paused := b.paused("ds"); !paused || !until.Equal(now.Add(dsBreakerCooldown)) {
		t.Fatalf("only one probe may run at a time: paused = %v until %v", paused, until)
	}
	// 试探仍然慢失败：继续熔断，不重复报「刚打开」。
	if b.observe("ds", true, slow) {
		t.Fatal("a failed probe must not report opening again")
	}
	now = now.Add(time.Second)
	if _, paused := b.paused("ds"); !paused {
		t.Fatal("a failed probe keeps the breaker open")
	}
	// 再到点，试探成功：恢复。
	now = now.Add(dsBreakerCooldown + time.Second)
	b.paused("ds")
	b.observe("ds", false, fast)
	if _, paused := b.paused("ds"); paused {
		t.Fatal("a successful probe must close the breaker")
	}
	if b.size() != 0 {
		t.Fatalf("a recovered datasource must not leave state behind: %d entries", b.size())
	}
	// 零值可用：不暂停、不记录。
	var zero dsBreaker
	if _, paused := zero.paused("ds"); paused || zero.observe("ds", true, slow) || zero.size() != 0 {
		t.Fatal("zero dsBreaker must be a no-op")
	}
}
