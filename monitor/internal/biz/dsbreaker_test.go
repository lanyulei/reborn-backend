package biz

import (
	"testing"
	"time"
)

// 连续的慢失败才熔断；熔断期间不发查询；到点只放一轮试探；试探成功即恢复。快速失败与成功都不计。
func TestDSBreaker(t *testing.T) {
	t.Parallel()
	var b dsBreaker
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	slow, fast := dsSlowFailure, 50*time.Millisecond

	if _, paused := b.paused("ds", now); paused {
		t.Fatal("a datasource without failures must not be paused")
	}
	// 快速失败不计；夹在慢失败中间的成功清零。
	for range 10 {
		if b.observe("ds", true, fast, now) {
			t.Fatal("fast failures must not open the breaker")
		}
	}
	b.observe("ds", true, slow, now)
	b.observe("ds", true, slow, now)
	b.observe("ds", false, fast, now)
	for i := range 2 {
		if b.observe("ds", true, slow, now) {
			t.Fatalf("a success in between must reset the count (slow failure %d after it opened the breaker)", i+1)
		}
	}
	if !b.observe("ds", true, slow, now) {
		t.Fatalf("the breaker must open on the %dth consecutive slow failure", dsBreakerThreshold)
	}
	if b.observe("ds", true, slow, now) {
		t.Fatal("an already open breaker must not report opening again")
	}
	until, paused := b.paused("ds", now.Add(time.Second))
	if !paused || !until.Equal(now.Add(dsBreakerCooldown)) {
		t.Fatalf("paused = %v until %v", paused, until)
	}
	if _, paused := b.paused("other", now); paused {
		t.Fatal("another datasource must not be affected")
	}
	// 到点：只放一轮试探，其余的继续暂停。
	later := now.Add(dsBreakerCooldown + time.Second)
	if _, paused := b.paused("ds", later); paused {
		t.Fatal("one probe must be let through after the cooldown")
	}
	if _, paused := b.paused("ds", later); !paused {
		t.Fatal("only one probe may run at a time")
	}
	// 试探仍然慢失败：继续熔断，不重复报「刚打开」。
	if b.observe("ds", true, slow, later) {
		t.Fatal("a failed probe must not report opening again")
	}
	if _, paused := b.paused("ds", later.Add(time.Second)); !paused {
		t.Fatal("a failed probe keeps the breaker open")
	}
	// 再到点，试探成功：恢复。
	again := later.Add(dsBreakerCooldown + time.Second)
	b.paused("ds", again)
	b.observe("ds", false, fast, again)
	if _, paused := b.paused("ds", again); paused {
		t.Fatal("a successful probe must close the breaker")
	}
	if len(b.states) != 0 {
		t.Fatalf("a recovered datasource must not leave state behind: %v", b.states)
	}
}
