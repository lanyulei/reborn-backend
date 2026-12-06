package biz

import "testing"

// 档位状态机：窗口、回落、再次升级即锁定、预算封顶；指定了档位或没有预算的运行不升级。
func TestEscalator(t *testing.T) {
	t.Parallel()
	steps := func(e *escalator, n int) string {
		out := ""
		for range n {
			if e.next() == TierStrong {
				out += "S"
			} else {
				out += "-"
			}
		}
		return out
	}
	e := newEscalator("", 0, 10)
	if got := steps(&e, 2); got != "--" {
		t.Fatalf("not escalated yet: %s", got)
	}
	if !e.raise() || e.raise() {
		t.Fatal("the first signal opens a window; a second signal inside it is not counted")
	}
	if got := steps(&e, 5); got != "SSS--" {
		t.Fatalf("a window covers %d steps then falls back: %s", escalateWindow, got)
	}
	if !e.raise() || !e.locked {
		t.Fatal("a signal after falling back locks the strong tier")
	}
	if got := steps(&e, 10); got != "SSSSSSS---" {
		t.Fatalf("locked until the budget (10) runs out: %s", got)
	}
	if e.raise() {
		t.Fatal("no escalation once the budget is spent")
	}
	for name, e := range map[string]escalator{
		"fixed tier":    newEscalator(TierFast, 0, 10),
		"no budget":     newEscalator("", 0, 0),
		"spec disables": newEscalator("", -1, 10),
		"zero value":    {},
	} {
		if e.raise() || e.next() != "" {
			t.Fatalf("%s must never escalate", name)
		}
	}
	spec := newEscalator("", 2, 10)
	spec.raise()
	if got := steps(&spec, 4); got != "SS--" {
		t.Fatalf("the spec budget wins over the config: %s", got)
	}
}
