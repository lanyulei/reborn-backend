package throttle

import (
	"testing"
	"time"
)

// 正向缓存：查到存在才记；TTL 内不再查；过期后再查；不存在的不记（伪造标识撑不大表）。
func TestKnown_CachesOnlyPositiveResults(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	k := NewKnown(KnownOptions{TTL: time.Minute, Now: func() time.Time { return now }})
	lookups := 0
	exists := func(id string) func() bool {
		return func() bool { lookups++; return id == "real" }
	}
	for range 5 {
		if k.Check("fake", exists("fake")) {
			t.Fatal("fake must not be known")
		}
	}
	if lookups != 5 || k.Keys() != 0 {
		t.Fatalf("negatives: lookups=%d keys=%d, want every call to look up and nothing cached", lookups, k.Keys())
	}
	lookups = 0
	for range 5 {
		if !k.Check("real", exists("real")) {
			t.Fatal("real must be known")
		}
	}
	if lookups != 1 || k.Keys() != 1 {
		t.Fatalf("positives: lookups=%d keys=%d, want one lookup then cache hits", lookups, k.Keys())
	}
	now = now.Add(time.Minute)
	if !k.Check("real", exists("real")) || lookups != 2 {
		t.Fatalf("after TTL: lookups=%d, want a fresh lookup", lookups)
	}
	if k.Check("", exists("")) || k.Check("real2", nil) {
		t.Fatal("empty id / nil lookup must be unknown")
	}
}

// 表满：先清过期的，还满就整表清空；之后照常工作。
func TestKnown_BoundedTable(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	k := NewKnown(KnownOptions{TTL: time.Minute, MaxKeys: 3, Now: func() time.Time { return now }})
	yes := func() bool { return true }
	for _, id := range []string{"a", "b", "c"} {
		k.Check(id, yes)
	}
	if k.Keys() != 3 {
		t.Fatalf("keys = %d", k.Keys())
	}
	k.Check("d", yes) // 满且没有过期项 → 整表清空后只剩 d
	if k.Keys() != 1 || !k.Check("d", nil) || k.Check("a", nil) {
		t.Fatalf("after overflow: keys=%d", k.Keys())
	}
	now = now.Add(time.Minute)
	k.Check("e", yes)
	k.Check("f", yes)
	k.Check("g", yes) // d 已过期：被清掉，e f g 留下
	if k.Keys() != 3 || k.Check("d", nil) || !k.Check("e", nil) {
		t.Fatalf("expired entries must be evicted first: keys=%d", k.Keys())
	}
}
