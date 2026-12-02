package data

import (
	"fmt"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
)

// 字段缓存有条目数上限：满了先清过期的，仍满就不再收新键；已有的键照常刷新。
func TestFieldCache_Bounded(t *testing.T) {
	t.Parallel()
	var c fieldCache
	for i := range fieldCacheMaxEntries + 500 {
		c.put(fmt.Sprintf("m-%d", i), nil)
	}
	if n := len(c.entries); n != fieldCacheMaxEntries {
		t.Fatalf("cache holds %d entries, want it capped at %d", n, fieldCacheMaxEntries)
	}
	if _, ok := c.get("m-0"); !ok {
		t.Fatal("an entry cached before the cap was reached must still be served")
	}
	if _, ok := c.get(fmt.Sprintf("m-%d", fieldCacheMaxEntries+1)); ok {
		t.Fatal("a key beyond the cap must not have been cached")
	}
	// 已有的键可以刷新。
	c.put("m-0", []*biz.Field{{Code: "ip"}})
	if items, ok := c.get("m-0"); !ok || len(items) != 1 {
		t.Fatalf("refreshing an existing key = %v, %v", items, ok)
	}
	// 过期之后腾出位置。
	for k, e := range c.entries {
		e.expires = time.Now().Add(-time.Second)
		c.entries[k] = e
	}
	c.put("fresh", nil)
	if _, ok := c.get("fresh"); !ok || len(c.entries) != 1 {
		t.Fatalf("expired entries must be dropped to make room: %d entries left", len(c.entries))
	}
}
