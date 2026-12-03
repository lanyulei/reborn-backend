package core

import (
	"sync"
	"time"
)

// ttlCache 只读查询的短时缓存（账号描述、故障快照与成员身份）：无人值守运行时同一账号 / 故障会被连着问好几次，
// 不必每次都回 core。TTL 短（秒级），所以权限或故障状态的变化最多晚这么久生效；条目有上限，满了整体清掉。
type ttlCache[V any] struct {
	ttl time.Duration
	max int
	now func() time.Time

	mu      sync.Mutex
	entries map[string]cacheEntry[V]
}

type cacheEntry[V any] struct {
	value  V
	expire time.Time
}

func newTTLCache[V any](ttl time.Duration, max int, now func() time.Time) *ttlCache[V] {
	return &ttlCache[V]{ttl: ttl, max: max, now: now, entries: make(map[string]cacheEntry[V])}
}

func (c *ttlCache[V]) get(key string) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || !c.now().Before(e.expire) {
		var zero V
		return zero, false
	}
	return e.value, true
}

func (c *ttlCache[V]) put(key string, v V) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= c.max {
		c.entries = make(map[string]cacheEntry[V], c.max/2)
	}
	c.entries[key] = cacheEntry[V]{value: v, expire: c.now().Add(c.ttl)}
}

// invalidate 丢掉某个键（如签发令牌失败后重读账号）。
func (c *ttlCache[V]) invalidate(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
}
