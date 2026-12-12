package clickhouse

import (
	"sync"
	"time"
)

// ttlCache 有上界、会过期的小缓存（表结构、「该账号不允许改设置」的结论）。满了先清过期的，仍满就整体清空：
// 缓存的都是能重新算出来的东西，清空的代价只是多查一次。
type ttlCache[V any] struct {
	mu  sync.Mutex
	ttl time.Duration
	max int
	m   map[string]ttlEntry[V]
}

type ttlEntry[V any] struct {
	v       V
	expires time.Time
}

func newTTLCache[V any](ttl time.Duration, limit int) *ttlCache[V] {
	return &ttlCache[V]{ttl: ttl, max: limit, m: map[string]ttlEntry[V]{}}
}

// get 取未过期的值。key 为空（未保存的数据源）不缓存。
func (c *ttlCache[V]) get(key string) (V, bool) {
	var zero V
	if key == "" {
		return zero, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[key]
	if !ok {
		return zero, false
	}
	if time.Now().After(e.expires) {
		delete(c.m, key)
		return zero, false
	}
	return e.v, true
}

// put 写入；key 为空不缓存。
func (c *ttlCache[V]) put(key string, v V) {
	if key == "" {
		return
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.m[key]; !exists && len(c.m) >= c.max {
		for k, e := range c.m {
			if now.After(e.expires) {
				delete(c.m, k)
			}
		}
		if len(c.m) >= c.max {
			clear(c.m)
		}
	}
	c.m[key] = ttlEntry[V]{v: v, expires: now.Add(c.ttl)}
}
