package throttle

import (
	"sync"
	"time"
)

// KnownOptions 「已知标识」正向缓存的参数。
type KnownOptions struct {
	// TTL 一条「存在」结论的有效期；≤0 取一分钟。
	TTL time.Duration
	// MaxKeys 表容量上限；≤0 取 10000。满了先清过期的，还满就整表清空重来（只是缓存，清空只多查几次库）。
	MaxKeys int
	// Now 时钟；nil 取 time.Now（测试注入）。
	Now func() time.Time
}

// Known 机器入口按「调用方声明的标识」单独计认证失败时用的正向缓存：标识真实存在才给单独的桶，伪造的标识一律
// 落在来源地址的共用桶里——否则轮换伪造标识既能换来无限额度，又能把 Window 的有界表撑满而整表清空、放过所有人。
// 「存在」的结论要查一次库，这里记一小会儿（TTL）；只记存在的：不存在的不记，伪造的标识再多也撑不大这张表，
// 每个伪造标识最多让处理器多查一次主键。
type Known struct {
	mu      sync.Mutex
	entries map[string]time.Time
	o       KnownOptions
}

// NewKnown 构造。
func NewKnown(o KnownOptions) *Known {
	if o.TTL <= 0 {
		o.TTL = time.Minute
	}
	if o.MaxKeys <= 0 {
		o.MaxKeys = 10000
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Known{entries: make(map[string]time.Time, 64), o: o}
}

// Check 标识是否存在：缓存里有未过期的结论直接返回 true；否则调用 lookup，为 true 时记入缓存。lookup 为 nil 视为 false。
func (k *Known) Check(id string, lookup func() bool) bool {
	if id == "" {
		return false
	}
	if k.has(id) {
		return true
	}
	if lookup == nil || !lookup() {
		return false
	}
	k.add(id)
	return true
}

func (k *Known) has(id string) bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	exp, ok := k.entries[id]
	if !ok {
		return false
	}
	if !k.o.Now().Before(exp) {
		delete(k.entries, id)
		return false
	}
	return true
}

func (k *Known) add(id string) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.o.Now()
	if _, ok := k.entries[id]; !ok && len(k.entries) >= k.o.MaxKeys {
		for key, exp := range k.entries {
			if !now.Before(exp) {
				delete(k.entries, key)
			}
		}
		if len(k.entries) >= k.o.MaxKeys {
			clear(k.entries)
		}
	}
	k.entries[id] = now.Add(k.o.TTL)
}

// Keys 表里当前的键数（含已过期但尚未清理的）；测试与诊断用。
func (k *Known) Keys() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.entries)
}
