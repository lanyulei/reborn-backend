package throttle

import (
	"sync"
	"time"
)

// KnownOptions 「已知标识」缓存的参数。
type KnownOptions struct {
	// TTL 一条「存在」结论的有效期；≤0 取一分钟。
	TTL time.Duration
	// MaxKeys 表容量上限；≤0 取 10000。满了先清过期的，还满就整表清空重来（只是缓存，清空只多查几次库）。
	MaxKeys int
	// NegativeTTL 一条「不存在」结论的有效期；≤0 = 不记负向结论（缺省）。记了之后同一个伪造标识在有效期内不再
	// 查库——轮换伪造标识刷认证失败时，每个标识至多让处理器查一次主键、而不是每次请求都查。
	NegativeTTL time.Duration
	// MaxNegative 负向表容量上限；≤0 取 1024。负向表只在 NegativeTTL > 0 时存在，满了整表清空（伪造的标识再多
	// 也只是回到「每次查库」，撑不大内存）。
	MaxNegative int
	// Now 时钟；nil 取 time.Now（测试注入）。
	Now func() time.Time
}

// Known 机器入口按「调用方声明的标识」单独计认证失败时用的正向缓存：标识真实存在才给单独的桶，伪造的标识一律
// 落在来源地址的共用桶里——否则轮换伪造标识既能换来无限额度，又能把 Window 的有界表撑满而整表清空、放过所有人。
// 「存在」的结论要查一次库，这里记一小会儿（TTL）；缺省只记存在的：不存在的不记，伪造的标识再多也撑不大这张表，
// 每个伪造标识最多让处理器多查一次主键。
//
// 开了 NegativeTTL 时另有一张容量很小、整表清空的负向表：把「不存在」也记一小会儿，让同一个伪造标识在有效期内
// 不再查库。新登记的标识在 NegativeTTL 内会被当作不存在（只影响认证失败按哪个桶计数，不影响认证本身），
// 所以它取值要短（秒级）。
type Known struct {
	mu        sync.Mutex
	entries   map[string]time.Time
	negatives map[string]time.Time
	o         KnownOptions
}

// NewKnown 构造。
func NewKnown(o KnownOptions) *Known {
	if o.TTL <= 0 {
		o.TTL = time.Minute
	}
	if o.MaxKeys <= 0 {
		o.MaxKeys = 10000
	}
	if o.MaxNegative <= 0 {
		o.MaxNegative = 1024
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	k := &Known{entries: make(map[string]time.Time, 64), o: o}
	if o.NegativeTTL > 0 {
		k.negatives = make(map[string]time.Time, 64)
	}
	return k
}

// Check 标识是否存在：缓存里有未过期的结论直接返回；否则调用 lookup，为 true 时记入正向缓存，为 false 且开了
// NegativeTTL 时记入负向缓存。lookup 为 nil 视为 false。
func (k *Known) Check(id string, lookup func() bool) bool {
	if id == "" {
		return false
	}
	if known, cached := k.cached(id); cached {
		return known
	}
	if lookup == nil || !lookup() {
		k.add(id, false)
		return false
	}
	k.add(id, true)
	return true
}

// cached 缓存里的结论（存在 / 不存在）与是否命中。
func (k *Known) cached(id string) (known, cached bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.o.Now()
	if exp, ok := k.entries[id]; ok {
		if now.Before(exp) {
			return true, true
		}
		delete(k.entries, id)
	}
	if k.negatives != nil {
		if exp, ok := k.negatives[id]; ok {
			if now.Before(exp) {
				return false, true
			}
			delete(k.negatives, id)
		}
	}
	return false, false
}

func (k *Known) add(id string, known bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.o.Now()
	if !known {
		if k.negatives == nil {
			return
		}
		if _, ok := k.negatives[id]; !ok && len(k.negatives) >= k.o.MaxNegative {
			clear(k.negatives)
		}
		k.negatives[id] = now.Add(k.o.NegativeTTL)
		return
	}
	if k.negatives != nil {
		delete(k.negatives, id)
	}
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

// Keys 正向表里当前的键数（含已过期但尚未清理的）；测试与诊断用。
func (k *Known) Keys() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.entries)
}

// NegativeKeys 负向表里当前的键数（含已过期但尚未清理的）；测试与诊断用。
func (k *Known) NegativeKeys() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.negatives)
}
