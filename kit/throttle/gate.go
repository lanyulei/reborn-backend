package throttle

import (
	"context"
	"errors"
	"sync"
)

// ErrGateFull 一个来源在途的与排队等待的请求都已满。
var ErrGateFull = errors.New("throttle: too many concurrent requests from this source")

// GateOptions 并发闸的参数。
type GateOptions struct {
	// MaxInflight 同一键同时在途的请求数上限；≤0 取 1。
	MaxInflight int
	// MaxQueued 同一键在闸前等待的请求数上限（超出直接拒绝）；≤0 = 不排队，满了就拒。
	MaxQueued int
}

// Gate 按键的并发闸：同一来源同时进入临界区（口令派生、昂贵校验）的请求有上限，超出的在自己来源的闸前等
// （不占全局资源），等的也有上限，再多的直接拒绝。别的来源不受影响。
type Gate struct {
	mu    sync.Mutex
	gates map[string]*gate
	o     GateOptions
}

type gate struct {
	sem chan struct{}
	// refs 在途 + 等待的请求数；归零即从表里删除（表大小以并发请求数为界）。
	refs int
}

// NewGate 构造。
func NewGate(o GateOptions) *Gate {
	if o.MaxInflight <= 0 {
		o.MaxInflight = 1
	}
	if o.MaxQueued < 0 {
		o.MaxQueued = 0
	}
	return &Gate{gates: map[string]*gate{}, o: o}
}

// Enter 进入闸：在途的已满就等，等的也满了返回 ErrGateFull；等待期间 ctx 结束返回 ctx 的错误。
// 键为空（来源取不到）不设限。err 为 nil 时调用方须在临界区结束后调用 leave。
func (g *Gate) Enter(ctx context.Context, key string) (leave func(), err error) {
	if key == "" {
		return func() {}, nil
	}
	g.mu.Lock()
	e := g.gates[key]
	if e == nil {
		e = &gate{sem: make(chan struct{}, g.o.MaxInflight)}
		g.gates[key] = e
	}
	if e.refs >= g.o.MaxInflight+g.o.MaxQueued {
		g.mu.Unlock()
		return nil, ErrGateFull
	}
	e.refs++
	g.mu.Unlock()
	unref := func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		if e.refs--; e.refs <= 0 {
			delete(g.gates, key)
		}
	}
	select {
	case e.sem <- struct{}{}:
	case <-ctx.Done():
		unref()
		return nil, ctx.Err()
	}
	return func() {
		<-e.sem
		unref()
	}, nil
}

// Refs 某个键当前在途 + 等待的请求数；测试与诊断用。
func (g *Gate) Refs(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if e := g.gates[key]; e != nil {
		return e.refs
	}
	return 0
}

// Keys 当前有在途或等待请求的键数；测试与诊断用。
func (g *Gate) Keys() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.gates)
}
