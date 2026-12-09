// Package throttle 匿名 / 机器入口的限量构件：按来源键的固定窗口计数（Window）与按来源键的并发闸（Gate）。
//
// 不经人工的入口——登录、分享链接、开放接口、回调、Web 终端票据——不能靠调用方自觉：此前 core 的几个域各写了
// 一份一模一样的「按 IP 一分钟窗口计请求数与失败数」的限速器，登录又单独写了并发闸。这里只留一份；阈值由调用方
// 按入口给出。全部纯内存、单实例口径（多实例部署时阈值按实例数放大），有界表 + 惰性过期，不依赖任何存储。
package throttle

import (
	"sync"
	"time"
)

// WindowOptions 固定窗口计数的参数。
type WindowOptions struct {
	// Per 窗口长度；≤0 取一分钟。
	Per time.Duration
	// MaxRequests 一个窗口内允许的请求数（含被拒的）；≤0 = 不按请求数限。
	MaxRequests int
	// MaxFailures 一个窗口内允许的失败数（令牌无效、对象不存在……由调用方记）；达到后窗口内一律拒绝。
	// ≤0 = 不按失败数限。
	MaxFailures int
	// MaxKeys 表容量上限（防随机来源撑爆内存）；≤0 取 10000。满了先清过期的，还满就整表清空重来。
	MaxKeys int
	// Now 时钟；nil 取 time.Now（测试注入）。
	Now func() time.Time
}

// Window 按键的固定窗口限速器：每个键一分钟（Per）一个窗口，分别计请求数与失败数。
type Window struct {
	mu      sync.Mutex
	entries map[string]*window
	o       WindowOptions
}

type window struct {
	start    time.Time
	requests int
	failures int
}

// NewWindow 构造。
func NewWindow(o WindowOptions) *Window {
	if o.Per <= 0 {
		o.Per = time.Minute
	}
	if o.MaxKeys <= 0 {
		o.MaxKeys = 10000
	}
	if o.Now == nil {
		o.Now = time.Now
	}
	return &Window{entries: make(map[string]*window, 64), o: o}
}

func (w *Window) window(key string) *window {
	now := w.o.Now()
	e, ok := w.entries[key]
	if ok && now.Sub(e.start) < w.o.Per {
		return e
	}
	if !ok && len(w.entries) >= w.o.MaxKeys {
		for k, v := range w.entries {
			if now.Sub(v.start) >= w.o.Per {
				delete(w.entries, k)
			}
		}
		if len(w.entries) >= w.o.MaxKeys {
			clear(w.entries)
		}
	}
	e = &window{start: now}
	w.entries[key] = e
	return e
}

// Allow 记一次请求并报告是否放行：请求数未超上限且失败数未达上限。键为空（来源取不到）一律放行。
func (w *Window) Allow(key string) bool {
	if key == "" {
		return true
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	e := w.window(key)
	e.requests++
	return (w.o.MaxRequests <= 0 || e.requests <= w.o.MaxRequests) && (w.o.MaxFailures <= 0 || e.failures < w.o.MaxFailures)
}

// Fail 记一次失败（调用方在校验失败后调用）。
func (w *Window) Fail(key string) {
	if key == "" {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	w.window(key).failures++
}

// Keys 表里当前的键数（含已过期但尚未清理的）；测试与诊断用。
func (w *Window) Keys() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.entries)
}
