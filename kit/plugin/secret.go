package plugin

import (
	"context"
	"strings"
	"sync"
	"time"
)

const (
	// redactMinLen 短于它的值不脱敏：一两个字符的「凭据」会把日志里所有相同的字符都换掉。
	redactMinLen = 4
	// redactMask 脱敏后的替代文本。
	redactMask = "******"
	// redactLinger 调用结束后凭据还要保留多久：插件的输出是异步读的，可能在响应之后才到。
	redactLinger = 3 * time.Second
)

type secretsKey struct{}

// WithSecrets 返回带有「本次调用里的敏感值」的 ctx（凭据、令牌等）。以它调用 Manager.Call 时，这些值在
// 插件的输出写进宿主日志之前、以及在插件返回的错误信息里，都会被替换成星号。
//
// 这只挡得住原样输出：插件把凭据编码、截断或拆开之后再输出的，替换不到。短于 4 个字符的值不处理。
func WithSecrets(ctx context.Context, secrets ...string) context.Context {
	kept := make([]string, 0, len(secrets))
	for _, s := range secrets {
		if len(s) >= redactMinLen {
			kept = append(kept, s)
		}
	}
	if len(kept) == 0 {
		return ctx
	}
	return context.WithValue(ctx, secretsKey{}, append(Secrets(ctx), kept...))
}

// Secrets 返回 ctx 里由 WithSecrets 带上的敏感值；没有则为 nil。
func Secrets(ctx context.Context) []string {
	s, _ := ctx.Value(secretsKey{}).([]string)
	return s
}

// redactor 一个插件进程当前需要脱敏的值：在途调用带进来的，以及刚结束的调用留下的（保留 redactLinger）。
type redactor struct {
	mu sync.Mutex
	// active 值 → 正在使用它的在途调用数；recent 值 → 最后一次使用结束后的过期时刻。
	active map[string]int
	recent map[string]time.Time
}

// hold 登记一次调用的敏感值，返回调用结束时要执行的释放函数。secrets 为空时什么都不做。
func (r *redactor) hold(secrets []string) func() {
	if len(secrets) == 0 {
		return func() {}
	}
	r.mu.Lock()
	if r.active == nil {
		r.active, r.recent = make(map[string]int), make(map[string]time.Time)
	}
	for _, s := range secrets {
		r.active[s]++
	}
	r.mu.Unlock()
	return func() {
		expire := time.Now().Add(redactLinger)
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, s := range secrets {
			if r.active[s]--; r.active[s] <= 0 {
				delete(r.active, s)
				r.recent[s] = expire
			}
		}
	}
}

// redact 把 text 里出现的敏感值换成星号。没有需要脱敏的值时原样返回（不加锁之外的开销）。
func (r *redactor) redact(text string) string {
	r.mu.Lock()
	if len(r.active) == 0 && len(r.recent) == 0 {
		r.mu.Unlock()
		return text
	}
	now := time.Now()
	values := make([]string, 0, len(r.active)+len(r.recent))
	for s := range r.active {
		values = append(values, s)
	}
	for s, expire := range r.recent {
		if now.After(expire) {
			delete(r.recent, s)
			continue
		}
		values = append(values, s)
	}
	r.mu.Unlock()
	for _, s := range values {
		if strings.Contains(text, s) {
			text = strings.ReplaceAll(text, s, redactMask)
		}
	}
	return text
}
