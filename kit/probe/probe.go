// Package probe 是 loop.Leader 与 dbx.TryAdvisoryLock 之间的极小契约：持锁连接的健康探针槽位。
// 单独成包是为了让依赖方向成立——dbx（仅 data 层、含 pgx）不应 import loop（biz 可用），
// 两者都只依赖这里。只有标准库。
package probe

import "context"

// LockProbe 是持锁连接的健康探针槽位：Leader 经 ctx（WithLock）把它交给 Locker 实现，
// 实现方在成功获取锁后填入 Check（对持锁连接做一次往返）。走 ctx 而非扩展 Locker 签名：
// 既有实现无需改动，未填 Check 的实现退化为不探活。
type LockProbe struct {
	// Check 探测持锁连接是否存活；返回错误即视为锁已随会话丢失。
	Check func(ctx context.Context) error
}

type lockProbeKey struct{}

// WithLock 返回携带探针槽位的 ctx。
func WithLock(ctx context.Context, p *LockProbe) context.Context {
	return context.WithValue(ctx, lockProbeKey{}, p)
}

// LockFromContext 取出探针槽位；未携带返回 nil。
func LockFromContext(ctx context.Context) *LockProbe {
	p, _ := ctx.Value(lockProbeKey{}).(*LockProbe)
	return p
}
