package workq

import (
	"context"
	"sync"
)

// Rotation 轮转游标：「每轮看一批、下一轮接着往后看、看到头再从头来」。
//
// 给那些「按固定条件扫一遍全部对象、每个都要看一眼」的巡检用（已建单的改进项是否结束、已批准的申请人身份
// 是否变化……）。此前这类巡检每轮都只取最早的 N 条：这 N 条迟迟不满足条件时，排在后面的永远轮不到。
// 取满一批说明后面可能还有，下一轮从最后一条之后接着读；不足一批说明到头了，下一轮从头开始。
// 游标只在进程内（重启从头来），多实例各自轮转、互不影响（巡检本身须幂等）。
type Rotation[T any] struct {
	mu    sync.Mutex
	after string
	key   func(item T) string
}

// NewRotation 构造；key 给出条目的游标键（按它升序读取，通常是主键）。nil 接收者也可用（永远从头读、
// 不轮转），便于只构造部分字段的测试装配。
func NewRotation[T any](key func(item T) string) *Rotation[T] {
	return &Rotation[T]{key: key}
}

// Read 从当前位置读一批（read 按键升序返回 after 之后的至多 limit 条；after 为空从头），并推进位置。
// 读取失败位置不动。
func (r *Rotation[T]) Read(ctx context.Context, limit int, read func(ctx context.Context, after string, limit int) ([]T, error)) ([]T, error) {
	if r == nil {
		return read(ctx, "", limit)
	}
	r.mu.Lock()
	after := r.after
	r.mu.Unlock()
	items, err := read(ctx, after, limit)
	if err != nil {
		return nil, err
	}
	next := ""
	if limit > 0 && len(items) >= limit && r.key != nil {
		next = r.key(items[len(items)-1])
	}
	r.mu.Lock()
	r.after = next
	r.mu.Unlock()
	return items, nil
}

// Position 当前位置（空 = 下一轮从头读）；测试与诊断用。
func (r *Rotation[T]) Position() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.after
}
