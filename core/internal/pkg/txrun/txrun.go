// Package txrun 是 kit/txrun 的别名包（历史路径保留：core 内上百处引用）。biz 层跨域事务编排的最小抽象：
// 事务句柄的窄视图（Exec / QueryRow）与 Manager（WithinTx），由 internal/data.TxManager 以 pgx 适配实现，
// 测试脚手架以内存桩满足同型。定义与说明见 kit/txrun。
package txrun

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// Tx / Row / Manager 见 kit/txrun。
type (
	Tx      = txrun.Tx
	Row     = txrun.Row
	Manager = txrun.Manager
)

// NewContext 见 kit/txrun.NewContext。
func NewContext(ctx context.Context, tx Tx) context.Context { return txrun.NewContext(ctx, tx) }

// FromContext 见 kit/txrun.FromContext。
func FromContext(ctx context.Context) Tx { return txrun.FromContext(ctx) }
