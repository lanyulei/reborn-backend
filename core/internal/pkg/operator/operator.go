// Package operator 是 kit/operator 的转发层：实现已上提到 kit（各数据面也要写审计列），
// 这里只保留同名入口让既有调用方不用一次改完。
//
// Deprecated: 新代码直接 import github.com/lanyulei/reborn/backend/kit/operator。
package operator

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/operator"
)

// WithID 注入操作者 ID（空串等价于未注入）。
//
// Deprecated: 用 kit/operator.WithID。
func WithID(ctx context.Context, userID string) context.Context { return operator.WithID(ctx, userID) }

// FromContext 取操作者 ID；未注入返回空串。
//
// Deprecated: 用 kit/operator.FromContext。
func FromContext(ctx context.Context) string { return operator.FromContext(ctx) }
