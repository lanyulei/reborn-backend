// Package biz 是 assistant 域（会话运行时）在 core 侧的边界：assistant_* 表的业务由 AI 数据面（backend/ai）读写，
// core 里只有这里声明的少量访问——会话的归属与回收、轮次与工具调用的度量聚合。别的域（如 agent）要用这些数据，
// 一律经组合根绑定到本包的接口，不直接查 assistant_* 表。
//
// 本包不认识上层概念：谁发起的会话 / 轮次只是一个不带语义的来源标识（OriginID），由发起方自己解释。
package biz

import (
	"context"

	"github.com/lanyulei/reborn/backend/kit/txrun"
)

// ConversationRepo 会话的 core 侧访问（data 层实现）。
type ConversationRepo interface {
	// Owner 会话的归属用户；会话不存在返回空串。已软删的会话仍返回归属（按保留期物理清理之前，消息仍可按归属读取）。
	Owner(ctx context.Context, conversationID string) (string, error)
	// DiscardTx 在调用方的事务里软删这些会话及其派生的子会话（已删的跳过）；消息与工具调用由数据面按保留期物理清理。
	DiscardTx(ctx context.Context, tx txrun.Tx, conversationIDs []string) error
}
