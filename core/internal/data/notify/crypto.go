// Package data 实现 notify 域仓储（PostgreSQL + pgx）；驱动 import 仅允许在本层，
// 连接池由顶层 internal/data 共享。
package data

import (
	"context"
	"errors"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/secretbox"
)

// SecretBox 渠道凭据加密器：kit/secretbox（AES-256-GCM，格式见该包）的 core 侧封装——
// **只提供 Seal**（只写不读由注入的 Sealer 类型约束），未配置主密钥时 Seal 返回业务哨兵
// ErrChannelSecretUnavailable（可选能力，不阻断启动）。
type SecretBox struct {
	box secretbox.Sealer
}

// NewSecretBox 由顶层 data 包构造的加密器（只写面）包装。
func NewSecretBox(box secretbox.Sealer) *SecretBox { return &SecretBox{box: box} }

// Enabled 报告是否已配置主密钥。
func (b *SecretBox) Enabled() bool { return b != nil && b.box.Enabled() }

// Seal 加密明文凭据。
func (b *SecretBox) Seal(plaintext string) ([]byte, error) {
	out, err := b.box.Seal(plaintext)
	if errors.Is(err, secretbox.ErrUnavailable) {
		return nil, biz.ErrChannelSecretUnavailable
	}
	return out, err
}

// operatorArg 审计列实参：请求上下文里的操作者 ID（uuid 列；未注入 → NULL）。
func operatorArg(ctx context.Context) any { return basedata.OperatorArg(ctx) }
