// Package data AI 网关域的仓储：只读数据面拥有的 agent_profile（机器令牌只给启用 Profile 登记过的账号签），
// 读写 core 自己的 system_machine_token（签发审计、多副本一致的限频与防重放）。
package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/aiplane"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"

	"github.com/google/wire"
)

// ProviderSet is AI 网关域 data providers。
var ProviderSet = wire.NewSet(
	NewProfileAccounts, wire.Bind(new(biz.ProfileAccounts), new(*ProfileAccounts)),
	NewTokenAudit, wire.Bind(new(biz.TokenAudit), new(*TokenAudit)),
)

// ProfileAccounts implements biz.ProfileAccounts.
type ProfileAccounts struct {
	data *basedata.Data
}

// NewProfileAccounts new a ProfileAccounts.
func NewProfileAccounts(data *basedata.Data) *ProfileAccounts { return &ProfileAccounts{data: data} }

// IsRegistered implements biz.ProfileAccounts：账号被某个启用、未删除的 Profile 登记为代理账号。
func (r *ProfileAccounts) IsRegistered(ctx context.Context, userID string) (bool, error) {
	var ok bool
	if err := r.data.Pool.QueryRow(ctx,
		"SELECT EXISTS (SELECT 1 FROM agent_profile WHERE agent_user_id = $1::uuid AND enabled AND delete_time IS NULL)", userID).Scan(&ok); err != nil {
		return false, fmt.Errorf("check agent profile account: %w", err)
	}
	return ok, nil
}
