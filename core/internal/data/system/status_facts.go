package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
)

// HasPresetPassword implements biz.PresetPasswordReader：该账号的口令是否仍是迁移预置的初始口令。
// 按主键一行、password 列只参与相等比较；账号不存在（含已软删）为 false。
func (r *userRepo) HasPresetPassword(ctx context.Context, userID string) (bool, error) {
	var preset bool
	err := r.data.Pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM "system_user" WHERE id = $1::uuid AND delete_time IS NULL AND password = $2::text)`,
		userID, biz.PresetAdminPasswordHash).Scan(&preset)
	if err != nil {
		return false, fmt.Errorf("check preset password: %w", err)
	}
	return preset, nil
}
