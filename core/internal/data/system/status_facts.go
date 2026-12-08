package data

import (
	"context"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
)

// StatusFacts system 域向系统状态页自报的布尔事实（组合根 internal/data/statusfacts 汇总）。
type StatusFacts struct {
	Facts []basedata.StatusFact
}

// NewStatusFacts 引导清单里属于 system 域的三项，各是一条只查本域表的 EXISTS：
//   - 没有「启用的超级管理员还在用迁移预置的初始口令」（与启动告警 PresetPasswordAdmins 同一谓词；password 列
//     只参与相等比较，不出库）；
//   - 账号不止一个（除了迁移预置的 admin 之外还建过账号；OFFSET 1 在第二行就停，不做计数）；
//   - 至少有一个部门。
func NewStatusFacts() StatusFacts {
	return StatusFacts{Facts: []basedata.StatusFact{
		{
			Key: biz.OnboardingAdminPasswordChanged,
			SQL: `SELECT NOT EXISTS (SELECT 1 FROM "system_user"
			      WHERE is_admin AND status = $1::smallint AND delete_time IS NULL AND password = $2::text)`,
			Args: []any{biz.StatusEnabled, biz.PresetAdminPasswordHash},
		},
		{
			Key: biz.OnboardingUsersCreated,
			SQL: `SELECT EXISTS (SELECT 1 FROM "system_user" WHERE delete_time IS NULL OFFSET 1)`,
		},
		{
			Key: biz.OnboardingDeptCreated,
			SQL: `SELECT EXISTS (SELECT 1 FROM system_dept WHERE delete_time IS NULL)`,
		},
	}}
}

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
