package data

import (
	"context"
	"errors"
	"fmt"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/telemetry"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	"github.com/lanyulei/reborn/backend/kit/dbx"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"

	"github.com/jackc/pgx/v5"
)

// settingRepo implements biz.SettingRepo（表 telemetry_setting）。
type settingRepo struct {
	data *basedata.Data
}

// NewSettingRepo new a settingRepo.
func NewSettingRepo(data *basedata.Data) *settingRepo { return &settingRepo{data: data} }

const settingColumns = `spec, version, update_time, COALESCE(update_user::text, '')`

func scanSetting(scan func(dest ...any) error) (*biz.Setting, error) {
	var st biz.Setting
	var spec dbx.JSON[tc.Settings]
	if err := scan(&spec, &st.Version, &st.UpdateTime, &st.UpdateUser); err != nil {
		return nil, err
	}
	st.Settings = spec.V
	return &st, nil
}

// Get implements biz.SettingRepo：单行，主键 tc.SettingID（迁移已预置）。行不存在返回缺省值与 version=0；
// 库里缺的键是零值，由用例经 tc.Settings.WithDefaults 补上。
func (r *settingRepo) Get(ctx context.Context) (*biz.Setting, error) {
	st, err := scanSetting(r.data.Pool.QueryRow(ctx, "SELECT "+settingColumns+" FROM telemetry_setting WHERE id = $1", tc.SettingID).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return &biz.Setting{Settings: tc.DefaultSettings()}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get telemetry setting: %w", err)
	}
	return st, nil
}

// Update implements biz.SettingRepo。version 对不上（含行不存在：迁移预置的那一行被删了）返回 ErrVersionConflict。
func (r *settingRepo) Update(ctx context.Context, settings tc.Settings, version int32, userID string) (*biz.Setting, error) {
	st, err := scanSetting(r.data.Pool.QueryRow(ctx,
		`UPDATE telemetry_setting SET spec = $3, version = version + 1, update_time = now(), update_user = $4
		 WHERE id = $1 AND version = $2 RETURNING `+settingColumns,
		tc.SettingID, version, dbx.JSON[tc.Settings]{V: settings}, dbx.NilIfEmpty(userID)).Scan)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, biz.ErrVersionConflict
	}
	if err != nil {
		return nil, fmt.Errorf("update telemetry setting: %w", err)
	}
	return st, nil
}
