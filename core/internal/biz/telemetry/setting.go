package biz

import (
	"context"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// SettingUsecase 模块设置（管理面）。
type SettingUsecase struct {
	repo    SettingRepo
	dir     Directory
	changes *ChangeLog
}

// NewSettingUsecase new a SettingUsecase.
func NewSettingUsecase(repo SettingRepo, dir Directory, changes *ChangeLog) *SettingUsecase {
	return &SettingUsecase{repo: repo, dir: dir, changes: changes}
}

// settingRange 一项设置的取值范围（与 proto 的 TelemetrySettings 注释一致）。
type settingRange struct {
	name     string
	value    int32
	min, max int32
}

// ValidateSettings 校验设置各项的取值范围：default_range_minutes 1-10080、query_timeout_seconds 1-30、
// user_concurrency 1-20、export_max_rows 1000-1000000、audit_retention_days 7-3650、tail_max_minutes 1-240。
// 整体替换：每一项都要给出，不接受零值（缺省值只在库里没有这一项时由读取方补）。
func ValidateSettings(s tc.Settings) error {
	for _, r := range []settingRange{
		{"default_range_minutes", s.DefaultRangeMinutes, 1, 10080},
		{"query_timeout_seconds", s.QueryTimeoutSeconds, 1, tc.MaxTimeoutMs / 1000},
		{"user_concurrency", s.UserConcurrency, 1, 20},
		{"export_max_rows", s.ExportMaxRows, 1000, 1000000},
		{"audit_retention_days", s.AuditRetentionDays, 7, 3650},
		{"tail_max_minutes", s.TailMaxMinutes, 1, 240},
	} {
		if r.value < r.min || r.value > r.max {
			return invalid("%s must be between %d and %d", r.name, r.min, r.max)
		}
	}
	return nil
}

func (uc *SettingUsecase) fill(ctx context.Context, st *Setting) (*Setting, error) {
	st.Settings = st.Settings.WithDefaults()
	names, err := userNames(ctx, uc.dir, []string{st.UpdateUser})
	if err != nil {
		return nil, err
	}
	st.UpdateUserName = names[st.UpdateUser]
	return st, nil
}

// Get 当前设置（已填缺省值，tc.Settings.WithDefaults），回填最近修改人显示名。
func (uc *SettingUsecase) Get(ctx context.Context) (*Setting, error) {
	st, err := uc.repo.Get(ctx)
	if err != nil {
		return nil, err
	}
	return uc.fill(ctx, st)
}

// Update 整体替换设置；各项范围见 ValidateSettings。version 不一致返回 ErrVersionConflict。
func (uc *SettingUsecase) Update(ctx context.Context, caller Caller, settings tc.Settings, version int32) (*Setting, error) {
	if err := ValidateSettings(settings); err != nil {
		return nil, err
	}
	cur, err := uc.repo.Get(ctx)
	if err != nil {
		return nil, err
	}
	st, err := uc.repo.Update(ctx, settings, version, caller.UserID)
	if err != nil {
		return nil, err
	}
	uc.changes.record(ctx, auditObjectSetting, tc.SettingID, "模块设置", auditUpdate,
		settingSnapshot(cur.Settings.WithDefaults()), settingSnapshot(st.Settings.WithDefaults()))
	return uc.fill(ctx, st)
}
