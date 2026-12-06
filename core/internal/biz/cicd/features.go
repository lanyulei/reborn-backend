package biz

import (
	"context"

	cc "github.com/lanyulei/reborn/backend/kit/cicdcontract"
)

// FeatureUsecase 功能开关（§8.6）：kubernetes 执行器、策略、调试终端、表单清单、发布单、AI、探针按阶段用开关隐藏。
// 开关存在 cicd_setting 的现有设置行里（Settings.Features）；未设置 = 开启。各用例入口自行判 FeatureEnabled。
// FeatureDebugTerminal 目前只存储、没有消费方（调试终端尚未实现，前端也没有入口）：保留键位，等功能落地时在其入口判断。
type FeatureUsecase struct {
	settings SettingRepo
}

// NewFeatureUsecase new a FeatureUsecase.
func NewFeatureUsecase(settings SettingRepo) *FeatureUsecase {
	return &FeatureUsecase{settings: settings}
}

// EffectiveFeatures 全部开关键的生效状态（未设置 = 开启）。
func EffectiveFeatures(s *Settings) map[string]bool {
	out := make(map[string]bool, len(cc.Features))
	for _, k := range cc.Features {
		out[k] = s.FeatureEnabled(k)
	}
	return out
}

// Get 全部开关的生效状态。
func (uc *FeatureUsecase) Get(ctx context.Context) (map[string]bool, error) {
	s, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	return EffectiveFeatures(s), nil
}

// Set 设置开关：只改给出的键；未知键拒绝。返回全部开关的生效状态。
func (uc *FeatureUsecase) Set(ctx context.Context, userID string, changes map[string]bool) (map[string]bool, error) {
	for k := range changes {
		if !containsStr(cc.Features, k) {
			return nil, detail(ErrInputsInvalid, "unknown feature %q", k)
		}
	}
	s, err := uc.settings.Get(ctx)
	if err != nil {
		return nil, err
	}
	if s.Features == nil {
		s.Features = map[string]bool{}
	}
	for k, v := range changes {
		s.Features[k] = v
	}
	if err := uc.settings.Put(ctx, s, userID); err != nil {
		return nil, err
	}
	return EffectiveFeatures(s), nil
}

// Enabled 某开关是否开启（读设置；读不到按开启，不让设置表故障挡住正常功能）。
func (uc *FeatureUsecase) Enabled(ctx context.Context, key string) bool {
	s, err := uc.settings.Get(ctx)
	if err != nil {
		return true
	}
	return s.FeatureEnabled(key)
}

// requireFeature 功能关闭时返回 ErrFeatureDisabled（各用例入口用）。
func requireFeature(ctx context.Context, settings SettingRepo, key string) error {
	s, err := settings.Get(ctx)
	if err != nil {
		return err
	}
	if !s.FeatureEnabled(key) {
		return detail(ErrFeatureDisabled, "feature %q is disabled by the platform", key)
	}
	return nil
}
