package biz

import (
	"context"
	"slices"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// MaskUsecase 脱敏规则管理（管理面）。规则由数据面读库后应用（至多 30 秒生效），core 不做脱敏。
type MaskUsecase struct {
	repo        MaskRuleRepo
	dir         Directory
	datasources DatasourceRepo
	changes     *ChangeLog
}

// NewMaskUsecase new a MaskUsecase.
func NewMaskUsecase(repo MaskRuleRepo, dir Directory, datasources DatasourceRepo, changes *ChangeLog) *MaskUsecase {
	return &MaskUsecase{repo: repo, dir: dir, datasources: datasources, changes: changes}
}

const (
	maxMaskNameRunes = 64
	// MaxMaskSampleBytes 「测试规则」样例文本的上限。
	MaxMaskSampleBytes = 8192
)

// List 列出全部脱敏规则（按应用顺序），回填最近更新人显示名。
func (uc *MaskUsecase) List(ctx context.Context) ([]*MaskRule, error) {
	items, err := uc.repo.List(ctx)
	if err != nil {
		return nil, err
	}
	return items, uc.fillNames(ctx, items)
}

func (uc *MaskUsecase) fillNames(ctx context.Context, items []*MaskRule) error {
	ids := make([]string, 0, len(items))
	for _, r := range items {
		ids = append(ids, r.UpdateUser)
	}
	names, err := userNames(ctx, uc.dir, ids)
	if err != nil {
		return err
	}
	for _, r := range items {
		r.UpdateUserName = names[r.UpdateUser]
	}
	return nil
}

// normalizeMaskRule 校验并规整一条脱敏规则（纯函数）：名称、正则能编译且不匹配空串（tc.CompileMaskRule，与数据面
// 加载时用的是同一份）、作用数据源是不重复的 UUID 且不超上限、作用字段不重复。
func normalizeMaskRule(rule *tc.MaskRule) error {
	if err := checkText("name", &rule.Name, 1, maxMaskNameRunes); err != nil {
		return err
	}
	if _, err := tc.CompileMaskRule(*rule); err != nil {
		return contractInvalid(err)
	}
	if len(rule.DatasourceIDs) > tc.MaxMaskDatasources {
		return invalid("at most %d datasources are supported", tc.MaxMaskDatasources)
	}
	for _, id := range rule.DatasourceIDs {
		if !idgen.IsUUIDFold(id) {
			return invalid("datasource_ids must be uuids")
		}
	}
	if hasDuplicates(rule.DatasourceIDs) || hasDuplicates(rule.Fields) {
		return invalid("datasource_ids and fields must not contain duplicates")
	}
	if rule.Mode != tc.MaskModeKeep {
		rule.KeepHead, rule.KeepTail = 0, 0
	}
	if rule.DatasourceIDs == nil {
		rule.DatasourceIDs = []string{}
	}
	if rule.Fields == nil {
		rule.Fields = []string{}
	}
	return nil
}

func hasDuplicates(items []string) bool {
	sorted := slices.Clone(items)
	slices.Sort(sorted)
	return len(slices.Compact(sorted)) != len(items)
}

func (uc *MaskUsecase) reload(ctx context.Context, id string) (*MaskRule, error) {
	rule, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return rule, uc.fillNames(ctx, []*MaskRule{rule})
}

// checkDatasources 作用的数据源都要存在（未删除）：规则里留着一个不存在的 ID 永远不会命中任何数据，配了等于没配。
// 不存在按参数不合法处理（400）。
func (uc *MaskUsecase) checkDatasources(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	names, err := uc.datasources.Names(ctx, ids)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, ok := names[id]; !ok {
			return invalid("datasource %s does not exist", id)
		}
	}
	return nil
}

// Create 新建脱敏规则。校验见 normalizeMaskRule，作用的数据源须存在；规则总数不超过 tc.MaxMaskRules。名称重复返回
// ErrNameExists。新建的规则恒为非内置。
func (uc *MaskUsecase) Create(ctx context.Context, caller Caller, rule *MaskRule) (*MaskRule, error) {
	if err := normalizeMaskRule(&rule.MaskRule); err != nil {
		return nil, err
	}
	if err := uc.checkDatasources(ctx, rule.DatasourceIDs); err != nil {
		return nil, err
	}
	n, err := uc.repo.Count(ctx)
	if err != nil {
		return nil, err
	}
	if n >= tc.MaxMaskRules {
		return nil, invalid("at most %d mask rules are supported", tc.MaxMaskRules)
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	rule.ID, rule.Builtin = id, false
	if err := uc.repo.Create(ctx, rule, caller.UserID); err != nil {
		return nil, err
	}
	uc.changes.record(ctx, auditObjectMaskRule, id, rule.Name, auditCreate, nil, maskRuleSnapshot(rule))
	return uc.reload(ctx, id)
}

// Update 整体替换脱敏规则（rule.ID 必填）。内置规则只有启用状态可改：其余内容以库里的为准，传什么都不生效。
// 自定义规则作用的数据源须存在。rule.Version 恒做乐观锁校验，不一致返回 ErrVersionConflict；调用方须带上读到的版本号。
func (uc *MaskUsecase) Update(ctx context.Context, caller Caller, rule *MaskRule) (*MaskRule, error) {
	cur, err := uc.repo.Get(ctx, rule.ID)
	if err != nil {
		return nil, err
	}
	if cur.Builtin {
		enabled := rule.Enabled
		rule.MaskRule = cur.MaskRule
		rule.Enabled = enabled
	} else {
		if err := normalizeMaskRule(&rule.MaskRule); err != nil {
			return nil, err
		}
		if err := uc.checkDatasources(ctx, rule.DatasourceIDs); err != nil {
			return nil, err
		}
	}
	rule.Builtin = cur.Builtin
	if err := uc.repo.Update(ctx, rule, caller.UserID); err != nil {
		return nil, err
	}
	uc.changes.record(ctx, auditObjectMaskRule, rule.ID, rule.Name, auditUpdate, maskRuleSnapshot(cur), maskRuleSnapshot(rule))
	return uc.reload(ctx, rule.ID)
}

// Delete 删除脱敏规则；内置规则不可删除（ErrInvalidArgument，可以停用）。不存在返回 ErrNotFound。
func (uc *MaskUsecase) Delete(ctx context.Context, _ Caller, id string) error {
	cur, err := uc.repo.Get(ctx, id)
	if err != nil {
		return err
	}
	if cur.Builtin {
		return invalid("builtin mask rules cannot be deleted; disable the rule instead")
	}
	if err := uc.repo.Delete(ctx, id); err != nil {
		return err
	}
	uc.changes.record(ctx, auditObjectMaskRule, id, cur.Name, auditDelete, maskRuleSnapshot(cur), nil)
	return nil
}

// Test 用一条（未保存的）规则对样例文本试脱敏，返回脱敏后的文本与命中的片段数；纯计算，不读库，
// 用的是数据面的同一份实现（tc.CompileMaskRule）。规则不合法或样例过长返回 ErrInvalidArgument。
func (uc *MaskUsecase) Test(_ context.Context, rule tc.MaskRule, sample string) (masked string, matches int, err error) {
	return TestMaskRule(rule, sample)
}

// TestMaskRule 见 MaskUsecase.Test。
func TestMaskRule(rule tc.MaskRule, sample string) (masked string, matches int, err error) {
	if len(sample) > MaxMaskSampleBytes {
		return "", 0, invalid("sample must be at most %d bytes", MaxMaskSampleBytes)
	}
	compiled, err := tc.CompileMaskRule(rule)
	if err != nil {
		return "", 0, contractInvalid(err)
	}
	return compiled.Apply(sample), compiled.Count(sample), nil
}
