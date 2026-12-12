package biz

import (
	"context"
	"errors"

	"github.com/lanyulei/reborn/backend/kit/idgen"
	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// ScopeRuleUsecase 数据范围规则管理（管理面）。
type ScopeRuleUsecase struct {
	repo        ScopeRuleRepo
	datasources DatasourceRepo
	dir         Directory
}

// NewScopeRuleUsecase new a ScopeRuleUsecase.
func NewScopeRuleUsecase(repo ScopeRuleRepo, datasources DatasourceRepo, dir Directory) *ScopeRuleUsecase {
	return &ScopeRuleUsecase{repo: repo, datasources: datasources, dir: dir}
}

// List 列出范围规则，回填角色名、数据源名与最近更新人显示名。
func (uc *ScopeRuleUsecase) List(ctx context.Context, filter ScopeRuleFilter) ([]*ScopeRule, error) {
	items, err := uc.repo.List(ctx, filter)
	if err != nil {
		return nil, err
	}
	return items, uc.fillNames(ctx, items)
}

func (uc *ScopeRuleUsecase) fillNames(ctx context.Context, items []*ScopeRule) error {
	var roleIDs, dsIDs, userIDs []string
	for _, r := range items {
		roleIDs, dsIDs, userIDs = append(roleIDs, r.RoleID), append(dsIDs, r.DatasourceID), append(userIDs, r.UpdateUser)
	}
	roles := map[string]string{}
	var err error
	if roleIDs = distinctNonEmpty(roleIDs); len(roleIDs) > 0 {
		if roles, err = uc.dir.RoleNames(ctx, roleIDs); err != nil {
			return err
		}
	}
	sources := map[string]string{}
	if dsIDs = distinctNonEmpty(dsIDs); len(dsIDs) > 0 {
		if sources, err = uc.datasources.Names(ctx, dsIDs); err != nil {
			return err
		}
	}
	users, err := userNames(ctx, uc.dir, userIDs)
	if err != nil {
		return err
	}
	for _, r := range items {
		r.RoleName, r.DatasourceName, r.UpdateUserName = roles[r.RoleID], sources[r.DatasourceID], users[r.UpdateUser]
	}
	return nil
}

// contractInvalid 把契约包的校验错误换成本域的 400（说明原样带上）。
func contractInvalid(err error) error {
	var te *tc.Error
	if errors.As(err, &te) {
		return invalid("%s", te.Message)
	}
	return err
}

// checkScopeConds 条件在目标数据源上能否强制：用到的标准字段须已映射（被 k8s_cluster 省去的 cluster 除外）。
// 不能强制的条件在范围计算时会让整条规则被丢弃——保存时就拒绝，免得配了一条永远不生效的规则。ds 为 nil
// （作用于全部数据源）不查。
func checkScopeConds(conds []tc.Cond, ds *Datasource) error {
	if err := tc.ValidateConds(conds); err != nil {
		return contractInvalid(err)
	}
	if ds == nil {
		return nil
	}
	m := effectiveMapping(ds)
	for _, c := range conds {
		if c.Field == tc.StdCluster && ds.Spec.K8sCluster != "" {
			continue
		}
		if m.Field(c.Field) == "" {
			return invalid("field %q is not mapped in datasource %q, so this condition cannot be enforced there", c.Field, ds.Name)
		}
	}
	return nil
}

// validate 校验并规整一条规则：角色存在、数据源存在（非空时）、条件合法。
func (uc *ScopeRuleUsecase) validate(ctx context.Context, rule *ScopeRule) error {
	if err := checkText("description", &rule.Description, 0, maxDescriptionRunes); err != nil {
		return err
	}
	if !idgen.IsUUIDFold(rule.RoleID) {
		return invalid("role_id must be a uuid")
	}
	roles, err := uc.dir.RoleNames(ctx, []string{rule.RoleID})
	if err != nil {
		return err
	}
	if _, ok := roles[rule.RoleID]; !ok {
		return invalid("the role does not exist")
	}
	var ds *Datasource
	if rule.DatasourceID != "" {
		if ds, err = referencedDatasource(ctx, uc.datasources, rule.DatasourceID); err != nil {
			return err
		}
	}
	if rule.Conditions == nil {
		rule.Conditions = []tc.Cond{}
	}
	return checkScopeConds(rule.Conditions, ds)
}

func (uc *ScopeRuleUsecase) reload(ctx context.Context, id string) (*ScopeRule, error) {
	rule, err := uc.repo.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	return rule, uc.fillNames(ctx, []*ScopeRule{rule})
}

// Create 新建范围规则。校验：角色存在（Directory.RoleNames）、数据源存在（非空时）、条件合法（tc.ValidateConds：
// 字段属于 tc.ScopeFields、同字段不重复、取值非空且不超上限）且在目标数据源上已映射。条件为空数组表示该角色在
// 该数据源上不受限。
func (uc *ScopeRuleUsecase) Create(ctx context.Context, caller Caller, rule *ScopeRule) (*ScopeRule, error) {
	if err := uc.validate(ctx, rule); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	rule.ID = id
	if err := uc.repo.Create(ctx, rule, caller.UserID); err != nil {
		return nil, err
	}
	return uc.reload(ctx, id)
}

// Update 整体替换范围规则（rule.ID 必填）。rule.Version 大于 0 时做乐观锁校验，不一致返回 ErrVersionConflict；
// 版本号恒校验（乐观锁），调用方须带上读到的版本号。不存在返回 ErrNotFound。
func (uc *ScopeRuleUsecase) Update(ctx context.Context, caller Caller, rule *ScopeRule) (*ScopeRule, error) {
	if err := uc.validate(ctx, rule); err != nil {
		return nil, err
	}
	if err := uc.repo.Update(ctx, rule, caller.UserID); err != nil {
		return nil, err
	}
	return uc.reload(ctx, rule.ID)
}

// Delete 删除范围规则；不存在返回 ErrNotFound。
func (uc *ScopeRuleUsecase) Delete(ctx context.Context, caller Caller, id string) error {
	return uc.repo.Delete(ctx, id, caller.UserID)
}
