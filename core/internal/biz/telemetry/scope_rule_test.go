package biz

import (
	"context"
	"errors"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

const (
	ruleTestRole  = "0198a2b0-0000-7000-8000-00000000a001"
	ruleTestOther = "0198a2b0-0000-7000-8000-00000000a002"
	ruleTestDS    = "0198a2b0-0000-7000-8000-00000000d001"
)

// ruleTestDir 角色与用户显示名的桩：登记的角色才存在。
type ruleTestDir struct{ roles map[string]string }

func (d ruleTestDir) UserNames(context.Context, []string) (map[string]string, error) {
	return map[string]string{}, nil
}

func (d ruleTestDir) RoleNames(_ context.Context, ids []string) (map[string]string, error) {
	out := map[string]string{}
	for _, id := range ids {
		if name, ok := d.roles[id]; ok {
			out[id] = name
		}
	}
	return out, nil
}

// ruleTestDatasources 数据源仓储桩：只有 ruleTestDS 存在。
type ruleTestDatasources struct {
	DatasourceRepo
	ds *Datasource
}

func (r ruleTestDatasources) Get(_ context.Context, id string) (*Datasource, error) {
	if r.ds != nil && id == r.ds.ID {
		cp := *r.ds
		return &cp, nil
	}
	return nil, ErrDatasourceNotFound
}

func (r ruleTestDatasources) Names(_ context.Context, ids []string) (map[string]string, error) {
	out := map[string]string{}
	for _, id := range ids {
		if r.ds != nil && id == r.ds.ID {
			out[id] = r.ds.Name
		}
	}
	return out, nil
}

// memScopeRules 内存里的范围规则仓储。
type memScopeRules struct {
	ScopeRuleRepo
	rows map[string]*ScopeRule
}

func (m *memScopeRules) Get(_ context.Context, id string) (*ScopeRule, error) {
	r, ok := m.rows[id]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *r
	return &cp, nil
}

func (m *memScopeRules) Create(_ context.Context, rule *ScopeRule, _ string) error {
	if m.rows == nil {
		m.rows = map[string]*ScopeRule{}
	}
	cp := *rule
	cp.Version = 1
	m.rows[rule.ID] = &cp
	return nil
}

func (m *memScopeRules) Update(_ context.Context, rule *ScopeRule, _ string) error {
	cur, ok := m.rows[rule.ID]
	if !ok {
		return ErrNotFound
	}
	if cur.Version != rule.Version {
		return ErrVersionConflict
	}
	cp := *rule
	cp.Version++
	m.rows[rule.ID] = &cp
	return nil
}

func (m *memScopeRules) Delete(_ context.Context, id, _ string) error {
	if _, ok := m.rows[id]; !ok {
		return ErrNotFound
	}
	delete(m.rows, id)
	return nil
}

func ruleTestDatasource() *Datasource {
	return scopeTestDS(func(ds *Datasource) {
		ds.ID, ds.Name = ruleTestDS, "prod-es"
		ds.Spec.Mapping = tc.Mapping{Service: "svc", Namespace: "k8s.ns"} // 没映射 cluster / pod / host
	})
}

// 条件在目标数据源上要能强制：字段须已映射；被 k8s_cluster 省去的 cluster 例外；不限定数据源时不查映射；
// 契约层的形态校验（未知字段、重复字段、空取值）原样换成 400。
func TestCheckScopeConds(t *testing.T) {
	t.Parallel()
	ds := ruleTestDatasource()
	cases := []struct {
		name  string
		conds []tc.Cond
		ds    *Datasource
		want  error
	}{
		{"mapped field", []tc.Cond{cond(tc.StdNamespace, "a")}, ds, nil},
		{"empty conditions", nil, ds, nil},
		{"unmapped field", []tc.Cond{cond(tc.StdPod, "p")}, ds, ErrInvalidArgument},
		{"unmapped field but no datasource", []tc.Cond{cond(tc.StdPod, "p")}, nil, nil},
		{"cluster unmapped", []tc.Cond{cond(tc.StdCluster, "c")}, ds, ErrInvalidArgument},
		{
			"cluster folded by k8s_cluster",
			[]tc.Cond{cond(tc.StdCluster, "c")},
			scopeTestDS(func(d *Datasource) { *d = *ds; d.Spec.K8sCluster = "c" }), nil,
		},
		{"unknown field", []tc.Cond{cond("level", "x")}, nil, ErrInvalidArgument},
		{"duplicate field", []tc.Cond{cond(tc.StdNamespace, "a"), cond(tc.StdNamespace, "b")}, nil, ErrInvalidArgument},
		{"empty values", []tc.Cond{cond(tc.StdNamespace)}, nil, ErrInvalidArgument},
	}
	for _, c := range cases {
		if err := checkScopeConds(c.conds, c.ds); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
	}
}

func newScopeRuleUsecase(roles *fakeRoles) (*ScopeRuleUsecase, *memScopeRules) {
	repo := &memScopeRules{}
	dir := ruleTestDir{roles: map[string]string{ruleTestRole: "ops", ruleTestOther: "dev"}}
	return NewScopeRuleUsecase(repo, ruleTestDatasources{ds: ruleTestDatasource()}, dir, roles, nil), repo
}

// 不得给自己持有的角色定范围：目标角色是调用者自己的角色时新建 / 编辑都拒绝（编辑时规则原来的角色也算）；
// 系统管理员不受此限；别的角色照常；删除不受此限。
func TestScopeRuleSelfGrantGuard(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	caller := Caller{UserID: gwUser}

	// 非管理员、持有 ruleTestRole。
	uc, repo := newScopeRuleUsecase(&fakeRoles{ids: []string{ruleTestRole}})
	if _, err := uc.Create(ctx, caller, &ScopeRule{RoleID: ruleTestRole, Enabled: true}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("own role: err = %v, want ErrForbidden", err)
	}
	created, err := uc.Create(ctx, caller, &ScopeRule{RoleID: ruleTestOther, DatasourceID: ruleTestDS, Conditions: []tc.Cond{cond(tc.StdNamespace, "a")}, Enabled: true})
	if err != nil {
		t.Fatalf("other role: %v", err)
	}
	if created.RoleName != "dev" || created.DatasourceName != "prod-es" || created.Version != 1 {
		t.Fatalf("names not filled: %+v", created)
	}
	// 把别人角色的规则改到自己的角色上：拒绝。
	if _, err := uc.Update(ctx, caller, &ScopeRule{ID: created.ID, RoleID: ruleTestRole, Version: 1, Enabled: true}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("move rule onto own role: err = %v, want ErrForbidden", err)
	}
	// 自己角色上已有的规则（管理员建的）改到别的角色、或改宽：同样拒绝。
	repo.rows["mine"] = &ScopeRule{ID: "mine", RoleID: ruleTestRole, Conditions: []tc.Cond{cond(tc.StdNamespace, "a")}, Enabled: true, Version: 1}
	if _, err := uc.Update(ctx, caller, &ScopeRule{ID: "mine", RoleID: ruleTestOther, Version: 1, Enabled: true}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("change rule of own role: err = %v, want ErrForbidden", err)
	}
	// 删除只会收窄范围：放行。
	if err := uc.Delete(ctx, caller, "mine"); err != nil {
		t.Fatalf("delete rule of own role: %v", err)
	}
	// 别人的规则正常编辑：版本号递增。
	updated, err := uc.Update(ctx, caller, &ScopeRule{ID: created.ID, RoleID: ruleTestOther, Version: 1, Enabled: false})
	if err != nil || updated.Version != 2 || updated.Enabled {
		t.Fatalf("update other role: %+v %v", updated, err)
	}

	// 系统管理员：自己的角色也可以。
	admin, _ := newScopeRuleUsecase(&fakeRoles{admin: true, ids: []string{ruleTestRole}})
	if _, err := admin.Create(ctx, caller, &ScopeRule{RoleID: ruleTestRole, Enabled: true}); err != nil {
		t.Fatalf("admin on own role: %v", err)
	}

	// 角色来源出错：拒绝（fail closed），不新建。
	failing, failRepo := newScopeRuleUsecase(&fakeRoles{err: errors.New("db down")})
	if _, err := failing.Create(ctx, caller, &ScopeRule{RoleID: ruleTestOther, Enabled: true}); err == nil || len(failRepo.rows) != 0 {
		t.Fatalf("role lookup failure must block: err = %v rows = %d", err, len(failRepo.rows))
	}
}

// 规则内容的校验走在自持角色检查之前：角色不存在、数据源不存在、条件在数据源上不能强制都是 400。
func TestScopeRuleValidation(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	uc, _ := newScopeRuleUsecase(&fakeRoles{})
	bad := []*ScopeRule{
		{RoleID: "not-a-uuid"},
		{RoleID: "0198a2b0-0000-7000-8000-00000000a999"},
		{RoleID: ruleTestOther, DatasourceID: "0198a2b0-0000-7000-8000-00000000d999"},
		{RoleID: ruleTestOther, DatasourceID: ruleTestDS, Conditions: []tc.Cond{cond(tc.StdPod, "p")}},
		{RoleID: ruleTestOther, Description: "x\ny"},
	}
	for i, r := range bad {
		if _, err := uc.Create(ctx, Caller{UserID: gwUser}, r); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("case %d: err = %v, want ErrInvalidArgument", i, err)
		}
	}
}
