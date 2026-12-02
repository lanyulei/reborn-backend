package biz

import (
	"context"
	"errors"
	"testing"
)

type scopeFakes struct {
	admin  bool
	roles  []string
	scopes map[string]*RoleScope
	// dir 角色目录：ID → 标识。
	dir map[string]string
}

func (f *scopeFakes) EnabledRoleIDs(context.Context, string) (bool, []string, error) {
	return f.admin, f.roles, nil
}
func (f *scopeFakes) Allowed(context.Context, string, string) (bool, error) { return true, nil }

func (f *scopeFakes) ListByRoles(_ context.Context, roleIDs []string) ([]*RoleScope, error) {
	var out []*RoleScope
	for _, id := range roleIDs {
		if rs, ok := f.scopes[id]; ok {
			out = append(out, rs)
		}
	}
	return out, nil
}
func (f *scopeFakes) ListAll(context.Context) ([]*RoleScope, error) { return nil, nil }
func (f *scopeFakes) Upsert(context.Context, *RoleScope) error      { return nil }
func (f *scopeFakes) Delete(_ context.Context, roleID string) error {
	delete(f.scopes, roleID)
	return nil
}

func (f *scopeFakes) ListRoleRefs(context.Context) (ids, names, codes []string, err error) {
	for id, code := range f.dir {
		ids, names, codes = append(ids, id), append(names, code), append(codes, code)
	}
	return ids, names, codes, nil
}

// 范围解析 fail-closed：没有范围行的角色不贡献任何可见范围；只有显式配置为「类型为空」的范围行才是不限；
// 超管恒不限；k8s_self_ 专属角色即便配了范围行也不参与。
func TestScopeUsecase_ResolveFailClosed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := &scopeFakes{roles: []string{"r1", "r2"}, scopes: map[string]*RoleScope{}, dir: map[string]string{"r1": "ops", "r2": "dev", "self": "k8s_self_abc"}}
	uc := NewScopeUsecase(f, f, f, nil)

	// 两个启用角色都没有范围行：什么都看不到（旧行为是不限）。
	scope, err := uc.Resolve(ctx, "u")
	if err != nil {
		t.Fatal(err)
	}
	if scope.Unrestricted || scope.EnvUnrestricted || len(scope.Models) != 0 || scope.Allows("host", "prod") {
		t.Fatalf("unconfigured roles must see nothing, got %+v", scope)
	}

	// 只有 r1 配置了范围：r2 没有行，不再把整体放开。
	f.scopes["r1"] = &RoleScope{RoleID: "r1", ModelCodes: []string{"host"}, Envs: []string{"prod"}}
	scope, _ = uc.Resolve(ctx, "u")
	if scope.Unrestricted || scope.EnvUnrestricted || !scope.Allows("host", "prod") || scope.Allows("host", "dev") || scope.Allows("db", "prod") {
		t.Fatalf("one configured role must yield exactly its scope, got %+v", scope)
	}

	// r2 的范围行环境为空 → 它的类型（db）环境不限。各角色逐条判定：r1 的 host 仍只在 prod 可见，
	// 不会因为 r2 环境不限就连带放开（此前按维度各取并集，host × dev 这个谁都没授过的组合也可见）。
	f.scopes["r2"] = &RoleScope{RoleID: "r2", ModelCodes: []string{"db"}}
	scope, _ = uc.Resolve(ctx, "u")
	if scope.Unrestricted || !scope.EnvUnrestricted || !scope.Allows("db", "dev") || !scope.Allows("host", "prod") || scope.Allows("vm", "prod") {
		t.Fatalf("each configured role must contribute its own scope, got %+v", scope)
	}
	if scope.Allows("host", "dev") {
		t.Fatalf("a combination no role grants must stay invisible, got %+v", scope)
	}

	// 显式的「类型为空」范围行才是不限。
	f.scopes["r2"] = &RoleScope{RoleID: "r2", ModelCodes: []string{}}
	if scope, _ = uc.Resolve(ctx, "u"); !scope.Unrestricted {
		t.Fatalf("an explicit empty model list must mean unrestricted, got %+v", scope)
	}

	// k8s_self_ 专属角色上的范围行被忽略——即便它配成了不限。
	f.roles = []string{"r1", "self"}
	f.scopes["self"] = &RoleScope{RoleID: "self", ModelCodes: []string{}}
	scope, _ = uc.Resolve(ctx, "u")
	if scope.Unrestricted || !scope.Allows("host", "prod") || scope.Allows("db", "prod") {
		t.Fatalf("k8s_self_ roles must not take part in CMDB scope, got %+v", scope)
	}
	// 只有专属角色：什么都看不到。
	f.roles = []string{"self"}
	if scope, _ = uc.Resolve(ctx, "u"); scope.Unrestricted || scope.Allows("host", "prod") {
		t.Fatalf("a user with only a k8s_self_ role must see nothing, got %+v", scope)
	}

	// 超管恒不限；无启用角色为空。
	f.admin = true
	if scope, _ = uc.Resolve(ctx, "u"); !scope.Unrestricted {
		t.Fatal("admin must be unrestricted")
	}
	f.admin, f.roles = false, nil
	if scope, _ = uc.Resolve(ctx, "u"); scope.Unrestricted || scope.Allows("host", "prod") {
		t.Fatalf("no enabled roles must see nothing, got %+v", scope)
	}
}

// 逐角色判定的范围：ModelsIn 给出某个环境下可见的类型；GrantFilter 只在并集粗筛不够精确时才给出逐条授权。
func TestScope_Grants(t *testing.T) {
	t.Parallel()
	set := func(items ...string) map[string]struct{} {
		out := map[string]struct{}{}
		for _, it := range items {
			out[it] = struct{}{}
		}
		return out
	}
	// 角色 A：主机 × 测试；角色 B：数据库 × 生产。
	s := Scope{
		Grants: []ScopeGrant{{Models: []string{"host"}, Envs: []string{"test"}}, {Models: []string{"db"}, Envs: []string{"prod"}}},
		Models: set("host", "db"), Envs: set("test", "prod"),
	}
	for _, c := range []struct {
		model, env string
		want       bool
	}{{"host", "test", true}, {"db", "prod", true}, {"host", "prod", false}, {"db", "test", false}, {"host", "", false}, {"vm", "test", false}} {
		if got := s.Allows(c.model, c.env); got != c.want {
			t.Errorf("Allows(%s, %s) = %v, want %v", c.model, c.env, got, c.want)
		}
	}
	if !s.AllowsModel("host") || !s.AllowsEnv("prod") || s.AllowsModel("vm") {
		t.Error("the single-dimension checks must answer from the union")
	}
	if models, all := s.ModelsIn("prod"); all || len(models) != 1 || models[0] != "db" {
		t.Errorf("ModelsIn(prod) = %v, %v", models, all)
	}
	if models, all := s.ModelsIn("dev"); all || models == nil || len(models) != 0 {
		t.Errorf("ModelsIn(dev) = %v, %v, want an empty non-nil list", models, all)
	}
	if got := s.GrantFilter(); len(got) != 2 {
		t.Errorf("GrantFilter() = %v, want both grants", got)
	}
	// 类型不限的授权：那个环境下类型不限。
	s.Grants = append(s.Grants, ScopeGrant{Envs: []string{"dev"}})
	if _, all := s.ModelsIn("dev"); !all || !s.Allows("anything", "dev") || s.Allows("anything", "prod") {
		t.Error("a grant without a model list must allow every model in its environments only")
	}
	// 并集已经精确的不必叠加：不限、单条、各条类型相同、各条环境相同。
	for name, sc := range map[string]Scope{
		"unrestricted": {Unrestricted: true},
		"one grant":    {Grants: []ScopeGrant{{Models: []string{"host"}, Envs: []string{"test"}}}},
		"same models":  {Grants: []ScopeGrant{{Models: []string{"host", "db"}, Envs: []string{"test"}}, {Models: []string{"db", "host"}, Envs: []string{"prod"}}}},
		"same envs":    {Grants: []ScopeGrant{{Models: []string{"host"}}, {Models: []string{"db"}}}},
	} {
		if got := sc.GrantFilter(); got != nil {
			t.Errorf("%s: GrantFilter() = %v, want nil", name, got)
		}
	}
	// 手工构造、只有并集的范围（没有 Grants）按并集判定。
	legacy := Scope{Models: set("host"), Envs: set("prod")}
	if !legacy.Allows("host", "prod") || legacy.Allows("host", "dev") {
		t.Error("a scope without grants must fall back to the union")
	}
	if models, all := legacy.ModelsIn("prod"); all || len(models) != 1 {
		t.Errorf("legacy ModelsIn(prod) = %v, %v", models, all)
	}
}

// 收回角色的范围：删除配置后该角色不再贡献任何可见范围（把列表清空保存得到的是「不限」，不是收回）。
func TestScopeUsecase_RemoveRoleScope(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	f := &scopeFakes{roles: []string{"r1"}, scopes: map[string]*RoleScope{"r1": {RoleID: "r1", ModelCodes: []string{}}}, dir: map[string]string{"r1": "ops"}}
	uc := NewScopeUsecase(f, f, f, nil)
	if scope, _ := uc.Resolve(ctx, "u"); !scope.Unrestricted {
		t.Fatalf("setup: an empty model list means unrestricted, got %+v", scope)
	}
	if err := uc.RemoveRoleScope(ctx, "r1"); err != nil {
		t.Fatalf("RemoveRoleScope() error = %v", err)
	}
	if scope, _ := uc.Resolve(ctx, "u"); scope.Unrestricted || scope.Allows("host", "prod") {
		t.Fatalf("a role whose scope was removed must see nothing, got %+v", scope)
	}
	if err := uc.RemoveRoleScope(ctx, "r1"); err != nil {
		t.Fatalf("RemoveRoleScope() of an unconfigured role must be a no-op, got %v", err)
	}
	if err := uc.RemoveRoleScope(ctx, "missing"); !errors.Is(err, ErrRoleNotFound) {
		t.Fatalf("RemoveRoleScope(unknown role) error = %v, want ErrRoleNotFound", err)
	}
}

// 冲突清单 / 运行失败明细的可见类型按采集源的环境逐角色判定：类型与那个环境须同在一个角色的范围里。
func TestConflictScope_PerRole(t *testing.T) {
	t.Parallel()
	s := Scope{Grants: []ScopeGrant{{Models: []string{"host"}, Envs: []string{"test"}}, {Models: []string{"db"}, Envs: []string{"prod"}}}}
	if models, ok := conflictScope(s, "prod"); !ok || len(models) != 1 || models[0] != "db" {
		t.Fatalf("conflictScope(prod) = %v, %v; want only db", models, ok)
	}
	if models, ok := conflictScope(s, "dev"); ok {
		t.Fatalf("conflictScope(an env no role covers) = %v, %v; want invisible", models, ok)
	}
	if models, ok := conflictScope(Scope{Unrestricted: true}, "prod"); !ok || models != nil {
		t.Fatalf("conflictScope(unrestricted) = %v, %v", models, ok)
	}
	s.Grants = append(s.Grants, ScopeGrant{Envs: []string{"dev"}})
	if models, ok := conflictScope(s, "dev"); !ok || models != nil {
		t.Fatalf("conflictScope(env with an any-model grant) = %v, %v; want every model", models, ok)
	}
}
