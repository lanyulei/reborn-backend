package biz

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"

	tc "github.com/lanyulei/reborn/backend/kit/telemetrycontract"
)

// fullMapping 五个范围字段都有映射的数据源。
func scopeTestDS(mutate func(*Datasource)) *Datasource {
	ds := &Datasource{ID: "ds-1", Enabled: true, Signal: tc.SignalLog, Kind: tc.KindElasticsearch}
	ds.Spec.Mapping = tc.Mapping{Service: "svc", Cluster: "k8s.cluster", Namespace: "k8s.ns", Pod: "k8s.pod", Host: "host.name"}
	if mutate != nil {
		mutate(ds)
	}
	return ds
}

func rule(dsID string, conds ...tc.Cond) *ScopeRule {
	return &ScopeRule{RoleID: "r1", DatasourceID: dsID, Conditions: conds, Enabled: true}
}

func cond(field string, values ...string) tc.Cond { return tc.Cond{Field: field, Values: values} }

func grant(conds ...tc.Cond) tc.Grant { return tc.Grant{Conds: conds} }

func TestComputeScope(t *testing.T) {
	many := make([]*ScopeRule, 0, tc.MaxGrants+1)
	for i := range tc.MaxGrants + 1 {
		many = append(many, rule("", cond(tc.StdNamespace, fmt.Sprintf("ns-%03d", i)), cond(tc.StdService, fmt.Sprintf("svc-%03d", i))))
	}
	disabled := rule("", cond(tc.StdNamespace, "a"))
	disabled.Enabled = false

	cases := []struct {
		name    string
		in      ScopeInput
		want    tc.Scope
		wantErr error
	}{
		{
			name: "管理员不受限（哪怕没有任何规则）",
			in:   ScopeInput{IsAdmin: true, Datasource: scopeTestDS(nil)},
			want: tc.Unrestricted(),
		},
		{
			name: "没有规则 = 无权",
			in:   ScopeInput{Datasource: scopeTestDS(nil)},
			want: tc.Scope{},
		},
		{
			name: "停用的规则、别的数据源的规则不参与",
			in:   ScopeInput{Datasource: scopeTestDS(nil), Rules: []*ScopeRule{disabled, rule("ds-other", cond(tc.StdNamespace, "a")), nil}},
			want: tc.Scope{},
		},
		{
			name: "各规则取并集（全局规则与本数据源的规则都算）",
			in: ScopeInput{Datasource: scopeTestDS(nil), Rules: []*ScopeRule{
				rule("", cond(tc.StdNamespace, "b", "a")),
				rule("ds-1", cond(tc.StdService, "pay")),
			}},
			want: tc.Scope{Grants: []tc.Grant{grant(cond(tc.StdNamespace, "a", "b")), grant(cond(tc.StdService, "pay"))}},
		},
		{
			name: "空条件的规则 → 不受限",
			in:   ScopeInput{Datasource: scopeTestDS(nil), Rules: []*ScopeRule{rule("", cond(tc.StdNamespace, "a")), rule("ds-1")}},
			want: tc.Unrestricted(),
		},
		{
			name: "被包含的 Grant 被去掉",
			in: ScopeInput{Datasource: scopeTestDS(nil), Rules: []*ScopeRule{
				rule("", cond(tc.StdNamespace, "a", "b")),
				rule("", cond(tc.StdNamespace, "a"), cond(tc.StdService, "pay")),
				rule("", cond(tc.StdNamespace, "b")),
			}},
			want: tc.Scope{Grants: []tc.Grant{grant(cond(tc.StdNamespace, "a", "b"))}},
		},
		{
			name: "字段未映射的 Grant 被丢弃，其余保留",
			in: ScopeInput{
				Datasource: scopeTestDS(func(ds *Datasource) { ds.Spec.Mapping.Host = "" }),
				Rules:      []*ScopeRule{rule("", cond(tc.StdHost, "h1")), rule("", cond(tc.StdNamespace, "a"), cond(tc.StdHost, "h1")), rule("", cond(tc.StdNamespace, "b"))},
			},
			want: tc.Scope{Grants: []tc.Grant{grant(cond(tc.StdNamespace, "b"))}},
		},
		{
			name: "全部被丢弃 = 无权（不是不受限）",
			in: ScopeInput{
				Datasource: scopeTestDS(func(ds *Datasource) { ds.Spec.Mapping = tc.Mapping{} }),
				Rules:      []*ScopeRule{rule("", cond(tc.StdNamespace, "a")), rule("", cond(tc.StdService, "pay"))},
			},
			want: tc.Scope{},
		},
		{
			name: "不是范围字段、取值为空的条件：整个 Grant 丢弃",
			in: ScopeInput{Datasource: scopeTestDS(nil), Rules: []*ScopeRule{
				rule("", cond("level", "error")), rule("", cond(tc.StdNamespace)), rule("", cond(tc.StdNamespace, "")),
			}},
			want: tc.Scope{},
		},
		{
			name: "k8s_scope 关闭时不并入容器平台的范围",
			in: ScopeInput{
				Datasource: scopeTestDS(nil),
				K8s:        []K8sClusterScope{{ClusterName: "prod", AllNamespaces: true}},
			},
			want: tc.Scope{},
		},
		{
			name: "k8s 范围并入：整集群 → {cluster}，部分命名空间 → {cluster, namespace}；与规则取并集",
			in: ScopeInput{
				Datasource: scopeTestDS(func(ds *Datasource) { ds.Spec.K8sScope = true }),
				Rules:      []*ScopeRule{rule("", cond(tc.StdService, "pay"))},
				K8s: []K8sClusterScope{
					{ClusterName: "prod", AllNamespaces: true},
					{ClusterName: "test", Namespaces: []string{"a", "b"}},
					{ClusterName: "empty"}, // 没有任何命名空间：不产生授权
					{ClusterName: "", AllNamespaces: true},
				},
			},
			want: tc.Scope{Grants: []tc.Grant{
				grant(cond(tc.StdCluster, "prod")),
				grant(cond(tc.StdService, "pay")),
				grant(cond(tc.StdCluster, "test"), cond(tc.StdNamespace, "a", "b")),
			}},
		},
		{
			name: "k8s 范围为空不是不受限",
			in:   ScopeInput{Datasource: scopeTestDS(func(ds *Datasource) { ds.Spec.K8sScope = true })},
			want: tc.Scope{},
		},
		{
			name: "k8s 范围用到的 cluster 未映射 → 丢弃",
			in: ScopeInput{
				Datasource: scopeTestDS(func(ds *Datasource) { ds.Spec.K8sScope = true; ds.Spec.Mapping.Cluster = "" }),
				K8s:        []K8sClusterScope{{ClusterName: "prod", AllNamespaces: true}, {ClusterName: "test", Namespaces: []string{"a"}}},
			},
			want: tc.Scope{},
		},
		{
			name: "k8s_cluster：只取该集群的授权并省去 cluster 条件（cluster 未映射也可以）",
			in: ScopeInput{
				Datasource: scopeTestDS(func(ds *Datasource) {
					ds.Spec.K8sScope, ds.Spec.K8sCluster, ds.Spec.Mapping.Cluster = true, "test", ""
				}),
				K8s: []K8sClusterScope{{ClusterName: "prod", AllNamespaces: true}, {ClusterName: "test", Namespaces: []string{"a", "b"}}},
			},
			want: tc.Scope{Grants: []tc.Grant{grant(cond(tc.StdNamespace, "a", "b"))}},
		},
		{
			name: "k8s_cluster：只有别的集群的授权 = 无权",
			in: ScopeInput{
				Datasource: scopeTestDS(func(ds *Datasource) { ds.Spec.K8sScope, ds.Spec.K8sCluster = true, "test" }),
				K8s:        []K8sClusterScope{{ClusterName: "prod", AllNamespaces: true}},
			},
			want: tc.Scope{},
		},
		{
			name: "k8s_cluster：该集群全部命名空间可见 → 不受限",
			in: ScopeInput{
				Datasource: scopeTestDS(func(ds *Datasource) { ds.Spec.K8sScope, ds.Spec.K8sCluster = true, "test" }),
				K8s:        []K8sClusterScope{{ClusterName: "test", AllNamespaces: true}},
			},
			want: tc.Unrestricted(),
		},
		{
			name: "k8s_cluster：规则里的 cluster 条件含该集群则省去，不含则丢弃",
			in: ScopeInput{
				Datasource: scopeTestDS(func(ds *Datasource) { ds.Spec.K8sCluster, ds.Spec.Mapping.Cluster = "test", "" }),
				Rules: []*ScopeRule{
					rule("", cond(tc.StdCluster, "test", "prod"), cond(tc.StdNamespace, "a")),
					rule("", cond(tc.StdCluster, "prod")),
				},
			},
			want: tc.Scope{Grants: []tc.Grant{grant(cond(tc.StdNamespace, "a"))}},
		},
		{
			name:    "Grant 数超过上限 → 范围过于复杂",
			in:      ScopeInput{Datasource: scopeTestDS(nil), Rules: many},
			wantErr: ErrScopeTooComplex,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := ComputeScope(c.in)
			if c.wantErr != nil {
				if !errors.Is(err, c.wantErr) {
					t.Fatalf("err = %v, want %v", err, c.wantErr)
				}
				if !got.Denied() {
					t.Fatalf("scope returned with an error must be denied, got %+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Fatalf("scope = %+v\nwant    %+v", got, c.want)
			}
		})
	}
}

// 取数外壳的桩。
type fakeRoles struct {
	admin bool
	ids   []string
	err   error
	calls int
}

func (f *fakeRoles) EnabledRoleIDs(context.Context, string) (bool, []string, error) {
	f.calls++
	return f.admin, f.ids, f.err
}

type fakeRules struct {
	ScopeRuleRepo
	rules []*ScopeRule
	err   error
	calls int
}

func (f *fakeRules) ForRoles(_ context.Context, _ []string, datasourceID string) ([]*ScopeRule, error) {
	f.calls++
	var out []*ScopeRule
	for _, r := range f.rules {
		if r.DatasourceID == "" || r.DatasourceID == datasourceID {
			out = append(out, r)
		}
	}
	return out, f.err
}

func (f *fakeRules) AllForRoles(context.Context, []string) ([]*ScopeRule, error) {
	f.calls++
	return f.rules, f.err
}

type fakeK8s struct {
	scopes []K8sClusterScope
	err    error
	calls  int
}

func (f *fakeK8s) K8sScopes(context.Context, string) ([]K8sClusterScope, error) {
	f.calls++
	return f.scopes, f.err
}

// 任何取数失败都按无权处理并返回错误，绝不降级成不受限；没有启用角色 = 无权；别的角色的规则不算。
func TestScopeCalculatorFailsClosed(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("db down")
	k8sDS := scopeTestDS(func(ds *Datasource) { ds.Spec.K8sScope = true })
	unrestrictedRule := rule("") // 空条件：一旦被算进去就是不受限

	cases := []struct {
		name  string
		roles *fakeRoles
		rules *fakeRules
		k8s   *fakeK8s
		ds    *Datasource
	}{
		{"角色读取失败", &fakeRoles{err: boom}, &fakeRules{rules: []*ScopeRule{unrestrictedRule}}, &fakeK8s{}, scopeTestDS(nil)},
		{"规则读取失败", &fakeRoles{ids: []string{"r1"}}, &fakeRules{rules: []*ScopeRule{unrestrictedRule}, err: boom}, &fakeK8s{}, scopeTestDS(nil)},
		{"容器平台范围读取失败", &fakeRoles{ids: []string{"r1"}}, &fakeRules{rules: []*ScopeRule{unrestrictedRule}}, &fakeK8s{err: boom}, k8sDS},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			calc := NewScopeCalculator(ScopeDeps{Roles: c.roles, Rules: c.rules, K8s: c.k8s})
			scope, err := calc.For(ctx, "u1", c.ds)
			if !errors.Is(err, boom) || !scope.Denied() {
				t.Fatalf("For() = %+v, %v; want denied scope and the fetch error", scope, err)
			}
			if vis, err := calc.Visible(ctx, "u1", []*Datasource{c.ds}); !errors.Is(err, boom) || len(vis) != 0 {
				t.Fatalf("Visible() = %v, %v; want nothing and the fetch error", vis, err)
			}
		})
	}

	t.Run("没有启用的角色 = 无权，且不再查规则", func(t *testing.T) {
		rules := &fakeRules{rules: []*ScopeRule{unrestrictedRule}}
		calc := NewScopeCalculator(ScopeDeps{Roles: &fakeRoles{}, Rules: rules, K8s: &fakeK8s{}})
		scope, err := calc.For(ctx, "u1", scopeTestDS(nil))
		if err != nil || !scope.Denied() || rules.calls != 0 {
			t.Fatalf("For() = %+v, %v (rule reads %d)", scope, err, rules.calls)
		}
	})
	t.Run("仓储多返回了别的角色的规则也不算", func(t *testing.T) {
		foreign := rule("")
		foreign.RoleID = "r-other"
		calc := NewScopeCalculator(ScopeDeps{Roles: &fakeRoles{ids: []string{"r1"}}, Rules: &fakeRules{rules: []*ScopeRule{foreign}}, K8s: &fakeK8s{}})
		if scope, err := calc.For(ctx, "u1", scopeTestDS(nil)); err != nil || !scope.Denied() {
			t.Fatalf("For() = %+v, %v; want denied", scope, err)
		}
	})
	t.Run("管理员不受限；空用户无权", func(t *testing.T) {
		calc := NewScopeCalculator(ScopeDeps{Roles: &fakeRoles{admin: true}, Rules: &fakeRules{}, K8s: &fakeK8s{}})
		if scope, err := calc.For(ctx, "u1", scopeTestDS(nil)); err != nil || !scope.Unrestricted {
			t.Fatalf("admin scope = %+v, %v", scope, err)
		}
		if scope, err := calc.For(ctx, "", scopeTestDS(nil)); err != nil || !scope.Denied() {
			t.Fatalf("empty user scope = %+v, %v", scope, err)
		}
	})
	t.Run("Visible：角色、规则、容器平台范围各只读一次", func(t *testing.T) {
		roles := &fakeRoles{ids: []string{"r1"}}
		rules := &fakeRules{rules: []*ScopeRule{rule("ds-2", cond(tc.StdNamespace, "a"))}}
		k8s := &fakeK8s{scopes: []K8sClusterScope{{ClusterName: "prod", AllNamespaces: true}}}
		calc := NewScopeCalculator(ScopeDeps{Roles: roles, Rules: rules, K8s: k8s})
		list := []*Datasource{
			scopeTestDS(nil), // 没有规则：不可见
			scopeTestDS(func(ds *Datasource) { ds.ID = "ds-2" }),
			scopeTestDS(func(ds *Datasource) { ds.ID = "ds-3"; ds.Spec.K8sScope = true }),
		}
		vis, err := calc.Visible(ctx, "u1", list)
		if err != nil || len(vis) != 2 || vis[0].ID != "ds-2" || vis[1].ID != "ds-3" {
			t.Fatalf("Visible() = %v, %v", vis, err)
		}
		if roles.calls != 1 || rules.calls != 1 || k8s.calls != 1 {
			t.Fatalf("reads: roles %d rules %d k8s %d, want 1 each", roles.calls, rules.calls, k8s.calls)
		}
	})
}

// OTel 表结构的 ClickHouse 没填映射时，范围按生效的映射算：条件可以强制，Grant 不被丢弃；自建表没有缺省值，
// 同样的规则无法强制 = 无权。
func TestComputeScopeEffectiveMapping(t *testing.T) {
	ch := func(schema string) *Datasource {
		return scopeTestDS(func(ds *Datasource) {
			ds.Kind, ds.Spec.Mapping = tc.KindClickHouse, tc.Mapping{}
			ds.Spec.ClickHouse = &tc.ClickHouseSpec{Database: "otel", Table: "otel_logs", Schema: schema}
			ds.Spec.K8sScope = true
		})
	}
	in := ScopeInput{
		Rules: []*ScopeRule{rule("", cond(tc.StdService, "pay"))},
		K8s:   []K8sClusterScope{{ClusterName: "prod", Namespaces: []string{"a"}}},
	}
	in.Datasource = ch(tc.CHSchemaOTel)
	scope, err := ComputeScope(in)
	if err != nil || scope.Unrestricted || len(scope.Grants) != 2 {
		t.Fatalf("otel schema: scope = %+v, %v; want the rule and the k8s grant", scope, err)
	}
	in.Datasource = ch(tc.CHSchemaCustom)
	if scope, err := ComputeScope(in); err != nil || !scope.Denied() {
		t.Fatalf("custom schema without mapping: scope = %+v, %v; want denied", scope, err)
	}
}

// 单集群数据源（k8s_cluster）：cluster 条件只在 core 换算——下发的范围里永远没有 cluster 条件，不论数据源
// 有没有映射 cluster；别的集群的授权在这里丢弃。数据面因此不需要认识 k8s_cluster。
func TestComputeScopeSingleClusterNeverSendsCluster(t *testing.T) {
	for _, mapped := range []string{"", "k8s.cluster"} {
		ds := scopeTestDS(func(ds *Datasource) {
			ds.Spec.K8sScope, ds.Spec.K8sCluster, ds.Spec.Mapping.Cluster = true, "prod", mapped
		})
		scope, err := ComputeScope(ScopeInput{
			Datasource: ds,
			Rules: []*ScopeRule{
				rule("", cond(tc.StdCluster, "prod", "staging"), cond(tc.StdService, "pay")),
				rule("", cond(tc.StdCluster, "staging"), cond(tc.StdService, "leak")),
			},
			K8s: []K8sClusterScope{
				{ClusterName: "prod", Namespaces: []string{"a"}},
				{ClusterName: "staging", AllNamespaces: true},
			},
		})
		if err != nil || scope.Unrestricted || len(scope.Grants) != 2 {
			t.Fatalf("mapping.cluster=%q: scope = %+v, %v", mapped, scope, err)
		}
		if slices.Contains(scope.Fields(), tc.StdCluster) {
			t.Fatalf("mapping.cluster=%q: a cluster condition was sent to the data plane: %+v", mapped, scope)
		}
		if scope.Allows(map[string]string{tc.StdService: "leak"}) || !scope.Allows(map[string]string{tc.StdService: "pay"}) ||
			!scope.Allows(map[string]string{tc.StdNamespace: "a"}) || scope.Allows(map[string]string{tc.StdNamespace: "b"}) {
			t.Fatalf("mapping.cluster=%q: scope = %+v", mapped, scope)
		}
	}
}
