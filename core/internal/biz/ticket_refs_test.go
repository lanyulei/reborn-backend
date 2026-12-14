package biz_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	topbiz "github.com/lanyulei/reborn/backend/core/internal/biz"
	bizcmdb "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizjob "github.com/lanyulei/reborn/backend/core/internal/biz/job"
	bizk8s "github.com/lanyulei/reborn/backend/core/internal/biz/k8s"
	bizoncall "github.com/lanyulei/reborn/backend/core/internal/biz/oncall"
	bizsystem "github.com/lanyulei/reborn/backend/core/internal/biz/system"
	bizticket "github.com/lanyulei/reborn/backend/core/internal/biz/ticket"
	"github.com/lanyulei/reborn/backend/core/internal/conf"
	"github.com/lanyulei/reborn/backend/core/internal/pkg/formschema"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
)

// scheduleRepoStub 值班表仓储桩：只实现列表。
type scheduleRepoStub struct {
	bizoncall.ScheduleRepo
	items []*bizoncall.Schedule
}

func (s scheduleRepoStub) List(context.Context, string) ([]*bizoncall.Schedule, error) {
	return s.items, nil
}

// jobTemplateStub 作业模板仓储桩：只读。
type jobTemplateStub struct{ items []*bizjob.Template }

func (s jobTemplateStub) List(_ context.Context, f bizjob.TemplateFilter, _, pageSize int64) ([]*bizjob.Template, int64, error) {
	var out []*bizjob.Template
	for _, t := range s.items {
		if (f.Enabled == nil || *f.Enabled == t.Enabled) && strings.Contains(t.Name, f.Keyword) && int64(len(out)) < pageSize {
			c := *t
			out = append(out, &c)
		}
	}
	return out, int64(len(out)), nil
}

func (s jobTemplateStub) Get(_ context.Context, id string) (*bizjob.Template, error) {
	for _, t := range s.items {
		if t.ID == id {
			c := *t
			return &c, nil
		}
	}
	return nil, bizjob.ErrTemplateNotFound
}

// jobNames 作业域要的显示名查询桩：一律查不到。
type jobNames struct{ bizjob.HostSource }

func (jobNames) UserNames(context.Context, []string) (map[string]string, error) { return nil, nil }

func (jobNames) ModelNames(context.Context, string, []string) (map[string]string, error) {
	return nil, nil
}

const (
	refAdmin  = "018f3e1a-0f10-7000-8000-000000000001"
	refNobody = "018f3e1a-0f10-7000-8000-000000000002"
)

type refEnv struct {
	refs  bizticket.RefSources
	cis   *bizcmdb.CIUsecase
	roles *bizsystem.RoleUsecase
	ks    *testfake.K8sStore
}

func newRefEnv(t *testing.T) *refEnv {
	t.Helper()
	ctx := context.Background()
	store := testfake.NewStore()
	authorizer, err := testfake.NewAuthorizer(store, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range []*bizsystem.User{
		{ID: refAdmin, Username: "admin", Nickname: "admin", Status: bizsystem.StatusEnabled, IsAdmin: true},
		{ID: refNobody, Username: "nobody", Nickname: "nobody", Status: bizsystem.StatusEnabled},
	} {
		if err := store.CreateUser(ctx, u); err != nil {
			t.Fatal(err)
		}
	}
	authz := bizsystem.NewAuthzUsecase(store, store, store, authorizer)
	roles := bizsystem.NewRoleUsecase(store, store, authorizer, nil)
	cmdb := testfake.NewCmdbStore()
	models := bizcmdb.NewModelUsecase(bizcmdb.ModelDeps{
		Models:      cmdb.Models(),
		Fields:      cmdb.Fields(),
		RelTypes:    cmdb.RelationTypes(),
		Relations:   cmdb.Relations(),
		Views:       cmdb.Views(),
		Indexer:     &testfake.FakeIndexer{},
		Groups:      cmdb.Groups(),
		Audits:      cmdb.SchemaAudits(),
		UniqueRules: cmdb.UniqueRules(),
	})
	relations := bizcmdb.NewRelationUsecase(cmdb.RelationTypes(), cmdb.CIs(), cmdb.Relations(), cmdb.Fields())
	cis := bizcmdb.NewCIUsecase(bizcmdb.CIDeps{
		Models:     cmdb.Models(),
		Fields:     cmdb.Fields(),
		RelTypes:   cmdb.RelationTypes(),
		Cis:        cmdb.CIs(),
		Relations:  cmdb.Relations(),
		History:    cmdb.Histories(),
		RelationUC: relations,
		Owners:     cmdb.Owners(),
	})
	scopes := bizcmdb.NewScopeUsecase(cmdb.Scopes(), authz, roles, cmdb.Models())
	// 内存仓储自带内置分组（cloud 等）。
	for _, m := range []*bizcmdb.Model{{Code: "cloud_host", Name: "云主机", Category: "cloud"}, {Code: "domain", Name: "域名", Category: "cloud"}} {
		if _, err := models.CreateModel(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	ks := testfake.NewK8sStore()
	clusters := bizk8s.NewClusterUsecase(bizk8s.ClusterDeps{
		Reader: ks,
		Writer: ks,
		Tokens: ks,
		Sealer: &testfake.K8sSealer{},
		Roles:  authz,
		Conf:   &conf.K8S{},
	})
	schedules := bizoncall.NewScheduleUsecase(nil, nil, scheduleRepoStub{items: []*bizoncall.Schedule{
		{ID: "018f3e1a-0f30-7000-8000-000000000001", Name: "一线值班", GroupName: "运维组", Status: bizoncall.StatusEnabled},
		{ID: "018f3e1a-0f30-7000-8000-000000000002", Name: "已停用", GroupName: "运维组", Status: bizoncall.StatusDisabled},
	}}, nil, nil)
	jobTemplates := bizjob.NewTemplateUsecase(jobTemplateStub{items: []*bizjob.Template{
		{ID: "018f3e1a-0f40-7000-8000-000000000001", Name: "重启服务", ProjectName: "运维脚本", Enabled: true},
		{ID: "018f3e1a-0f40-7000-8000-000000000002", Name: "已停用的作业", Enabled: false},
	}}, nil, nil, jobNames{}, jobNames{})
	port, err := topbiz.NewCIPort(cis, relations, scopes, &conf.Monitor{})
	if err != nil {
		t.Fatal(err)
	}
	return &refEnv{
		refs: topbiz.NewTicketRefSources(topbiz.TicketRefDeps{
			Models:        models,
			Cis:           cis,
			CIPort:        port,
			Authz:         authz,
			Roles:         roles,
			Clusters:      clusters,
			ClusterReader: ks,
			Schedules:     schedules,
			JobTemplates:  jobTemplates,
		}),
		cis: cis, roles: roles, ks: ks,
	}
}

func values(items []bizticket.RefOption) []string {
	out := make([]string, 0, len(items))
	for _, o := range items {
		out = append(out, o.Value)
	}
	slices.Sort(out)
	return out
}

// 资源来源：缺省只能选自己有权查看的（没有资源查看权限的人什么都选不到）；可选全部必须限定类型；
// 类型限定、退役、删除都按当时的状态判定；候选项不带属性值。
func TestTicketRefSources_CI(t *testing.T) {
	t.Parallel()
	e := newRefEnv(t)
	ctx := context.Background()
	src := e.refs[bizticket.SourceCI]
	create := func(model, name, env, status string) string {
		ci, err := e.cis.Create(ctx, bizcmdb.Actor{}, bizcmdb.Scope{Unrestricted: true}, &bizcmdb.CI{ModelCode: model, Name: name, Env: env, Status: status})
		if err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		return ci.ID
	}
	web, db, old, site := create("cloud_host", "web-01", "prod", "active"), create("cloud_host", "db-01", "test", "active"),
		create("cloud_host", "old-01", "prod", "retired"), create("domain", "example.com", "", "active")

	// 字段配置校验与缺省值。
	own := &bizticket.FormField{Code: "host", Name: "主机", Type: formschema.TypeRef, Source: bizticket.SourceCI}
	if problem, err := src.CheckField(ctx, own); err != nil || problem != "" || own.RefScope != bizticket.RefScopeOwn {
		t.Fatalf("CheckField(default) = %q, %v, scope %q; want the own scope", problem, err, own.RefScope)
	}
	for name, f := range map[string]*bizticket.FormField{
		"all without models": {Type: formschema.TypeRef, Source: bizticket.SourceCI, RefScope: bizticket.RefScopeAll},
		"unknown model":      {Type: formschema.TypeRef, Source: bizticket.SourceCI, RefModels: []string{"nope"}},
	} {
		if problem, err := src.CheckField(ctx, f); err != nil || problem == "" {
			t.Errorf("CheckField(%s) = %q, %v; want a problem", name, problem, err)
		}
	}
	all := &bizticket.FormField{Code: "host", Name: "主机", Type: formschema.TypeRef, Source: bizticket.SourceCI, RefScope: bizticket.RefScopeAll, RefModels: []string{"cloud_host"}}
	if problem, err := src.CheckField(ctx, all); err != nil || problem != "" {
		t.Fatalf("CheckField(all, limited) = %q, %v", problem, err)
	}

	// 只能选有权的：超管看得到全部未退役的；没有资源查看权限的人什么都没有。
	items, models, err := src.Options(ctx, refAdmin, own, bizticket.RefQuery{Limit: 50})
	if err != nil || !slices.Equal(values(items), values([]bizticket.RefOption{{Value: web}, {Value: db}, {Value: site}})) || len(models) != 2 {
		t.Fatalf("Options(admin, own) = %v, models %v, err %v", items, models, err)
	}
	for _, o := range items {
		if o.Resource == nil || o.Resource.ID != o.Value || o.Label == "" {
			t.Fatalf("option %+v carries no resource snapshot", o)
		}
	}
	if items, models, err := src.Options(ctx, refNobody, own, bizticket.RefQuery{Limit: 50}); err != nil || len(items) != 0 || len(models) != 0 {
		t.Fatalf("Options(nobody, own) = %v, %v, %v; want nothing", items, models, err)
	}
	if got, err := src.Resolve(ctx, refNobody, own, []string{web}); err != nil || len(got) != 0 {
		t.Fatalf("Resolve(nobody, own) = %v, %v; want nothing", got, err)
	}
	// 可选全部（限定了云主机）：没有权限的人也能选，但只在限定的类型里；域名不在其中。
	items, models, err = src.Options(ctx, refNobody, all, bizticket.RefQuery{Limit: 50})
	if err != nil || !slices.Equal(values(items), values([]bizticket.RefOption{{Value: web}, {Value: db}})) || len(models) != 1 || models[0].Value != "cloud_host" {
		t.Fatalf("Options(nobody, all) = %v, models %v, err %v", items, models, err)
	}
	got, err := src.Resolve(ctx, refNobody, all, []string{web, old, site, "018f3e1a-0f99-7000-8000-000000000001"})
	if err != nil || len(got) != 1 || got[0].Value != web || got[0].Label != "web-01" || got[0].Resource.ModelName != "云主机" {
		t.Fatalf("Resolve(nobody, all) = %+v, %v; want only the active host", got, err)
	}
	// 关键字与类型筛选；不在可选范围内的类型返回空。
	if items, _, err := src.Options(ctx, refAdmin, own, bizticket.RefQuery{Keyword: "web", Limit: 50}); err != nil || len(items) != 1 || items[0].Value != web {
		t.Fatalf("Options(keyword) = %v, %v", items, err)
	}
	if items, _, err := src.Options(ctx, refAdmin, own, bizticket.RefQuery{Model: "domain", Limit: 50}); err != nil || len(items) != 1 || items[0].Value != site {
		t.Fatalf("Options(model) = %v, %v", items, err)
	}
	if items, _, err := src.Options(ctx, refNobody, all, bizticket.RefQuery{Model: "domain", Limit: 50}); err != nil || len(items) != 0 {
		t.Fatalf("Options(a model outside the field's limit) = %v, %v; want nothing", items, err)
	}
	// 模板设计器：全部资源类型。
	lister, ok := src.(bizticket.RefModelLister)
	if !ok {
		t.Fatal("the resource source does not list models")
	}
	if all, err := lister.Models(ctx); err != nil || len(all) != 2 {
		t.Fatalf("Models() = %v, %v", all, err)
	}
}

// 角色、集群、值班表：只带名称；停用的不能选；集群可以配置为只能选自己有授权的。
func TestTicketRefSources_RoleClusterSchedule(t *testing.T) {
	t.Parallel()
	e := newRefEnv(t)
	ctx := context.Background()

	// 角色：启用的才可选；可选范围恒为全部。
	ops, err := e.roles.Create(ctx, &bizsystem.Role{Name: "运维", Code: "ops", Status: bizsystem.RoleStatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	off, err := e.roles.Create(ctx, &bizsystem.Role{Name: "已停用", Code: "off", Status: bizsystem.RoleStatusDisabled})
	if err != nil {
		t.Fatal(err)
	}
	role := e.refs[bizticket.SourceRole]
	rf := &bizticket.FormField{Type: formschema.TypeRef, Source: bizticket.SourceRole, RefScope: bizticket.RefScopeOwn}
	if problem, err := role.CheckField(ctx, rf); err != nil || problem != "" || rf.RefScope != bizticket.RefScopeAll {
		t.Fatalf("CheckField(role) = %q, %v, scope %q; want all", problem, err, rf.RefScope)
	}
	items, _, err := role.Options(ctx, refNobody, rf, bizticket.RefQuery{Limit: 50})
	if err != nil || !slices.Contains(values(items), ops.ID) || slices.Contains(values(items), off.ID) {
		t.Fatalf("Options(role) = %v, %v; want the enabled role only", items, err)
	}
	got, err := role.Resolve(ctx, refNobody, rf, []string{ops.ID, off.ID, "018f3e1a-0f99-7000-8000-000000000002"})
	if err != nil || len(got) != 1 || got[0].Value != ops.ID || got[0].Label != "运维" || got[0].Description != "ops" {
		t.Fatalf("Resolve(role) = %+v, %v", got, err)
	}

	// 限定了可选角色：候选项与校验都只认限定之内的；限定里不存在的角色在保存模板时被指出。
	other, err := e.roles.Create(ctx, &bizsystem.Role{Name: "开发", Code: "dev", Status: bizsystem.RoleStatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	limited := &bizticket.FormField{Type: formschema.TypeRef, Source: bizticket.SourceRole, RefItems: []string{ops.ID, off.ID}}
	if problem, err := role.CheckField(ctx, limited); err != nil || problem != "" {
		t.Fatalf("CheckField(limited) = %q, %v", problem, err)
	}
	items, _, err = role.Options(ctx, refNobody, limited, bizticket.RefQuery{Limit: 50})
	if err != nil || len(items) != 1 || items[0].Value != ops.ID {
		t.Fatalf("Options(limited) = %v, %v; want only the enabled role inside the limit", items, err)
	}
	if got, err := role.Resolve(ctx, refNobody, limited, []string{ops.ID, other.ID}); err != nil || len(got) != 1 || got[0].Value != ops.ID {
		t.Fatalf("Resolve(limited) = %v, %v; want the role outside the limit refused", got, err)
	}
	missing := &bizticket.FormField{Type: formschema.TypeRef, Source: bizticket.SourceRole, RefItems: []string{"018f3e1a-0f99-7000-8000-000000000009"}}
	if problem, err := role.CheckField(ctx, missing); err != nil || problem == "" {
		t.Fatalf("CheckField(a role that does not exist) = %q, %v; want a problem", problem, err)
	}
	lister, ok := role.(bizticket.RefItemLister)
	if !ok {
		t.Fatal("the role source does not list roles for the designer")
	}
	if all, err := lister.Items(ctx); err != nil || len(all) < 3 {
		t.Fatalf("Items() = %v, %v; want every role", all, err)
	}

	// 集群：缺省可选全部已启用的；配置为 own 时，没有授权的人什么都选不到。
	for _, c := range []*bizk8s.Cluster{
		{ID: "018f3e1a-0f20-7000-8000-000000000001", Name: "prod", DisplayName: "生产集群", Env: "prod", Enabled: true},
		{ID: "018f3e1a-0f20-7000-8000-000000000002", Name: "old", Env: "test", Enabled: false},
	} {
		if err := e.ks.Create(ctx, c, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	cluster := e.refs[bizticket.SourceCluster]
	cf := &bizticket.FormField{Type: formschema.TypeRef, Source: bizticket.SourceCluster}
	if problem, err := cluster.CheckField(ctx, cf); err != nil || problem != "" || cf.RefScope != bizticket.RefScopeAll {
		t.Fatalf("CheckField(cluster) = %q, %v, scope %q; want all by default", problem, err, cf.RefScope)
	}
	items, _, err = cluster.Options(ctx, refNobody, cf, bizticket.RefQuery{Limit: 50})
	if err != nil || len(items) != 1 || items[0].Label != "生产集群" || items[0].Description != "prod" {
		t.Fatalf("Options(cluster, all) = %+v, %v; want the enabled cluster", items, err)
	}
	if got, err := cluster.Resolve(ctx, refNobody, cf, []string{"018f3e1a-0f20-7000-8000-000000000001", "018f3e1a-0f20-7000-8000-000000000002"}); err != nil || len(got) != 1 {
		t.Fatalf("Resolve(cluster, all) = %v, %v; want the enabled cluster only", got, err)
	}
	ownClusters := &bizticket.FormField{Type: formschema.TypeRef, Source: bizticket.SourceCluster, RefScope: bizticket.RefScopeOwn}
	if items, _, err := cluster.Options(ctx, refNobody, ownClusters, bizticket.RefQuery{Limit: 50}); err != nil || len(items) != 0 {
		t.Fatalf("Options(cluster, own, no grants) = %v, %v; want nothing", items, err)
	}
	if items, _, err := cluster.Options(ctx, refAdmin, ownClusters, bizticket.RefQuery{Limit: 50}); err != nil || len(items) != 1 {
		t.Fatalf("Options(cluster, own, admin) = %v, %v; want the enabled cluster", items, err)
	}
	if items, _, err := cluster.Options(ctx, refAdmin, cf, bizticket.RefQuery{Keyword: "nomatch", Limit: 50}); err != nil || len(items) != 0 {
		t.Fatalf("Options(cluster, keyword) = %v, %v; want nothing", items, err)
	}

	// 值班表：启用的才可选，说明是所属值班组。
	schedule := e.refs[bizticket.SourceSchedule]
	sf := &bizticket.FormField{Type: formschema.TypeRef, Source: bizticket.SourceSchedule}
	if _, err := schedule.CheckField(ctx, sf); err != nil || sf.RefScope != bizticket.RefScopeAll {
		t.Fatalf("CheckField(schedule) scope %q, err %v", sf.RefScope, err)
	}
	items, _, err = schedule.Options(ctx, refNobody, sf, bizticket.RefQuery{Limit: 50})
	if err != nil || len(items) != 1 || items[0].Label != "一线值班" || items[0].Description != "运维组" {
		t.Fatalf("Options(schedule) = %+v, %v", items, err)
	}
	if got, err := schedule.Resolve(ctx, refNobody, sf, []string{"018f3e1a-0f30-7000-8000-000000000001", "018f3e1a-0f30-7000-8000-000000000002"}); err != nil || len(got) != 1 {
		t.Fatalf("Resolve(schedule) = %v, %v; want the enabled schedule only", got, err)
	}
}

// 作业模板来源：启用的才可选；缺省只有能查看作业模板的人能选，配置为全部时谁都能选（只带名称与所属项目）。
func TestTicketRefSources_JobTemplate(t *testing.T) {
	t.Parallel()
	e := newRefEnv(t)
	ctx := context.Background()
	src := e.refs[bizticket.SourceJobTemplate]
	const enabled, disabled = "018f3e1a-0f40-7000-8000-000000000001", "018f3e1a-0f40-7000-8000-000000000002"
	own := &bizticket.FormField{Type: formschema.TypeRef, Source: bizticket.SourceJobTemplate}
	if problem, err := src.CheckField(ctx, own); err != nil || problem != "" || own.RefScope != bizticket.RefScopeOwn {
		t.Fatalf("CheckField() = %q, %v, scope %q; want own by default", problem, err, own.RefScope)
	}
	items, _, err := src.Options(ctx, refAdmin, own, bizticket.RefQuery{Limit: 50})
	if err != nil || len(items) != 1 || items[0].Value != enabled || items[0].Label != "重启服务" || items[0].Description != "运维脚本" {
		t.Fatalf("Options(admin, own) = %+v, %v; want the enabled template", items, err)
	}
	if items, _, err := src.Options(ctx, refNobody, own, bizticket.RefQuery{Limit: 50}); err != nil || len(items) != 0 {
		t.Fatalf("Options(nobody, own) = %v, %v; want nothing", items, err)
	}
	if got, err := src.Resolve(ctx, refNobody, own, []string{enabled}); err != nil || len(got) != 0 {
		t.Fatalf("Resolve(nobody, own) = %v, %v; want nothing", got, err)
	}
	all := &bizticket.FormField{Type: formschema.TypeRef, Source: bizticket.SourceJobTemplate, RefScope: bizticket.RefScopeAll}
	if items, _, err := src.Options(ctx, refNobody, all, bizticket.RefQuery{Keyword: "重启", Limit: 50}); err != nil || len(items) != 1 {
		t.Fatalf("Options(nobody, all, keyword) = %v, %v; want the enabled template", items, err)
	}
	got, err := src.Resolve(ctx, refNobody, all, []string{enabled, disabled, "018f3e1a-0f99-7000-8000-000000000003"})
	if err != nil || len(got) != 1 || got[0].Value != enabled {
		t.Fatalf("Resolve(nobody, all) = %v, %v; want the enabled template only", got, err)
	}
}
