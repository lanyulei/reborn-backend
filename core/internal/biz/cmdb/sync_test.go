package biz_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

func newSyncUC(enabled bool) (*biz.SyncUsecase, *testfake.SyncStore) {
	store := testfake.NewSyncStore()
	return biz.NewSyncUsecase(store.Sources(), store.Tasks(), store.Runs(), &testfake.FakeSealer{Enabled: enabled}, nil, nil), store
}

func TestSyncUsecase_CreateDefaultsAndValidation(t *testing.T) {
	t.Parallel()
	uc, store := newSyncUC(true)
	actor := biz.Actor{UserID: "u1"}
	src, err := uc.Create(context.Background(), actor, &biz.SyncSource{
		Name: "ali", Provider: cmdbcontract.ProviderAliyun, Config: []byte(`{"region_id":"cn-hangzhou","access_key_id":"LTAI"}`), Enabled: true,
	}, "secret")
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if src.IntervalSeconds != biz.DefaultSyncIntervalSeconds || src.LastStatus != cmdbcontract.RunNever || src.NextRunTime == nil || !src.HasCredential {
		t.Fatalf("defaults not applied: %+v", src)
	}
	if string(store.Credential(src.ID)) != "sealed:secret" {
		t.Fatalf("credential must be sealed, got %q", store.Credential(src.ID))
	}
	// 配置里混入凭据键 → 拒绝（DisallowUnknownFields）。
	_, err = uc.Create(context.Background(), actor, &biz.SyncSource{
		Name: "bad", Provider: cmdbcontract.ProviderAliyun, Config: []byte(`{"region_id":"r","access_key_id":"k","access_key_secret":"s"}`),
	}, "secret")
	if !errors.Is(err, biz.ErrSourceInvalid) {
		t.Fatalf("expected ErrSourceInvalid, got %v", err)
	}
	// 名称重复。
	_, err = uc.Create(context.Background(), actor, &biz.SyncSource{
		Name: "ali", Provider: cmdbcontract.ProviderVMware, Config: []byte(`{"url":"https://vc/sdk","username":"a"}`),
	}, "p")
	if !errors.Is(err, biz.ErrSourceNameExists) {
		t.Fatalf("expected ErrSourceNameExists, got %v", err)
	}
}

func TestSyncUsecase_SecretUnavailable(t *testing.T) {
	t.Parallel()
	uc, _ := newSyncUC(false)
	_, err := uc.Create(context.Background(), biz.Actor{}, &biz.SyncSource{
		Name: "ali", Provider: cmdbcontract.ProviderAliyun, Config: []byte(`{"region_id":"r","access_key_id":"k"}`),
	}, "secret")
	if !errors.Is(err, biz.ErrSecretUnavailable) {
		t.Fatalf("expected ErrSecretUnavailable, got %v", err)
	}
}

func TestSyncUsecase_UpdateTriggerRuns(t *testing.T) {
	t.Parallel()
	uc, store := newSyncUC(true)
	ctx, actor := context.Background(), biz.Actor{UserID: "u1"}
	src, err := uc.Create(ctx, actor, &biz.SyncSource{
		Name: "vc", Provider: cmdbcontract.ProviderVMware, Config: []byte(`{"url":"https://vc/sdk","username":"a"}`), Enabled: false,
	}, "p1")
	if err != nil {
		t.Fatal(err)
	}
	if src.NextRunTime != nil {
		t.Fatal("disabled source must not be scheduled")
	}
	upd := biz.SyncSourceUpdate{Name: "vc2", Config: []byte(`{"url":"https://vc/sdk2","username":"b"}`), IntervalSeconds: 600, GracePeriodSeconds: 0, Enabled: true}
	// 换了采集地址而不重填凭据：拒绝（旧凭据不跟着地址走）。
	moved := upd
	moved.Config = []byte(`{"url":"https://vc2/sdk","username":"b"}`)
	if _, err := uc.Update(ctx, actor, src.ID, src.Version, moved, nil); !errors.Is(err, biz.ErrSourceInvalid) {
		t.Fatalf("Update(host changed, no credential) error = %v, want ErrSourceInvalid", err)
	}
	// 版本不匹配。
	if _, err := uc.Update(ctx, actor, src.ID, 99, upd, nil); !errors.Is(err, biz.ErrSourceVersionConflict) {
		t.Fatalf("expected version conflict, got %v", err)
	}
	// 不传凭据 = 保留；启用后计划时间被置上。
	got, err := uc.Update(ctx, actor, src.ID, src.Version, upd, nil)
	if err != nil {
		t.Fatalf("Update() error = %v", err)
	}
	if got.Version != 2 || got.NextRunTime == nil || string(store.Credential(src.ID)) != "sealed:p1" || got.Name != "vc2" {
		t.Fatalf("update result = %+v cred=%q", got, store.Credential(src.ID))
	}
	// 轮换凭据。
	p2 := "p2"
	if _, err := uc.Update(ctx, actor, src.ID, 2, upd, &p2); err != nil || string(store.Credential(src.ID)) != "sealed:p2" {
		t.Fatalf("rotate credential: err=%v cred=%q", err, store.Credential(src.ID))
	}
	// 配置校验（provider 固定为 vmware）。
	bad := upd
	bad.Config = []byte(`{"region_id":"x"}`)
	if _, err := uc.Update(ctx, actor, src.ID, 3, bad, nil); !errors.Is(err, biz.ErrSourceInvalid) {
		t.Fatalf("expected ErrSourceInvalid, got %v", err)
	}
	// 触发：第一次成功，第二次忙。
	task, err := uc.Trigger(ctx, actor, src.ID)
	if err != nil || task.Trigger != cmdbcontract.TriggerManual || task.Status != cmdbcontract.TaskPending {
		t.Fatalf("Trigger() = %+v err=%v", task, err)
	}
	if _, err := uc.Trigger(ctx, actor, src.ID); !errors.Is(err, biz.ErrSyncBusy) {
		t.Fatalf("expected ErrSyncBusy, got %v", err)
	}
	if s, _ := uc.Get(ctx, src.ID); !s.ActiveTask {
		t.Fatal("ActiveTask must reflect pending task")
	}
	// 数据面完成 → 运行记录可见，可再次触发。
	store.FinishTask(task.ID, &biz.SyncRun{ID: "r1", SourceID: src.ID, TaskID: task.ID, Status: cmdbcontract.RunSucceeded, Discovered: 3, Created: 3})
	runs, total, err := uc.ListRuns(ctx, src.ID, "", 1, 10)
	if err != nil || total != 1 || runs[0].Created != 3 {
		t.Fatalf("ListRuns() = %+v total=%d err=%v", runs, total, err)
	}
	if _, err := uc.Trigger(ctx, actor, src.ID); err != nil {
		t.Fatalf("re-trigger after finish: %v", err)
	}
	// 删除后不可见、运行记录查询 404。
	if err := uc.Delete(ctx, src.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := uc.Get(ctx, src.ID); !errors.Is(err, biz.ErrSourceNotFound) {
		t.Fatalf("expected not found after delete, got %v", err)
	}
	if _, _, err := uc.ListRuns(ctx, src.ID, "", 1, 10); !errors.Is(err, biz.ErrSourceNotFound) {
		t.Fatalf("expected not found, got %v", err)
	}
}

// pluginCatalogStub 采集器插件目录桩：names 里的算已登记；collectors 是 Collectors 的返回。
type pluginCatalogStub struct {
	names      []string
	collectors []biz.CollectorPlugin
	err        error
}

func (c pluginCatalogStub) Collectors(context.Context) ([]biz.CollectorPlugin, error) {
	return c.collectors, c.err
}

func (c pluginCatalogStub) CollectorRegistered(_ context.Context, name string) (bool, error) {
	for _, n := range c.names {
		if n == name {
			return true, c.err
		}
	}
	return false, c.err
}

func TestSyncUsecase_PluginProvider(t *testing.T) {
	t.Parallel()
	store := testfake.NewSyncStore()
	sealer := &testfake.FakeSealer{Enabled: true}
	uc := biz.NewSyncUsecase(store.Sources(), store.Tasks(), store.Runs(), sealer, pluginCatalogStub{names: []string{"huawei_ecs"}}, nil)
	ctx, actor := context.Background(), biz.Actor{UserID: "u1"}

	// 已登记的插件：配置是插件自己定义的 JSON 对象，落库前去掉多余空白。
	src, err := uc.Create(ctx, actor, &biz.SyncSource{
		Name: "华为云", Provider: "huawei_ecs", Config: []byte(`{ "region": "cn-north-4", "tags": ["a"] }`), Enabled: true,
	}, "ak:sk")
	if err != nil {
		t.Fatalf("Create() with a registered plugin: %v", err)
	}
	if string(src.Config) != `{"region":"cn-north-4","tags":["a"]}` || string(store.Credential(src.ID)) != "sealed:ak:sk" {
		t.Fatalf("source = %+v, credential = %q", src, store.Credential(src.ID))
	}
	// 更新走同一套校验（提供方不可改）。
	if _, err := uc.Update(ctx, actor, src.ID, src.Version, biz.SyncSourceUpdate{Name: "华为云", Config: []byte(`[1]`), Enabled: true}, nil); !errors.Is(err, biz.ErrSourceInvalid) {
		t.Fatalf("Update() with a non-object config: %v", err)
	}
	if _, err := uc.Update(ctx, actor, src.ID, src.Version, biz.SyncSourceUpdate{Name: "华为云", Config: []byte(`{"region":"cn-east-3"}`), Enabled: true}, nil); err != nil {
		t.Fatalf("Update() with a valid config: %v", err)
	}

	for name, in := range map[string]*biz.SyncSource{
		"unregistered plugin":      {Name: "x1", Provider: "gcp_compute", Config: []byte(`{}`)},
		"config is not an object":  {Name: "x2", Provider: "huawei_ecs", Config: []byte(`"str"`)},
		"config is empty":          {Name: "x3", Provider: "huawei_ecs"},
		"builtin config is strict": {Name: "x4", Provider: cmdbcontract.ProviderAliyun, Config: []byte(`{"region":"cn-north-4"}`)},
	} {
		if _, err := uc.Create(ctx, actor, in, "secret"); !errors.Is(err, biz.ErrSourceInvalid) {
			t.Errorf("%s: expected ErrSourceInvalid, got %v", name, err)
		}
	}

	// 没有接入插件目录：内置提供方之外一律拒绝。
	plain, _ := newSyncUC(true)
	if _, err := plain.Create(ctx, actor, &biz.SyncSource{Name: "y", Provider: "huawei_ecs", Config: []byte(`{}`)}, "s"); !errors.Is(err, biz.ErrSourceInvalid) {
		t.Fatalf("plugin provider without a catalog: %v", err)
	}
	// 目录查询失败原样返回，不当成「未登记」。
	want := errors.New("db down")
	broken := biz.NewSyncUsecase(store.Sources(), store.Tasks(), store.Runs(), sealer, pluginCatalogStub{err: want}, nil)
	if _, err := broken.Create(ctx, actor, &biz.SyncSource{Name: "z", Provider: "huawei_ecs", Config: []byte(`{}`)}, "s"); !errors.Is(err, want) {
		t.Fatalf("catalog failure: %v", err)
	}
}

// builtinProviders 断言 got 的前几项是全部内置提供方（契约顺序、无展示名、恒可用），返回其后的部分。
func builtinProviders(t *testing.T, got []biz.SyncProvider) []biz.SyncProvider {
	t.Helper()
	names := cmdbcontract.Providers()
	if len(got) < len(names) {
		t.Fatalf("ListProviders() = %d items, want at least the %d builtins", len(got), len(names))
	}
	for i, name := range names {
		p := got[i]
		if p.Name != name || p.Title != "" || !p.Builtin || !p.Enabled || !slices.Equal(p.Models, cmdbcontract.ProviderModels(name)) {
			t.Fatalf("ListProviders()[%d] = %+v, want builtin %s", i, p, name)
		}
	}
	return got[len(names):]
}

func TestSyncUsecase_ListProviders(t *testing.T) {
	t.Parallel()
	store := testfake.NewSyncStore()
	sealer := &testfake.FakeSealer{Enabled: true}
	ctx := context.Background()
	newUC := func(plugins biz.PluginCatalog) *biz.SyncUsecase {
		return biz.NewSyncUsecase(store.Sources(), store.Tasks(), store.Runs(), sealer, plugins, nil)
	}

	// 未接插件目录：只有内置提供方。
	got, err := newUC(nil).ListProviders(ctx)
	if err != nil {
		t.Fatalf("ListProviders() without a plugin catalog: %v", err)
	}
	if rest := builtinProviders(t, got); len(rest) != 0 {
		t.Fatalf("ListProviders() without a plugin catalog has extras: %+v", rest)
	}

	// 接了但没有登记任何采集器：同样只有内置。
	if got, err = newUC(pluginCatalogStub{}).ListProviders(ctx); err != nil || len(builtinProviders(t, got)) != 0 {
		t.Fatalf("ListProviders() with an empty catalog = %+v, %v", got, err)
	}

	// 内置在前，插件随后且保持目录给出的顺序（按插件名升序）；所属包停用 → enabled = false。
	catalog := pluginCatalogStub{collectors: []biz.CollectorPlugin{
		{Name: "huawei_ecs", Title: "华为云 ECS", Models: []string{"cloud_host"}, Enabled: true},
		{Name: "ucloud_host", Title: "", Models: []string{"cloud_host", "disk"}, Enabled: false},
	}}
	if got, err = newUC(catalog).ListProviders(ctx); err != nil {
		t.Fatalf("ListProviders() error = %v", err)
	}
	rest := builtinProviders(t, got)
	want := []biz.SyncProvider{
		{Name: "huawei_ecs", Title: "华为云 ECS", Models: []string{"cloud_host"}, Enabled: true},
		{Name: "ucloud_host", Models: []string{"cloud_host", "disk"}, Enabled: false},
	}
	if len(rest) != len(want) {
		t.Fatalf("ListProviders() plugins = %+v, want %+v", rest, want)
	}
	for i := range want {
		if rest[i].Name != want[i].Name || rest[i].Title != want[i].Title || rest[i].Builtin || rest[i].Enabled != want[i].Enabled ||
			!slices.Equal(rest[i].Models, want[i].Models) {
			t.Errorf("ListProviders() plugin %d = %+v, want %+v", i, rest[i], want[i])
		}
	}

	// 插件目录出错：原样透传，不退化成「只有内置」。
	boom := errors.New("catalog down")
	if got, err = newUC(pluginCatalogStub{err: boom}).ListProviders(ctx); !errors.Is(err, boom) || got != nil {
		t.Fatalf("ListProviders() with a failing catalog = %+v, %v; want nil, %v", got, err, boom)
	}
}
