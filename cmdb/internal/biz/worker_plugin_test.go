package biz

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

type fakePlugins struct {
	items     []*Resource
	models    []string
	modelsErr error
	err       error
	provider  string
	gotCred   string
	calls     int
	loaded    []string
}

func (p *fakePlugins) Discover(ctx context.Context, src *Source, credential string, sink Sink) error {
	p.calls++
	p.provider, p.gotCred = src.Provider, credential
	for _, r := range p.items {
		if err := sink.Put(ctx, r); err != nil {
			return err
		}
	}
	return p.err
}

func (p *fakePlugins) Models(context.Context, string) ([]string, error) { return p.models, p.modelsErr }

func (p *fakePlugins) Sync(context.Context) (int, error) { return 0, nil }

func (p *fakePlugins) Loaded() []string { return p.loaded }

func pluginSource() *Source {
	return &Source{ID: "src-1", Provider: "huawei_ecs", Credential: []byte("ct"), Env: "prod", GracePeriodSeconds: 60}
}

func TestWorker_PluginProviderCollects(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	store.source = pluginSource()
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	plugins := &fakePlugins{
		// 登记了两个可写类型，本次只采到一个：另一个也要进入消失判定（按类型的空集保护照常生效）。
		models: []string{cmdbcontract.ModelCloudHost, cmdbcontract.ModelVirtualMachine},
		items:  []*Resource{{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1", "unknown": 1}}},
	}
	uc := newWorker(store).WithPlugins(plugins)
	if _, err := uc.RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if plugins.provider != "huawei_ecs" || plugins.gotCred != "plain:ct" {
		t.Fatalf("plugin got provider %q credential %q", plugins.provider, plugins.gotCred)
	}
	if f := store.finished[0]; f.status != cmdbcontract.TaskSucceeded || f.counts.Discovered != 1 {
		t.Fatalf("finished = %+v", f)
	}
	var reconciled []string
	for _, p := range store.reconcile {
		reconciled = append(reconciled, p.ModelCode)
	}
	if strings.Join(reconciled, ",") != cmdbcontract.ModelCloudHost+","+cmdbcontract.ModelVirtualMachine {
		t.Fatalf("reconciled models = %v", reconciled)
	}
	if !store.reconcile[1].SkipDisappear {
		t.Fatalf("a registered model with no rows this run must skip the disappearance check: %+v", store.reconcile[1])
	}
}

func TestWorker_PluginFailuresFailTheTask(t *testing.T) {
	t.Parallel()
	for name, plugins := range map[string]*fakePlugins{
		"discover error":      {models: []string{cmdbcontract.ModelCloudHost}, err: errors.New("plugin crashed")},
		"registry unreadable": {modelsErr: errors.New("db down"), items: []*Resource{{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1"}}},
	} {
		store := newFakeStore()
		store.source = pluginSource()
		store.task = &Task{ID: "t1", SourceID: "src-1"}
		if _, err := newWorker(store).WithPlugins(plugins).RunOnce(context.Background(), "w"); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if f := store.finished[0]; f.status != cmdbcontract.TaskFailed {
			t.Fatalf("%s: finished = %+v", name, f)
		}
		if len(store.reconcile) != 0 {
			t.Fatalf("%s: a failed plugin run must not reconcile: %+v", name, store.reconcile)
		}
	}
}

func TestWorker_BuiltinProvidersNeverGoToPlugins(t *testing.T) {
	t.Parallel()
	// 内置提供方的采集器没有注册（构建里缺了）：不能悄悄落到同名插件上。
	store := newFakeStore()
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	plugins := &fakePlugins{models: []string{cmdbcontract.ModelCloudHost}}
	if _, err := newWorker(store).WithPlugins(plugins).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if f := store.finished[0]; f.status != cmdbcontract.TaskFailed || !strings.Contains(f.err, ErrProviderUnknown.Error()) || plugins.calls != 0 {
		t.Fatalf("finished = %+v, plugin calls = %d", f, plugins.calls)
	}

	// 内置采集器照常走注册表，可写类型取契约里的固定清单而不是插件登记表。
	store = newFakeStore()
	store.source = aliyunSource()
	store.task = &Task{ID: "t1", SourceID: "src-1"}
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun, items: []*Resource{{ModelCode: cmdbcontract.ModelCloudHost, ExternalID: "i-1", Attrs: map[string]any{"instance_id": "i-1"}}}}
	plugins = &fakePlugins{modelsErr: errors.New("must not be consulted")}
	if _, err := newWorker(store, col).WithPlugins(plugins).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if f := store.finished[0]; f.status != cmdbcontract.TaskSucceeded || plugins.calls != 0 {
		t.Fatalf("finished = %+v, plugin calls = %d", f, plugins.calls)
	}
}

// 领取任务时只报本实例做得了的提供方：注册表里的内置采集器 + 已加载的插件；没接插件运行时就只有内置的。
func TestWorker_ClaimScope(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	col := &fakeCollector{provider: cmdbcontract.ProviderAliyun}
	uc := newWorker(store, col).WithPlugins(&fakePlugins{loaded: []string{"huawei_ecs", "demo_hosts"}})
	if _, err := uc.RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	scope := store.scopes[0]
	slices.Sort(scope.Providers)
	if strings.Join(scope.Providers, ",") != "aliyun,demo_hosts,huawei_ecs" || scope.Grace != DefaultClaimGrace {
		t.Fatalf("scope = %+v", scope)
	}
	plain := newFakeStore()
	if _, err := newWorker(plain, col).RunOnce(context.Background(), "w"); err != nil {
		t.Fatal(err)
	}
	if got := plain.scopes[0].Providers; len(got) != 1 || got[0] != cmdbcontract.ProviderAliyun {
		t.Fatalf("scope without plugins = %v", got)
	}
}
