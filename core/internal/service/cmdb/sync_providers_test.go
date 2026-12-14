package service

import (
	"context"
	"errors"
	"slices"
	"testing"

	v1 "github.com/lanyulei/reborn/backend/core/api/cmdb/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/httpx"

	"google.golang.org/protobuf/types/known/structpb"
)

// 采集源的 provider 校验必须覆盖契约里的全部提供方：此前只放行 aliyun / vmware，
// 腾讯云与 AWS 的采集器和配置结构都已就绪，采集源却建不出来。
func TestCreateSourceAcceptsEveryContractProvider(t *testing.T) {
	t.Parallel()
	for _, p := range cmdbcontract.Providers() {
		err := httpx.ProtoValidate(&v1.CreateSourceRequest{Name: "src-" + p, Provider: p, Config: &structpb.Struct{}, Credential: "placeholder-secret"})
		if err != nil {
			t.Errorf("CreateSourceRequest(provider=%q) validation = %v, want nil", p, err)
		}
	}
	if err := httpx.ProtoValidate(&v1.CreateSourceRequest{Name: "s", Provider: "unknown-cloud", Config: &structpb.Struct{}, Credential: "placeholder-secret"}); err == nil {
		t.Error("CreateSourceRequest with an unknown provider must be rejected")
	}
}

// collectorCatalogStub 采集器插件目录桩。
type collectorCatalogStub struct {
	collectors []biz.CollectorPlugin
	err        error
}

func (collectorCatalogStub) CollectorRegistered(context.Context, string) (bool, error) {
	return false, nil
}

func (c collectorCatalogStub) Collectors(context.Context) ([]biz.CollectorPlugin, error) {
	return c.collectors, c.err
}

// newProviderService 组装只用于「可用提供方」的同步 service（该接口不碰资源与数据范围）。
func newProviderService(plugins biz.PluginCatalog) *CmdbSyncService {
	store := testfake.NewSyncStore()
	uc := biz.NewSyncUsecase(store.Sources(), store.Tasks(), store.Runs(), &testfake.FakeSealer{Enabled: true}, plugins, nil)
	return NewCmdbSyncService(uc, nil, nil)
}

func TestCmdbSyncService_ListSyncProviders(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	builtins := cmdbcontract.Providers()

	// 未接插件目录：只有内置提供方，逐项转换。
	resp, err := newProviderService(nil).ListSyncProviders(ctx, &v1.ListSyncProvidersRequest{})
	if err != nil || len(resp.GetItems()) != len(builtins) {
		t.Fatalf("ListSyncProviders() = %d items, %v; want the %d builtins", len(resp.GetItems()), err, len(builtins))
	}
	for i, name := range builtins {
		p := resp.GetItems()[i]
		if p.GetName() != name || p.GetTitle() != "" || !p.GetBuiltin() || !p.GetEnabled() || !slices.Equal(p.GetModels(), cmdbcontract.ProviderModels(name)) {
			t.Errorf("ListSyncProviders()[%d] = %+v, want builtin %s", i, p, name)
		}
	}

	// 插件排在内置之后：名称 / 展示名 / 资源类型 / 启用状态逐项转换。
	resp, err = newProviderService(collectorCatalogStub{collectors: []biz.CollectorPlugin{
		{Name: "huawei_ecs", Title: "华为云 ECS", Models: []string{"cloud_host"}, Enabled: true},
		{Name: "ucloud_host", Models: []string{"cloud_host", "disk"}},
	}}).ListSyncProviders(ctx, &v1.ListSyncProvidersRequest{})
	if err != nil || len(resp.GetItems()) != len(builtins)+2 {
		t.Fatalf("ListSyncProviders() with plugins = %d items, %v", len(resp.GetItems()), err)
	}
	if first := resp.GetItems()[0]; first.GetName() != builtins[0] || !first.GetBuiltin() {
		t.Errorf("ListSyncProviders() first = %+v, want builtin %s", first, builtins[0])
	}
	huawei, ucloud := resp.GetItems()[len(builtins)], resp.GetItems()[len(builtins)+1]
	if huawei.GetName() != "huawei_ecs" || huawei.GetTitle() != "华为云 ECS" || huawei.GetBuiltin() || !huawei.GetEnabled() ||
		!slices.Equal(huawei.GetModels(), []string{"cloud_host"}) {
		t.Errorf("ListSyncProviders() plugin = %+v", huawei)
	}
	if ucloud.GetName() != "ucloud_host" || ucloud.GetTitle() != "" || ucloud.GetBuiltin() || ucloud.GetEnabled() ||
		!slices.Equal(ucloud.GetModels(), []string{"cloud_host", "disk"}) {
		t.Errorf("ListSyncProviders() disabled plugin = %+v", ucloud)
	}

	// 错误透传。
	boom := errors.New("catalog down")
	if _, err := newProviderService(collectorCatalogStub{err: boom}).ListSyncProviders(ctx, &v1.ListSyncProvidersRequest{}); !errors.Is(err, boom) {
		t.Fatalf("ListSyncProviders() error = %v, want %v", err, boom)
	}
	if err := httpx.ProtoValidate(&v1.ListSyncProvidersRequest{}); err != nil {
		t.Fatalf("ListSyncProvidersRequest validation = %v", err)
	}
}
