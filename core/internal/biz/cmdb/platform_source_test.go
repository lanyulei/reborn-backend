package biz_test

import (
	"context"
	"encoding/json"
	"testing"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
)

// 平台自己的推送型采集源：第一次建、之后按名称复用（名称前缀相同的别的账号是另一个采集源）。启用、没有凭据；
// 同步周期是 7 天：推送型采集源不按周期同步，这个值只用于陈旧判定，平台不定期推送，用缺省的一小时的话
// 平台三小时没执行，这些资源就全被标成陈旧。
func TestPlatformSourceEnsure(t *testing.T) {
	t.Parallel()
	store := testfake.NewSyncStore()
	sync := biz.NewSyncUsecase(store.Sources(), store.Tasks(), store.Runs(), &testfake.FakeSealer{Enabled: true}, nil, nil)
	uc := biz.NewPlatformSourceUsecase(sync, store.Sources(), nil, nil)
	ctx := context.Background()
	models := []string{cmdbcontract.ModelCloudHost, cmdbcontract.ModelCloudVPC}

	id, err := uc.Ensure(ctx, "资源编排 · 账号", models)
	if err != nil {
		t.Fatalf("Ensure() error = %v", err)
	}
	src, err := store.Sources().Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var cfg cmdbcontract.PushConfig
	if err := json.Unmarshal(src.Config, &cfg); err != nil || len(cfg.Models) != 2 {
		t.Fatalf("config = %s, %v", src.Config, err)
	}
	if src.Provider != cmdbcontract.ProviderPush || !src.Enabled || src.HasCredential || src.IntervalSeconds != 7*24*3600 ||
		src.GracePeriodSeconds != biz.DefaultSyncGraceSeconds {
		t.Fatalf("source: %+v", src)
	}
	for range 2 {
		again, err := uc.Ensure(ctx, "资源编排 · 账号", models)
		if err != nil || again != id {
			t.Fatalf("Ensure() again = %s, %v, want %s", again, err, id)
		}
	}
	other, err := uc.Ensure(ctx, "资源编排 · 账号二", models)
	if err != nil || other == id {
		t.Fatalf("Ensure(other account) = %s, %v", other, err)
	}
}
