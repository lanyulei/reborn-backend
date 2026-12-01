package biz

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	bizplugin "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/cmdbcontract"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
)

// providerUsageStub 采集源对提供方的引用情况桩。
type providerUsageStub struct{ inUse []string }

func (p providerUsageStub) ProvidersInUse(_ context.Context, providers []string) ([]string, error) {
	var out []string
	for _, name := range providers {
		for _, used := range p.inUse {
			if name == used {
				out = append(out, name)
			}
		}
	}
	return out, nil
}

func cmdbBundle(name string, items ...string) *bizplugin.Bundle {
	digest := sha256.Sum256([]byte(name)) // 同一摘要只能登记在一个插件包下
	b := &bizplugin.Bundle{Group: pluginhost.GroupCMDB, Name: name, Version: "1", FileName: name, SHA256: hex.EncodeToString(digest[:]), Enabled: true}
	for _, item := range items {
		b.Items = append(b.Items, bizplugin.Item{Name: item, Meta: pluginhost.ItemMeta{Models: []string{cmdbcontract.ModelCloudHost}}})
	}
	return b
}

// 插件登记域与 cmdb 域之间的两条接线：插件不能与内置提供方重名、仍被采集源引用的插件删不掉；
// 采集源校验提供方时只认 cmdb 分组的插件。
func TestPluginAndCmdbWiring(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	checkers := NewPluginUsageCheckers(providerUsageStub{inUse: []string{"huawei_ecs"}})
	if len(checkers) != 1 || checkers[0].Group() != pluginhost.GroupCMDB {
		t.Fatalf("checkers = %+v", checkers)
	}
	uc := bizplugin.NewBundleUsecase(testfake.NewPluginStore(), checkers)

	for _, builtin := range cmdbcontract.Providers() {
		if _, err := uc.Create(ctx, cmdbBundle("clash_"+builtin, builtin)); !errors.Is(err, bizplugin.ErrBundleInvalid) {
			t.Errorf("plugin named after builtin provider %s: %v", builtin, err)
		}
	}
	used, err := uc.Create(ctx, cmdbBundle("huawei_pack", "huawei_ecs", "huawei_rds"))
	if err != nil {
		t.Fatal(err)
	}
	idle, err := uc.Create(ctx, cmdbBundle("idle_pack", "idle_ecs"))
	if err != nil {
		t.Fatal(err)
	}
	// 通知分组里的同名约束不归 cmdb 的检查器管。
	notify := &bizplugin.Bundle{Group: pluginhost.GroupNotify, Name: "sms_pack", Version: "1", FileName: "sms", SHA256: strings.Repeat("cd", 32), Items: []bizplugin.Item{{Name: "sms_x"}}}
	if _, err := uc.Create(ctx, notify); err != nil {
		t.Fatalf("notify bundle: %v", err)
	}

	if err := uc.Delete(ctx, used.ID); !errors.Is(err, bizplugin.ErrBundleInUse) || !strings.Contains(err.Error(), "huawei_ecs") {
		t.Fatalf("delete a bundle referenced by sync sources: %v", err)
	}
	// 去掉仍被引用的插件同样拒绝；只去掉没被引用的可以。
	keepUnused := []bizplugin.Item{{Name: "huawei_rds", Meta: pluginhost.ItemMeta{Models: []string{cmdbcontract.ModelCloudHost}}}}
	if _, err := uc.Update(ctx, used.ID, bizplugin.BundleUpdate{Items: &keepUnused}); !errors.Is(err, bizplugin.ErrBundleInUse) {
		t.Fatalf("drop a referenced plugin from its bundle: %v", err)
	}
	keepUsed := []bizplugin.Item{{Name: "huawei_ecs", Meta: pluginhost.ItemMeta{Models: []string{cmdbcontract.ModelCloudHost}}}}
	if _, err := uc.Update(ctx, used.ID, bizplugin.BundleUpdate{Items: &keepUsed}); err != nil {
		t.Fatalf("drop an unreferenced plugin from its bundle: %v", err)
	}
	if err := uc.Delete(ctx, idle.ID); err != nil {
		t.Fatalf("delete an unreferenced bundle: %v", err)
	}

	catalog := NewCmdbPluginCatalog(uc)
	for name, want := range map[string]bool{"huawei_ecs": true, "huawei_rds": false, "idle_ecs": false, "sms_x": false, "nope": false} {
		if got, err := catalog.CollectorRegistered(ctx, name); err != nil || got != want {
			t.Errorf("CollectorRegistered(%s) = %v, %v; want %v", name, got, err, want)
		}
	}

	// 可用的采集器：只列 cmdb 分组，按插件名升序；所属包停用 → Enabled = false。
	// 此刻 huawei_pack 只剩 huawei_ecs，idle_pack 已删。
	disabled := cmdbBundle("ucloud_pack", "ucloud_host")
	disabled.Enabled = false
	disabled.Items[0].Title = "UCloud 主机"
	if _, err := uc.Create(ctx, disabled); err != nil {
		t.Fatal(err)
	}
	collectors, err := catalog.Collectors(ctx)
	if err != nil || len(collectors) != 2 {
		t.Fatalf("Collectors() = %+v, %v; want 2 cmdb plugins", collectors, err)
	}
	if c := collectors[0]; c.Name != "huawei_ecs" || c.Title != "" || !c.Enabled || len(c.Models) != 1 || c.Models[0] != cmdbcontract.ModelCloudHost {
		t.Errorf("Collectors()[0] = %+v", c)
	}
	if c := collectors[1]; c.Name != "ucloud_host" || c.Title != "UCloud 主机" || c.Enabled || len(c.Models) != 1 || c.Models[0] != cmdbcontract.ModelCloudHost {
		t.Errorf("Collectors()[1] = %+v", c)
	}
}
