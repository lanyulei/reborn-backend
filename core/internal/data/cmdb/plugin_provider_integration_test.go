//go:build integration

package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/cmdb"
	bizplugin "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	dataplugin "github.com/lanyulei/reborn/backend/core/internal/data/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
)

// newPluginProviderData 连接测试库并清空本文件用到的表：采集源（级联到任务 / 运行记录等）
// 与插件登记表；结束时再清一次插件表，不给插件域的集成测试留数据。
func newPluginProviderData(t *testing.T) *basedata.Data {
	t.Helper()
	d := openIntegrationCmdbData(t)
	clean := func() {
		if _, err := d.Pool.Exec(context.Background(),
			"TRUNCATE TABLE cmdb_sync_source, plugin_bundle, plugin_item, plugin_instance, plugin_audit CASCADE"); err != nil {
			t.Errorf("truncate sync source and plugin tables: %v", err)
		}
	}
	clean()
	if t.Failed() {
		t.FailNow()
	}
	t.Cleanup(clean)
	return d
}

// collectorBundle 返回 cmdb 分组的插件包 DO；摘要由包名派生（同一摘要只能登记一次）。
func collectorBundle(t *testing.T, name string, plugins ...string) *bizplugin.Bundle {
	t.Helper()
	digest := sha256.Sum256([]byte(name))
	b := &bizplugin.Bundle{
		ID: mustID(t), Group: pluginhost.GroupCMDB, Name: name, Version: "1.0.0", FileName: name,
		SHA256: hex.EncodeToString(digest[:]), Enabled: true,
	}
	for _, p := range plugins {
		b.Items = append(b.Items, bizplugin.Item{Name: p, Meta: pluginhost.ItemMeta{Models: []string{"host"}}})
	}
	return b
}

// pluginSource 返回提供方为 provider 的采集源 DO。
func pluginSource(t *testing.T, name, provider string) *biz.SyncSource {
	t.Helper()
	now := time.Now()
	return &biz.SyncSource{
		ID: mustID(t), Name: name, Provider: provider, Config: []byte(`{}`), Env: "prod",
		IntervalSeconds: 600, Enabled: true, NextRunTime: &now, LastStatus: "never", Version: 1, CreateTime: now, UpdateTime: now,
	}
}

// 提供方是插件时，创建在事务内对插件登记行加共享锁后再插入：登记了才成功，否则 ErrSourceInvalid。
func TestIntegration_SyncSourceCreateChecksPluginRegistration(t *testing.T) {
	d := newPluginProviderData(t)
	ctx := context.Background()
	sources, bundles := NewSyncSourceRepo(d), dataplugin.NewBundleRepo(d)

	if err := bundles.CreateBundle(ctx, collectorBundle(t, "huawei_pack", "huawei_ecs"), nil); err != nil {
		t.Fatalf("register plugin: %v", err)
	}
	// 同名插件登记在别的分组不算。
	notify := collectorBundle(t, "sms_pack")
	notify.Group, notify.Items = pluginhost.GroupNotify, []bizplugin.Item{{Name: "sms_acme"}}
	if err := bundles.CreateBundle(ctx, notify, nil); err != nil {
		t.Fatalf("register notify plugin: %v", err)
	}

	if err := sources.Create(ctx, pluginSource(t, "it-huawei", "huawei_ecs"), []byte("ct")); err != nil {
		t.Fatalf("create source for a registered plugin: %v", err)
	}
	for name, provider := range map[string]string{"never registered": "ghost_ecs", "other group": "sms_acme"} {
		src := pluginSource(t, "it-"+provider, provider)
		err := sources.Create(ctx, src, nil)
		if !errors.Is(err, biz.ErrSourceInvalid) || !strings.Contains(err.Error(), "no longer registered") {
			t.Fatalf("create source (%s) error = %v, want ErrSourceInvalid saying the plugin is gone", name, err)
		}
		if _, err := sources.Get(ctx, src.ID); !errors.Is(err, biz.ErrSourceNotFound) {
			t.Fatalf("source (%s) exists after a refused create: %v", name, err)
		}
	}
	// 事务路径下名称冲突照常映射。
	if err := sources.Create(ctx, pluginSource(t, "it-huawei", "huawei_ecs"), nil); !errors.Is(err, biz.ErrSourceNameExists) {
		t.Fatalf("duplicate name on the plugin path error = %v, want ErrSourceNameExists", err)
	}
	// 内置提供方不查登记表。
	builtin := pluginSource(t, "it-aliyun", "aliyun")
	builtin.Config = []byte(`{"region_id":"r","access_key_id":"k"}`)
	if err := sources.Create(ctx, builtin, nil); err != nil {
		t.Fatalf("create source for a builtin provider: %v", err)
	}

	// 替换插件清单是「删掉再插回」：创建方等锁期间旧行被删，重查一次能看到同名新行，不误报。
	bundle := collectorBundle(t, "swap_pack", "swap_ecs")
	if err := bundles.CreateBundle(ctx, bundle, nil); err != nil {
		t.Fatal(err)
	}
	locked, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- bundles.MutateBundle(ctx, bundle.ID, func(_ context.Context, current *bizplugin.Bundle) (*bizplugin.BundleMutation, error) {
			close(locked)
			<-release
			return &bizplugin.BundleMutation{Next: current, ReplaceItems: true}, nil
		})
	}()
	<-locked
	created := make(chan error, 1)
	go func() { created <- sources.Create(ctx, pluginSource(t, "it-swap", "swap_ecs"), nil) }()
	select {
	case err := <-created:
		t.Fatalf("source creation did not wait for the item lock (err = %v)", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("replace items: %v", err)
	}
	if err := <-created; err != nil {
		t.Fatalf("create source while the plugin's items were being replaced: %v", err)
	}
}

// 删除插件包与「新建引用该插件的采集源」并发：无论谁先，结局只能是「删除被拒、采集源在」或
// 「删除成功、采集源没建成」，不会出现「采集源在而插件没了」。
func TestIntegration_PluginDeleteVersusSourceCreateRace(t *testing.T) {
	d := newPluginProviderData(t)
	ctx := context.Background()
	sources, bundles := NewSyncSourceRepo(d), dataplugin.NewBundleRepo(d)

	// 创建方每轮多等一点再出发（0–3ms 轮转），两种先后顺序都能跑到。
	const iterations = 60
	var deleteWon, createWon int
	for i := range iterations {
		provider := fmt.Sprintf("race_ecs_%d", i)
		bundle := collectorBundle(t, fmt.Sprintf("race_pack_%d", i), provider)
		if err := bundles.CreateBundle(ctx, bundle, nil); err != nil {
			t.Fatalf("iteration %d: register plugin: %v", i, err)
		}
		src := pluginSource(t, fmt.Sprintf("it-race-%d", i), provider)

		var (
			wg                   sync.WaitGroup
			deleteErr, createErr error
			start                = make(chan struct{})
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			// 与用例层同一个守卫：仍被采集源引用就拒绝（引用检查走仓储的 ProvidersInUse）。
			deleteErr = bundles.DeleteBundle(ctx, bundle.ID, func(ctx context.Context, current *bizplugin.Bundle) (*bizplugin.AuditEntry, error) {
				names := make([]string, 0, len(current.Items))
				for i := range current.Items {
					names = append(names, current.Items[i].Name)
				}
				used, err := sources.ProvidersInUse(ctx, names)
				if err != nil {
					return nil, err
				}
				if len(used) > 0 {
					return nil, bizplugin.ErrBundleInUse
				}
				return nil, nil
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			time.Sleep(time.Duration(i%7) * 500 * time.Microsecond)
			createErr = sources.Create(ctx, src, nil)
		}()
		close(start)
		wg.Wait()

		var sourceExists, pluginExists bool
		if err := d.Pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM cmdb_sync_source WHERE id = $1 AND delete_time IS NULL),
			        EXISTS (SELECT 1 FROM plugin_item WHERE name = $2 AND group_code = 'cmdb')`, src.ID, provider).
			Scan(&sourceExists, &pluginExists); err != nil {
			t.Fatalf("iteration %d: read end state: %v", i, err)
		}
		switch {
		case sourceExists && !pluginExists:
			t.Fatalf("iteration %d: source exists but its plugin is gone (delete err = %v, create err = %v)", i, deleteErr, createErr)
		case sourceExists: // 创建先拿到锁：删除必须被拒
			createWon++
			if createErr != nil || !errors.Is(deleteErr, bizplugin.ErrBundleInUse) {
				t.Fatalf("iteration %d: create won, got create err = %v, delete err = %v", i, createErr, deleteErr)
			}
		default: // 删除先拿到锁：创建必须发现插件已不在
			deleteWon++
			if deleteErr != nil || pluginExists || !errors.Is(createErr, biz.ErrSourceInvalid) {
				t.Fatalf("iteration %d: delete won, got delete err = %v, create err = %v, plugin exists = %v", i, deleteErr, createErr, pluginExists)
			}
		}
	}
	t.Logf("delete won %d, create won %d of %d", deleteWon, createWon, iterations)
	if deleteWon == 0 || createWon == 0 {
		t.Errorf("only one interleaving was exercised (delete won %d, create won %d); the race is not really tested", deleteWon, createWon)
	}
}
