//go:build integration

package data

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	bizplugin "github.com/lanyulei/reborn/backend/core/internal/biz/plugin"
	basedata "github.com/lanyulei/reborn/backend/core/internal/data"
	dataplugin "github.com/lanyulei/reborn/backend/core/internal/data/plugin"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"

	"github.com/go-kratos/kratos/v3/errors"
)

// newPluginChannelData 连接测试库并清空 notify 表与插件登记表；结束时再清一次插件表与渠道表，
// 不给别的集成测试留数据。
func newPluginChannelData(t *testing.T) *basedata.Data {
	t.Helper()
	d := newIntegrationNotifyData(t)
	clean := func() {
		if _, err := d.Pool.Exec(context.Background(),
			"TRUNCATE TABLE notify_channel, plugin_bundle, plugin_item, plugin_instance, plugin_audit CASCADE"); err != nil {
			t.Errorf("truncate channel and plugin tables: %v", err)
		}
	}
	clean()
	if t.Failed() {
		t.FailNow()
	}
	t.Cleanup(clean)
	return d
}

func mustChannelID(t *testing.T) string {
	t.Helper()
	id, err := idgen.NewID()
	if err != nil {
		t.Fatalf("idgen.NewID() error = %v", err)
	}
	return id
}

// channelPluginBundle 返回某分组的插件包 DO；摘要由分组与包名派生（同一摘要只能登记一次）。
func channelPluginBundle(t *testing.T, group, name string, plugins ...string) *bizplugin.Bundle {
	t.Helper()
	digest := sha256.Sum256([]byte(group + "/" + name))
	b := &bizplugin.Bundle{
		ID: mustChannelID(t), Group: group, Name: name, Version: "1.0.0", FileName: name,
		SHA256: hex.EncodeToString(digest[:]), Enabled: true,
	}
	for _, p := range plugins {
		item := bizplugin.Item{Name: p}
		if group == pluginhost.GroupCMDB {
			item.Meta = pluginhost.ItemMeta{Models: []string{"host"}}
		}
		b.Items = append(b.Items, item)
	}
	return b
}

// pluginChannelDO 返回引用 plugin 的插件渠道 DO。
func pluginChannelDO(t *testing.T, name, plugin, config string) *biz.Channel {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Microsecond)
	return &biz.Channel{
		ID: mustChannelID(t), BizID: biz.DefaultBizID, Type: biz.ChannelTypePlugin, Name: name,
		Config:  &biz.ChannelConfig{Plugin: &biz.PluginChannelConfig{Plugin: plugin, Config: json.RawMessage(config)}},
		Enabled: true, CreateTime: now, UpdateTime: now,
	}
}

// 插件渠道在真实表上的往返：config 列落契约结构 {plugin, config}；读回 / 列表 / 批量读 / 更新。
func TestIntegration_PluginChannelCRUD(t *testing.T) {
	d := newPluginChannelData(t)
	repo, bundles := NewChannelRepo(d, newTestSecretBox(t)), dataplugin.NewBundleRepo(d)
	ctx := context.Background()
	if err := bundles.CreateBundle(ctx, channelPluginBundle(t, pluginhost.GroupNotify, "acme_pack", "sms_acme"), nil); err != nil {
		t.Fatalf("register plugin: %v", err)
	}

	// 先建一个内置类型的渠道（顺带自举配置版本号的种子行）。
	email := newChannelDO(mustChannelID(t), "email-corp")
	if err := repo.CreateChannel(ctx, email); err != nil {
		t.Fatalf("CreateChannel(email) error = %v", err)
	}
	ch := pluginChannelDO(t, "sms", "sms_acme", `{"sign":"ops","regions":["cn","sg"],"tls":{"verify":true}}`)
	ch.Secret, ch.SignSecret = "token", "sign-key"
	before := cfgVersion(t, d)
	if err := repo.CreateChannel(ctx, ch); err != nil {
		t.Fatalf("CreateChannel(plugin) error = %v", err)
	}
	if after := cfgVersion(t, d); after != before+1 {
		t.Fatalf("cfg version = %d, want %d (bumped in the same tx)", after, before+1)
	}
	// 落库结构：type = plugin，config = {plugin, config}；凭据是密文。
	var (
		typ, plugin string
		inner       []byte
		keys        int
	)
	if err := d.Pool.QueryRow(ctx,
		`SELECT type, config->>'plugin', config->'config', (SELECT count(*) FROM jsonb_object_keys(config)) FROM notify_channel WHERE id = $1`, ch.ID).
		Scan(&typ, &plugin, &inner, &keys); err != nil {
		t.Fatalf("read raw channel: %v", err)
	}
	var innerObj map[string]any
	if err := json.Unmarshal(inner, &innerObj); err != nil {
		t.Fatalf("raw inner config %s: %v", inner, err)
	}
	if typ != "plugin" || plugin != "sms_acme" || keys != 2 || innerObj["sign"] != "ops" || len(innerObj) != 3 {
		t.Fatalf("raw row = type %q, plugin %q, %d keys, inner %s", typ, plugin, keys, inner)
	}
	if raw := rawSecret(t, d, ch.ID); len(raw) == 0 || strings.Contains(string(raw), "token") {
		t.Fatalf("secret column = %q, want ciphertext", raw)
	}

	assertPlugin := func(what string, got *biz.Channel, wantInner string) {
		t.Helper()
		if got.Type != biz.ChannelTypePlugin || got.Config == nil || got.Config.Plugin == nil ||
			got.Config.Email != nil || got.Config.Webhook != nil || got.Config.Robot != nil {
			t.Fatalf("%s = %+v (config %+v), want a plugin channel", what, got, got.Config)
		}
		if got.Secret != "" || got.SignSecret != "" {
			t.Fatalf("%s leaked secrets", what)
		}
		var want, have any
		if err := json.Unmarshal([]byte(wantInner), &want); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(got.Config.Plugin.Config, &have); err != nil {
			t.Fatalf("%s inner config %s: %v", what, got.Config.Plugin.Config, err)
		}
		if got.Config.Plugin.Plugin != "sms_acme" || fmt.Sprint(want) != fmt.Sprint(have) {
			t.Fatalf("%s plugin config = %s / %s, want sms_acme / %s", what, got.Config.Plugin.Plugin, got.Config.Plugin.Config, wantInner)
		}
		if strings.ContainsAny(string(got.Config.Plugin.Config), " \n\t") {
			t.Fatalf("%s inner config %q is not compact", what, got.Config.Plugin.Config)
		}
	}
	got, err := repo.GetChannel(ctx, ch.ID)
	if err != nil {
		t.Fatalf("GetChannel() error = %v", err)
	}
	assertPlugin("GetChannel()", got, `{"sign":"ops","regions":["cn","sg"],"tls":{"verify":true}}`)

	// 与内置类型的渠道混在一起：列表（按类型过滤）、批量读都能解码。
	all, total, err := repo.ListChannels(ctx, biz.ChannelFilter{}, 1, 10)
	if err != nil || total != 2 || len(all) != 2 {
		t.Fatalf("ListChannels() = %d rows, total %d, %v", len(all), total, err)
	}
	pluginType := biz.ChannelTypePlugin
	only, total, err := repo.ListChannels(ctx, biz.ChannelFilter{Type: &pluginType}, 1, 10)
	if err != nil || total != 1 || len(only) != 1 {
		t.Fatalf("ListChannels(type=plugin) = %d rows, total %d, %v", len(only), total, err)
	}
	assertPlugin("ListChannels(type=plugin)[0]", only[0], `{"sign":"ops","regions":["cn","sg"],"tls":{"verify":true}}`)
	byIDs, err := repo.ListChannelsByIDs(ctx, []string{ch.ID, email.ID})
	if err != nil || len(byIDs) != 2 {
		t.Fatalf("ListChannelsByIDs() = %d rows, %v", len(byIDs), err)
	}
	for _, c := range byIDs {
		if c.ID == ch.ID {
			assertPlugin("ListChannelsByIDs()", c, `{"sign":"ops","regions":["cn","sg"],"tls":{"verify":true}}`)
		} else if c.Config.Email == nil || c.Config.Plugin != nil {
			t.Fatalf("email channel decoded as %+v", c.Config)
		}
	}

	// 更新内层配置（整体替换）与名称；未给内层配置的插件分支落空对象。
	name := "sms-renamed"
	if err := repo.UpdateChannel(ctx, ch.ID, biz.ChannelUpdate{
		Name:   &name,
		Config: &biz.ChannelConfig{Plugin: &biz.PluginChannelConfig{Plugin: "sms_acme", Config: json.RawMessage(`{"sign":"sre"}`)}},
	}); err != nil {
		t.Fatalf("UpdateChannel(plugin config) error = %v", err)
	}
	if got, err = repo.GetChannel(ctx, ch.ID); err != nil || got.Name != name {
		t.Fatalf("GetChannel() after update = %+v, %v", got, err)
	}
	assertPlugin("GetChannel() after update", got, `{"sign":"sre"}`)
	if err := repo.UpdateChannel(ctx, ch.ID, biz.ChannelUpdate{Config: &biz.ChannelConfig{Plugin: &biz.PluginChannelConfig{Plugin: "sms_acme"}}}); err != nil {
		t.Fatalf("UpdateChannel(plugin without inner config) error = %v", err)
	}
	if got, err = repo.GetChannel(ctx, ch.ID); err != nil {
		t.Fatal(err)
	}
	assertPlugin("GetChannel() after clearing the inner config", got, `{}`)

	// 事务路径下名称冲突照常映射。
	if err := repo.CreateChannel(ctx, pluginChannelDO(t, name, "sms_acme", `{}`)); !errors.Is(err, biz.ErrChannelNameExists) {
		t.Fatalf("duplicate name on the plugin path error = %v, want ErrChannelNameExists", err)
	}
}

// 插件渠道创建时在事务内对插件登记行加共享锁后再插入：登记在 notify 分组才成功，否则 ErrChannelConfigInvalid。
func TestIntegration_PluginChannelCreateChecksRegistration(t *testing.T) {
	d := newPluginChannelData(t)
	repo, bundles := NewChannelRepo(d, newTestSecretBox(t)), dataplugin.NewBundleRepo(d)
	ctx := context.Background()

	if err := bundles.CreateBundle(ctx, channelPluginBundle(t, pluginhost.GroupNotify, "acme_pack", "sms_acme"), nil); err != nil {
		t.Fatalf("register plugin: %v", err)
	}
	// 同名插件登记在别的分组不算。
	if err := bundles.CreateBundle(ctx, channelPluginBundle(t, pluginhost.GroupCMDB, "huawei_pack", "huawei_ecs"), nil); err != nil {
		t.Fatalf("register cmdb plugin: %v", err)
	}

	if err := repo.CreateChannel(ctx, pluginChannelDO(t, "it-sms", "sms_acme", `{}`)); err != nil {
		t.Fatalf("create channel for a registered plugin: %v", err)
	}
	before := cfgVersion(t, d)
	for name, plugin := range map[string]string{"never registered": "ghost_sms", "other group": "huawei_ecs"} {
		ch := pluginChannelDO(t, "it-"+plugin, plugin, `{}`)
		err := repo.CreateChannel(ctx, ch)
		if !errors.Is(err, biz.ErrChannelConfigInvalid) || !strings.Contains(err.Error(), "no longer registered") {
			t.Fatalf("create channel (%s) error = %v, want ErrChannelConfigInvalid saying the plugin is gone", name, err)
		}
		if _, err := repo.GetChannel(ctx, ch.ID); !errors.Is(err, biz.ErrChannelNotFound) {
			t.Fatalf("channel (%s) exists after a refused create: %v", name, err)
		}
	}
	if after := cfgVersion(t, d); after != before {
		t.Fatalf("cfg version moved %d → %d on refused creates", before, after)
	}
	// 内置类型不查登记表（登记表里没有 email 这个名字）。
	if err := repo.CreateChannel(ctx, newChannelDO(mustChannelID(t), "it-email")); err != nil {
		t.Fatalf("create an email channel: %v", err)
	}

	// 替换插件清单是「删掉再插回」：创建方等锁期间旧行被删，重查一次能看到同名新行，不误报。
	bundle := channelPluginBundle(t, pluginhost.GroupNotify, "swap_pack", "swap_sms")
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
	go func() { created <- repo.CreateChannel(ctx, pluginChannelDO(t, "it-swap", "swap_sms", `{}`)) }()
	select {
	case err := <-created:
		t.Fatalf("channel creation did not wait for the item lock (err = %v)", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("replace items: %v", err)
	}
	if err := <-created; err != nil {
		t.Fatalf("create channel while the plugin's items were being replaced: %v", err)
	}
}

// PluginsInUse：只算未删除的插件渠道；去重、升序；别的类型的渠道、没被引用的名字不算。
func TestIntegration_ChannelPluginsInUse(t *testing.T) {
	d := newPluginChannelData(t)
	repo, bundles := NewChannelRepo(d, newTestSecretBox(t)), dataplugin.NewBundleRepo(d)
	ctx := context.Background()
	if err := bundles.CreateBundle(ctx, channelPluginBundle(t, pluginhost.GroupNotify, "acme_pack", "sms_acme", "voice_acme", "call_acme", "idle_acme"), nil); err != nil {
		t.Fatalf("register plugins: %v", err)
	}
	for _, c := range []struct{ name, plugin string }{{"voice", "voice_acme"}, {"sms-a", "sms_acme"}, {"sms-b", "sms_acme"}} {
		if err := repo.CreateChannel(ctx, pluginChannelDO(t, c.name, c.plugin, `{}`)); err != nil {
			t.Fatalf("create channel %s: %v", c.name, err)
		}
	}
	gone := pluginChannelDO(t, "call", "call_acme", `{}`)
	if err := repo.CreateChannel(ctx, gone); err != nil {
		t.Fatal(err)
	}
	if err := repo.DeleteChannel(ctx, gone.ID); err != nil {
		t.Fatalf("delete channel: %v", err)
	}
	// 一个名字恰好叫 sms_acme 的邮件渠道、host 也叫这个：不是引用。
	email := newChannelDO(mustChannelID(t), "sms_acme")
	email.Config.Email.Host = "sms_acme"
	if err := repo.CreateChannel(ctx, email); err != nil {
		t.Fatal(err)
	}

	used, err := repo.PluginsInUse(ctx, []string{"voice_acme", "sms_acme", "call_acme", "idle_acme", "ghost"})
	if err != nil || !slices.Equal(used, []string{"sms_acme", "voice_acme"}) {
		t.Fatalf("PluginsInUse() = %v, %v; want [sms_acme voice_acme]", used, err)
	}
	if used, err = repo.PluginsInUse(ctx, []string{"call_acme", "idle_acme"}); err != nil || len(used) != 0 {
		t.Fatalf("PluginsInUse(unreferenced) = %v, %v; want none", used, err)
	}
	if used, err = repo.PluginsInUse(ctx, nil); err != nil || used != nil {
		t.Fatalf("PluginsInUse(nil) = %v, %v", used, err)
	}
}

// 删除插件包与「新建引用该插件的渠道」并发：无论谁先，结局只能是「删除被拒、渠道在」或
// 「删除成功、渠道没建成」，不会出现「渠道在而插件没了」。
func TestIntegration_PluginDeleteVersusChannelCreateRace(t *testing.T) {
	d := newPluginChannelData(t)
	repo, bundles := NewChannelRepo(d, newTestSecretBox(t)), dataplugin.NewBundleRepo(d)
	ctx := context.Background()

	// 创建方每轮多等一点再出发（0–3ms 轮转），两种先后顺序都能跑到。
	const iterations = 60
	var deleteWon, createWon int
	for i := range iterations {
		plugin := fmt.Sprintf("race_sms_%d", i)
		bundle := channelPluginBundle(t, pluginhost.GroupNotify, fmt.Sprintf("race_pack_%d", i), plugin)
		if err := bundles.CreateBundle(ctx, bundle, nil); err != nil {
			t.Fatalf("iteration %d: register plugin: %v", i, err)
		}
		ch := pluginChannelDO(t, fmt.Sprintf("it-race-%d", i), plugin, `{}`)

		var (
			wg                   sync.WaitGroup
			deleteErr, createErr error
			start                = make(chan struct{})
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			// 与用例层同一个守卫：仍被渠道引用就拒绝（引用检查走仓储的 PluginsInUse）。
			deleteErr = bundles.DeleteBundle(ctx, bundle.ID, func(ctx context.Context, current *bizplugin.Bundle) (*bizplugin.AuditEntry, error) {
				names := make([]string, 0, len(current.Items))
				for i := range current.Items {
					names = append(names, current.Items[i].Name)
				}
				used, err := repo.PluginsInUse(ctx, names)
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
			createErr = repo.CreateChannel(ctx, ch)
		}()
		close(start)
		wg.Wait()

		var channelExists, pluginExists bool
		if err := d.Pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM notify_channel WHERE id = $1 AND delete_time IS NULL),
			        EXISTS (SELECT 1 FROM plugin_item WHERE name = $2 AND group_code = 'notify')`, ch.ID, plugin).
			Scan(&channelExists, &pluginExists); err != nil {
			t.Fatalf("iteration %d: read end state: %v", i, err)
		}
		switch {
		case channelExists && !pluginExists:
			t.Fatalf("iteration %d: channel exists but its plugin is gone (delete err = %v, create err = %v)", i, deleteErr, createErr)
		case channelExists: // 创建先拿到锁：删除必须被拒
			createWon++
			if createErr != nil || !errors.Is(deleteErr, bizplugin.ErrBundleInUse) {
				t.Fatalf("iteration %d: create won, got create err = %v, delete err = %v", i, createErr, deleteErr)
			}
		default: // 删除先拿到锁：创建必须发现插件已不在
			deleteWon++
			if deleteErr != nil || pluginExists || !errors.Is(createErr, biz.ErrChannelConfigInvalid) {
				t.Fatalf("iteration %d: delete won, got delete err = %v, create err = %v, plugin exists = %v", i, deleteErr, createErr, pluginExists)
			}
		}
	}
	t.Logf("delete won %d, create won %d of %d", deleteWon, createWon, iterations)
	if deleteWon == 0 || createWon == 0 {
		t.Errorf("only one interleaving was exercised (delete won %d, create won %d); the race is not really tested", deleteWon, createWon)
	}
}
