package service

import (
	"context"
	"strings"
	"testing"

	notifyv1 "github.com/lanyulei/reborn/backend/core/api/notify/v1"
	biz "github.com/lanyulei/reborn/backend/core/internal/biz/notify"
	"github.com/lanyulei/reborn/backend/core/internal/testfake"
	"github.com/lanyulei/reborn/backend/kit/netguard"

	"github.com/go-kratos/kratos/v3/errors"
	"google.golang.org/protobuf/types/known/structpb"
)

// channelPluginCatalog 渠道插件目录桩（按给定顺序原样返回）。
type channelPluginCatalog []biz.ChannelPlugin

func (c channelPluginCatalog) ChannelPluginRegistered(_ context.Context, name string) (bool, error) {
	for _, p := range c {
		if p.Name == name {
			return true, nil
		}
	}
	return false, nil
}

func (c channelPluginCatalog) ChannelPlugins(context.Context) ([]biz.ChannelPlugin, error) {
	return c, nil
}

// newPluginChannelService 返回接了插件目录（call_acme 停用 / sms_acme 启用）的渠道服务。
func newPluginChannelService(t *testing.T) (*NotifyChannelService, *testfake.Store) {
	t.Helper()
	store := testfake.NewStore()
	catalog := channelPluginCatalog{{Name: "call_acme", Title: "ACME 电话"}, {Name: "sms_acme", Title: "ACME 短信", Enabled: true}}
	uc := biz.NewPluginChannelUsecase(store, store, store, catalog, netguard.Strict()).WithTestEventCooldown(0)
	return NewNotifyChannelService(uc, biz.NewChannelHealthUsecase(store), testfake.Unrestricted()), store
}

func mustStruct(t *testing.T, m map[string]any) *structpb.Struct {
	t.Helper()
	s, err := structpb.NewStruct(m)
	if err != nil {
		t.Fatalf("structpb.NewStruct() error = %v", err)
	}
	return s
}

// 插件渠道经 service 的三个方向（创建 / 更新 / 读取）往返：类型、插件名、内层配置；凭据只写不读。
func TestNotifyChannelService_PluginChannelRoundtrip(t *testing.T) {
	t.Parallel()
	svc, store := newPluginChannelService(t)
	ctx := testCtx()

	created, err := svc.CreateChannel(ctx, &notifyv1.CreateChannelRequest{
		Type: notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN,
		Name: "sms",
		Detail: &notifyv1.CreateChannelRequest_Plugin{Plugin: &notifyv1.PluginChannelConfig{
			Plugin: "sms_acme",
			Config: mustStruct(t, map[string]any{"sign": "ops", "retries": 3, "regions": []any{"cn", "sg"}, "tls": map[string]any{"verify": true}}),
		}},
		Secret:     sptr("token"),
		SignSecret: sptr("sign-key"),
	})
	if err != nil {
		t.Fatalf("CreateChannel(plugin) error = %v", err)
	}
	ch := created.GetChannel()
	if ch.GetType() != notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN || !ch.GetEnabled() {
		t.Fatalf("CreateChannel() = %+v", ch)
	}
	plugin := ch.GetPlugin()
	if plugin.GetPlugin() != "sms_acme" {
		t.Fatalf("CreateChannel() detail = %+v", ch.GetDetail())
	}
	cfg := plugin.GetConfig().AsMap()
	if cfg["sign"] != "ops" || cfg["retries"] != float64(3) || len(cfg["regions"].([]any)) != 2 || cfg["tls"].(map[string]any)["verify"] != true {
		t.Fatalf("CreateChannel() plugin config = %v", cfg)
	}
	// 落库的是契约结构（插件名 + 去掉多余空白的 JSON 对象）；凭据在仓储里、不在出参里。
	stored, err := store.GetChannel(ctx, ch.GetId())
	if err != nil {
		t.Fatal(err)
	}
	if stored.Type != biz.ChannelTypePlugin || stored.Config.Plugin.Plugin != "sms_acme" || strings.ContainsAny(string(stored.Config.Plugin.Config), " \n") {
		t.Fatalf("stored = type %q, plugin config %+v (%s)", stored.Type, stored.Config.Plugin, stored.Config.Plugin.Config)
	}

	// 读取：Get / List（按类型过滤）返回同一份配置。
	got, err := svc.GetChannel(ctx, &notifyv1.GetChannelRequest{Id: ch.GetId()})
	if err != nil || got.GetChannel().GetPlugin().GetPlugin() != "sms_acme" || got.GetChannel().GetPlugin().GetConfig().AsMap()["sign"] != "ops" {
		t.Fatalf("GetChannel() = %+v, %v", got, err)
	}
	if _, err := svc.CreateChannel(ctx, newEmailCreate("email-corp")); err != nil {
		t.Fatal(err)
	}
	typ := notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN
	list, err := svc.ListChannels(ctx, &notifyv1.ListChannelsRequest{Page: 1, PageSize: 10, Type: &typ})
	if err != nil || list.GetTotal() != 1 || list.GetItems()[0].GetPlugin().GetPlugin() != "sms_acme" {
		t.Fatalf("ListChannels(type=plugin) = %+v, %v", list, err)
	}

	// 更新：内层配置整体替换；未带 config 按空对象。
	updated, err := svc.UpdateChannel(ctx, &notifyv1.UpdateChannelRequest{
		Id: ch.GetId(),
		Detail: &notifyv1.UpdateChannelRequest_Plugin{Plugin: &notifyv1.PluginChannelConfig{
			Plugin: "sms_acme", Config: mustStruct(t, map[string]any{"sign": "sre"}),
		}},
	})
	if err != nil {
		t.Fatalf("UpdateChannel(plugin config) error = %v", err)
	}
	if m := updated.GetChannel().GetPlugin().GetConfig().AsMap(); len(m) != 1 || m["sign"] != "sre" {
		t.Fatalf("UpdateChannel() plugin config = %v, want replaced", m)
	}
	updated, err = svc.UpdateChannel(ctx, &notifyv1.UpdateChannelRequest{
		Id:     ch.GetId(),
		Detail: &notifyv1.UpdateChannelRequest_Plugin{Plugin: &notifyv1.PluginChannelConfig{Plugin: "sms_acme"}},
	})
	if err != nil || updated.GetChannel().GetPlugin().GetConfig() == nil || len(updated.GetChannel().GetPlugin().GetConfig().AsMap()) != 0 {
		t.Fatalf("UpdateChannel(plugin without config) = %+v, %v; want empty object", updated, err)
	}
	// 插件名不可改；未登记的插件拒绝；内置类型的 oneof 分支不能用在插件渠道上。
	for name, detail := range map[string]*notifyv1.PluginChannelConfig{"another plugin": {Plugin: "call_acme"}, "unregistered": {Plugin: "ghost"}} {
		_, err := svc.UpdateChannel(ctx, &notifyv1.UpdateChannelRequest{Id: ch.GetId(), Detail: &notifyv1.UpdateChannelRequest_Plugin{Plugin: detail}})
		if !errors.Is(err, biz.ErrChannelConfigInvalid) {
			t.Errorf("UpdateChannel(%s) error = %v, want ErrChannelConfigInvalid", name, err)
		}
	}
	if _, err := svc.UpdateChannel(ctx, &notifyv1.UpdateChannelRequest{
		Id: ch.GetId(), Detail: &notifyv1.UpdateChannelRequest_Robot{Robot: &notifyv1.RobotChannelConfig{}},
	}); !errors.Is(err, biz.ErrChannelConfigInvalid) {
		t.Errorf("UpdateChannel(robot branch on a plugin channel) error = %v, want ErrChannelConfigInvalid", err)
	}

	// 创建：未登记的插件 / 类型与分支不匹配。
	for name, req := range map[string]*notifyv1.CreateChannelRequest{
		"unregistered plugin": {
			Type: notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN, Name: "ghost",
			Detail: &notifyv1.CreateChannelRequest_Plugin{Plugin: &notifyv1.PluginChannelConfig{Plugin: "ghost"}},
		},
		"plugin type with email branch": {
			Type: notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN, Name: "mismatch",
			Detail: newEmailCreate("x").GetDetail().(*notifyv1.CreateChannelRequest_Email),
		},
		"email type with plugin branch": {
			Type: notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_EMAIL, Name: "mismatch-2", Secret: sptr("s"),
			Detail: &notifyv1.CreateChannelRequest_Plugin{Plugin: &notifyv1.PluginChannelConfig{Plugin: "sms_acme"}},
		},
	} {
		if _, err := svc.CreateChannel(ctx, req); !errors.Is(err, biz.ErrChannelConfigInvalid) {
			t.Errorf("CreateChannel(%s) error = %v, want ErrChannelConfigInvalid", name, err)
		}
	}
}

// 未接插件目录的服务：插件渠道创建被拒，可用插件列表为空（不是 nil 以外的错误）。
func TestNotifyChannelService_PluginChannelWithoutCatalog(t *testing.T) {
	t.Parallel()
	svc, _ := newChannelService(t)
	ctx := testCtx()
	_, err := svc.CreateChannel(ctx, &notifyv1.CreateChannelRequest{
		Type: notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN, Name: "sms",
		Detail: &notifyv1.CreateChannelRequest_Plugin{Plugin: &notifyv1.PluginChannelConfig{Plugin: "sms_acme"}},
	})
	if !errors.Is(err, biz.ErrChannelConfigInvalid) || !strings.Contains(err.Error(), "not available") {
		t.Fatalf("CreateChannel(plugin) without a catalog error = %v", err)
	}
	resp, err := svc.ListChannelPlugins(ctx, &notifyv1.ListChannelPluginsRequest{})
	if err != nil || resp.GetItems() == nil || len(resp.GetItems()) != 0 {
		t.Fatalf("ListChannelPlugins() without a catalog = %+v, %v; want an empty list", resp, err)
	}
}

func TestNotifyChannelService_ListChannelPlugins(t *testing.T) {
	t.Parallel()
	svc, _ := newPluginChannelService(t)
	resp, err := svc.ListChannelPlugins(testCtx(), &notifyv1.ListChannelPluginsRequest{})
	if err != nil || len(resp.GetItems()) != 2 {
		t.Fatalf("ListChannelPlugins() = %+v, %v", resp, err)
	}
	first, second := resp.GetItems()[0], resp.GetItems()[1]
	if first.GetName() != "call_acme" || first.GetTitle() != "ACME 电话" || first.GetEnabled() {
		t.Errorf("ListChannelPlugins()[0] = %+v", first)
	}
	if second.GetName() != "sms_acme" || second.GetTitle() != "ACME 短信" || !second.GetEnabled() {
		t.Errorf("ListChannelPlugins()[1] = %+v", second)
	}
}

// 类型枚举与落库字符串的映射互逆，且覆盖 proto 里除 UNSPECIFIED 外的全部取值。
func TestChannelTypeMapsCoverEveryEnumValue(t *testing.T) {
	t.Parallel()
	for value, name := range notifyv1.NotifyChannelType_name {
		enum := notifyv1.NotifyChannelType(value)
		if enum == notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_UNSPECIFIED {
			continue
		}
		str, ok := channelTypeEnum[enum]
		if !ok || channelTypeString[str] != enum {
			t.Errorf("%s: enum → %q → %v", name, str, channelTypeString[str])
		}
	}
	if channelTypeEnum[notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN] != "plugin" {
		t.Errorf("plugin enum maps to %q", channelTypeEnum[notifyv1.NotifyChannelType_NOTIFY_CHANNEL_TYPE_PLUGIN])
	}
}
