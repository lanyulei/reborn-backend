package biz

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/kit/operator"

	"github.com/go-kratos/kratos/v3/errors"
)

// pluginCatalogStub 渠道插件目录桩：registered 里的名字算已登记；err 非 nil 时两个方法都返回它。
type pluginCatalogStub struct {
	registered []ChannelPlugin
	err        error
}

func (c *pluginCatalogStub) ChannelPluginRegistered(_ context.Context, name string) (bool, error) {
	if c.err != nil {
		return false, c.err
	}
	for _, p := range c.registered {
		if p.Name == name {
			return true, nil
		}
	}
	return false, nil
}

func (c *pluginCatalogStub) ChannelPlugins(context.Context) ([]ChannelPlugin, error) {
	if c.err != nil {
		return nil, c.err
	}
	return c.registered, nil
}

// newPluginChannel 返回合法的插件渠道入参（不带 secret）。
func newPluginChannel(name, plugin, config string) *Channel {
	return &Channel{
		Type:    ChannelTypePlugin,
		Name:    name,
		Config:  &ChannelConfig{Plugin: &PluginChannelConfig{Plugin: plugin, Config: json.RawMessage(config)}},
		Enabled: true,
	}
}

// newPluginUsecase 返回接了插件目录（登记了 sms_acme / voice_acme）的渠道用例。
func newPluginUsecase() (*ChannelUsecase, *channelRepoStub, *pluginCatalogStub) {
	stub := newChannelRepoStub()
	catalog := &pluginCatalogStub{registered: []ChannelPlugin{
		{Name: "sms_acme", Title: "ACME 短信", Enabled: true},
		{Name: "voice_acme", Enabled: false},
	}}
	return NewPluginChannelUsecase(stub, new(eventWriterStub), stub, catalog, netguard.Strict()), stub, catalog
}

// 插件渠道创建：secret / sign_secret 都可选；插件自己定义的配置落去掉多余空白的规范形式，未提供按空对象。
func TestChannelUsecase_CreatePluginChannel(t *testing.T) {
	t.Parallel()
	uc, stub, _ := newPluginUsecase()
	ctx := context.Background()

	ch, err := uc.Create(ctx, newPluginChannel("sms", "sms_acme", "{ \"sign\" : \"ops\",\n \"region\": [1, 2] }"))
	if err != nil {
		t.Fatalf("Create(plugin channel without secret) error = %v", err)
	}
	if ch.Type != "plugin" || !uuidV7Pattern.MatchString(ch.ID) {
		t.Fatalf("Create() = %+v", ch)
	}
	stored := stub.channels[ch.ID]
	if stored.Config.Plugin.Plugin != "sms_acme" || string(stored.Config.Plugin.Config) != `{"sign":"ops","region":[1,2]}` {
		t.Fatalf("stored plugin config = %+v (%s), want compact form", stored.Config.Plugin, stored.Config.Plugin.Config)
	}
	if stored.Secret != "" || stored.SignSecret != "" {
		t.Fatalf("stored secrets = %q / %q, want empty", stored.Secret, stored.SignSecret)
	}

	// 两种凭据都可带；出参不回填。
	withSecrets := newPluginChannel("sms-signed", "sms_acme", "")
	withSecrets.Secret, withSecrets.SignSecret = "token", "sign-key"
	out, err := uc.Create(ctx, withSecrets)
	if err != nil {
		t.Fatalf("Create(plugin channel with secret and sign_secret) error = %v", err)
	}
	if out.Secret != "" || out.SignSecret != "" {
		t.Fatalf("Create() leaked secrets: %q / %q", out.Secret, out.SignSecret)
	}
	stored = stub.channels[out.ID]
	if stored.Secret != "token" || stored.SignSecret != "sign-key" || string(stored.Config.Plugin.Config) != "{}" {
		t.Fatalf("stored = secret %q, sign %q, config %s", stored.Secret, stored.SignSecret, stored.Config.Plugin.Config)
	}
	// 所属插件包停用不影响创建（只影响发送）。
	if _, err := uc.Create(ctx, newPluginChannel("voice", "voice_acme", "{}")); err != nil {
		t.Fatalf("Create(plugin of a disabled bundle) error = %v", err)
	}
}

// 插件渠道校验矩阵：全部拒绝都是 ErrChannelConfigInvalid，且不落库。
func TestChannelUsecase_PluginChannelValidation(t *testing.T) {
	t.Parallel()
	email := &EmailConfig{Host: "smtp.example.com", Port: 465, FromAddr: "ops@example.com"}
	cases := []struct {
		name   string
		mutate func(ch *Channel)
		want   string
	}{
		{"unregistered plugin", func(ch *Channel) { ch.Config.Plugin.Plugin = "ghost" }, "not a registered notify plugin"},
		{"empty plugin name", func(ch *Channel) { ch.Config.Plugin.Plugin = "" }, "bad plugin name"},
		{"bad plugin name", func(ch *Channel) { ch.Config.Plugin.Plugin = "SMS-Acme" }, "bad plugin name"},
		{"config is an array", func(ch *Channel) { ch.Config.Plugin.Config = json.RawMessage(`[1]`) }, "must be a JSON object"},
		{"config is null", func(ch *Channel) { ch.Config.Plugin.Config = json.RawMessage(`null`) }, "must be a JSON object"},
		{"config is a string", func(ch *Channel) { ch.Config.Plugin.Config = json.RawMessage(`"x"`) }, "must be a JSON object"},
		{"config is not json", func(ch *Channel) { ch.Config.Plugin.Config = json.RawMessage(`{"a":`) }, "must be a JSON object"},
		{"config too large", func(ch *Channel) {
			ch.Config.Plugin.Config = json.RawMessage(`{"a":"` + strings.Repeat("x", notifycontract.PluginChannelConfigMaxBytes) + `"}`)
		}, "larger than"},
		{"no config", func(ch *Channel) { ch.Config = nil }, "config kind mismatch"},
		{"wrong branch", func(ch *Channel) { ch.Config = &ChannelConfig{Robot: &RobotConfig{}} }, "config kind mismatch"},
		{"two branches", func(ch *Channel) { ch.Config.Email = email }, "config kind mismatch"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			uc, stub, _ := newPluginUsecase()
			ch := newPluginChannel("sms", "sms_acme", `{}`)
			tc.mutate(ch)
			_, err := uc.Create(context.Background(), ch)
			if !errors.Is(err, ErrChannelConfigInvalid) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Create() error = %v, want ErrChannelConfigInvalid containing %q", err, tc.want)
			}
			if len(stub.channels) != 0 {
				t.Fatalf("a refused channel was stored: %+v", stub.channels)
			}
		})
	}

	// 内置渠道类型带 Plugin 分支：无论是只带它还是多带它，一律拒绝。
	for _, typ := range []string{ChannelTypeEmail, ChannelTypeWebhook, ChannelTypeDingtalk, ChannelTypeWecom, ChannelTypeFeishu} {
		uc, _, _ := newPluginUsecase()
		only := newPluginChannel("x", "sms_acme", `{}`)
		only.Type, only.Secret = typ, "s"
		if _, err := uc.Create(context.Background(), only); !errors.Is(err, ErrChannelConfigInvalid) {
			t.Errorf("type %s with only the plugin branch: %v", typ, err)
		}
		both := newEmailChannel("y")
		both.Type = typ
		both.Config.Plugin = &PluginChannelConfig{Plugin: "sms_acme"}
		if _, err := uc.Create(context.Background(), both); !errors.Is(err, ErrChannelConfigInvalid) {
			t.Errorf("type %s with an extra plugin branch: %v", typ, err)
		}
	}
}

// 未接插件目录：插件渠道不可用；目录出错原样上抛，不当作「未登记」。
func TestChannelUsecase_PluginCatalogUnavailable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	stub := newChannelRepoStub()
	for name, uc := range map[string]*ChannelUsecase{
		"plain constructor": NewChannelUsecase(stub, new(eventWriterStub), stub),
		"nil catalog":       NewPluginChannelUsecase(stub, new(eventWriterStub), stub, nil, netguard.Strict()),
	} {
		_, err := uc.Create(ctx, newPluginChannel("sms", "sms_acme", `{}`))
		if !errors.Is(err, ErrChannelConfigInvalid) || !strings.Contains(err.Error(), "plugin channels are not available") {
			t.Errorf("%s: Create() error = %v, want ErrChannelConfigInvalid (not available)", name, err)
		}
		if plugins, err := uc.ChannelPlugins(ctx); err != nil || len(plugins) != 0 {
			t.Errorf("%s: ChannelPlugins() = %v, %v; want empty", name, plugins, err)
		}
	}

	boom := stderrors.New("registry down")
	uc, _, catalog := newPluginUsecase()
	catalog.err = boom
	if _, err := uc.Create(ctx, newPluginChannel("sms", "sms_acme", `{}`)); !stderrors.Is(err, boom) || errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Create() with a failing catalog error = %v, want the catalog error itself", err)
	}
	if _, err := uc.ChannelPlugins(ctx); !stderrors.Is(err, boom) {
		t.Fatalf("ChannelPlugins() with a failing catalog error = %v", err)
	}
}

// 可用的渠道插件：原样取自目录（名字、展示名、所属包是否启用）。
func TestChannelUsecase_ChannelPlugins(t *testing.T) {
	t.Parallel()
	uc, _, _ := newPluginUsecase()
	plugins, err := uc.ChannelPlugins(context.Background())
	if err != nil || len(plugins) != 2 {
		t.Fatalf("ChannelPlugins() = %+v, %v", plugins, err)
	}
	if plugins[0] != (ChannelPlugin{Name: "sms_acme", Title: "ACME 短信", Enabled: true}) || plugins[1] != (ChannelPlugin{Name: "voice_acme"}) {
		t.Fatalf("ChannelPlugins() = %+v", plugins)
	}
}

// 插件渠道更新：内层配置可改（同样规整）；插件名不可改；换成别的分支拒绝；签名密钥可轮换。
func TestChannelUsecase_UpdatePluginChannel(t *testing.T) {
	t.Parallel()
	uc, stub, catalog := newPluginUsecase()
	ctx := context.Background()
	ch, err := uc.Create(ctx, newPluginChannel("sms", "sms_acme", `{"sign":"ops"}`))
	if err != nil {
		t.Fatal(err)
	}

	next := &ChannelConfig{Plugin: &PluginChannelConfig{Plugin: "sms_acme", Config: json.RawMessage(`{ "sign": "sre" }`)}}
	if err := uc.Update(ctx, ch.ID, ChannelUpdate{Config: next}); err != nil {
		t.Fatalf("Update(inner config) error = %v", err)
	}
	if got := stub.channels[ch.ID].Config.Plugin; got.Plugin != "sms_acme" || string(got.Config) != `{"sign":"sre"}` {
		t.Fatalf("config after update = %+v (%s)", got, got.Config)
	}

	// 换成另一个已登记的插件：拒绝。
	other := &ChannelConfig{Plugin: &PluginChannelConfig{Plugin: "voice_acme", Config: json.RawMessage(`{}`)}}
	if err := uc.Update(ctx, ch.ID, ChannelUpdate{Config: other}); !errors.Is(err, ErrChannelConfigInvalid) || !strings.Contains(err.Error(), "cannot be changed") {
		t.Fatalf("Update(plugin name) error = %v, want ErrChannelConfigInvalid (cannot be changed)", err)
	}
	for name, cfg := range map[string]*ChannelConfig{
		"robot branch":     {Robot: &RobotConfig{}},
		"non-object":       {Plugin: &PluginChannelConfig{Plugin: "sms_acme", Config: json.RawMessage(`7`)}},
		"unregistered":     {Plugin: &PluginChannelConfig{Plugin: "ghost"}},
		"plugin and email": {Plugin: &PluginChannelConfig{Plugin: "sms_acme"}, Email: &EmailConfig{Host: "h", Port: 25, FromAddr: "a@b.co"}},
	} {
		if err := uc.Update(ctx, ch.ID, ChannelUpdate{Config: cfg}); !errors.Is(err, ErrChannelConfigInvalid) {
			t.Errorf("Update(%s) error = %v, want ErrChannelConfigInvalid", name, err)
		}
	}
	if got := stub.channels[ch.ID].Config.Plugin; got.Plugin != "sms_acme" || string(got.Config) != `{"sign":"sre"}` {
		t.Fatalf("config changed by refused updates: %+v (%s)", got, got.Config)
	}

	// 签名密钥对插件渠道合法；secret 轮换不需要重读配置。
	sign, secret := "sign-key", "token"
	if err := uc.Update(ctx, ch.ID, ChannelUpdate{SignSecret: &sign, Secret: &secret}); err != nil {
		t.Fatalf("Update(sign_secret, secret) error = %v", err)
	}
	// 目录出错时改配置：错误原样上抛。
	catalog.err = stderrors.New("registry down")
	if err := uc.Update(ctx, ch.ID, ChannelUpdate{Config: next}); !stderrors.Is(err, catalog.err) {
		t.Fatalf("Update() with a failing catalog error = %v", err)
	}

	// 内置类型的渠道不能改成插件配置（type 不可改）。
	plain := NewChannelUsecase(stub, new(eventWriterStub), stub)
	email, err := plain.Create(ctx, newEmailChannel("email"))
	if err != nil {
		t.Fatal(err)
	}
	catalog.err = nil
	if err := uc.Update(ctx, email.ID, ChannelUpdate{Config: next}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Fatalf("Update(email channel with plugin config) error = %v", err)
	}
}

// 插件渠道的测试事件收件：与群机器人同一类——隐含目标 $bot、操作者本人、绑定路由的固定收件；其余拒绝。
func TestChannelUsecase_PluginChannelTestRecipients(t *testing.T) {
	t.Parallel()
	uc, stub, _ := newPluginUsecase()
	uc.WithTestEventCooldown(0)
	ctx := operator.WithID(context.Background(), "018f3e1a-0a0a-7000-8000-00000000000a")
	ch, err := uc.Create(ctx, newPluginChannel("sms", "sms_acme", `{}`))
	if err != nil {
		t.Fatal(err)
	}
	stub.fixed = map[string][]string{ch.ID: {"13800000000"}}

	for _, recipients := range [][]string{nil, {RobotTestRecipient}, {"018f3e1a-0a0a-7000-8000-00000000000a"}, {"13800000000", RobotTestRecipient}} {
		if _, err := uc.SendTestEvent(ctx, ch.ID, TestEventSpec{Recipients: recipients}); err != nil {
			t.Errorf("SendTestEvent(%v) error = %v", recipients, err)
		}
	}
	if _, err := uc.SendTestEvent(ctx, ch.ID, TestEventSpec{Recipients: []string{"13900000000"}}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Errorf("SendTestEvent(arbitrary recipient) error = %v, want ErrChannelConfigInvalid", err)
	}
	// 邮件渠道仍不接受 $bot（原有行为）。
	email, err := uc.Create(ctx, newEmailChannel("email"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uc.SendTestEvent(ctx, email.ID, TestEventSpec{Recipients: []string{RobotTestRecipient}}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Errorf("SendTestEvent($bot on an email channel) error = %v, want ErrChannelConfigInvalid", err)
	}
}

// 五种内置渠道类型的校验不因插件渠道而变：接不接插件目录结果一样；secret / sign_secret 规则照旧。
func TestChannelUsecase_BuiltinTypesUnchanged(t *testing.T) {
	t.Parallel()
	configs := map[string]func() *ChannelConfig{
		"email": func() *ChannelConfig {
			return &ChannelConfig{Email: &EmailConfig{Host: "smtp.example.com", Port: 465, FromAddr: "ops@example.com"}}
		},
		"webhook": func() *ChannelConfig {
			return &ChannelConfig{Webhook: &WebhookConfig{URL: "https://hooks.example.com/x", Method: "POST", TimeoutS: 5}}
		},
		"robot": func() *ChannelConfig { return &ChannelConfig{Robot: &RobotConfig{}} },
	}
	kind := map[string]string{
		ChannelTypeEmail: "email", ChannelTypeWebhook: "webhook",
		ChannelTypeDingtalk: "robot", ChannelTypeWecom: "robot", ChannelTypeFeishu: "robot",
	}
	wantSecretRequired := map[string]bool{ChannelTypeEmail: true, ChannelTypeWebhook: false, ChannelTypeDingtalk: true, ChannelTypeWecom: true, ChannelTypeFeishu: true}
	wantSignAllowed := map[string]bool{ChannelTypeEmail: false, ChannelTypeWebhook: false, ChannelTypeDingtalk: true, ChannelTypeWecom: false, ChannelTypeFeishu: true}

	for typ, own := range kind {
		if secretRequired(typ) != wantSecretRequired[typ] || signSecretAllowed(typ) != wantSignAllowed[typ] {
			t.Errorf("type %s: secretRequired = %v, signSecretAllowed = %v", typ, secretRequired(typ), signSecretAllowed(typ))
		}
		for _, withCatalog := range []bool{false, true} {
			stub := newChannelRepoStub()
			uc := NewChannelUsecase(stub, new(eventWriterStub), stub)
			if withCatalog {
				uc.WithPluginCatalog(&pluginCatalogStub{})
			}
			for branch, build := range configs {
				ch := &Channel{Type: typ, Name: typ + "-" + branch, Config: build(), Secret: "s", Enabled: true}
				_, err := uc.Create(context.Background(), ch)
				if branch == own && err != nil {
					t.Errorf("type %s (catalog %v) with its own config: %v", typ, withCatalog, err)
				}
				if branch != own && !errors.Is(err, ErrChannelConfigInvalid) {
					t.Errorf("type %s (catalog %v) with %s config: %v, want ErrChannelConfigInvalid", typ, withCatalog, branch, err)
				}
			}
			// secret 缺失 / 带签名密钥。
			noSecret := &Channel{Type: typ, Name: typ + "-nosecret", Config: configs[own](), Enabled: true}
			if _, err := uc.Create(context.Background(), noSecret); (err != nil) != wantSecretRequired[typ] {
				t.Errorf("type %s (catalog %v) without secret: %v", typ, withCatalog, err)
			}
			signed := &Channel{Type: typ, Name: typ + "-signed", Config: configs[own](), Secret: "s", SignSecret: "k", Enabled: true}
			if _, err := uc.Create(context.Background(), signed); (err == nil) != wantSignAllowed[typ] {
				t.Errorf("type %s (catalog %v) with sign_secret: %v", typ, withCatalog, err)
			}
		}
	}
	if secretRequired(ChannelTypePlugin) || !signSecretAllowed(ChannelTypePlugin) {
		t.Error("plugin channels: secret must be optional and sign_secret allowed")
	}
	// 未知类型仍被拒绝。
	stub := newChannelRepoStub()
	uc := NewChannelUsecase(stub, new(eventWriterStub), stub).WithPluginCatalog(&pluginCatalogStub{})
	if _, err := uc.Create(context.Background(), &Channel{Type: "sms", Name: "x", Config: configs["robot"](), Secret: "s"}); !errors.Is(err, ErrChannelConfigInvalid) {
		t.Errorf("unknown type: %v", err)
	}
}

// 渠道类型字面量不能当插件名。
func TestReservedPluginName(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"email", "webhook", "dingtalk", "wecom", "feishu", "plugin"} {
		if !ReservedPluginName(name) {
			t.Errorf("ReservedPluginName(%q) = false", name)
		}
	}
	for _, name := range []string{"sms_acme", "email_acme", "plugin_x", ""} {
		if ReservedPluginName(name) {
			t.Errorf("ReservedPluginName(%q) = true", name)
		}
	}
}

// 模板可以面向插件渠道（channel_type = plugin）；未知类型仍拒绝。
func TestTemplateUsecase_PluginChannelType(t *testing.T) {
	t.Parallel()
	uc := NewTemplateUsecase(newTemplateRepoStub())
	tpl, err := uc.Create(context.Background(), newAlertTemplate("monitor.alert.firing", ChannelTypePlugin))
	if err != nil || tpl.ChannelType != "plugin" {
		t.Fatalf("Create(template for plugin channels) = %+v, %v", tpl, err)
	}
	if _, err := uc.Create(context.Background(), newAlertTemplate("monitor.alert.firing", "sms_acme")); !errors.Is(err, ErrTemplateInvalid) {
		t.Fatalf("Create(template keyed by a plugin name) error = %v, want ErrTemplateInvalid", err)
	}
}
