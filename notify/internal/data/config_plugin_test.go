package data

import (
	"strings"
	"testing"

	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

// 插件渠道的配置解码；内置类型的解码不受影响，未知类型照旧报错（由调用方转成「该渠道延后」）。
func TestDecodeChannelConfig_Plugin(t *testing.T) {
	ch := &biz.Channel{Type: biz.ChannelTypePlugin}
	if err := decodeChannelConfig(ch, []byte(`{"plugin":"slack_webhook","config":{"channel":"#ops","mentions":["a"]}}`)); err != nil {
		t.Fatal(err)
	}
	if ch.Plugin == nil || ch.Plugin.Plugin != "slack_webhook" || string(ch.Plugin.Config) != `{"channel":"#ops","mentions":["a"]}` ||
		ch.Email != nil || ch.Webhook != nil || ch.Robot != nil {
		t.Fatalf("channel = %+v", ch)
	}
	for name, raw := range map[string]string{
		"no plugin name": `{"config":{}}`,
		"empty name":     `{"plugin":"","config":{}}`,
		"unknown field":  `{"plugin":"p","config":{},"extra":1}`,
		"not an object":  `[1]`,
	} {
		bad := &biz.Channel{Type: biz.ChannelTypePlugin}
		if err := decodeChannelConfig(bad, []byte(raw)); err == nil {
			t.Errorf("%s: must fail", name)
		} else if bad.Plugin != nil {
			t.Errorf("%s: a rejected config must not be attached: %+v", name, bad.Plugin)
		}
	}

	email := &biz.Channel{Type: biz.ChannelTypeEmail}
	if err := decodeChannelConfig(email, []byte(`{"host":"smtp.example.com","port":25,"username":"","from_addr":"a@example.com","starttls":false}`)); err != nil || email.Email == nil || email.Plugin != nil {
		t.Fatalf("email config: %v %+v", err, email)
	}
	if err := decodeChannelConfig(&biz.Channel{Type: "telepathy"}, []byte(`{}`)); err == nil || !strings.Contains(err.Error(), "unknown channel type") {
		t.Fatalf("unknown type: %v", err)
	}
}
