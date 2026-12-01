package notifycontract

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestValidatePluginChannelConfig(t *testing.T) {
	got, err := ValidatePluginChannelConfig([]byte(" { \"webhook\" : \"https://hooks.example.com/x\",\n \"mentions\": [\"a\"] } "))
	if err != nil || string(got) != `{"webhook":"https://hooks.example.com/x","mentions":["a"]}` {
		t.Fatalf("compact = %q, %v", got, err)
	}
	for _, empty := range []string{"", "  ", "{}"} {
		if got, err := ValidatePluginChannelConfig([]byte(empty)); err != nil || string(got) != `{}` {
			t.Fatalf("empty config %q = %q, %v", empty, got, err)
		}
	}
	for name, raw := range map[string]string{
		"null": "null", "array": "[1]", "string": `"x"`, "truncated": `{"a":`, "trailing": `{} {}`,
		"too large": `{"a":"` + strings.Repeat("x", PluginChannelConfigMaxBytes) + `"}`,
	} {
		if _, err := ValidatePluginChannelConfig([]byte(raw)); !errors.Is(err, ErrPluginChannelConfigInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// 插件渠道的类型不被当成任何内置渠道：格式原样透传（由插件处理）、没有类型缺省限流。
func TestPluginChannelTypeDefaults(t *testing.T) {
	for _, format := range []string{TemplateFormatMarkdown, TemplateFormatHTML, TemplateFormatCard} {
		if got := EffectiveFormat(ChannelTypePlugin, format); got != format {
			t.Errorf("EffectiveFormat(plugin, %s) = %s", format, got)
		}
	}
	if got := EffectiveFormat(ChannelTypePlugin, ""); got != TemplateFormatText {
		t.Errorf("EffectiveFormat(plugin, empty) = %s", got)
	}
	if got := DefaultRateLimit(ChannelTypePlugin); got != (RateLimit{}) {
		t.Errorf("DefaultRateLimit(plugin) = %+v", got)
	}
}

// 落库结构固定：字段名是与管道、控制面共享的契约。
func TestPluginChannelConfigJSON(t *testing.T) {
	raw, err := json.Marshal(PluginChannelConfig{Plugin: "slack_webhook", Config: json.RawMessage(`{"channel":"#ops"}`)})
	if err != nil || string(raw) != `{"plugin":"slack_webhook","config":{"channel":"#ops"}}` {
		t.Fatalf("json = %s, %v", raw, err)
	}
}
