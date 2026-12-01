package server

// 插件渠道 e2e：在「插件管理」登记一个 notify 分组的插件后，经完整 HTTP 链路（auth → authz → validate →
// service → biz）列出可用的渠道插件、创建并读回 type=PLUGIN 的渠道；内置渠道类型的创建不受影响。

import (
	"net/http"
	"strings"
	"testing"
)

func TestHTTPServer_NotifyPluginChannelEndToEnd(t *testing.T) {
	t.Parallel()
	ts, svc := newTestHTTPServerWithServices(t)
	bearer := testBearer(t, svc.signer, e2eActorID)
	plugins := ts.URL + "/api/v1/notify/channel-plugin"
	channels := ts.URL + "/api/v1/notify/channel"

	// 匿名请求被 auth 中间件拦截。
	if code, _ := doRequest(t, http.MethodGet, plugins, ""); code != http.StatusUnauthorized {
		t.Fatalf("anonymous list channel plugins: status = %d, want 401", code)
	}
	// 还没有登记任何渠道插件：空列表；此时建插件渠道被拒。
	code, body := doRequestWithToken(t, http.MethodGet, plugins, bearer, "")
	if code != http.StatusOK || !strings.Contains(body, `"items":[]`) {
		t.Fatalf("list channel plugins (none registered): status = %d body = %s", code, body)
	}
	create := `{"type":"NOTIFY_CHANNEL_TYPE_PLUGIN","name":"sms","plugin":{"plugin":"sms_acme","config":{"sign":"ops","retries":3}},"secret":"token","signSecret":"sign-key"}`
	code, body = doRequestWithToken(t, http.MethodPost, channels, bearer, create)
	if code != http.StatusBadRequest || !strings.Contains(body, "NOTIFY_CHANNEL_CONFIG_INVALID") {
		t.Fatalf("create plugin channel (unregistered plugin): status = %d body = %s, want 400 NOTIFY_CHANNEL_CONFIG_INVALID", code, body)
	}

	// 登记一个 notify 分组的插件包（两个插件）和一个 cmdb 分组的插件包。
	sha, cmdbSHA := strings.Repeat("ab", 32), strings.Repeat("cd", 32)
	svc.pluginStore.SetDiscoveries(
		pluginFile("notify", "acme-notify", sha,
			`{"bundle":"acme","group":"notify","version":"1.0.0","plugins":[{"name":"voice_acme"},{"name":"sms_acme","title":"ACME 短信"}]}`),
		pluginFile("cmdb", "collector", cmdbSHA,
			`{"bundle":"collector","group":"cmdb","version":"1.0.0","plugins":[{"name":"huawei","models":["host"]}]}`),
	)
	register := ts.URL + "/api/v1/plugin/discovery:register"
	for _, req := range []string{
		`{"group":"notify","fileName":"acme-notify","sha256":"` + sha + `"}`,
		`{"group":"cmdb","fileName":"collector","sha256":"` + cmdbSHA + `"}`,
	} {
		if code, body := doRequestWithToken(t, http.MethodPost, register, bearer, req); code != http.StatusOK {
			t.Fatalf("register bundle %s: status = %d body = %s", req, code, body)
		}
	}

	// 可用的渠道插件：只有 notify 分组的，按插件名升序。
	code, body = doRequestWithToken(t, http.MethodGet, plugins, bearer, "")
	if code != http.StatusOK || strings.Contains(body, "huawei") {
		t.Fatalf("list channel plugins: status = %d body = %s", code, body)
	}
	body = strings.ReplaceAll(body, ", ", ",") // protojson 的键间空白不稳定
	sms, voice := strings.Index(body, `{"name":"sms_acme","title":"ACME 短信","enabled":true}`), strings.Index(body, `"name":"voice_acme"`)
	if sms < 0 || voice < 0 || sms > voice {
		t.Fatalf("list channel plugins body = %s, want sms_acme then voice_acme", body)
	}

	// 创建插件渠道并读回：类型、插件名、内层配置；凭据不回显。
	code, body = doRequestWithToken(t, http.MethodPost, channels, bearer, create)
	if code != http.StatusOK {
		t.Fatalf("create plugin channel: status = %d body = %s", code, body)
	}
	id := jsonField(t, body, "channel", "id")
	code, body = doRequestWithToken(t, http.MethodGet, channels+"/"+id, bearer, "")
	if code != http.StatusOK {
		t.Fatalf("get plugin channel: status = %d body = %s", code, body)
	}
	for _, want := range []string{`"type":"NOTIFY_CHANNEL_TYPE_PLUGIN"`, `"plugin":"sms_acme"`, `"sign":"ops"`, `"retries":3`, `"enabled":true`} {
		if !strings.Contains(body, want) {
			t.Fatalf("get plugin channel body %s missing %s", body, want)
		}
	}
	if strings.Contains(body, "token") || strings.Contains(body, "sign-key") {
		t.Fatalf("get plugin channel leaked a secret: %s", body)
	}
	code, body = doRequestWithToken(t, http.MethodGet, channels+"?page=1&page_size=10&type=NOTIFY_CHANNEL_TYPE_PLUGIN", bearer, "")
	if code != http.StatusOK || !strings.Contains(body, `"total":"1"`) || !strings.Contains(body, id) {
		t.Fatalf("list plugin channels: status = %d body = %s", code, body)
	}

	// 边界校验：插件名不合规 / 没带任何配置分支 → 400；cmdb 分组的插件不能当渠道插件。
	for name, req := range map[string]string{
		"bad plugin name": `{"type":"NOTIFY_CHANNEL_TYPE_PLUGIN","name":"x","plugin":{"plugin":"SMS-Acme"}}`,
		"no detail":       `{"type":"NOTIFY_CHANNEL_TYPE_PLUGIN","name":"x"}`,
		"cmdb plugin":     `{"type":"NOTIFY_CHANNEL_TYPE_PLUGIN","name":"x","plugin":{"plugin":"huawei"}}`,
		"wrong branch":    `{"type":"NOTIFY_CHANNEL_TYPE_PLUGIN","name":"x","robot":{}}`,
	} {
		if code, body := doRequestWithToken(t, http.MethodPost, channels, bearer, req); code != http.StatusBadRequest {
			t.Fatalf("create plugin channel (%s): status = %d body = %s, want 400", name, code, body)
		}
	}
	// 更新：内层配置可改，插件名不可改。
	code, body = doRequestWithToken(t, http.MethodPut, channels+"/"+id, bearer, `{"plugin":{"plugin":"sms_acme","config":{"sign":"sre"}}}`)
	if code != http.StatusOK || !strings.Contains(body, `"sign":"sre"`) || strings.Contains(body, "retries") {
		t.Fatalf("update plugin channel config: status = %d body = %s", code, body)
	}
	code, body = doRequestWithToken(t, http.MethodPut, channels+"/"+id, bearer, `{"plugin":{"plugin":"voice_acme"}}`)
	if code != http.StatusBadRequest || !strings.Contains(body, "NOTIFY_CHANNEL_CONFIG_INVALID") {
		t.Fatalf("change the plugin of a plugin channel: status = %d body = %s, want 400", code, body)
	}

	// 内置渠道类型照常创建。
	code, body = doRequestWithToken(t, http.MethodPost, channels, bearer,
		`{"type":"NOTIFY_CHANNEL_TYPE_WEBHOOK","name":"hook","webhook":{"url":"https://hooks.example.com/x","method":"POST"}}`)
	if code != http.StatusOK || !strings.Contains(body, `"type":"NOTIFY_CHANNEL_TYPE_WEBHOOK"`) {
		t.Fatalf("create webhook channel: status = %d body = %s", code, body)
	}
}
