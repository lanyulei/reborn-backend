package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

func pluginChannel() *biz.Channel {
	return &biz.Channel{
		ID: "ch-1", BizID: "default", Type: biz.ChannelTypePlugin, Name: "slack", Enabled: true,
		Plugin: &biz.PluginChannelConfig{Plugin: "slack_webhook", Config: json.RawMessage(`{"channel":"#ops"}`)},
		Secret: "hook-token-123", SignSecret: "sign-key-456",
	}
}

func pluginMessage() biz.RenderedMessage {
	return biz.RenderedMessage{
		EventID: "e1", BizID: "default", EventType: "monitor.alert.firing", Severity: 2, Title: "CPU high",
		Subject: "S", Body: "B", Format: notifycontract.TemplateFormatMarkdown, Payload: []byte(`{"host":"web-1"}`),
		Recipient: "$bot", SendKey: "k-1",
	}
}

// recordingCall 记录一次调用并返回预设的结果。
type recordingCall struct {
	name, method string
	req          notifycontract.PluginSendRequest
	secrets      []string
	out          []byte
	err          error
	calls        int
}

func (r *recordingCall) call(ctx context.Context, name, method string, body []byte) ([]byte, error) {
	r.calls++
	r.name, r.method, r.secrets = name, method, plugin.Secrets(ctx)
	r.req = notifycontract.PluginSendRequest{}
	if err := json.Unmarshal(body, &r.req); err != nil {
		return nil, err
	}
	return r.out, r.err
}

func TestPluginSender_SendsTheContractRequest(t *testing.T) {
	rec := &recordingCall{out: []byte(`{"ok":true,"provider_msg_id":"m-42"}`)}
	s := &PluginSender{call: rec.call}
	if !s.Supports(biz.ChannelTypePlugin) || s.Supports(biz.ChannelTypeEmail) || s.Supports(biz.ChannelTypeWebhook) {
		t.Fatal("the plugin sender must support exactly the plugin channel type")
	}
	res, err := s.Send(context.Background(), pluginChannel(), pluginMessage())
	if err != nil || res.ProviderMsgID != "m-42" || res.Retryable {
		t.Fatalf("Send() = %+v, %v", res, err)
	}
	if rec.name != "slack_webhook" || rec.method != notifycontract.PluginMethodSend {
		t.Fatalf("called %s.%s", rec.name, rec.method)
	}
	want := notifycontract.PluginSendRequest{
		Channel: notifycontract.PluginSendChannel{ID: "ch-1", Name: "slack", BizID: "default", Config: json.RawMessage(`{"channel":"#ops"}`)},
		Secret:  "hook-token-123", SignSecret: "sign-key-456",
		Message: notifycontract.PluginSendMessage{
			EventID: "e1", EventType: "monitor.alert.firing", Severity: 2, Title: "CPU high", Subject: "S", Body: "B",
			Format: "markdown", Recipient: "$bot", SendKey: "k-1", Payload: json.RawMessage(`{"host":"web-1"}`),
		},
	}
	got, _ := json.Marshal(rec.req) //nolint:gosec // 测试里比对请求内容，凭据是假的
	exp, _ := json.Marshal(want)    //nolint:gosec // 同上
	if string(got) != string(exp) {
		t.Fatalf("request = %s\nwant     %s", got, exp)
	}
	// 凭据声明为敏感值：插件的输出与错误信息里会被脱敏。
	if len(rec.secrets) != 2 || rec.secrets[0] != "hook-token-123" || rec.secrets[1] != "sign-key-456" {
		t.Fatalf("secrets declared = %v", rec.secrets)
	}

	// 载荷不是合法 JSON：不带载荷，照常发送。
	msg := pluginMessage()
	msg.Payload = []byte(`{"broken":`)
	if _, err := s.Send(context.Background(), pluginChannel(), msg); err != nil || rec.req.Message.Payload != nil {
		t.Fatalf("invalid payload: %v, payload %s", err, rec.req.Message.Payload)
	}
}

func TestPluginSender_ClassifiesFailures(t *testing.T) {
	cases := map[string]struct {
		out        string
		err        error
		notReady   bool
		retryable  bool
		retryAfter time.Duration
		mention    string
	}{
		"plugin reports retryable failure": {out: `{"ok":false,"error":"rate limited","retryable":true,"retry_after_ms":1500}`, retryable: true, retryAfter: 1500 * time.Millisecond, mention: "rate limited"},
		"plugin reports permanent failure": {out: `{"ok":false,"error":"channel_not_found"}`, mention: "channel_not_found"},
		"failure without a reason":         {out: `{"ok":false}`, mention: "without a reason"},
		"negative retry_after is ignored":  {out: `{"ok":false,"error":"x","retryable":true,"retry_after_ms":-5}`, retryable: true, mention: "x"},
		"malformed response":               {out: `{"ok":`, mention: "malformed response"},
		"handler error, retryable":         {err: &plugin.Error{Code: "upstream", Message: "503", Retryable: true}, retryable: true, mention: "503"},
		"handler error, permanent":         {err: &plugin.Error{Code: "auth", Message: "invalid token"}, mention: "invalid token"},
		"plugin not loaded here":           {err: fmt.Errorf("%w: slack_webhook", plugin.ErrNotFound), notReady: true},
		"plugin disabled":                  {err: fmt.Errorf("%w: bundle chat_pack", plugin.ErrDisabled), notReady: true},
		"process unavailable":              {err: fmt.Errorf("%w: backing off", plugin.ErrUnavailable), retryable: true},
		"call timeout":                     {err: fmt.Errorf("%w: slack_webhook after 2.5s", plugin.ErrTimeout), retryable: true},
		"send deadline":                    {err: context.DeadlineExceeded, retryable: true},
		"message too large":                {err: fmt.Errorf("%w: response", plugin.ErrTooLarge)},
		"unexpected transport error":       {err: errors.New("broken pipe"), retryable: true},
	}
	for name, tc := range cases {
		rec := &recordingCall{out: []byte(tc.out), err: tc.err}
		res, err := (&PluginSender{call: rec.call}).Send(context.Background(), pluginChannel(), pluginMessage())
		if err == nil {
			t.Errorf("%s: must fail", name)
			continue
		}
		if errors.Is(err, biz.ErrChannelNotReady) != tc.notReady {
			t.Errorf("%s: not-ready = %v, want %v (%v)", name, !tc.notReady, tc.notReady, err)
		}
		if res.Retryable != tc.retryable || res.RetryAfter != tc.retryAfter || res.ProviderMsgID != "" {
			t.Errorf("%s: result = %+v, want retryable=%v retryAfter=%v", name, res, tc.retryable, tc.retryAfter)
		}
		if tc.mention != "" && !strings.Contains(err.Error(), tc.mention) {
			t.Errorf("%s: error %q does not mention %q", name, err, tc.mention)
		}
	}
}

func TestPluginSender_WithoutRuntimeOrConfig(t *testing.T) {
	// 本实例没有启用插件运行时：不是渠道的问题，任务留给别的实例。
	if _, err := NewPluginSender(nil).Send(context.Background(), pluginChannel(), pluginMessage()); !errors.Is(err, biz.ErrChannelNotReady) {
		t.Fatalf("without a runtime: %v", err)
	}
	// 渠道没有插件配置（配置损坏）：确定性失败，不调用插件。
	rec := &recordingCall{}
	ch := pluginChannel()
	ch.Plugin = nil
	res, err := (&PluginSender{call: rec.call}).Send(context.Background(), ch, pluginMessage())
	if err == nil || errors.Is(err, biz.ErrChannelNotReady) || res.Retryable || rec.calls != 0 {
		t.Fatalf("channel without plugin config: %+v, %v (calls %d)", res, err, rec.calls)
	}
}

// 汇总适配器：插件渠道有适配器，内置渠道的分派不受影响。
func TestMuxIncludesPluginSender(t *testing.T) {
	mux := NewMux(NewPluginSender(nil), netguard.Policy{})
	for _, typ := range []string{biz.ChannelTypeEmail, biz.ChannelTypeWebhook, biz.ChannelTypeDingtalk, biz.ChannelTypeWecom, biz.ChannelTypeFeishu, biz.ChannelTypePlugin} {
		if !mux.Supports(typ) {
			t.Errorf("mux does not support %s", typ)
		}
	}
	if mux.Supports("telepathy") {
		t.Error("mux supports an unknown type")
	}
}
