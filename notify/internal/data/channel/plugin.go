package channel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/lanyulei/reborn/backend/kit/notifycontract"
	"github.com/lanyulei/reborn/backend/kit/plugin"
	"github.com/lanyulei/reborn/backend/kit/pluginhost"
	"github.com/lanyulei/reborn/backend/notify/internal/biz"
)

// PluginSender 插件渠道的适配器：把发送交给渠道配置里指名的插件（kit/pluginhost 的 notify 分组）。
// 调用契约见 kit/notifycontract 的 Plugin* 类型。
type PluginSender struct {
	// call 调用本实例加载的插件；nil = 本实例没有启用插件运行时。
	call func(ctx context.Context, name, method string, req []byte) ([]byte, error)
}

// NewPluginSender new a PluginSender；host 为 nil（未启用插件运行时）时每次发送都报 biz.ErrChannelNotReady。
func NewPluginSender(host *pluginhost.Host) *PluginSender {
	if host == nil {
		return &PluginSender{}
	}
	return &PluginSender{call: host.Call}
}

// Supports implements biz.ChannelSender.
func (s *PluginSender) Supports(channelType string) bool { return channelType == biz.ChannelTypePlugin }

// Send implements biz.ChannelSender。失败的归类：
//   - 插件在本实例上没有加载 / 已停用，或本实例没有插件运行时 → biz.ErrChannelNotReady（任务放回，不计尝试）；
//   - 插件进程不可用（崩溃、退避中）、调用超时 → 可重试（反映渠道健康，计入熔断）；
//   - 插件明确返回的失败 → 按它给的 retryable；
//   - 请求 / 响应过大、响应不是约定的格式 → 不可重试（重试也是同样的结果）。
func (s *PluginSender) Send(ctx context.Context, ch *biz.Channel, msg biz.RenderedMessage) (biz.SendResult, error) {
	if ch.Plugin == nil || ch.Plugin.Plugin == "" {
		return biz.SendResult{}, errors.New("plugin channel has no plugin configured")
	}
	if s.call == nil {
		return biz.SendResult{}, fmt.Errorf("%w: the plugin runtime is not enabled on this instance", biz.ErrChannelNotReady)
	}
	name := ch.Plugin.Plugin
	payload := json.RawMessage(msg.Payload)
	if !json.Valid(payload) {
		payload = nil // 载荷不是合法 JSON 时不带：不让一条怪事件拖垮整次发送
	}
	// 凭据就是要交给插件的：请求只经本机 unix socket 进插件进程，不落盘、不进日志。
	body, err := json.Marshal(notifycontract.PluginSendRequest{ //nolint:gosec // 见上：凭据是这次调用的入参
		Channel:    notifycontract.PluginSendChannel{ID: ch.ID, Name: ch.Name, BizID: ch.BizID, Config: ch.Plugin.Config},
		Secret:     ch.Secret,
		SignSecret: ch.SignSecret,
		Message: notifycontract.PluginSendMessage{
			EventID: msg.EventID, EventType: msg.EventType, Severity: msg.Severity, Title: msg.Title,
			Subject: msg.Subject, Body: msg.Body, Format: msg.Format, Recipient: msg.Recipient, SendKey: msg.SendKey,
			Payload: payload,
		},
	})
	if err != nil {
		return biz.SendResult{}, fmt.Errorf("encode plugin request: %w", err)
	}
	// 凭据随每次调用传给插件：声明为敏感值，插件若把它打到输出里或带进错误信息，宿主会换成星号
	// （错误信息会落进投递明细与死信）。
	out, err := s.call(plugin.WithSecrets(ctx, ch.Secret, ch.SignSecret), name, notifycontract.PluginMethodSend, body)
	if err != nil {
		return classifyPluginError(name, err)
	}
	var resp notifycontract.PluginSendResponse
	if err := json.Unmarshal(out, &resp); err != nil {
		return biz.SendResult{}, fmt.Errorf("plugin %s returned a malformed response: %w", name, err)
	}
	if !resp.OK {
		reason := resp.Error
		if reason == "" {
			reason = "plugin reported a failure without a reason"
		}
		return biz.SendResult{
			Retryable: resp.Retryable,
			// 插件给的重试间隔夹在 [0, 一天]：负数与大到溢出的值都不往下传（发送器另按自己的退避上限封顶）。
			RetryAfter: time.Duration(min(max(resp.RetryAfterMS, 0), 24*60*60*1000)) * time.Millisecond,
		}, fmt.Errorf("plugin %s: %s", name, reason)
	}
	return biz.SendResult{ProviderMsgID: resp.ProviderMsgID}, nil
}

// classifyPluginError 把插件调用的错误归类成发送结果。
func classifyPluginError(name string, err error) (biz.SendResult, error) {
	var pe *plugin.Error
	switch {
	case errors.Is(err, plugin.ErrNotFound), errors.Is(err, plugin.ErrDisabled):
		return biz.SendResult{}, fmt.Errorf("%w: plugin %s: %v", biz.ErrChannelNotReady, name, err)
	case errors.As(err, &pe):
		return biz.SendResult{Retryable: pe.Retryable}, fmt.Errorf("plugin %s: %w", name, err)
	case errors.Is(err, plugin.ErrTooLarge):
		return biz.SendResult{}, fmt.Errorf("plugin %s: %w", name, err)
	case errors.Is(err, plugin.ErrUnavailable), errors.Is(err, plugin.ErrTimeout),
		errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled), errors.Is(err, plugin.ErrClosed):
		return biz.SendResult{Retryable: true}, fmt.Errorf("plugin %s: %w", name, err)
	}
	// 其余（连接层的意外错误）：按可重试处理，与内置渠道对网络错误的口径一致。
	return biz.SendResult{Retryable: true}, fmt.Errorf("plugin %s: %w", name, err)
}
