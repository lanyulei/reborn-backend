package biz

import (
	"context"
	"errors"
	"time"
)

// RenderedMessage 已渲染的待发送消息（渠道适配器入参）。
type RenderedMessage struct {
	EventID   string
	BizID     string
	EventType string
	Severity  int32
	Title     string
	Subject   string
	Body      string
	// Format 生效输出格式（notifycontract.TemplateFormat*，已按渠道降级）：email html 走
	// multipart/alternative；机器人 card 走卡片消息；其余按各渠道既有格式。
	Format    string
	Payload   []byte
	Recipient string
	SendKey   string
	Agg       *AggContext
	// DispatchID 发送任务 ID（短信 / 语音渠道把它带给供应商，回执凭它对回任务）。
	DispatchID string
	// EventTime 事件产生时间。
	EventTime time.Time
}

// SendResult 适配器返回：ProviderMsgID 渠道侧标识（可空）；Retryable=false
// 表示确定性失败（地址缺失/4xx/签名错）→ 立即死信。
type SendResult struct {
	ProviderMsgID string
	Retryable     bool
	// RetryAfter 对端建议的重试间隔（HTTP Retry-After；0 = 无建议），仅 Retryable 时有意义。
	RetryAfter time.Duration
	// Uncertain 请求已经发给对端但没拿到应答（超时 / 连接中断）：发没发出去不确定。只有「重复一次比漏一次更糟」的
	// 渠道（语音外呼）会置它——此时 Retryable 为 false（不自动重试，进死信等人处理），但仍计入渠道健康（熔断）。
	Uncertain bool
}

// ChannelSender 渠道适配器窄接口（设计 §4.6）：biz 定义，data/channel 实现；
// 单次调用须在 ctx 超时内返回（出站 ≤3s）。
type ChannelSender interface {
	// Supports 报告是否支持该渠道类型。
	Supports(channelType string) bool
	// Send 发送；err 非 nil 时按 Retryable 决定重试或死信。
	Send(ctx context.Context, ch *Channel, msg RenderedMessage) (SendResult, error)
}

// ErrChannelTypeUnsupported 渠道类型无适配器（P1 仅 email/webhook）→ 不可重试。
var ErrChannelTypeUnsupported = errors.New("channel type not supported by this pipeline build")

// ErrChannelNotReady 本实例眼下发不了这个渠道，但渠道本身没有问题（插件渠道：对应的插件在本实例上
// 还没加载或已停用）。适配器返回它时，发送方把任务放回、不计尝试次数、不计入熔断，并让本实例暂时
// 不再领这个渠道的任务——留给做得了的实例，或等本实例把插件加载好。
var ErrChannelNotReady = errors.New("channel is not ready on this instance")

// PluginSyncer 把本实例加载的渠道插件对齐到登记表一次，返回生效的变更数（data 层以 kit/pluginhost 实现）。
// 未启用插件运行时的部署里没有它。
type PluginSyncer interface {
	Sync(ctx context.Context) (int, error)
}

// SenderMux 按类型分派到适配器集合。
type SenderMux struct {
	senders []ChannelSender
}

// NewSenderMux new a SenderMux.
func NewSenderMux(senders ...ChannelSender) *SenderMux {
	return &SenderMux{senders: senders}
}

// Supports implements ChannelSender.
func (m *SenderMux) Supports(channelType string) bool {
	for _, s := range m.senders {
		if s.Supports(channelType) {
			return true
		}
	}
	return false
}

// Send implements ChannelSender。
func (m *SenderMux) Send(ctx context.Context, ch *Channel, msg RenderedMessage) (SendResult, error) {
	for _, s := range m.senders {
		if s.Supports(ch.Type) {
			return s.Send(ctx, ch, msg)
		}
	}
	return SendResult{Retryable: false}, ErrChannelTypeUnsupported
}
