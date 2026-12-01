package notifycontract

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// 渠道插件（kit/pluginhost 的 notify 分组）的契约。渠道类型为 ChannelTypePlugin 的渠道由管道交给它的
// 配置里指名的插件发送；内置渠道（邮件 / webhook / 群机器人）不经过这里。

// ChannelTypePlugin 由渠道插件发送的渠道类型。具体是哪个插件记在渠道配置里（PluginChannelConfig.Plugin）：
// 渠道类型本身不随插件变化，模板、订阅、限流缺省值这些按类型分的维度都把全部插件渠道看作一类。
const ChannelTypePlugin = "plugin"

// PluginMethodSend 发送方法名。
const PluginMethodSend = "send"

// PluginChannelConfigMaxBytes 插件渠道配置（JSON 对象）的字节上限。
const PluginChannelConfigMaxBytes = 64 << 10

// ErrPluginChannelConfigInvalid 插件渠道配置不合法。
var ErrPluginChannelConfigInvalid = errors.New("notifycontract: invalid plugin channel config")

type (
	// PluginChannelConfig notify_channel.config（type=plugin）。
	PluginChannelConfig struct {
		// Plugin 插件名（登记在 notify 分组下的 plugin_item.name）。
		Plugin string `json:"plugin"`
		// Config 插件自己定义的渠道配置（JSON 对象；不含凭据）。
		Config json.RawMessage `json:"config"`
	}

	// PluginSendRequest 发送请求。
	PluginSendRequest struct {
		Channel PluginSendChannel `json:"channel"`
		// Secret / SignSecret 渠道的凭据与签名密钥明文（可空）：只在这一次调用里传给插件，插件不得落盘或写日志。
		Secret     string            `json:"secret,omitempty"`
		SignSecret string            `json:"sign_secret,omitempty"`
		Message    PluginSendMessage `json:"message"`
	}

	// PluginSendChannel 发送用到的渠道信息。
	PluginSendChannel struct {
		ID    string `json:"id"`
		Name  string `json:"name"`
		BizID string `json:"biz_id"`
		// Config 渠道配置（PluginChannelConfig.Config）。
		Config json.RawMessage `json:"config"`
	}

	// PluginSendMessage 已渲染的待发送消息。
	PluginSendMessage struct {
		EventID   string `json:"event_id"`
		EventType string `json:"event_type"`
		Severity  int32  `json:"severity"`
		Title     string `json:"title"`
		Subject   string `json:"subject"`
		Body      string `json:"body"`
		// Format 正文格式：text / markdown / html / card（模板的输出格式原样给出，插件按自己的能力处理）。
		Format string `json:"format"`
		// Recipient 收件标识：路由里配置的固定收件、订阅者的目标，或 "$bot"（没有指定收件，
		// 发到渠道配置决定的缺省目标）。
		Recipient string `json:"recipient"`
		// SendKey 幂等键：同一条消息的重试带同一个键，对端支持去重时应当带上。
		SendKey string `json:"send_key"`
		// Payload 事件的原始载荷（JSON；可空）。
		Payload json.RawMessage `json:"payload,omitempty"`
	}

	// PluginSendResponse 发送响应。发送失败有两种等价的表达：返回 OK=false 的响应，或让处理函数返回错误
	// （kit/plugin.Error，Retryable 表示能否重试）；需要给出重试间隔时用前者。
	PluginSendResponse struct {
		// OK 是否已送达对端。
		OK bool `json:"ok"`
		// ProviderMsgID 对端返回的消息标识（可空）。
		ProviderMsgID string `json:"provider_msg_id,omitempty"`
		// Error 失败原因（OK=false 时）。
		Error string `json:"error,omitempty"`
		// Retryable 失败能否重试：超时、连接错误、对端 5xx / 限流为 true；地址错误、内容非法、鉴权失败为 false
		// （不可重试的失败直接进死信）。
		Retryable bool `json:"retryable,omitempty"`
		// RetryAfterMS 对端建议的重试间隔（毫秒；0 = 无建议），仅 Retryable 时有意义。
		RetryAfterMS int64 `json:"retry_after_ms,omitempty"`
	}
)

// ValidatePluginChannelConfig 校验插件自己定义的那部分渠道配置：必须是 JSON 对象且不超过
// PluginChannelConfigMaxBytes，返回去掉多余空白的规范形式。结构由插件自己解释，这里不看键。
// 空（未提供）按空对象处理。
func ValidatePluginChannelConfig(raw []byte) ([]byte, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return []byte("{}"), nil
	}
	if len(raw) > PluginChannelConfigMaxBytes {
		return nil, fmt.Errorf("%w: config is larger than %d bytes", ErrPluginChannelConfigInvalid, PluginChannelConfigMaxBytes)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return nil, fmt.Errorf("%w: config must be a JSON object", ErrPluginChannelConfigInvalid)
	}
	var out bytes.Buffer
	if err := json.Compact(&out, raw); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrPluginChannelConfigInvalid, err)
	}
	return out.Bytes(), nil
}
