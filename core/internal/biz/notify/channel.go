// Package biz 承载通知域业务核心：领域模型、仓储接口（依赖倒置）与用例。
// 本包禁止 import 传输层与任何存储驱动（depguard 构建期强制）。
package biz

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/lanyulei/reborn/backend/kit/netguard"
	"github.com/lanyulei/reborn/backend/kit/notifycontract"

	notifyv1 "github.com/lanyulei/reborn/backend/core/api/notify/v1"
	"github.com/lanyulei/reborn/backend/kit/idgen"
	"github.com/lanyulei/reborn/backend/kit/operator"
	"github.com/lanyulei/reborn/backend/kit/paging"
	"github.com/lanyulei/reborn/backend/kit/pluginhost/contract"

	"github.com/go-kratos/kratos/v3/errors"
)

// 渠道类型常量（落库字符串；与 api NotifyChannelType 枚举一一对应，service 层转换）。
const (
	// ChannelTypeEmail 邮件（SMTP）。
	ChannelTypeEmail = notifycontract.ChannelTypeEmail
	// ChannelTypeWebhook 通用 Webhook（仅 HTTPS）。
	ChannelTypeWebhook = notifycontract.ChannelTypeWebhook
	// ChannelTypeDingtalk 钉钉群机器人。
	ChannelTypeDingtalk = notifycontract.ChannelTypeDingtalk
	// ChannelTypeWecom 企业微信群机器人。
	ChannelTypeWecom = notifycontract.ChannelTypeWecom
	// ChannelTypeFeishu 飞书群机器人。
	ChannelTypeFeishu = notifycontract.ChannelTypeFeishu
	// ChannelTypePlugin 渠道插件：由登记在插件管理 notify 分组下的插件发送。全部插件渠道的类型都是这个
	// 字面量，具体是哪个插件记在配置里（PluginChannelConfig.Plugin）。
	ChannelTypePlugin = notifycontract.ChannelTypePlugin
	// ChannelTypeSMS 短信（阿里云 / 腾讯云）。
	ChannelTypeSMS = notifycontract.ChannelTypeSMS
	// ChannelTypeVoice 语音电话（阿里云 / 腾讯云的语音通知）。
	ChannelTypeVoice = notifycontract.ChannelTypeVoice
)

// TelecomConfig 短信 / 语音渠道配置（type=sms / voice）。
type TelecomConfig = notifycontract.TelecomConfig

// TelecomParam 供应商模板的一个变量。
type TelecomParam = notifycontract.TelecomParam

// IsTelecomChannel 报告渠道类型是否是短信 / 语音。
func IsTelecomChannel(channelType string) bool { return notifycontract.IsTelecomChannel(channelType) }

// DefaultBizID 默认业务租户标识。
const DefaultBizID = notifycontract.DefaultBizID

// EmailConfig 等 jsonb 列结构是与管道共享的数据契约（kit/notifycontract，json 标签即
// 落库 schema；两端同时发布）。
type EmailConfig = notifycontract.EmailConfig

// WebhookConfig Webhook 渠道配置（type=webhook）。
type WebhookConfig = notifycontract.WebhookConfig

// DefaultWebhookTimeoutS 是 webhook 出站超时缺省值（秒）：入参未指定时由
// service 层补齐后落库，保证管道侧总能拿到 1-10 范围内的确定超时。
const DefaultWebhookTimeoutS int32 = 5

// RobotConfig 群机器人渠道配置（type=dingtalk/wecom/feishu）。
type RobotConfig = notifycontract.RobotConfig

// PluginChannelConfig 渠道插件配置（type=plugin）：插件名 + 插件自己定义的 JSON 对象。
type PluginChannelConfig = notifycontract.PluginChannelConfig

// ChannelConfig 类型化渠道配置：恰好一个分支非 nil，且须与渠道 type 匹配
// （email→Email、webhook→Webhook、三类群机器人→Robot、plugin→Plugin、sms / voice→Telecom）。
type ChannelConfig struct {
	Email   *EmailConfig
	Webhook *WebhookConfig
	Robot   *RobotConfig
	Plugin  *PluginChannelConfig
	Telecom *TelecomConfig
}

// RateLimit 令牌桶限流参数；QPS=0 表示不限。
type RateLimit = notifycontract.RateLimit

// Channel 渠道领域模型（DO）；与 proto 实体、data 层 PO 显式转换，禁止跨层直传。
// 一行渠道 = 一个可独立发送/限流/启停的端点实例。Secret 仅在写入链路携带明文
// （data 层 AES-256-GCM 加密落库），任何读路径不回填。
type Channel struct {
	ID         string
	BizID      string
	Type       string
	Name       string
	Config     *ChannelConfig
	Secret     string
	SignSecret string // 机器人签名密钥（钉钉加签 / 飞书签名校验；插件渠道原样交给插件；语音渠道是供应商回调令牌）；仅 dingtalk/feishu/plugin/voice；只写不读
	// HasSignSecret 是否已配置签名密钥 / 回调令牌（读路径回填；密钥本身不读出）。
	HasSignSecret bool
	RateLimit     RateLimit
	Enabled       bool
	CreateTime    time.Time
	UpdateTime    time.Time
}

// ChannelFilter 渠道列表过滤条件；指针为 nil 表示不过滤。
type ChannelFilter struct {
	BizID   string // 空 = 不过滤（受限用户由 service 层强制携带）
	Keyword string
	Type    *string
	Enabled *bool
}

// ChannelUpdate 渠道部分更新；nil 字段不更新（Type 不可改；Secret 不传=保留旧密文）。
type ChannelUpdate struct {
	Name       *string
	Config     *ChannelConfig
	RateLimit  *RateLimit
	Enabled    *bool
	Secret     *string
	SignSecret *string // nil=保留；非空=轮换；空串=清除（停用签名）
}

// 通知域哨兵错误：reason 与 api/notify/v1 的 ErrorReason 枚举对齐。
var (
	// ErrChannelNotFound 目标渠道不存在。
	ErrChannelNotFound = errors.NotFound(notifyv1.ErrorReason_NOTIFY_CHANNEL_NOT_FOUND.String(), "channel not found")
	// ErrChannelNameExists 同 biz 内渠道名已被占用（未删除行）。
	ErrChannelNameExists = errors.Conflict(notifyv1.ErrorReason_NOTIFY_CHANNEL_NAME_EXISTS.String(), "channel name already exists")
	// ErrChannelConfigInvalid 渠道配置不合法（type 与 config 结构不匹配 / 必需 secret 缺失）。
	ErrChannelConfigInvalid = errors.BadRequest(notifyv1.ErrorReason_NOTIFY_CHANNEL_CONFIG_INVALID.String(), "invalid channel config")
	// ErrChannelSecretUnavailable 凭据加密主密钥未配置，无法落库带 secret 的渠道。
	ErrChannelSecretUnavailable = errors.New(500, notifyv1.ErrorReason_NOTIFY_SECRET_UNAVAILABLE.String(), "notify master key unavailable")
	// ErrChannelDisabled 目标渠道已停用（停用实例被路由跳过，连通性测试
	// 无意义）。
	ErrChannelDisabled = errors.Conflict(notifyv1.ErrorReason_NOTIFY_CHANNEL_DISABLED.String(), "channel disabled")
	// ErrChannelInUse 渠道仍被未删除路由引用，须先解绑；否则路由携带悬挂
	// channel_id 被管道静默跳过，通知"看起来配了、实际不发"。
	ErrChannelInUse = errors.Conflict(notifyv1.ErrorReason_NOTIFY_CHANNEL_IN_USE.String(), "channel is referenced by routes")
	// ErrChannelTestTooFrequent 同一渠道连通性测试间隔小于 TestEventCooldown。
	ErrChannelTestTooFrequent = errors.New(429, notifyv1.ErrorReason_NOTIFY_TEST_TOO_FREQUENT.String(), "test event too frequent for channel")
)

// TestEventCooldown 同一渠道两次连通性测试的最小间隔：测试事件真实投递到
// 收件人，不节流即成免费发信口。进程内状态（见 cooldown）。
const TestEventCooldown = 10 * time.Second

// WebhookHeaderMask Get/List 回显 webhook 请求头取值时的掩码：请求头取值一律按只写处理（自定义头
// 常用来放令牌，键名黑名单挡不住 X-Token 之类的变体），更新时取值为空或等于掩码表示保留原值。
// 取值本身仍明文存在 config 列里——管道发送时原样取用，这是与管道共享的数据契约（kit/notifycontract
// WebhookConfig），改为密文落库须管道同步改为解密后再发，暂不引入。
const WebhookHeaderMask = "******"

// RobotTestRecipient 群机器人渠道的隐含收件标识（目标群由实例 secret 决定；与管道
// recipient.go 的 robotTarget 同一字面量）。
const RobotTestRecipient = "$bot"

// ChannelReferenceChecker 渠道引用窄接口（路由仓储实现）：删除渠道前确认无未删除路由绑定它；
// 连通性测试时取绑定路由的固定收件人（测试事件只允许发给这些人与操作者自己）。
type ChannelReferenceChecker interface {
	CountRoutesUsingChannel(ctx context.Context, channelID string) (int64, error)
	// FixedRecipientsOfChannel 未删除路由中绑定该渠道的 recipient_policy.fixed 并集（去重；无则空）。
	FixedRecipientsOfChannel(ctx context.Context, channelID string) ([]string, error)
}

// PluginCatalog 跨域窄接口（插件登记域实现）：通知渠道插件的登记情况。
type PluginCatalog interface {
	// ChannelPluginRegistered 报告 name 是否是登记在 notify 分组下的插件名。
	ChannelPluginRegistered(ctx context.Context, name string) (bool, error)
	// ChannelPlugins 列出登记在 notify 分组下的全部渠道插件，按插件名升序。
	ChannelPlugins(ctx context.Context) ([]ChannelPlugin, error)
}

// ChannelPlugin 一个已登记的渠道插件（notify 分组）。
type ChannelPlugin struct {
	// Name 插件名：插件渠道的 PluginChannelConfig.Plugin 取它。
	Name string
	// Title 展示名。
	Title string
	// Enabled 所属插件包是否启用。
	Enabled bool
}

// PluginUsageRepo 渠道对插件的引用情况（渠道仓储实现；插件登记域删除插件前据此判定）。
type PluginUsageRepo interface {
	// PluginsInUse 返回 names 中仍被未删除渠道引用的那些插件名（去重、升序）。
	PluginsInUse(ctx context.Context, names []string) ([]string, error)
}

// ReservedPluginName 报告 name 是否被渠道类型字面量占用：渠道插件不能叫这些名字（内置渠道类型与
// "plugin" 本身），否则「渠道类型」与「插件名」在界面、日志里无法区分。
func ReservedPluginName(name string) bool {
	switch name {
	case ChannelTypeEmail, ChannelTypeWebhook, ChannelTypeDingtalk, ChannelTypeWecom, ChannelTypeFeishu, ChannelTypePlugin,
		ChannelTypeSMS, ChannelTypeVoice:
		return true
	}
	return false
}

// ChannelPluginGone 创建插件渠道时插件已不在登记表里（校验之后、落库之前被并发删除）。
func ChannelPluginGone(name string) error {
	return fmt.Errorf("%w: plugin %q is no longer registered", ErrChannelConfigInvalid, name)
}

// ChannelRepo 渠道仓储接口，由 data 层实现（依赖倒置）。
type ChannelRepo interface {
	// CreateChannel 创建渠道；同 biz 未删除行内重名返回 ErrChannelNameExists；插件渠道落库时插件
	// 已不在登记表里返回 ChannelPluginGone。
	CreateChannel(ctx context.Context, ch *Channel) error
	// UpdateChannel 按 ID 部分更新未删除渠道；不存在返回 ErrChannelNotFound；
	// Secret 为 nil 时保留旧密文。
	UpdateChannel(ctx context.Context, id string, upd ChannelUpdate) error
	// DeleteChannel 软删渠道（名称可复用）；不存在返回 ErrChannelNotFound。
	DeleteChannel(ctx context.Context, id string) error
	// GetChannel 按 ID 查询未删除渠道（不含 secret）；不存在返回 ErrChannelNotFound。
	GetChannel(ctx context.Context, id string) (*Channel, error)
	// ChannelBiz 按 ID 取渠道所属 biz；已软删的渠道同样返回（任务 / 死信按所属渠道的 biz 判数据范围，
	// 渠道删掉之后其保留期内的任务、未处理完的死信仍要能查看与重放）。不存在返回 ErrChannelNotFound。
	ChannelBiz(ctx context.Context, id string) (string, error)
	// ListChannelsByIDs 按 ID 集合单条查询未删除渠道（不含 secret；缺失的 ID
	// 不在结果中、不报错），供路由绑定批量校验；空输入返回空集。
	ListChannelsByIDs(ctx context.Context, ids []string) ([]*Channel, error)
	// ListChannels 分页查询未删除渠道；page 从 1 起，pageSize 上限 100，按创建时间倒序。
	ListChannels(ctx context.Context, filter ChannelFilter, page, pageSize int64) ([]*Channel, int64, error)
}

// ChannelUsecase 渠道用例：承载业务规则（type/config/secret 匹配约束、删除前
// 路由引用校验）。
type ChannelUsecase struct {
	repo   ChannelRepo
	events EventWriter
	refs   ChannelReferenceChecker
	// plugins 渠道插件目录；nil = 不支持插件渠道（只认内置渠道类型）。
	plugins PluginCatalog

	// tests 连通性测试按渠道冷却。
	tests *cooldown
	// outbound webhook / 卡片地址的出站策略（配置 outbound，kit/netguard）：保存时按它校验字面量，与管道连接时的
	// 校验同一份规则。缺省 Strict。
	outbound netguard.Policy
}

// NewChannelUsecase new a ChannelUsecase（不接插件目录：只认内置渠道类型；接入见 WithPluginCatalog；出站策略
// 缺省 Strict，接入见 WithOutboundPolicy）。
func NewChannelUsecase(repo ChannelRepo, events EventWriter, refs ChannelReferenceChecker) *ChannelUsecase {
	return &ChannelUsecase{repo: repo, events: events, refs: refs, tests: newCooldown(TestEventCooldown), outbound: netguard.Strict()}
}

// NewPluginChannelUsecase new a ChannelUsecase，并接上渠道插件目录与出站策略（wire 装配用）。
func NewPluginChannelUsecase(repo ChannelRepo, events EventWriter, refs ChannelReferenceChecker, plugins PluginCatalog, outbound netguard.Policy) *ChannelUsecase {
	return NewChannelUsecase(repo, events, refs).WithPluginCatalog(plugins).WithOutboundPolicy(outbound)
}

// WithOutboundPolicy 设置 webhook / 卡片地址保存时的字面量校验策略（与管道的 outbound 配置一致）。
func (uc *ChannelUsecase) WithOutboundPolicy(p netguard.Policy) *ChannelUsecase {
	uc.outbound = p
	return uc
}

// WithPluginCatalog 接上渠道插件目录（nil = 不支持插件渠道）。
func (uc *ChannelUsecase) WithPluginCatalog(plugins PluginCatalog) *ChannelUsecase {
	uc.plugins = plugins
	return uc
}

// WithTestEventCooldown 覆盖连通性测试冷却（≤0 关闭；集成测试用）。
func (uc *ChannelUsecase) WithTestEventCooldown(d time.Duration) *ChannelUsecase {
	uc.tests.d = d
	return uc
}

// secretRequired 报告渠道类型是否必须携带 secret（webhook 的 HMAC 签名密钥可选；插件渠道要不要凭据
// 由插件自己决定）。
func secretRequired(channelType string) bool {
	return channelType != ChannelTypeWebhook && channelType != ChannelTypePlugin
}

// signSecretAllowed 报告渠道类型是否支持签名密钥（钉钉加签、飞书签名校验；插件渠道原样交给插件；
// 语音渠道是供应商回调令牌）。
func signSecretAllowed(channelType string) bool {
	return channelType == ChannelTypeDingtalk || channelType == ChannelTypeFeishu || channelType == ChannelTypePlugin ||
		channelType == ChannelTypeVoice
}

// checkSignSecret 校验签名密钥的形态：语音渠道的回调令牌是匿名回调入口唯一的凭据，须足够长且只含 URL 安全字符。
func checkSignSecret(channelType, signSecret string) error {
	if signSecret == "" {
		return nil
	}
	if !signSecretAllowed(channelType) {
		return fmt.Errorf("%w: sign_secret not supported for type %q", ErrChannelConfigInvalid, channelType)
	}
	if channelType == ChannelTypeVoice {
		if err := notifycontract.ValidateCallbackToken(signSecret); err != nil {
			return fmt.Errorf("%w: %v", ErrChannelConfigInvalid, err)
		}
	}
	return nil
}

// validateTelecom 校验短信 / 语音渠道配置（就地补缺省值）。hasToken 报告渠道（保存之后）有没有回调令牌。
func validateTelecom(channelType string, cfg *ChannelConfig, hasToken bool) error {
	if cfg == nil || cfg.Telecom == nil || cfg.Email != nil || cfg.Webhook != nil || cfg.Robot != nil || cfg.Plugin != nil {
		return fmt.Errorf("%w: config kind mismatch for type %q", ErrChannelConfigInvalid, channelType)
	}
	notifycontract.ApplyTelecomDefaults(channelType, cfg.Telecom)
	if err := notifycontract.ValidateTelecomConfig(channelType, cfg.Telecom, hasToken); err != nil {
		return fmt.Errorf("%w: %v", ErrChannelConfigInvalid, err)
	}
	return nil
}

// validateConfig 校验 config 与渠道 type 匹配。插件渠道走 validatePluginConfig（要查插件登记）；
// 内置渠道类型原样交给 validateConfigKind，只多拦一种情况：带了 Plugin 分支。
func (uc *ChannelUsecase) validateConfig(ctx context.Context, channelType string, cfg *ChannelConfig) error {
	if channelType == ChannelTypePlugin {
		return uc.validatePluginConfig(ctx, cfg)
	}
	if cfg != nil && (cfg.Plugin != nil || cfg.Telecom != nil) {
		return fmt.Errorf("%w: config kind mismatch for type %q", ErrChannelConfigInvalid, channelType)
	}
	return validateConfigKind(channelType, cfg, uc.outbound)
}

// validatePluginConfig 校验插件渠道的配置：恰好 Plugin 分支；插件名合法且登记在 notify 分组下；
// 插件自己定义的那部分是 JSON 对象（就地替换为去掉多余空白的规范形式）。目录出错原样上抛，
// 不当作「未登记」。
func (uc *ChannelUsecase) validatePluginConfig(ctx context.Context, cfg *ChannelConfig) error {
	if cfg == nil || cfg.Plugin == nil || cfg.Email != nil || cfg.Webhook != nil || cfg.Robot != nil || cfg.Telecom != nil {
		return fmt.Errorf("%w: config kind mismatch for type %q", ErrChannelConfigInvalid, ChannelTypePlugin)
	}
	if uc.plugins == nil {
		return fmt.Errorf("%w: plugin channels are not available", ErrChannelConfigInvalid)
	}
	name := cfg.Plugin.Plugin
	if !contract.NamePattern.MatchString(name) {
		return fmt.Errorf("%w: bad plugin name %q", ErrChannelConfigInvalid, name)
	}
	registered, err := uc.plugins.ChannelPluginRegistered(ctx, name)
	if err != nil {
		return err
	}
	if !registered {
		return fmt.Errorf("%w: plugin %q is not a registered notify plugin", ErrChannelConfigInvalid, name)
	}
	compact, err := notifycontract.ValidatePluginChannelConfig(cfg.Plugin.Config)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrChannelConfigInvalid, err)
	}
	cfg.Plugin.Config = compact
	return nil
}

// ChannelPlugins 列出可用的渠道插件（notify 分组下已登记的全部插件，按插件名升序）；未接插件目录
// 时为空。
func (uc *ChannelUsecase) ChannelPlugins(ctx context.Context) ([]ChannelPlugin, error) {
	if uc.plugins == nil {
		return nil, nil
	}
	return uc.plugins.ChannelPlugins(ctx)
}

// validateConfigKind 校验 config 分支与渠道 type 匹配（恰好一个分支且种类正确）；webhook / 卡片地址按 outbound 校验字面量。
func validateConfigKind(channelType string, cfg *ChannelConfig, outbound netguard.Policy) error {
	var matched bool
	switch channelType {
	case ChannelTypeEmail:
		matched = cfg != nil && cfg.Email != nil && cfg.Webhook == nil && cfg.Robot == nil
	case ChannelTypeWebhook:
		matched = cfg != nil && cfg.Webhook != nil && cfg.Email == nil && cfg.Robot == nil
	case ChannelTypeDingtalk, ChannelTypeWecom, ChannelTypeFeishu:
		matched = cfg != nil && cfg.Robot != nil && cfg.Email == nil && cfg.Webhook == nil
	default:
		return fmt.Errorf("%w: unknown channel type %q", ErrChannelConfigInvalid, channelType)
	}
	if !matched {
		return fmt.Errorf("%w: config kind mismatch for type %q", ErrChannelConfigInvalid, channelType)
	}
	if cfg.Webhook != nil {
		if err := validateWebhookURL(cfg.Webhook.URL, outbound); err != nil {
			return err
		}
		// 管道发送时只接受 https：保存时就拒绝，而不是存进去之后每次发送都失败。
		if u, err := url.Parse(cfg.Webhook.URL); err != nil || u.Scheme != "https" {
			return fmt.Errorf("%w: webhook url must be https", ErrChannelConfigInvalid)
		}
		return validateWebhookHeaders(cfg.Webhook.Headers)
	}
	if cfg.Robot != nil {
		if cfg.Robot.CardURL != "" {
			if err := validateWebhookURL(cfg.Robot.CardURL, outbound); err != nil {
				return err
			}
		} else if cfg.Robot.CardButton != "" {
			return fmt.Errorf("%w: card_button requires card_url", ErrChannelConfigInvalid)
		}
	}
	return nil
}

// validateWebhookURL 拒绝出站策略不允许的字面量目标（SSRF 第一道门，与管道连接时对解析地址的校验同一份
// 规则 kit/netguard.Policy；管道按它自己配置里的 outbound 段判定，两边应一致）。
func validateWebhookURL(raw string, outbound netguard.Policy) error {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" {
		return fmt.Errorf("%w: invalid webhook url %q", ErrChannelConfigInvalid, raw)
	}
	if outbound.UnsafeHost(u.Hostname()) {
		return fmt.Errorf("%w: webhook host %q is local/private (SSRF)", ErrChannelConfigInvalid, u.Hostname())
	}
	return nil
}

// sensitiveHeaderKeys 是禁止写进 webhook config.headers 的凭据类请求头
// （小写比较）：config 列明文落库、Get/List 原样回显、请求日志按 proto text
// 打印——凭据放这里等于绕过「secret 只写不读」模型。鉴权密钥一律走
// secret（HMAC 签名）。
var sensitiveHeaderKeys = map[string]struct{}{
	"authorization":       {},
	"proxy-authorization": {},
	"cookie":              {},
	"x-api-key":           {},
	"x-auth-token":        {},
	"api-key":             {},
}

// validateWebhookHeaders 拒绝凭据类请求头键名（大小写不敏感）与空取值（取值只写不读：更新时空 / 掩码
// 表示保留原值，不能落库）。
func validateWebhookHeaders(headers map[string]string) error {
	for key, value := range headers {
		if _, bad := sensitiveHeaderKeys[strings.ToLower(strings.TrimSpace(key))]; bad {
			return fmt.Errorf("%w: header %q carries credentials; use secret (HMAC signing) instead", ErrChannelConfigInvalid, key)
		}
		if strings.TrimSpace(value) == "" || value == WebhookHeaderMask {
			return fmt.Errorf("%w: header %q has no value", ErrChannelConfigInvalid, key)
		}
	}
	return nil
}

// mergeWebhookHeaders 更新时的保留语义：新配置里取值为空或为掩码的请求头沿用现有取值（前端回显的是
// 掩码，原样提交即「不改」）；现有配置里没有的键取值为空则照常由校验拒绝。
func mergeWebhookHeaders(next, cur *WebhookConfig) {
	if next == nil || cur == nil {
		return
	}
	for key, value := range next.Headers {
		if strings.TrimSpace(value) != "" && value != WebhookHeaderMask {
			continue
		}
		if old, ok := cur.Headers[key]; ok {
			next.Headers[key] = old
		}
	}
}

// sameMailHost 两个 SMTP 主机名是否相同（不区分大小写、忽略尾点）。
func sameMailHost(a, b string) bool {
	return strings.EqualFold(strings.TrimSuffix(a, "."), strings.TrimSuffix(b, "."))
}

// hasMaskedHeader 报告请求头里是否有「保留原值」的取值（空 / 掩码）。
func hasMaskedHeader(headers map[string]string) bool {
	for _, value := range headers {
		if strings.TrimSpace(value) == "" || value == WebhookHeaderMask {
			return true
		}
	}
	return false
}

// MaskWebhookHeaders 返回请求头取值全部替换为掩码的副本（Get/List 出参用；nil 原样返回）。
func MaskWebhookHeaders(headers map[string]string) map[string]string {
	if headers == nil {
		return nil
	}
	out := make(map[string]string, len(headers))
	for key := range headers {
		out[key] = WebhookHeaderMask
	}
	return out
}

// Create 创建渠道：校验 type/config/secret 匹配，生成 ID 与审计时间后落库；
// BizID 缺省 default；出参不携带 secret 明文。
func (uc *ChannelUsecase) Create(ctx context.Context, ch *Channel) (*Channel, error) {
	if IsTelecomChannel(ch.Type) {
		if err := validateTelecom(ch.Type, ch.Config, ch.SignSecret != ""); err != nil {
			return nil, err
		}
	} else if err := uc.validateConfig(ctx, ch.Type, ch.Config); err != nil {
		return nil, err
	}
	if secretRequired(ch.Type) && ch.Secret == "" {
		return nil, fmt.Errorf("%w: secret required for type %q", ErrChannelConfigInvalid, ch.Type)
	}
	if err := checkSignSecret(ch.Type, ch.SignSecret); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	ch.ID = id
	if ch.BizID == "" {
		ch.BizID = DefaultBizID
	}
	ch.CreateTime, ch.UpdateTime = now, now
	if err := uc.repo.CreateChannel(ctx, ch); err != nil {
		return nil, err
	}
	ch.HasSignSecret = ch.SignSecret != ""
	ch.Secret, ch.SignSecret = "", ""
	return ch, nil
}

// Update 部分更新渠道；config 替换 / 设置签名密钥前先按渠道现有 type 校验
// （type 不可改；sign_secret 仅 dingtalk/feishu/plugin；插件渠道的插件名不可改）。
func (uc *ChannelUsecase) Update(ctx context.Context, id string, upd ChannelUpdate) error {
	if upd.Secret != nil && *upd.Secret == "" {
		return fmt.Errorf("%w: secret must not be empty", ErrChannelConfigInvalid)
	}
	if upd.Config != nil || upd.SignSecret != nil {
		ch, err := uc.repo.GetChannel(ctx, id)
		if err != nil {
			return err
		}
		if IsTelecomChannel(ch.Type) {
			if err := checkTelecomUpdate(ch, upd); err != nil {
				return err
			}
		} else if upd.Config != nil {
			// 只写不读的凭据不跟着地址走：否则改个地址、别的原样提交，就能让旧凭据发往新地址。
			// webhook 换了目标主机时不再回填掩码请求头（留空 / 掩码的取值随后被校验拒绝，须重新填写）；
			// 邮件换了 SMTP 服务器或关掉 STARTTLS 时须同时重新提交口令。HMAC 签名密钥与群机器人的 token 不随请求发往可配置地址，不受影响。
			if upd.Config.Webhook != nil && ch.Config != nil && ch.Config.Webhook != nil {
				if netguard.SameOrigin(upd.Config.Webhook.URL, ch.Config.Webhook.URL) {
					mergeWebhookHeaders(upd.Config.Webhook, ch.Config.Webhook)
				} else if hasMaskedHeader(upd.Config.Webhook.Headers) {
					return fmt.Errorf("%w: header values must be re-entered when the webhook host changes", ErrChannelConfigInvalid)
				}
			}
			if next, cur := upd.Config.Email, ch.Config; next != nil && cur != nil && cur.Email != nil && upd.Secret == nil &&
				(!sameMailHost(next.Host, cur.Email.Host) || next.Port != cur.Email.Port || (cur.Email.StartTLS && !next.StartTLS)) {
				// 关掉 STARTTLS 等于把口令改成明文发送，与换服务器同样要求重新提交。
				return fmt.Errorf("%w: secret must be re-entered when the SMTP host or port changes or STARTTLS is turned off", ErrChannelConfigInvalid)
			}
			if err := uc.validateConfig(ctx, ch.Type, upd.Config); err != nil {
				return err
			}
			// 插件渠道的插件名不可改：换插件等于换适配器（与 type 不可改同理），须新建渠道。
			if ch.Type == ChannelTypePlugin && (ch.Config == nil || ch.Config.Plugin == nil || ch.Config.Plugin.Plugin != upd.Config.Plugin.Plugin) {
				return fmt.Errorf("%w: plugin of a plugin channel cannot be changed", ErrChannelConfigInvalid)
			}
		}
		if upd.SignSecret != nil {
			if err := checkSignSecret(ch.Type, *upd.SignSecret); err != nil {
				return err
			}
		}
	}
	return uc.repo.UpdateChannel(ctx, id, upd)
}

// checkTelecomUpdate 短信 / 语音渠道的更新校验：
//   - 新配置按「保存之后有没有回调令牌」校验（本次带了令牌看本次，没带看现有）；
//   - 只清除令牌而不改配置时，按现有配置复核——开着按键认领 / 重拨时不允许清除，否则配置看着生效、实际永远不触发；
//   - 供应商不可改（与渠道类型不可改同理：换供应商等于换适配器、模板与密钥都不通用），须新建渠道；
//   - 换了 AccessKey ID 须同时重新提交密钥（两者是一对，只换一个必然签名失败）。
func checkTelecomUpdate(ch *Channel, upd ChannelUpdate) error {
	hasToken := ch.HasSignSecret
	if upd.SignSecret != nil {
		hasToken = *upd.SignSecret != ""
	}
	cur := (*TelecomConfig)(nil)
	if ch.Config != nil {
		cur = ch.Config.Telecom
	}
	if upd.Config == nil {
		if cur == nil {
			return nil
		}
		check := *cur
		if err := validateTelecom(ch.Type, &ChannelConfig{Telecom: &check}, hasToken); err != nil {
			return err
		}
		return nil
	}
	if err := validateTelecom(ch.Type, upd.Config, hasToken); err != nil {
		return err
	}
	if cur != nil {
		next := upd.Config.Telecom
		if next.Provider != cur.Provider {
			return fmt.Errorf("%w: provider of a telecom channel cannot be changed", ErrChannelConfigInvalid)
		}
		if next.AccessKeyID != cur.AccessKeyID && upd.Secret == nil {
			return fmt.Errorf("%w: secret must be re-entered when access_key_id changes", ErrChannelConfigInvalid)
		}
	}
	return nil
}

// Delete 软删渠道；不存在返回 ErrChannelNotFound；仍被未删除路由引用返回
// ErrChannelInUse（先从路由解绑）。
func (uc *ChannelUsecase) Delete(ctx context.Context, id string) error {
	n, err := uc.refs.CountRoutesUsingChannel(ctx, id)
	if err != nil {
		return err
	}
	if n > 0 {
		return fmt.Errorf("%w: %d route(s)", ErrChannelInUse, n)
	}
	return uc.repo.DeleteChannel(ctx, id)
}

// Get 查询渠道详情（不含 secret）。
func (uc *ChannelUsecase) Get(ctx context.Context, id string) (*Channel, error) {
	return uc.repo.GetChannel(ctx, id)
}

// Biz 渠道所属 biz；已软删的渠道同样返回。数据范围守卫用它，而不是 Get：渠道解绑路由后被删，
// 其保留期内的任务与未重放完的死信对受限操作者不能因此变成「渠道不存在」。
func (uc *ChannelUsecase) Biz(ctx context.Context, id string) (string, error) {
	return uc.repo.ChannelBiz(ctx, id)
}

// List 分页查询渠道；分页参数先规整再委托仓储。
func (uc *ChannelUsecase) List(ctx context.Context, filter ChannelFilter, page, pageSize int64) ([]*Channel, int64, error) {
	page, pageSize = paging.Normalize(page, pageSize)
	return uc.repo.ListChannels(ctx, filter, page, pageSize)
}

// 测试事件缺省值（SendTestEvent 用）。
const (
	// TestEventTypeDefault 缺省测试事件类型：独立命名空间，避开常规业务
	// 路由与静默的 event_pattern（如 monitor.*）——要实际投递须建覆盖它的
	// 路由并把目标实例纳入 channel_ids。
	TestEventTypeDefault = "notify.test"
	// TestEventTitleDefault 缺省测试事件标题。
	TestEventTitleDefault = "通知渠道连通性测试"
	// TestEventSeverity 测试事件严重级：2 warning——测试目标是连通性而非
	// 告警语义；若被显式静默覆盖，事件状态机呈现 suppressed 同样是排障
	// 信息（ListEvents 可见）。
	TestEventSeverity int32 = 2
)

// TestEventSpec 测试事件可覆盖项（空值取缺省）。
type TestEventSpec struct {
	// EventType 事件类型（须为小写点分事件名，非路由模式）。
	EventType string
	// Title 事件标题。
	Title string
	// Recipients 显式收件（空=交路由按 recipient_policy 解析）。
	Recipients []string
	// Payload 附加载荷原始 JSON 对象（nil=仅缺省测试上下文；非空时与缺省
	// 测试上下文合并，test/channel_id 两键恒由系统填充）。
	Payload []byte
}

// eventTypePattern 事件类型取值：小写字母/数字开头的点分串（比路由模式
// 严——不允许 * 与尾部通配；与 ingress 侧事件名校验一致）。
var eventTypePattern = notifycontract.EventTypePattern

// SendTestEvent 按渠道实例发送测试事件（§5.1.1 连通性测试）：校验实例
// 存在且启用后，经 EventWriter 直插一条 source=internal 的测试事件，与
// 生产事件同链路（relay → 路由 → 渲染 → 发送，管道 P1）；返回落库事件，
// 投递结果经 ListEvents/ListDispatches/ListDeliveryLogs 异步跟踪。
func (uc *ChannelUsecase) SendTestEvent(ctx context.Context, channelID string, spec TestEventSpec) (*Event, error) {
	channel, err := uc.repo.GetChannel(ctx, channelID)
	if err != nil {
		return nil, err
	}
	if !channel.Enabled {
		return nil, ErrChannelDisabled
	}
	eventType := spec.EventType
	if eventType == "" {
		eventType = TestEventTypeDefault
	}
	if !eventTypePattern.MatchString(eventType) {
		return nil, fmt.Errorf("%w: event_type %q 须为小写点分事件名（非路由模式）", ErrChannelConfigInvalid, eventType)
	}
	title := spec.Title
	if title == "" {
		title = TestEventTitleDefault
	}
	if len(spec.Recipients) > maxEventRecipients {
		return nil, fmt.Errorf("%w: recipients %d exceeds %d", ErrChannelConfigInvalid, len(spec.Recipients), maxEventRecipients)
	}
	if IsTelecomChannel(channel.Type) {
		// 短信 / 语音的测试只发给操作者本人：测试会真的发短信、打电话，不能落到路由的固定号码或订阅者头上，
		// 更不能指定别人的号码。留空即本人（号码取本人资料里的手机号）。
		self := strings.ToLower(operator.FromContext(ctx))
		if self == "" {
			return nil, fmt.Errorf("%w: a telecom channel can only be tested by a signed-in user", ErrChannelConfigInvalid)
		}
		for _, r := range spec.Recipients {
			if strings.ToLower(strings.TrimSpace(r)) != self {
				return nil, fmt.Errorf("%w: an sms / voice channel test can only be sent to yourself", ErrChannelConfigInvalid)
			}
		}
		spec.Recipients = []string{self}
	} else if err := uc.checkTestRecipients(ctx, channel, spec.Recipients); err != nil {
		return nil, err
	}
	payload, err := testEventPayload(channelID, spec.Payload)
	if err != nil {
		return nil, err
	}
	// 入参全部合法后才占用冷却名额（校验失败不消耗）。
	if err := uc.tests.reserve(channelID, ErrChannelTestTooFrequent); err != nil {
		return nil, err
	}
	id, err := idgen.NewID()
	if err != nil {
		return nil, fmt.Errorf("generate test event id: %w", err)
	}
	now := time.Now().UTC()
	event := &Event{
		ID:              id,
		BizID:           channel.BizID,
		EventType:       eventType,
		Severity:        TestEventSeverity,
		Title:           title,
		Payload:         payload,
		Recipients:      spec.Recipients,
		Source:          EventSourceInternal,
		Status:          EventStatusReceived,
		PublishState:    0,
		NextPublishTime: now,
		CreateTime:      now,
	}
	if err := uc.events.InsertEvent(ctx, event); err != nil {
		return nil, err
	}
	return event, nil
}

// checkTestRecipients 测试事件的显式收件只允许：操作者本人（用户 ID，管道解析为其邮箱）、绑定该渠道的
// 路由里的固定收件人、群机器人 / 插件渠道的隐含目标 $bot。任意邮箱 / 群标识都放行的话，有渠道测试权限的人
// 就能以平台名义给任何地址发信。留空仍交路由按收件策略解析。
func (uc *ChannelUsecase) checkTestRecipients(ctx context.Context, channel *Channel, recipients []string) error {
	if len(recipients) == 0 {
		return nil
	}
	fixed, err := uc.refs.FixedRecipientsOfChannel(ctx, channel.ID)
	if err != nil {
		return err
	}
	self := strings.ToLower(operator.FromContext(ctx))
	// 插件渠道与群机器人同一类收件语义：没有指定收件时发到渠道配置决定的缺省目标（$bot）。
	robot := channel.Type == ChannelTypeDingtalk || channel.Type == ChannelTypeWecom || channel.Type == ChannelTypeFeishu ||
		channel.Type == ChannelTypePlugin
	for _, raw := range recipients {
		r := strings.TrimSpace(raw)
		switch {
		case self != "" && strings.ToLower(r) == self:
		case robot && r == RobotTestRecipient:
		case slices.ContainsFunc(fixed, func(f string) bool { return strings.EqualFold(strings.TrimSpace(f), r) }):
		default:
			return fmt.Errorf("%w: recipient %q is not allowed for a test event (only yourself, the channel's fixed route recipients or %s)",
				ErrChannelConfigInvalid, raw, RobotTestRecipient)
		}
	}
	return nil
}

// testEventPayload 构造测试事件载荷：调用方附加载荷（须为 JSON 对象、
// ≤maxEventPayloadBytes——与 NotificationWriter 同一上限，否则多 MB 的
// Struct 可绕过事件载荷约束直落 jsonb）与缺省测试上下文合并，
// test=true / channel_id 恒由系统填充（标识测试事件，调用方不可覆盖）。
func testEventPayload(channelID string, extra []byte) ([]byte, error) {
	merged := map[string]any{}
	if len(extra) > 0 {
		if len(extra) > maxEventPayloadBytes {
			return nil, fmt.Errorf("%w: payload %d bytes exceeds %d", ErrChannelConfigInvalid, len(extra), maxEventPayloadBytes)
		}
		if err := json.Unmarshal(extra, &merged); err != nil || merged == nil {
			return nil, fmt.Errorf("%w: payload must be a JSON object", ErrChannelConfigInvalid)
		}
	}
	merged["test"] = true
	merged["channel_id"] = channelID
	raw, err := json.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("encode test payload: %w", err)
	}
	if len(raw) > maxEventPayloadBytes {
		return nil, fmt.Errorf("%w: payload %d bytes exceeds %d", ErrChannelConfigInvalid, len(raw), maxEventPayloadBytes)
	}
	return raw, nil
}
